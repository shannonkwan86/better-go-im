package gateway

import (
	"context"
	"log"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	"github.com/gorilla/websocket"

	"go-im-v2/internal/route"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
	CheckOrigin:     func(r *http.Request) bool { return true }, // 本地调试放行跨域
}

// RouteOptions 配置 M3.4 网关侧的 Redis 在线路由绑定、带抖动续活与跨机互踢。
type RouteOptions struct {
	NodeID          string
	GRPCAddr        string
	Store           route.Store
	RefreshEvery    time.Duration
	OnCrossNodeKick func(ctx context.Context, oldRoute route.UserRoute, userID string)
}

// NewWSHandler 返回处理 /ws 建连请求的 HTTP Handler（单机/M3.3 模式）。
func NewWSHandler(hub *Hub, handler MessageHandler) http.HandlerFunc {
	return NewWSHandlerWithOptions(hub, handler, defaultChatBufSize, nil)
}

// NewWSHandlerWithChatBuf 允许指定每连接上行队列容量，便于测试满载 Fast-Fail。
func NewWSHandlerWithChatBuf(hub *Hub, handler MessageHandler, chatBufSize int) http.HandlerFunc {
	return NewWSHandlerWithOptions(hub, handler, chatBufSize, nil)
}

// NewWSHandlerWithOptions 支持指定每连接上行队列与 M3.4 Redis 在线路由管理。
func NewWSHandlerWithOptions(hub *Hub, handler MessageHandler, chatBufSize int, routeOpts *RouteOptions) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		userID := strings.TrimSpace(r.URL.Query().Get("user_id"))
		if userID == "" {
			http.Error(w, "missing user_id", http.StatusBadRequest)
			return
		}

		var (
			myRoute route.UserRoute
			old     route.UserRoute
			hasOld  bool
		)
		if routeOpts != nil && routeOpts.Store != nil {
			myRoute = route.UserRoute{
				NodeID:   routeOpts.NodeID,
				GRPCAddr: routeOpts.GRPCAddr,
				ConnID:   route.NewConnID(routeOpts.NodeID),
			}
			bindCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			var err error
			old, hasOld, err = routeOpts.Store.Bind(bindCtx, userID, myRoute)
			cancel()
			if err != nil {
				log.Printf("[gateway] bind route failed user=%s err=%v", userID, err)
				http.Error(w, "route service unavailable", http.StatusServiceUnavailable)
				return
			}
		}

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			if routeOpts != nil && routeOpts.Store != nil {
				unbindCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_, _ = routeOpts.Store.Unbind(unbindCtx, userID, myRoute)
				cancel()
			}
			return
		}

		client := NewClient(userID, conn, hub, handler, defaultSendBufSize)
		client.SetChatBufSize(chatBufSize)
		client.SetConnID(myRoute.ConnID)
		hub.Register(client)

		var stopRefresh func()
		if routeOpts != nil && routeOpts.Store != nil {
			if hasOld && old.NodeID != routeOpts.NodeID && routeOpts.OnCrossNodeKick != nil {
				go triggerCrossNodeKick(routeOpts.OnCrossNodeKick, old, userID)
			}
			stopRefresh = startRouteRefresher(routeOpts, userID, myRoute, client)
		}

		client.Run()

		if stopRefresh != nil {
			stopRefresh()
		}
		if routeOpts != nil && routeOpts.Store != nil {
			unbindCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			if _, err := routeOpts.Store.Unbind(unbindCtx, userID, myRoute); err != nil {
				log.Printf("[gateway] unbind route failed user=%s conn=%s err=%v", userID, myRoute.ConnID, err)
			}
			cancel()
		}
	}
}

func triggerCrossNodeKick(fn func(context.Context, route.UserRoute, string), old route.UserRoute, userID string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	fn(ctx, old, userID)
}

// startRouteRefresher 为单连接启动带 ±20% 随机抖动的路由续活协程。
// 严格区分：err != nil（Redis 闪断）绝不踢活连接；err == nil && !ok（已被新 conn_id 顶掉）自检断开旧连接。
func startRouteRefresher(opts *RouteOptions, userID string, myRoute route.UserRoute, client *Client) func() {
	base := opts.RefreshEvery
	if base <= 0 {
		base = route.DefaultRouteRefreshEvery
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)
		for {
			wait := jitteredDuration(base)
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}

			refreshCtx, refreshCancel := context.WithTimeout(ctx, 2*time.Second)
			ok, err := opts.Store.Refresh(refreshCtx, userID, myRoute)
			refreshCancel()
			if err != nil {
				if ctx.Err() == nil {
					log.Printf("[gateway] refresh route error (keep conn alive) user=%s err=%v", userID, err)
				}
				continue
			}
			if !ok {
				log.Printf("[gateway] route replaced by newer conn, self-kicking user=%s conn=%s", userID, myRoute.ConnID)
				client.Kick("logged in from another gateway")
				return
			}
		}
	}()

	return func() {
		cancel()
		<-done
	}
}

// jitteredDuration 在 [0.8*base, 1.2*base] 之间均匀抖动，防止集中续活共振。
func jitteredDuration(base time.Duration) time.Duration {
	if base <= 0 {
		return time.Second
	}
	factor := 0.8 + rand.Float64()*0.4
	d := time.Duration(float64(base) * factor)
	if d < time.Millisecond {
		return time.Millisecond
	}
	return d
}
