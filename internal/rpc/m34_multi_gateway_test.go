package rpc_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"go-im-v2/internal/gateway"
	imv1 "go-im-v2/internal/pb/imv1"
	"go-im-v2/internal/protocol"
	"go-im-v2/internal/route"
	"go-im-v2/internal/rpc"
	"go-im-v2/internal/service"
	"go-im-v2/internal/store"
)

const defaultTestRedisAddr = "127.0.0.1:6380"

// faultyRouteStore 在真实 RedisStore 外层支持按需注入故障或模拟 Refresh 返回 false。
type faultyRouteStore struct {
	inner            route.Store
	failAll          atomic.Bool
	forceRefreshLost atomic.Bool
}

func (f *faultyRouteStore) ReportNode(ctx context.Context, info route.NodeInfo) error {
	if f.failAll.Load() {
		return errors.New("injected redis outage")
	}
	return f.inner.ReportNode(ctx, info)
}

func (f *faultyRouteStore) RemoveNode(ctx context.Context, nodeID string) error {
	if f.failAll.Load() {
		return errors.New("injected redis outage")
	}
	return f.inner.RemoveNode(ctx, nodeID)
}

func (f *faultyRouteStore) ListNodes(ctx context.Context) ([]route.NodeInfo, error) {
	if f.failAll.Load() {
		return nil, errors.New("injected redis outage")
	}
	return f.inner.ListNodes(ctx)
}

func (f *faultyRouteStore) Bind(ctx context.Context, userID string, r route.UserRoute) (route.UserRoute, bool, error) {
	if f.failAll.Load() {
		return route.UserRoute{}, false, errors.New("injected redis outage")
	}
	return f.inner.Bind(ctx, userID, r)
}

func (f *faultyRouteStore) Refresh(ctx context.Context, userID string, r route.UserRoute) (bool, error) {
	if f.failAll.Load() {
		return false, errors.New("injected redis outage")
	}
	if f.forceRefreshLost.Load() {
		return false, nil
	}
	return f.inner.Refresh(ctx, userID, r)
}

func (f *faultyRouteStore) Unbind(ctx context.Context, userID string, r route.UserRoute) (bool, error) {
	if f.failAll.Load() {
		return false, errors.New("injected redis outage")
	}
	return f.inner.Unbind(ctx, userID, r)
}

func (f *faultyRouteStore) Lookup(ctx context.Context, userID string) (route.UserRoute, bool, error) {
	if f.failAll.Load() {
		return route.UserRoute{}, false, errors.New("injected redis outage")
	}
	return f.inner.Lookup(ctx, userID)
}

type gwNode struct {
	nodeID   string
	hub      *gateway.Hub
	wsURL    string
	wsHost   string
	grpcAddr string
	grpcSrv  *grpc.Server
	grpcLis  net.Listener
	httpSrv  *httptest.Server
	peerPool *rpc.GatewayClientPool
}

type m34Cluster struct {
	routeStore   *faultyRouteStore
	gw1          *gwNode
	gw2          *gwNode
	logicHTTPURL string
}

func startM34Cluster(t *testing.T, refreshEvery time.Duration) *m34Cluster {
	t.Helper()

	dsn := os.Getenv("IM_TEST_MYSQL_DSN")
	if dsn == "" {
		dsn = defaultTestDSN
	}
	initCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	rawStore, err := store.NewMySQLStore(initCtx, dsn)
	cancel()
	if err != nil {
		t.Skipf("mysql unavailable for M3.4 test (%v)", err)
	}

	redisAddr := os.Getenv("IM_TEST_REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = defaultTestRedisAddr
	}
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	pingCtx, cancelPing := context.WithTimeout(context.Background(), 2*time.Second)
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		cancelPing()
		_ = rdb.Close()
		_ = rawStore.Close()
		t.Skipf("redis unavailable at %s (%v)", redisAddr, err)
	}
	cancelPing()

	prefix := fmt.Sprintf("m34:%d:", time.Now().UnixNano())
	baseRoute := route.NewRedisStore(rdb, 15*time.Second, 90*time.Second).WithKeyPrefix(prefix)
	faultyRoute := &faultyRouteStore{inner: baseRoute}

	// 启动 Logic（HTTP /messages + /dispatch + gRPC LogicService + 动态路由 NotifyDispatcher）
	logicPool := rpc.NewGatewayClientPool()
	dispatcher := rpc.NewRoutedNotifyDispatcher(faultyRoute, logicPool, 64, 4, 500*time.Millisecond)
	chatSvc := service.NewChatService(dispatcher, rawStore)

	logicLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen logic grpc: %v", err)
	}
	logicGRPCSrv := grpc.NewServer()
	imv1.RegisterLogicServiceServer(logicGRPCSrv, rpc.NewLogicServer(chatSvc))
	go func() { _ = logicGRPCSrv.Serve(logicLis) }()

	mux := http.NewServeMux()
	mux.HandleFunc("/messages", service.NewSyncHandler(rawStore))
	mux.HandleFunc("/dispatch", service.NewDispatchHandler(faultyRoute))
	logicHTTPSrv := httptest.NewServer(mux)

	startGateway := func(nodeID string) *gwNode {
		gwLis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen %s grpc: %v", nodeID, err)
		}
		hub := gateway.NewHub()
		gwGRPCSrv := grpc.NewServer()
		imv1.RegisterGatewayPushServiceServer(gwGRPCSrv, rpc.NewGatewayPushServer(hub))
		go func() { _ = gwGRPCSrv.Serve(gwLis) }()

		logicConn, err := grpc.NewClient(logicLis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("dial logic from %s: %v", nodeID, err)
		}
		peerPool := rpc.NewGatewayClientPool()
		handler := rpc.NewGatewayHandler(hub, imv1.NewLogicServiceClient(logicConn), 3*time.Second)

		opts := &gateway.RouteOptions{
			NodeID:       nodeID,
			GRPCAddr:     gwLis.Addr().String(),
			Store:        faultyRoute,
			RefreshEvery: refreshEvery,
			OnCrossNodeKick: func(ctx context.Context, old route.UserRoute, userID string) {
				cli, err := peerPool.Get(old.GRPCAddr)
				if err != nil {
					return
				}
				_, _ = cli.KickUser(ctx, &imv1.KickUserRequest{
					UserId: userID,
					ConnId: old.ConnID,
					Reason: "logged in from another gateway",
				})
			},
		}
		gwHTTPSrv := httptest.NewServer(gateway.NewWSHandlerWithOptions(hub, handler, 16, opts))
		wsHost := strings.TrimPrefix(gwHTTPSrv.URL, "http://")

		if err := faultyRoute.ReportNode(context.Background(), route.NodeInfo{
			NodeID:      nodeID,
			WSAddr:      wsHost,
			GRPCAddr:    gwLis.Addr().String(),
			OnlineCount: 0,
		}); err != nil {
			t.Fatalf("report %s: %v", nodeID, err)
		}

		t.Cleanup(func() {
			gwHTTPSrv.Close()
			hub.CloseAll()
			gwGRPCSrv.Stop()
			peerPool.CloseAll()
			_ = logicConn.Close()
		})

		return &gwNode{
			nodeID:   nodeID,
			hub:      hub,
			wsURL:    "ws://" + wsHost,
			wsHost:   wsHost,
			grpcAddr: gwLis.Addr().String(),
			grpcSrv:  gwGRPCSrv,
			grpcLis:  gwLis,
			httpSrv:  gwHTTPSrv,
			peerPool: peerPool,
		}
	}

	gw1 := startGateway("gw-1")
	gw2 := startGateway("gw-2")

	t.Cleanup(func() {
		logicHTTPSrv.Close()
		logicGRPCSrv.GracefulStop()
		drainCtx, drainCancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = dispatcher.Close(drainCtx)
		drainCancel()
		logicPool.CloseAll()
		_ = rdb.Close()
		_ = rawStore.Close()
	})

	return &m34Cluster{
		routeStore:   faultyRoute,
		gw1:          gw1,
		gw2:          gw2,
		logicHTTPURL: logicHTTPSrv.URL,
	}
}

func callDispatch(t *testing.T, logicHTTPURL string) (int, service.DispatchResponse) {
	t.Helper()
	resp, err := http.Get(logicHTTPURL + "/dispatch")
	if err != nil {
		t.Fatalf("GET /dispatch failed: %v", err)
	}
	defer resp.Body.Close()
	var out service.DispatchResponse
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatalf("decode dispatch: %v", err)
		}
	}
	return resp.StatusCode, out
}

func TestM34_Dispatch_PowerOfTwoChoicesAndUnavailable(t *testing.T) {
	c := startM34Cluster(t, 20*time.Second)
	ctx := context.Background()

	// 上报负载差异：gw-1=50, gw-2=1, gw-3=2（3 节点二选一，最高负载 gw-1 绝不会被选中）
	_ = c.routeStore.ReportNode(ctx, route.NodeInfo{NodeID: "gw-1", WSAddr: c.gw1.wsHost, GRPCAddr: c.gw1.grpcAddr, OnlineCount: 50})
	_ = c.routeStore.ReportNode(ctx, route.NodeInfo{NodeID: "gw-2", WSAddr: c.gw2.wsHost, GRPCAddr: c.gw2.grpcAddr, OnlineCount: 1})
	_ = c.routeStore.ReportNode(ctx, route.NodeInfo{NodeID: "gw-3", WSAddr: "127.0.0.1:8083", GRPCAddr: "127.0.0.1:9083", OnlineCount: 2})

	counts := map[string]int{}
	for range 100 {
		code, resp := callDispatch(t, c.logicHTTPURL)
		if code != http.StatusOK {
			t.Fatalf("dispatch status=%d, want 200", code)
		}
		counts[resp.NodeID]++
	}
	if counts["gw-1"] != 0 {
		t.Fatalf("highest load gw-1 selected %d times in 3-node power-of-two, want 0 (counts=%v)", counts["gw-1"], counts)
	}
	if counts["gw-2"] == 0 || counts["gw-3"] == 0 {
		t.Fatalf("expected both gw-2 and gw-3 to receive traffic, got %v", counts)
	}

	// 全部摘除后返回 503
	_ = c.routeStore.RemoveNode(ctx, "gw-1")
	_ = c.routeStore.RemoveNode(ctx, "gw-2")
	_ = c.routeStore.RemoveNode(ctx, "gw-3")
	if code, _ := callDispatch(t, c.logicHTTPURL); code != http.StatusServiceUnavailable {
		t.Fatalf("empty dispatch status=%d, want 503", code)
	}
}

func TestM34_E2E_CrossGatewayChat_AckNotifyAndHTTPPullSameSeq(t *testing.T) {
	c := startM34Cluster(t, 20*time.Second)
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	aliceID, bobID := "m34-alice-"+suffix, "m34-bob-"+suffix
	msgID := "m34-msg-" + suffix

	alice := dialWS(t, c.gw1.wsURL, aliceID)
	bob := dialWS(t, c.gw2.wsURL, bobID)

	if err := alice.WriteJSON(protocol.Packet{
		Type:    protocol.TypeChat,
		MsgID:   msgID,
		To:      bobID,
		Content: "cross-gateway-hello",
	}); err != nil {
		t.Fatalf("alice send: %v", err)
	}

	ack := readPkt(t, alice, 3*time.Second)
	if ack.Type != protocol.TypeAck || ack.MsgID != msgID || ack.Seq <= 0 {
		t.Fatalf("unexpected ack: %+v", ack)
	}

	notify := readPkt(t, bob, 3*time.Second)
	if notify.Type != protocol.TypeNotify || notify.LatestSeq != ack.Seq || notify.Content != "" {
		t.Fatalf("unexpected notify on gw-2: %+v", notify)
	}

	pulled := fetchMessages(t, c.logicHTTPURL+"/messages", bobID, 0)
	if len(pulled.Messages) != 1 || pulled.Messages[0].Seq != ack.Seq || pulled.Messages[0].Content != "cross-gateway-hello" {
		t.Fatalf("unexpected pulled messages: %+v", pulled)
	}
}

func TestM34_E2E_CrossNodeKick_AndStaleConnIDDoesNotKickNew(t *testing.T) {
	c := startM34Cluster(t, 20*time.Second)
	aliceID := fmt.Sprintf("m34-kick-alice-%d", time.Now().UnixNano())

	oldConn := dialWS(t, c.gw1.wsURL, aliceID)
	oldRoute, ok, err := c.routeStore.Lookup(context.Background(), aliceID)
	if err != nil || !ok || oldRoute.NodeID != "gw-1" {
		t.Fatalf("expected route on gw-1, got (%+v, %v, %v)", oldRoute, ok, err)
	}

	// 同用户在 gw-2 新建连接，应跨机踢掉 gw-1 的旧连接
	newConn := dialWS(t, c.gw2.wsURL, aliceID)

	kicked := readPkt(t, oldConn, 2*time.Second)
	if kicked.Type != protocol.TypeKicked {
		t.Fatalf("old conn got %+v, want kicked", kicked)
	}

	// 用旧 conn_id 向 gw-2 发延迟 KickUser，绝不能误踢新连接
	gw2Cli, err := c.gw1.peerPool.Get(c.gw2.grpcAddr)
	if err != nil {
		t.Fatalf("get gw-2 client: %v", err)
	}
	resp, err := gw2Cli.KickUser(context.Background(), &imv1.KickUserRequest{
		UserId: aliceID,
		ConnId: oldRoute.ConnID,
		Reason: "stale kick",
	})
	if err != nil || resp.GetKicked() {
		t.Fatalf("stale KickUser got kicked=%v err=%v, want false", resp.GetKicked(), err)
	}

	// 验证新连接依然存活
	if err := newConn.WriteJSON(protocol.Packet{Type: protocol.TypePing}); err != nil {
		t.Fatalf("newConn ping write: %v", err)
	}
	if pong := readPkt(t, newConn, 2*time.Second); pong.Type != protocol.TypePong {
		t.Fatalf("newConn got %+v, want pong", pong)
	}
}

func TestM34_E2E_StaleUnbindDoesNotDeleteNewRoute(t *testing.T) {
	c := startM34Cluster(t, 20*time.Second)
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	aliceID, bobID := "m34-unbind-alice-"+suffix, "m34-unbind-bob-"+suffix

	oldConn := dialWS(t, c.gw1.wsURL, aliceID)
	oldRoute, ok, err := c.routeStore.Lookup(context.Background(), aliceID)
	if err != nil || !ok {
		t.Fatalf("lookup old route failed: %v %v", ok, err)
	}

	newConn := dialWS(t, c.gw2.wsURL, aliceID)
	_ = oldConn.Close()

	// 显式模拟 gw-1 旧连接延迟执行 Unbind，不能删除 gw-2 新路由
	deleted, err := c.routeStore.Unbind(context.Background(), aliceID, oldRoute)
	if err != nil || deleted {
		t.Fatalf("stale Unbind got (%v, %v), want (false, nil)", deleted, err)
	}
	cur, ok, err := c.routeStore.Lookup(context.Background(), aliceID)
	if err != nil || !ok || cur.NodeID != "gw-2" {
		t.Fatalf("route should still be on gw-2, got (%+v, %v, %v)", cur, ok, err)
	}

	// Bob 从 gw-1 发消息给 Alice，gw-2 仍正常收到 notify
	bob := dialWS(t, c.gw1.wsURL, bobID)
	if err := bob.WriteJSON(protocol.Packet{Type: protocol.TypeChat, MsgID: "m-unbind-" + suffix, To: aliceID, Content: "still-here"}); err != nil {
		t.Fatalf("bob send: %v", err)
	}
	_ = readPkt(t, bob, 2*time.Second)
	notify := readPkt(t, newConn, 2*time.Second)
	if notify.Type != protocol.TypeNotify || notify.LatestSeq <= 0 {
		t.Fatalf("alice on gw-2 got %+v, want notify", notify)
	}
}

func TestM34_E2E_DeadOldGatewayDoesNotRejectNewLogin(t *testing.T) {
	c := startM34Cluster(t, 20*time.Second)
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	aliceID, bobID := "m34-dead-alice-"+suffix, "m34-dead-bob-"+suffix

	_ = dialWS(t, c.gw1.wsURL, aliceID)
	// 模拟 gw-1 宕机（强停 gRPC）
	c.gw1.grpcSrv.Stop()
	_ = c.gw1.grpcLis.Close()

	// Alice 重连 gw-2：跨机 KickUser 失败绝不能拒绝登录
	aliceNew := dialWS(t, c.gw2.wsURL, aliceID)
	bob := dialWS(t, c.gw2.wsURL, bobID)

	if err := bob.WriteJSON(protocol.Packet{Type: protocol.TypeChat, MsgID: "m-dead-" + suffix, To: aliceID, Content: "after-failover"}); err != nil {
		t.Fatalf("bob send: %v", err)
	}
	ack := readPkt(t, bob, 2*time.Second)
	if ack.Type != protocol.TypeAck {
		t.Fatalf("bob ack=%+v, want ack", ack)
	}
	notify := readPkt(t, aliceNew, 2*time.Second)
	if notify.Type != protocol.TypeNotify || notify.LatestSeq != ack.Seq {
		t.Fatalf("aliceNew got %+v, want notify seq=%d", notify, ack.Seq)
	}
}

func TestM34_E2E_GracefulDeregisterAndReconnectPull(t *testing.T) {
	c := startM34Cluster(t, 20*time.Second)
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	aliceID, bobID := "m34-drain-alice-"+suffix, "m34-drain-bob-"+suffix

	aliceOnGW1 := dialWS(t, c.gw1.wsURL, aliceID)
	bobOnGW2 := dialWS(t, c.gw2.wsURL, bobID)

	// 1. 先摘除 gw-1 节点，再断开本地连接
	if err := c.routeStore.RemoveNode(context.Background(), "gw-1"); err != nil {
		t.Fatalf("RemoveNode gw-1: %v", err)
	}
	c.gw1.hub.CloseAll()
	_ = aliceOnGW1.Close()

	// 2. 摘除后 GET /dispatch 只能返回 gw-2
	for range 10 {
		code, resp := callDispatch(t, c.logicHTTPURL)
		if code != http.StatusOK || resp.NodeID != "gw-2" {
			t.Fatalf("dispatch after gw-1 deregister got code=%d resp=%+v, want gw-2", code, resp)
		}
	}

	// 3. Alice 断线期间 Bob 发消息，Alice 重连到 gw-2 后按 cursor 拉取补齐
	if err := bobOnGW2.WriteJSON(protocol.Packet{Type: protocol.TypeChat, MsgID: "m-drain-" + suffix, To: aliceID, Content: "missed-during-failover"}); err != nil {
		t.Fatalf("bob send: %v", err)
	}
	ack := readPkt(t, bobOnGW2, 2*time.Second)
	if ack.Type != protocol.TypeAck {
		t.Fatalf("bob ack=%+v, want ack", ack)
	}

	_ = dialWS(t, c.gw2.wsURL, aliceID)
	pulled := fetchMessages(t, c.logicHTTPURL+"/messages", aliceID, 0)
	if len(pulled.Messages) != 1 || pulled.Messages[0].Seq != ack.Seq || pulled.Messages[0].Content != "missed-during-failover" {
		t.Fatalf("expected reconnect pull to recover message, got %+v", pulled)
	}
}

func TestM34_E2E_RedisTransientFailureBoundaries(t *testing.T) {
	// 缩短 RefreshEvery 到 40ms，快速验证续活遇到 err != nil 不误踢 vs 返回 false 自检退出
	c := startM34Cluster(t, 40*time.Millisecond)
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	aliceID, bobID := "m34-redis-alice-"+suffix, "m34-redis-bob-"+suffix

	alice := dialWS(t, c.gw1.wsURL, aliceID)

	// 注入 Redis 故障
	c.routeStore.failAll.Store(true)

	// 1. GET /dispatch 返回 503
	if code, _ := callDispatch(t, c.logicHTTPURL); code != http.StatusServiceUnavailable {
		t.Fatalf("dispatch during redis outage got %d, want 503", code)
	}

	// 2. 新建 WS 连接返回 503
	_, httpResp, err := websocket.DefaultDialer.Dial(c.gw2.wsURL+"?user_id="+bobID, nil)
	if err == nil || httpResp == nil || httpResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on WS connect during redis outage, got err=%v resp=%v", err, httpResp)
	}

	// 3. 等待超过 2 个续活周期，确认 Redis 报错绝不误踢活连接
	time.Sleep(120 * time.Millisecond)
	if err := alice.WriteJSON(protocol.Packet{Type: protocol.TypePing}); err != nil {
		t.Fatalf("alice ping failed during redis outage: %v", err)
	}
	if pong := readPkt(t, alice, 2*time.Second); pong.Type != protocol.TypePong {
		t.Fatalf("alice got %+v, want pong (must stay alive on redis error)", pong)
	}

	// 4. 发消息写 MySQL 仍 100% 正常返回 ACK，Bob 后续靠拉取补齐
	if err := alice.WriteJSON(protocol.Packet{Type: protocol.TypeChat, MsgID: "m-outage-" + suffix, To: bobID, Content: "mysql-still-works"}); err != nil {
		t.Fatalf("alice send during redis outage: %v", err)
	}
	ack := readPkt(t, alice, 2*time.Second)
	if ack.Type != protocol.TypeAck || ack.Seq <= 0 {
		t.Fatalf("alice ack during redis outage=%+v, want ack", ack)
	}
	pulled := fetchMessages(t, c.logicHTTPURL+"/messages", bobID, 0)
	if len(pulled.Messages) != 1 || pulled.Messages[0].Content != "mysql-still-works" {
		t.Fatalf("expected persisted message during redis outage, got %+v", pulled)
	}

	// 5. 恢复 Redis 并模拟 Refresh 返回 (false, nil)，旧连接应自检踢下线
	c.routeStore.failAll.Store(false)
	c.routeStore.forceRefreshLost.Store(true)
	kicked := readPkt(t, alice, 2*time.Second)
	if kicked.Type != protocol.TypeKicked {
		t.Fatalf("expected self-kick when Refresh returns false, got %+v", kicked)
	}
}
