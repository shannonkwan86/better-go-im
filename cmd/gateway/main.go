package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"go-im-v2/internal/gateway"
	imv1 "go-im-v2/internal/pb/imv1"
	"go-im-v2/internal/route"
	"go-im-v2/internal/rpc"
)

const (
	defaultGatewayNodeID   = "gw-1"
	defaultGatewayWSAddr   = ":8081"
	defaultGatewayGRPCAddr = ":9081"
	defaultLogicGRPCAddr   = "127.0.0.1:9080"
	defaultRedisAddr       = "127.0.0.1:6380"
	defaultShutdownTimeout = 5 * time.Second
)

func main() {
	nodeID := envOrDefault("GATEWAY_NODE_ID", defaultGatewayNodeID)
	wsAddr := envOrDefault("GATEWAY_WS_ADDR", defaultGatewayWSAddr)
	publicWSAddr := envOrDefault("GATEWAY_PUBLIC_WS_ADDR", normalizeAdvertiseAddr(wsAddr))
	grpcAddr := envOrDefault("GATEWAY_GRPC_ADDR", defaultGatewayGRPCAddr)
	advertiseGRPCAddr := envOrDefault("GATEWAY_ADVERTISE_GRPC_ADDR", normalizeAdvertiseAddr(grpcAddr))
	logicGRPCAddr := envOrDefault("LOGIC_GRPC_ADDR", defaultLogicGRPCAddr)
	redisAddr := envOrDefault("IM_REDIS_ADDR", defaultRedisAddr)

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	pingCtx, cancelPing := context.WithTimeout(context.Background(), 5*time.Second)
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		cancelPing()
		log.Fatalf("[gateway:%s] connect redis %s failed: %v", nodeID, redisAddr, err)
	}
	cancelPing()
	defer rdb.Close()

	logicConn, err := grpc.NewClient(logicGRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("[gateway:%s] dial logic grpc failed: %v", nodeID, err)
	}
	defer logicConn.Close()

	peerPool := rpc.NewGatewayClientPool()
	defer peerPool.CloseAll()

	routeStore := route.NewRedisStore(rdb, route.DefaultNodeTTL, route.DefaultRouteTTL)
	hub := gateway.NewHub()
	handler := rpc.NewGatewayHandler(hub, imv1.NewLogicServiceClient(logicConn), 0)

	grpcSrv := grpc.NewServer()
	imv1.RegisterGatewayPushServiceServer(grpcSrv, rpc.NewGatewayPushServer(hub))

	grpcLis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("[gateway:%s] listen grpc %s failed: %v", nodeID, grpcAddr, err)
	}

	routeOpts := &gateway.RouteOptions{
		NodeID:       nodeID,
		GRPCAddr:     advertiseGRPCAddr,
		Store:        routeStore,
		RefreshEvery: route.DefaultRouteRefreshEvery,
		OnCrossNodeKick: func(ctx context.Context, old route.UserRoute, userID string) {
			kickPeer(ctx, peerPool, nodeID, old, userID)
		},
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", gateway.NewWSHandlerWithOptions(hub, handler, 0, routeOpts))
	httpSrv := &http.Server{
		Addr:              wsAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("[gateway:%s] gRPC listening on %s (advertise=%s, logic=%s)", nodeID, grpcAddr, advertiseGRPCAddr, logicGRPCAddr)
		if err := grpcSrv.Serve(grpcLis); err != nil {
			log.Fatalf("[gateway:%s] grpc server error: %v", nodeID, err)
		}
	}()
	go func() {
		log.Printf("[gateway:%s] WS listening on %s (public=%s)", nodeID, wsAddr, publicWSAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("[gateway:%s] ws server error: %v", nodeID, err)
		}
	}()

	// 启动后立即上报节点元数据并开启 5s 心跳续租
	regCtx, cancelReg := context.WithTimeout(context.Background(), 3*time.Second)
	if err := routeStore.ReportNode(regCtx, route.NodeInfo{
		NodeID:      nodeID,
		WSAddr:      publicWSAddr,
		GRPCAddr:    advertiseGRPCAddr,
		OnlineCount: 0,
	}); err != nil {
		cancelReg()
		log.Fatalf("[gateway:%s] initial node report failed: %v", nodeID, err)
	}
	cancelReg()

	hbCtx, hbCancel := context.WithCancel(context.Background())
	hbDone := route.StartNodeHeartbeat(hbCtx, routeStore, nodeID, publicWSAddr, advertiseGRPCAddr, hub.OnlineCount, route.DefaultNodeHeartbeat)

	waitForSignal()
	log.Printf("[gateway:%s] shutting down (deregister -> stop accept -> close conns)...", nodeID)
	shutdownGateway(nodeID, routeStore, hbCancel, hbDone, httpSrv, grpcSrv, hub)
	log.Printf("[gateway:%s] exited cleanly", nodeID)
}

func kickPeer(ctx context.Context, pool *rpc.GatewayClientPool, selfNodeID string, old route.UserRoute, userID string) {
	client, err := pool.Get(old.GRPCAddr)
	if err != nil {
		log.Printf("[gateway:%s] cross-node kick dial failed target=%s user=%s err=%v", selfNodeID, old.GRPCAddr, userID, err)
		return
	}
	if _, err := client.KickUser(ctx, &imv1.KickUserRequest{
		UserId: userID,
		ConnId: old.ConnID,
		Reason: "logged in from another gateway",
	}); err != nil {
		log.Printf("[gateway:%s] cross-node kick rpc failed target=%s user=%s err=%v", selfNodeID, old.GRPCAddr, userID, err)
	}
}

// shutdownGateway 严格按 M3.4 顺序：1.先摘除节点 → 2.停新接入 → 3.停 gRPC 并断开本地连接触发安全 Unbind。
func shutdownGateway(
	nodeID string,
	routeStore route.Store,
	hbCancel context.CancelFunc,
	hbDone <-chan struct{},
	httpSrv *http.Server,
	grpcSrv *grpc.Server,
	hub *gateway.Hub,
) {
	hbCancel()
	<-hbDone

	rmCtx, cancelRm := context.WithTimeout(context.Background(), 2*time.Second)
	if err := routeStore.RemoveNode(rmCtx, nodeID); err != nil {
		log.Printf("[gateway:%s] remove node failed: %v", nodeID, err)
	}
	cancelRm()

	httpCtx, cancelHTTP := context.WithTimeout(context.Background(), defaultShutdownTimeout)
	if err := httpSrv.Shutdown(httpCtx); err != nil {
		log.Printf("[gateway:%s] ws http shutdown failed: %v", nodeID, err)
		_ = httpSrv.Close()
	}
	cancelHTTP()

	gracefulStopGRPC(grpcSrv, defaultShutdownTimeout)
	hub.CloseAll()
}

func gracefulStopGRPC(srv *grpc.Server, timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		log.Printf("[gateway] grpc graceful stop timed out, forcing stop")
		srv.Stop()
		<-done
	}
}

func normalizeAdvertiseAddr(listenAddr string) string {
	if strings.HasPrefix(listenAddr, ":") {
		return "127.0.0.1" + listenAddr
	}
	return listenAddr
}

func waitForSignal() {
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
