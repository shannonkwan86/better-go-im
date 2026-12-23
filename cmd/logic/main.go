package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"

	imv1 "go-im-v2/internal/pb/imv1"
	"go-im-v2/internal/route"
	"go-im-v2/internal/rpc"
	"go-im-v2/internal/service"
	"go-im-v2/internal/store"
)

const (
	defaultLogicHTTPAddr   = ":8080"
	defaultLogicGRPCAddr   = ":9080"
	defaultRedisAddr       = "127.0.0.1:6380"
	defaultMySQLDSN        = "root:root@tcp(127.0.0.1:3307)/go_im_v2?parseTime=true&loc=Local"
	defaultShutdownTimeout = 5 * time.Second
)

func main() {
	httpAddr := envOrDefault("LOGIC_HTTP_ADDR", defaultLogicHTTPAddr)
	grpcAddr := envOrDefault("LOGIC_GRPC_ADDR", defaultLogicGRPCAddr)
	redisAddr := envOrDefault("IM_REDIS_ADDR", defaultRedisAddr)
	dsn := envOrDefault("IM_MYSQL_DSN", defaultMySQLDSN)

	initCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	st, err := store.NewMySQLStore(initCtx, dsn)
	cancel()
	if err != nil {
		log.Fatalf("[logic] init mysql store failed: %v", err)
	}
	defer st.Close()

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	pingCtx, cancelPing := context.WithTimeout(context.Background(), 5*time.Second)
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		cancelPing()
		log.Fatalf("[logic] connect redis %s failed: %v", redisAddr, err)
	}
	cancelPing()
	defer rdb.Close()

	routeStore := route.NewRedisStore(rdb, route.DefaultNodeTTL, route.DefaultRouteTTL)
	gwPool := rpc.NewGatewayClientPool()
	defer gwPool.CloseAll()

	dispatcher := rpc.NewRoutedNotifyDispatcher(routeStore, gwPool, 0, 0, 0)
	chatSvc := service.NewChatService(dispatcher, st)

	grpcSrv := grpc.NewServer()
	imv1.RegisterLogicServiceServer(grpcSrv, rpc.NewLogicServer(chatSvc))

	grpcLis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("[logic] listen grpc %s failed: %v", grpcAddr, err)
	}

	mux := http.NewServeMux()
	registerMonitor(mux, routeStore, dispatcher)
	mux.HandleFunc("/messages", service.NewSyncHandler(st))
	mux.HandleFunc("/dispatch", service.NewDispatchHandler(routeStore))
	httpSrv := &http.Server{
		Addr:              httpAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("[logic] gRPC listening on %s (redis=%s)", grpcAddr, redisAddr)
		if err := grpcSrv.Serve(grpcLis); err != nil {
			log.Fatalf("[logic] grpc server error: %v", err)
		}
	}()
	go func() {
		log.Printf("[logic] HTTP listening on %s (/messages, /dispatch)", httpAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("[logic] http server error: %v", err)
		}
	}()

	waitForSignal()
	log.Printf("[logic] shutting down...")
	shutdownLogic(httpSrv, grpcSrv, dispatcher)
	log.Printf("[logic] exited cleanly")
}

func shutdownLogic(httpSrv *http.Server, grpcSrv *grpc.Server, dispatcher *rpc.NotifyDispatcher) {
	httpCtx, cancelHTTP := context.WithTimeout(context.Background(), defaultShutdownTimeout)
	if err := httpSrv.Shutdown(httpCtx); err != nil {
		log.Printf("[logic] http shutdown failed: %v", err)
		_ = httpSrv.Close()
	}
	cancelHTTP()

	gracefulStopGRPC(grpcSrv, defaultShutdownTimeout)

	drainCtx, cancelDrain := context.WithTimeout(context.Background(), defaultShutdownTimeout)
	if err := dispatcher.Close(drainCtx); err != nil {
		log.Printf("[logic] notify dispatcher drain timed out: %v", err)
	}
	cancelDrain()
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
		log.Printf("[logic] grpc graceful stop timed out, forcing stop")
		srv.Stop()
		<-done
	}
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
