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

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"go-im-v2/internal/gateway"
	imv1 "go-im-v2/internal/pb/imv1"
	"go-im-v2/internal/rpc"
)

const (
	defaultGatewayWSAddr   = ":8081"
	defaultGatewayGRPCAddr = ":9081"
	defaultLogicGRPCAddr   = "127.0.0.1:9080"
	defaultShutdownTimeout = 5 * time.Second
)

func main() {
	wsAddr := envOrDefault("GATEWAY_WS_ADDR", defaultGatewayWSAddr)
	grpcAddr := envOrDefault("GATEWAY_GRPC_ADDR", defaultGatewayGRPCAddr)
	logicGRPCAddr := envOrDefault("LOGIC_GRPC_ADDR", defaultLogicGRPCAddr)

	logicConn, err := grpc.NewClient(logicGRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("[gateway] dial logic grpc failed: %v", err)
	}
	defer logicConn.Close()

	hub := gateway.NewHub()
	handler := rpc.NewGatewayHandler(hub, imv1.NewLogicServiceClient(logicConn), 0)

	grpcSrv := grpc.NewServer()
	imv1.RegisterGatewayPushServiceServer(grpcSrv, rpc.NewGatewayPushServer(hub))

	grpcLis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("[gateway] listen grpc %s failed: %v", grpcAddr, err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", gateway.NewWSHandler(hub, handler))
	httpSrv := &http.Server{
		Addr:              wsAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("[gateway] gRPC listening on %s (logic=%s)", grpcAddr, logicGRPCAddr)
		if err := grpcSrv.Serve(grpcLis); err != nil {
			log.Fatalf("[gateway] grpc server error: %v", err)
		}
	}()
	go func() {
		log.Printf("[gateway] WS listening on %s (/ws)", wsAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("[gateway] ws server error: %v", err)
		}
	}()

	waitForSignal()
	log.Printf("[gateway] shutting down...")
	shutdownGateway(httpSrv, grpcSrv, hub)
	log.Printf("[gateway] exited cleanly")
}

func shutdownGateway(httpSrv *http.Server, grpcSrv *grpc.Server, hub *gateway.Hub) {
	httpCtx, cancelHTTP := context.WithTimeout(context.Background(), defaultShutdownTimeout)
	if err := httpSrv.Shutdown(httpCtx); err != nil {
		log.Printf("[gateway] ws http shutdown failed: %v", err)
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
