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

	imv1 "go-im-v2/internal/pb/imv1"
	"go-im-v2/internal/rpc"
	"go-im-v2/internal/service"
	"go-im-v2/internal/store"
)

const (
	defaultLogicHTTPAddr    = ":8080"
	defaultLogicGRPCAddr    = ":9080"
	defaultGatewayGRPCAddr  = "127.0.0.1:9081"
	defaultMySQLDSN         = "root:root@tcp(127.0.0.1:3307)/go_im_v2?parseTime=true&loc=Local"
	defaultShutdownTimeout  = 5 * time.Second
)

func main() {
	httpAddr := envOrDefault("LOGIC_HTTP_ADDR", defaultLogicHTTPAddr)
	grpcAddr := envOrDefault("LOGIC_GRPC_ADDR", defaultLogicGRPCAddr)
	gwGRPCAddr := envOrDefault("GATEWAY_GRPC_ADDR", defaultGatewayGRPCAddr)
	dsn := envOrDefault("IM_MYSQL_DSN", defaultMySQLDSN)

	initCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	st, err := store.NewMySQLStore(initCtx, dsn)
	cancel()
	if err != nil {
		log.Fatalf("[logic] init mysql store failed: %v", err)
	}
	defer st.Close()

	gwConn, err := grpc.NewClient(gwGRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("[logic] dial gateway grpc failed: %v", err)
	}
	defer gwConn.Close()

	dispatcher := rpc.NewNotifyDispatcher(imv1.NewGatewayPushServiceClient(gwConn), 0, 0, 0)
	chatSvc := service.NewChatService(dispatcher, st)

	grpcSrv := grpc.NewServer()
	imv1.RegisterLogicServiceServer(grpcSrv, rpc.NewLogicServer(chatSvc))

	grpcLis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("[logic] listen grpc %s failed: %v", grpcAddr, err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/messages", service.NewSyncHandler(st))
	httpSrv := &http.Server{
		Addr:              httpAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("[logic] gRPC listening on %s (gateway=%s)", grpcAddr, gwGRPCAddr)
		if err := grpcSrv.Serve(grpcLis); err != nil {
			log.Fatalf("[logic] grpc server error: %v", err)
		}
	}()
	go func() {
		log.Printf("[logic] HTTP listening on %s (/messages)", httpAddr)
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
