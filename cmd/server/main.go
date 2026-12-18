package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"time"

	"go-im-v2/internal/gateway"
	"go-im-v2/internal/service"
	"go-im-v2/internal/store"
)

const defaultMySQLDSN = "root:root@tcp(127.0.0.1:3307)/go_im_v2?parseTime=true&loc=Local"

func main() {
	addr := os.Getenv("IM_ADDR")
	if addr == "" {
		addr = ":8080"
	}
	dsn := os.Getenv("IM_MYSQL_DSN")
	if dsn == "" {
		dsn = defaultMySQLDSN
	}

	initCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	st, err := store.NewMySQLStore(initCtx, dsn)
	cancel()
	if err != nil {
		log.Fatalf("[m3.1] init mysql store failed: %v", err)
	}
	defer st.Close()

	hub := gateway.NewHub()
	chatSvc := service.NewChatService(hub, st)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", gateway.NewWSHandler(hub, chatSvc))
	mux.HandleFunc("/messages", service.NewSyncHandler(st))

	log.Printf("[m3.1] go-im-v2 gateway + mysql persistence listening on %s", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatalf("[m3.1] server exited: %v", err)
	}
}
