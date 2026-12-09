package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"strings"

	"go-im-v2/internal/gateway"
	"go-im-v2/internal/protocol"
)

func main() {
	addr := os.Getenv("IM_ADDR")
	if addr == "" {
		addr = ":8080"
	}

	hub := gateway.NewHub()
	handler := &localHandler{hub: hub}

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", gateway.NewWSHandler(hub, handler))

	log.Printf("[m1] go-im-v2 single gateway listening on %s", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatalf("[m1] server exited: %v", err)
	}
}

// localHandler 是 M1 阶段 gateway.MessageHandler 的单机实现，只负责本机私聊转发。
type localHandler struct {
	hub *gateway.Hub
}

// HandlePacket 处理客户端发来的业务包：仅支持私聊转发，目标不在线时给发送方回错误包。
func (h *localHandler) HandlePacket(_ context.Context, fromUserID string, pkt protocol.Packet) {
	if pkt.Type != protocol.TypeChat {
		h.hub.SendToUser(fromUserID, protocol.Packet{
			Type:  protocol.TypeError,
			MsgID: pkt.MsgID,
			Error: "unsupported_packet_type",
		})
		return
	}

	if strings.TrimSpace(pkt.To) == "" {
		h.hub.SendToUser(fromUserID, protocol.Packet{
			Type:  protocol.TypeError,
			MsgID: pkt.MsgID,
			Error: "missing_to",
		})
		return
	}

	if !h.hub.SendToUser(pkt.To, pkt) {
		h.hub.SendToUser(fromUserID, protocol.Packet{
			Type:  protocol.TypeError,
			MsgID: pkt.MsgID,
			Error: "user_offline",
		})
	}
}
