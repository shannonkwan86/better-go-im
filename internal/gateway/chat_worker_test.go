package gateway

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"go-im-v2/internal/protocol"
)

type blockingHandler struct {
	entered   chan struct{}
	release   chan struct{}
	cancelled chan struct{}
}

func (h *blockingHandler) HandlePacket(ctx context.Context, _ string, _ protocol.Packet) {
	select {
	case h.entered <- struct{}{}:
	default:
	}
	select {
	case <-h.release:
	case <-ctx.Done():
		select {
		case h.cancelled <- struct{}{}:
		default:
		}
	}
}

// TestM33_PerConnChatWorker_BusyFastFailAndHeartbeatAlive 验证：
// 1. 下游阻塞且单连接 chatCh 打满时，readPump 不阻塞并立即返回 busy；
// 2. 阻塞期间 Ping/Pong 心跳依然正常响应；
// 3. 连接断开时 sendWorker 立即收到 ctx 取消并干净退出。
func TestM33_PerConnChatWorker_BusyFastFailAndHeartbeatAlive(t *testing.T) {
	hub := NewHub()
	h := &blockingHandler{
		entered:   make(chan struct{}, 1),
		release:   make(chan struct{}),
		cancelled: make(chan struct{}, 1),
	}
	srv := httptest.NewServer(NewWSHandlerWithChatBuf(hub, h, 1))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "?user_id=alice"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()

	// 第 1 条进入 sendWorker 并阻塞
	if err := conn.WriteJSON(protocol.Packet{Type: protocol.TypeChat, MsgID: "m1", To: "bob", Content: "1"}); err != nil {
		t.Fatalf("write m1: %v", err)
	}
	select {
	case <-h.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("sendWorker did not pick up m1")
	}

	// 第 2 条占满容量为 1 的 chatCh
	if err := conn.WriteJSON(protocol.Packet{Type: protocol.TypeChat, MsgID: "m2", To: "bob", Content: "2"}); err != nil {
		t.Fatalf("write m2: %v", err)
	}
	// 第 3 条应触发满载 Fast-Fail 返回 busy
	if err := conn.WriteJSON(protocol.Packet{Type: protocol.TypeChat, MsgID: "m3", To: "bob", Content: "3"}); err != nil {
		t.Fatalf("write m3: %v", err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	var busyPkt protocol.Packet
	if err := conn.ReadJSON(&busyPkt); err != nil {
		t.Fatalf("read busy packet: %v", err)
	}
	if busyPkt.Type != protocol.TypeError || busyPkt.MsgID != "m3" || busyPkt.Error != "busy" {
		t.Fatalf("got %+v, want busy error for m3", busyPkt)
	}

	// 在 sendWorker 仍阻塞时发 ping，验证 readPump 未被卡住，仍能立刻回 pong
	if err := conn.WriteJSON(protocol.Packet{Type: protocol.TypePing}); err != nil {
		t.Fatalf("write ping: %v", err)
	}
	var pongPkt protocol.Packet
	if err := conn.ReadJSON(&pongPkt); err != nil {
		t.Fatalf("read pong: %v", err)
	}
	if pongPkt.Type != protocol.TypePong {
		t.Fatalf("got %+v, want pong", pongPkt)
	}

	// 断开连接，验证 sendWorker 的 ctx 被取消且不会泄漏
	_ = conn.Close()
	select {
	case <-h.cancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("sendWorker context was not cancelled on disconnect")
	}
}
