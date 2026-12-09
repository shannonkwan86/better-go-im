package gateway

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go-im-v2/internal/protocol"

	"github.com/gorilla/websocket"
)

// testHandler 复用 M1 单机转发逻辑，供网关端到端测试使用。
type testHandler struct {
	hub *Hub
}

func (h *testHandler) HandlePacket(_ context.Context, fromUserID string, pkt protocol.Packet) {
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

func startTestGateway(t *testing.T) (*Hub, *httptest.Server) {
	t.Helper()
	hub := NewHub()
	handler := &testHandler{hub: hub}
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", NewWSHandler(hub, handler))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return hub, srv
}

func dialUser(t *testing.T, srv *httptest.Server, userID string) *websocket.Conn {
	t.Helper()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws?user_id=" + userID
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial %s failed: %v", userID, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func readPacket(t *testing.T, conn *websocket.Conn) protocol.Packet {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	var pkt protocol.Packet
	if err := conn.ReadJSON(&pkt); err != nil {
		t.Fatalf("read packet failed: %v", err)
	}
	return pkt
}

func waitCondition(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

// 1. 基本私聊 + 安全规则：服务端强制覆写 from 防止客户端伪造发送者。
func TestPrivateChatAndSenderOverride(t *testing.T) {
	hub, srv := startTestGateway(t)

	alice := dialUser(t, srv, "alice")
	bob := dialUser(t, srv, "bob")
	waitCondition(t, time.Second, func() bool { return hub.OnlineCount() == 2 }, "alice & bob online")

	err := alice.WriteJSON(protocol.Packet{
		Type:    protocol.TypeChat,
		MsgID:   "m-1001",
		From:    "fake-admin", // 故意伪造发送者
		To:      "bob",
		Content: "hello bob",
	})
	if err != nil {
		t.Fatalf("alice send failed: %v", err)
	}

	got := readPacket(t, bob)
	if got.Type != protocol.TypeChat || got.MsgID != "m-1001" || got.Content != "hello bob" {
		t.Fatalf("unexpected packet: %+v", got)
	}
	if got.From != "alice" {
		t.Fatalf("expected From to be overridden to 'alice', got %q", got.From)
	}
}

// 2. 目标不在线：发送方应收到 user_offline 错误提示，服务端正常存活。
func TestOfflineUserReturnsError(t *testing.T) {
	hub, srv := startTestGateway(t)

	alice := dialUser(t, srv, "alice")
	waitCondition(t, time.Second, func() bool { return hub.OnlineCount() == 1 }, "alice online")

	if err := alice.WriteJSON(protocol.Packet{
		Type:    protocol.TypeChat,
		MsgID:   "m-offline",
		To:      "charlie",
		Content: "are you there?",
	}); err != nil {
		t.Fatalf("alice send failed: %v", err)
	}

	got := readPacket(t, alice)
	if got.Type != protocol.TypeError || got.Error != "user_offline" || got.MsgID != "m-offline" {
		t.Fatalf("expected user_offline error packet, got %+v", got)
	}
}

// 3. 重复登录踢旧：旧连接收到 kicked 并关闭，且旧连接退出绝不误删新连接。
func TestDuplicateLoginKicksOldWithoutDeletingNew(t *testing.T) {
	hub, srv := startTestGateway(t)

	oldAlice := dialUser(t, srv, "alice")
	waitCondition(t, time.Second, func() bool { return hub.OnlineCount() == 1 }, "old alice online")

	newAlice := dialUser(t, srv, "alice")

	// 旧连接应收到 kicked 通知，随后连接被关闭。
	kicked := readPacket(t, oldAlice)
	if kicked.Type != protocol.TypeKicked {
		t.Fatalf("expected kicked packet on old connection, got %+v", kicked)
	}
	_ = oldAlice.SetReadDeadline(time.Now().Add(time.Second))
	if _, _, err := oldAlice.ReadMessage(); err == nil {
		t.Fatalf("expected old connection to be closed after kicked")
	}

	// 验证 Hub 依然保留新连接（Bob 给 alice 发消息，新连接能正常收到）。
	bob := dialUser(t, srv, "bob")
	waitCondition(t, time.Second, func() bool { return hub.OnlineCount() == 2 }, "new alice & bob online")

	if err := bob.WriteJSON(protocol.Packet{
		Type:    protocol.TypeChat,
		MsgID:   "m-after-kick",
		To:      "alice",
		Content: "welcome back",
	}); err != nil {
		t.Fatalf("bob send failed: %v", err)
	}

	got := readPacket(t, newAlice)
	if got.Content != "welcome back" || got.From != "bob" {
		t.Fatalf("expected new alice to receive message, got %+v", got)
	}
}

// 4. 慢客户端背压：sendCh 满时 Enqueue 非阻塞返回 false，并 Fast-Fail 关闭连接。
func TestSlowClientBackpressureFastFail(t *testing.T) {
	hub := NewHub()
	serverConnCh := make(chan *websocket.Conn, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		serverConnCh <- conn
	}))
	defer srv.Close()

	clientConn := dialUser(t, srv, "slow-user")
	serverConn := <-serverConnCh

	// 构造容量仅为 2 的 Client，且不启动 writePump 模拟完全无法消费的慢客户端。
	c := NewClient("slow-user", serverConn, hub, nil, 2)
	hub.Register(c)

	if !c.Enqueue(protocol.Packet{Type: protocol.TypeChat, Content: "1"}) {
		t.Fatalf("expected 1st enqueue to succeed")
	}
	if !c.Enqueue(protocol.Packet{Type: protocol.TypeChat, Content: "2"}) {
		t.Fatalf("expected 2nd enqueue to succeed")
	}

	// 第 3 条消息打满队列：必须立即非阻塞返回 false，并触发 Fast-Fail 关闭连接。
	start := time.Now()
	ok := c.Enqueue(protocol.Packet{Type: protocol.TypeChat, Content: "3-overflow"})
	if ok {
		t.Fatalf("expected 3rd enqueue to fail on full queue")
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Fatalf("expected Enqueue to be non-blocking, took %v", time.Since(start))
	}

	select {
	case <-c.done:
	case <-time.After(200 * time.Millisecond):
		t.Fatalf("expected client done channel to be closed after Fast-Fail")
	}

	// 对端读连接应立刻感知关闭。
	_ = clientConn.SetReadDeadline(time.Now().Add(time.Second))
	if _, _, err := clientConn.ReadMessage(); err == nil {
		t.Fatalf("expected peer connection to be closed after Fast-Fail")
	}
}

// 5. 并发安全验收：多协程并发建连、互发消息、断开，-race 下零竞态且最终清理干净。
func TestConcurrentConnectionsAndMessaging(t *testing.T) {
	hub, srv := startTestGateway(t)

	const numUsers = 20
	var wg sync.WaitGroup
	wg.Add(numUsers)

	for i := 0; i < numUsers; i++ {
		userID := fmt.Sprintf("user-%d", i)
		targetID := fmt.Sprintf("user-%d", (i+1)%numUsers)
		go func(uid, tid string) {
			defer wg.Done()
			wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws?user_id=" + uid
			conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
			if err != nil {
				t.Errorf("dial %s failed: %v", uid, err)
				return
			}
			defer conn.Close()

			for j := 0; j < 5; j++ {
				_ = conn.WriteJSON(protocol.Packet{
					Type:    protocol.TypeChat,
					MsgID:   fmt.Sprintf("%s-%d", uid, j),
					To:      tid,
					Content: "ping",
				})
			}
			// 读走可能收到的部分消息后主动断开
			_ = conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					break
				}
			}
		}(userID, targetID)
	}

	wg.Wait()
	waitCondition(t, 2*time.Second, func() bool { return hub.OnlineCount() == 0 }, "all users unregistered")
}
