package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"go-im-v2/internal/gateway"
	"go-im-v2/internal/protocol"
	"go-im-v2/internal/store"
)

const defaultTestDSN = "root:root@tcp(127.0.0.1:3308)/go_im_v2_test?parseTime=true&loc=Local"

func openTestServer(t *testing.T) (*httptest.Server, *store.MySQLStore) {
	t.Helper()
	dsn := os.Getenv("IM_TEST_MYSQL_DSN")
	if dsn == "" {
		dsn = defaultTestDSN
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	st, err := store.NewMySQLStore(ctx, dsn)
	if err != nil {
		t.Fatalf("connect test mysql failed: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	hub := gateway.NewHub()
	chatSvc := NewChatService(hub, st)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", gateway.NewWSHandler(hub, chatSvc))
	mux.HandleFunc("/messages", NewSyncHandler(st))

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, st
}

func dialWS(t *testing.T, srv *httptest.Server, userID string) *websocket.Conn {
	t.Helper()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws?user_id=" + userID
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial ws for %s failed: %v", userID, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func readPacket(t *testing.T, conn *websocket.Conn, timeout time.Duration) protocol.Packet {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(timeout))
	var pkt protocol.Packet
	if err := conn.ReadJSON(&pkt); err != nil {
		t.Fatalf("read packet failed: %v", err)
	}
	return pkt
}

func TestM2_OnlineChat_AckAndPushWithSameSeq(t *testing.T) {
	srv, _ := openTestServer(t)
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	aliceID, bobID := "alice-"+suffix, "bob-"+suffix

	alice := dialWS(t, srv, aliceID)
	bob := dialWS(t, srv, bobID)

	msgID := "m-online-" + suffix
	if err := alice.WriteJSON(protocol.Packet{
		Type:    protocol.TypeChat,
		MsgID:   msgID,
		From:    "spoofed",
		To:      bobID,
		Content: "hello m2",
	}); err != nil {
		t.Fatalf("alice write failed: %v", err)
	}

	ack := readPacket(t, alice, 2*time.Second)
	if ack.Type != protocol.TypeAck || ack.MsgID != msgID || ack.Seq <= 0 {
		t.Fatalf("unexpected ack: %+v", ack)
	}

	got := readPacket(t, bob, 2*time.Second)
	if got.Type != protocol.TypeNotify || got.LatestSeq != ack.Seq {
		t.Fatalf("unexpected notify packet: %+v (want latest_seq=%d)", got, ack.Seq)
	}
	if got.Content != "" || got.MsgID != "" || got.From != "" || got.To != "" || got.Seq != 0 {
		t.Fatalf("notify packet must only carry type and latest_seq, got: %+v", got)
	}
}

func TestM2_OfflineChat_NoErrorAndHTTPCursorSync(t *testing.T) {
	srv, _ := openTestServer(t)
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	aliceID, bobID := "alice-off-"+suffix, "bob-off-"+suffix

	alice := dialWS(t, srv, aliceID)
	wantSeqs := make([]int64, 0, 5)
	for i := 1; i <= 5; i++ {
		msgID := fmt.Sprintf("m-off-%s-%d", suffix, i)
		if err := alice.WriteJSON(protocol.Packet{
			Type:    protocol.TypeChat,
			MsgID:   msgID,
			To:      bobID,
			Content: fmt.Sprintf("offline-%d", i),
		}); err != nil {
			t.Fatalf("send %d failed: %v", i, err)
		}
		ack := readPacket(t, alice, 2*time.Second)
		if ack.Type != protocol.TypeAck || ack.MsgID != msgID || ack.Seq <= 0 {
			t.Fatalf("offline send %d got %+v, want ack", i, ack)
		}
		wantSeqs = append(wantSeqs, ack.Seq)
	}

	var (
		afterSeq int64
		all      []store.Message
		pages    int
	)
	for {
		url := fmt.Sprintf("%s/messages?user_id=%s&after_seq=%d&limit=2", srv.URL, bobID, afterSeq)
		resp, err := http.Get(url)
		if err != nil {
			t.Fatalf("GET /messages failed: %v", err)
		}
		var body SyncResponse
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			_ = resp.Body.Close()
			t.Fatalf("decode sync response failed: %v", err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status=%d, want 200", resp.StatusCode)
		}
		pages++
		all = append(all, body.Messages...)
		afterSeq = body.NextSeq
		if !body.HasMore {
			break
		}
	}

	if pages != 3 || len(all) != 5 {
		t.Fatalf("got pages=%d len=%d, want pages=3 len=5", pages, len(all))
	}
	for i, m := range all {
		if m.Seq != wantSeqs[i] || m.Content != fmt.Sprintf("offline-%d", i+1) {
			t.Fatalf("synced[%d]=%+v, want seq=%d", i, m, wantSeqs[i])
		}
	}
}

func TestM2_SerialDuplicateMsgID_AckWithoutDuplicatePush(t *testing.T) {
	srv, _ := openTestServer(t)
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	aliceID, bobID := "alice-dup-"+suffix, "bob-dup-"+suffix

	alice := dialWS(t, srv, aliceID)
	bob := dialWS(t, srv, bobID)

	pkt := protocol.Packet{Type: protocol.TypeChat, MsgID: "m-dup-" + suffix, To: bobID, Content: "retry me"}
	if err := alice.WriteJSON(pkt); err != nil {
		t.Fatalf("first write failed: %v", err)
	}
	ack1 := readPacket(t, alice, 2*time.Second)
	got1 := readPacket(t, bob, 2*time.Second)

	if err := alice.WriteJSON(pkt); err != nil {
		t.Fatalf("second write failed: %v", err)
	}
	ack2 := readPacket(t, alice, 2*time.Second)
	if ack2.Type != protocol.TypeAck || ack2.Seq != ack1.Seq || got1.Type != protocol.TypeNotify || got1.LatestSeq != ack1.Seq {
		t.Fatalf("duplicate ack mismatch: ack1=%+v ack2=%+v got1=%+v", ack1, ack2, got1)
	}

	// 验证 Bob 不会收到第 2 次重复推送。
	_ = bob.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	var extra protocol.Packet
	if err := bob.ReadJSON(&extra); err == nil {
		t.Fatalf("bob received unexpected duplicate push: %+v", extra)
	}
}

type recordSender struct {
	mu      sync.Mutex
	packets map[string][]protocol.Packet
}

func newRecordSender() *recordSender {
	return &recordSender{packets: make(map[string][]protocol.Packet)}
}

func (r *recordSender) SendToUser(userID string, pkt protocol.Packet) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.packets[userID] = append(r.packets[userID], pkt)
	return true
}

func TestM2_Concurrent100SameMsgID_SingleflightAndSinglePush(t *testing.T) {
	_, st := openTestServer(t)
	sender := newRecordSender()
	svc := NewChatService(sender, st)

	const workers = 100
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	aliceID, bobID := "alice-sf-"+suffix, "bob-sf-"+suffix
	pkt := protocol.Packet{Type: protocol.TypeChat, MsgID: "m-sf-" + suffix, To: bobID, Content: "storm"}

	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			svc.HandlePacket(context.Background(), aliceID, pkt)
		}()
	}
	close(start)
	wg.Wait()

	sender.mu.Lock()
	acks := sender.packets[aliceID]
	pushes := sender.packets[bobID]
	sender.mu.Unlock()

	if len(acks) != workers {
		t.Fatalf("alice got %d acks, want %d", len(acks), workers)
	}
	if len(pushes) != 1 {
		t.Fatalf("bob got %d notifies, want strictly 1", len(pushes))
	}
	if pushes[0].Type != protocol.TypeNotify || pushes[0].LatestSeq <= 0 {
		t.Fatalf("unexpected notify packet: %+v", pushes[0])
	}
	wantSeq := pushes[0].LatestSeq
	for i, a := range acks {
		if a.Type != protocol.TypeAck || a.Seq != wantSeq || a.Seq <= 0 {
			t.Fatalf("ack[%d]=%+v, want seq=%d", i, a, wantSeq)
		}
	}
}

type fakeLimitStore struct {
	lastLimit int
}

func (f *fakeLimitStore) SaveMessage(context.Context, store.Message) (store.SavedMessage, bool, error) {
	return store.SavedMessage{Seq: 1}, false, nil
}

func (f *fakeLimitStore) ListOfflineMessages(_ context.Context, _ string, _ int64, limit int) ([]store.Message, error) {
	f.lastLimit = limit
	return []store.Message{}, nil
}

func TestM2_ValidationAndSyncParamClamping(t *testing.T) {
	fake := &fakeLimitStore{}
	sender := newRecordSender()
	svc := NewChatService(sender, fake)

	svc.HandlePacket(context.Background(), "alice", protocol.Packet{Type: protocol.TypeChat, To: "bob", Content: "no id"})
	svc.HandlePacket(context.Background(), "alice", protocol.Packet{Type: protocol.TypeChat, MsgID: "m1", Content: "no to"})
	svc.HandlePacket(context.Background(), "alice", protocol.Packet{Type: "unknown", MsgID: "m2"})

	errs := sender.packets["alice"]
	if len(errs) != 3 || errs[0].Error != "missing_msg_id" || errs[1].Error != "missing_to" || errs[2].Error != "unsupported_packet_type" {
		t.Fatalf("unexpected validation errors: %+v", errs)
	}

	h := NewSyncHandler(fake)
	// POST -> 405
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/messages?user_id=bob", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST status=%d, want 405", rec.Code)
	}
	// missing user_id -> 400
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/messages", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("missing user_id status=%d, want 400", rec.Code)
	}
	// negative after_seq -> 400
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/messages?user_id=bob&after_seq=-1", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("negative after_seq status=%d, want 400", rec.Code)
	}
	// oversized limit=999 -> clamped to maxSyncLimit (100), so store receives limit+1 = 101
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/messages?user_id=bob&limit=999", nil))
	if rec.Code != http.StatusOK || fake.lastLimit != maxSyncLimit+1 {
		t.Fatalf("oversized limit got status=%d storeLimit=%d, want 200 and %d", rec.Code, fake.lastLimit, maxSyncLimit+1)
	}
}
