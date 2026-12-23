package syncclient_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"go-im-v2/internal/gateway"
	"go-im-v2/internal/protocol"
	"go-im-v2/internal/service"
	"go-im-v2/internal/store"
	"go-im-v2/internal/syncclient"
)

const defaultTestDSN = "root:root@tcp(127.0.0.1:3308)/go_im_v2_test?parseTime=true&loc=Local"

func openTestEnv(t *testing.T) *httptest.Server {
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
	chatSvc := service.NewChatService(hub, st)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", gateway.NewWSHandler(hub, chatSvc))
	mux.HandleFunc("/messages", service.NewSyncHandler(st))

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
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

func sendChatAndWaitAck(t *testing.T, conn *websocket.Conn, msgID, to, content string) protocol.Packet {
	t.Helper()
	if err := conn.WriteJSON(protocol.Packet{
		Type:    protocol.TypeChat,
		MsgID:   msgID,
		To:      to,
		Content: content,
	}); err != nil {
		t.Fatalf("send chat failed: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	var ack protocol.Packet
	if err := conn.ReadJSON(&ack); err != nil {
		t.Fatalf("read ack failed: %v", err)
	}
	if ack.Type != protocol.TypeAck || ack.MsgID != msgID || ack.Seq <= 0 {
		t.Fatalf("unexpected ack: %+v", ack)
	}
	return ack
}

func waitForCondition(t *testing.T, timeout time.Duration, fn func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for condition: %s", msg)
}

func TestE2E_OnlineNotifyPull_SameSeqAndNoBodyOnWS(t *testing.T) {
	srv := openTestEnv(t)
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	aliceID, bobID := "e2e-alice-"+suffix, "e2e-bob-"+suffix

	alice := dialWS(t, srv, aliceID)
	bob := dialWS(t, srv, bobID)

	inbox := syncclient.NewMemoryInbox(bobID, 0)
	fetcher := syncclient.NewHTTPFetcher(srv.URL, srv.Client())
	cfg := syncclient.DefaultConfig(bobID)
	cfg.CoalesceWindow = 10 * time.Millisecond
	syncer := syncclient.New(cfg, fetcher, inbox)
	defer syncer.Close()

	ack := sendChatAndWaitAck(t, alice, "m1-"+suffix, bobID, "pure notify pull")

	_ = bob.SetReadDeadline(time.Now().Add(2 * time.Second))
	var notify protocol.Packet
	if err := bob.ReadJSON(&notify); err != nil {
		t.Fatalf("bob read notify failed: %v", err)
	}
	if notify.Type != protocol.TypeNotify || notify.LatestSeq != ack.Seq || notify.Content != "" || notify.MsgID != "" {
		t.Fatalf("invalid notify packet: %+v (ack seq=%d)", notify, ack.Seq)
	}

	syncer.Notify(notify.LatestSeq)
	waitForCondition(t, 2*time.Second, func() bool {
		return inbox.Cursor() == ack.Seq && len(inbox.Messages()) == 1
	}, "bob inbox catches up via HTTP pull")

	got := inbox.Messages()[0]
	if got.Seq != ack.Seq || got.From != aliceID || got.Content != "pure notify pull" {
		t.Fatalf("unexpected synced message: %+v (want seq=%d)", got, ack.Seq)
	}
}

func TestE2E_LostLastNotify_PeriodicFallbackCatchesUp(t *testing.T) {
	srv := openTestEnv(t)
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	aliceID, bobID := "e2e-alice-lost-"+suffix, "e2e-bob-lost-"+suffix

	alice := dialWS(t, srv, aliceID)
	inbox := syncclient.NewMemoryInbox(bobID, 0)
	fetcher := syncclient.NewHTTPFetcher(srv.URL, srv.Client())
	cfg := syncclient.Config{
		UserID:           bobID,
		PageLimit:        10,
		PeriodicInterval: 100 * time.Millisecond,
		RandFloat:        func() float64 { return 0.2 },
	}
	syncer := syncclient.New(cfg, fetcher, inbox)
	defer syncer.Close()
	syncer.StartPeriodic()

	// 不转发 notify 给 syncer，模拟最后一条通知丢失且无重连。
	ack := sendChatAndWaitAck(t, alice, "m-lost-"+suffix, bobID, "rescued by periodic")
	waitForCondition(t, 2*time.Second, func() bool {
		return inbox.Cursor() == ack.Seq && len(inbox.Messages()) == 1
	}, "periodic fallback rescues lost last notify")
	if inbox.Messages()[0].Content != "rescued by periodic" {
		t.Fatalf("unexpected message: %+v", inbox.Messages()[0])
	}
}

func TestE2E_OfflineAndReconnect_ForcePullCatchesUp(t *testing.T) {
	srv := openTestEnv(t)
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	aliceID, bobID := "e2e-alice-off-"+suffix, "e2e-bob-off-"+suffix

	alice := dialWS(t, srv, aliceID)
	var lastSeq int64
	for i := 1; i <= 5; i++ {
		ack := sendChatAndWaitAck(t, alice, fmt.Sprintf("m-off-%s-%d", suffix, i), bobID, fmt.Sprintf("offline-%d", i))
		lastSeq = ack.Seq
	}

	inbox := syncclient.NewMemoryInbox(bobID, 0)
	fetcher := syncclient.NewHTTPFetcher(srv.URL, srv.Client())
	syncer := syncclient.New(syncclient.Config{
		UserID:           bobID,
		PageLimit:        2,
		CoalesceWindow:   5 * time.Second, // 若重连错误地等待了合并窗口，测试将超时
		BucketCapacity:   10,
		BucketRefillRate: 10,
	}, fetcher, inbox)
	defer syncer.Close()

	// 模拟重连后立即主动补拉。
	syncer.TriggerPull()
	waitForCondition(t, 2*time.Second, func() bool {
		return inbox.Cursor() == lastSeq && len(inbox.Messages()) == 5
	}, "reconnect pull catches up all 5 messages across pages")
}

func TestHTTPFetchTimeoutRetry(t *testing.T) {
	for _, stage := range []string{"headers", "body"} {
		t.Run(stage, func(t *testing.T) {
			var calls atomic.Int32
			cancelled := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if after := r.URL.Query().Get("after_seq"); after != "100" {
					t.Errorf("request used cursor %q, want 100", after)
				}
				if calls.Add(1) == 1 {
					if stage == "body" {
						fmt.Fprint(w, `{"messages":[`)
						w.(http.Flusher).Flush()
					}
					<-r.Context().Done()
					close(cancelled)
					return
				}
				fmt.Fprint(w, `{"messages":[{"to":"bob","seq":101,"content":"ok"}],"next_seq":101,"has_more":false}`)
			}))
			defer srv.Close()

			cfg := syncclient.Config{UserID: "bob", FetchTimeout: 200 * time.Millisecond, MaxRetries: 1}
			inbox := syncclient.NewMemoryInbox("bob", 100)
			s := syncclient.New(cfg, syncclient.NewHTTPFetcher(srv.URL, nil), inbox)
			defer s.Close()
			s.Notify(101)
			waitForCondition(t, 2*time.Second, func() bool {
				state := s.Snapshot()
				return !state.Syncing && state.LocalSeq == 101 && state.ConsecutiveFailures == 0
			}, "retry after stalled "+stage)
			select {
			case <-cancelled:
			case <-time.After(time.Second):
				t.Fatal("first HTTP request was not cancelled")
			}
			if calls.Load() != 2 || len(inbox.Messages()) != 1 || inbox.Cursor() != 101 {
				t.Fatalf("calls=%d messages=%+v cursor=%d", calls.Load(), inbox.Messages(), inbox.Cursor())
			}
		})
	}
}
