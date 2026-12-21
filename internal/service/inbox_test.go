package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"go-im-v2/internal/protocol"
	"go-im-v2/internal/store"
)

// 暂停首次调用，确保第二个请求已经加入同一批 singleflight。
type pausedStore struct {
	fakeLimitStore
	release  chan struct{}
	calls    int
	original *store.SavedMessage
}

func (s *pausedStore) SaveMessage(_ context.Context, msg store.Message) (store.SavedMessage, bool, error) {
	s.calls++
	<-s.release
	if s.original != nil {
		return *s.original, true, nil
	}
	return store.SavedMessage{Seq: 1, To: msg.To, Content: msg.Content}, false, nil
}

func TestInbox_SharedResult(t *testing.T) {
	for _, existing := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			st := &pausedStore{release: make(chan struct{})}
			sender := newRecordSender()
			svc := NewChatService(sender, st)
			first := protocol.Packet{Type: protocol.TypeChat, To: " Bob ", MsgID: " 100 ", Content: "hi"}
			second := protocol.Packet{Type: protocol.TypeChat, To: "Jack", MsgID: "100", Content: "hi"}
			if existing {
				st.original = &store.SavedMessage{Seq: 105, To: "Jack", Content: "hi"}
			}
			go svc.HandlePacket(t.Context(), "alice", first)
			synctest.Wait()
			go svc.HandlePacket(t.Context(), "alice", second)
			synctest.Wait()
			close(st.release)
			synctest.Wait()
			replies := sender.packets["alice"]
			if st.calls != 1 || len(replies) != 2 {
				t.Fatalf("calls=%d replies=%+v", st.calls, replies)
			}
			ack, conflict := replies[0], replies[1]
			if ack.Type != protocol.TypeAck {
				ack, conflict = conflict, ack
			}
			wantSeq, wantPush := int64(1), 1
			if existing {
				wantSeq, wantPush = 105, 0
			}
			if ack.Type != protocol.TypeAck || ack.Seq != wantSeq || conflict.Error != "msg_id_conflict" || len(sender.packets["Bob"]) != wantPush || len(sender.packets["Jack"]) != 0 {
				t.Fatalf("existing=%t packets=%+v", existing, sender.packets)
			}
			if wantPush == 1 {
				notify := sender.packets["Bob"][0]
				if notify.Type != protocol.TypeNotify || notify.LatestSeq != wantSeq || notify.Content != "" {
					t.Fatalf("unexpected notify packet: %+v", notify)
				}
			}
		})
	}
}

func TestInbox_IDBoundaries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := &pausedStore{release: make(chan struct{})}
		sender := newRecordSender()
		svc := NewChatService(sender, st)
		for _, pair := range [][2]string{{"a:b", "c"}, {"a", "b:c"}, {"a", "B:c"}, {"other", "c"}} {
			go svc.HandlePacket(t.Context(), pair[0], protocol.Packet{Type: protocol.TypeChat, MsgID: pair[1], To: "bob"})
			synctest.Wait()
		}
		close(st.release)
		synctest.Wait()
		if st.calls != 4 || len(sender.packets["bob"]) != 4 {
			t.Fatalf("calls=%d packets=%+v", st.calls, sender.packets)
		}
		for _, n := range sender.packets["bob"] {
			if n.Type != protocol.TypeNotify || n.LatestSeq <= 0 || n.Content != "" {
				t.Fatalf("unexpected notify packet: %+v", n)
			}
		}
	})
}

type uncertainStore struct {
	store.MessageStore
	committed bool
}

func (s uncertainStore) SaveMessage(ctx context.Context, msg store.Message) (store.SavedMessage, bool, error) {
	if s.committed {
		if _, _, err := s.MessageStore.SaveMessage(ctx, msg); err != nil {
			return store.SavedMessage{}, false, err
		}
	}
	return store.SavedMessage{}, false, errors.New("unknown commit outcome")
}

func TestInbox_UnknownCommitRetry(t *testing.T) {
	_, st := openTestServer(t)
	for _, committed := range []bool{true, false} {
		id := fmt.Sprintf("unknown-%d", time.Now().UnixNano())
		sender := newRecordSender()
		pkt := protocol.Packet{Type: protocol.TypeChat, MsgID: id, To: " " + id + " ", Content: "hi"}
		NewChatService(sender, uncertainStore{st, committed}).HandlePacket(t.Context(), "alice", pkt)
		svc := NewChatService(sender, st)
		svc.HandlePacket(t.Context(), "alice", pkt)
		pkt.Content = "changed"
		svc.HandlePacket(t.Context(), "alice", pkt)
		replies := sender.packets["alice"]
		if len(replies) != 3 || replies[0].Error != "store_error" || replies[1].Type != protocol.TypeAck || replies[1].Seq != 1 || replies[2].Error != "msg_id_conflict" {
			t.Fatalf("replies=%+v", replies)
		}
		wantPush := 1
		if committed {
			wantPush = 0
		}
		page, err := st.ListOfflineMessages(t.Context(), id, 0, 5)
		if err != nil || len(page) != 1 || page[0].Content != "hi" || len(sender.packets[id]) != wantPush {
			t.Fatalf("committed=%t page=%+v err=%v packets=%+v", committed, page, err, sender.packets)
		}
	}
}

func TestInbox_EmptyPageKeepsCursor(t *testing.T) {
	req := httptest.NewRequest("GET", "/messages?user_id=Bob&after_seq=105", nil)
	rec := httptest.NewRecorder()
	NewSyncHandler(&fakeLimitStore{}).ServeHTTP(rec, req)
	var body SyncResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body.NextSeq != 105 || body.HasMore || len(body.Messages) != 0 {
		t.Fatalf("empty page: %+v %v", body, err)
	}
}
