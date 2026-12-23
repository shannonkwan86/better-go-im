package store

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const defaultTestDSN = "root:root@tcp(127.0.0.1:3308)/go_im_v2_test?parseTime=true&loc=Local"

func openTestMySQLStore(t *testing.T) *MySQLStore {
	t.Helper()
	dsn := os.Getenv("IM_TEST_MYSQL_DSN")
	if dsn == "" {
		dsn = defaultTestDSN
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	st, err := NewMySQLStore(ctx, dsn)
	if err != nil {
		t.Fatalf("connect test mysql failed (is docker compose up?): %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestMySQLStore_SaveMessage_Idempotent1062(t *testing.T) {
	st := openTestMySQLStore(t)
	ctx := context.Background()

	msgID := fmt.Sprintf("test-dup-%d", time.Now().UnixNano())
	msg := Message{MsgID: msgID, From: "alice", To: "bob-dup", Content: "hello once"}

	first, dup1, err := st.SaveMessage(ctx, msg)
	if err != nil {
		t.Fatalf("first SaveMessage failed: %v", err)
	}
	if first.Seq <= 0 || dup1 {
		t.Fatalf("first SaveMessage got (seq=%d, dup=%v), want (seq>0, false)", first.Seq, dup1)
	}

	retry, dup2, err := st.SaveMessage(ctx, msg)
	if err != nil {
		t.Fatalf("second SaveMessage failed: %v", err)
	}
	if retry != first || !dup2 {
		t.Fatalf("second SaveMessage got (seq=%d, dup=%v), want (seq=%d, true)", retry.Seq, dup2, first.Seq)
	}
}

func TestMySQLStore_SaveMessage_Concurrent100SameMsgID(t *testing.T) {
	st := openTestMySQLStore(t)
	ctx := context.Background()

	const workers = 100
	msgID := fmt.Sprintf("test-conc-%d", time.Now().UnixNano())
	msg := Message{MsgID: msgID, From: "alice", To: "bob-conc", Content: "burst"}

	start := make(chan struct{})
	var (
		wg         sync.WaitGroup
		firstCount atomic.Int64
		dupCount   atomic.Int64
		seqs       = make([]int64, workers)
		errs       = make([]error, workers)
	)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			saved, dup, err := st.SaveMessage(ctx, msg)
			seqs[idx] = saved.Seq
			errs[idx] = err
			if err == nil {
				if dup {
					dupCount.Add(1)
				} else {
					firstCount.Add(1)
				}
			}
		}(i)
	}

	close(start)
	wg.Wait()

	var expectedSeq int64
	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d returned error: %v", i, errs[i])
		}
		if i == 0 {
			expectedSeq = seqs[i]
		} else if seqs[i] != expectedSeq {
			t.Fatalf("worker %d got seq=%d, want %d", i, seqs[i], expectedSeq)
		}
	}
	if firstCount.Load() != 1 || dupCount.Load() != workers-1 {
		t.Fatalf("got first=%d dup=%d, want first=1 dup=%d", firstCount.Load(), dupCount.Load(), workers-1)
	}
}

func TestMySQLStore_ListOfflineMessages_CursorPagination(t *testing.T) {
	st := openTestMySQLStore(t)
	ctx := context.Background()

	toUser := fmt.Sprintf("bob-page-%d", time.Now().UnixNano())
	wantSeqs := make([]int64, 0, 5)
	for i := 1; i <= 5; i++ {
		saved, dup, err := st.SaveMessage(ctx, Message{
			MsgID:   fmt.Sprintf("%s-m-%d", toUser, i),
			From:    "alice",
			To:      toUser,
			Content: fmt.Sprintf("msg-%d", i),
		})
		if err != nil || dup {
			t.Fatalf("seed message %d failed: dup=%v err=%v", i, dup, err)
		}
		wantSeqs = append(wantSeqs, saved.Seq)
	}

	var (
		got      []Message
		afterSeq int64
	)
	for {
		page, err := st.ListOfflineMessages(ctx, toUser, afterSeq, 2)
		if err != nil {
			t.Fatalf("ListOfflineMessages(afterSeq=%d) failed: %v", afterSeq, err)
		}
		if len(page) == 0 {
			break
		}
		got = append(got, page...)
		afterSeq = page[len(page)-1].Seq
	}

	if len(got) != 5 {
		t.Fatalf("got %d messages, want 5", len(got))
	}
	for i, m := range got {
		if m.Seq != wantSeqs[i] || m.Content != fmt.Sprintf("msg-%d", i+1) || m.CreatedAt.IsZero() {
			t.Fatalf("message[%d] mismatch: %+v (want seq=%d)", i, m, wantSeqs[i])
		}
	}
}
