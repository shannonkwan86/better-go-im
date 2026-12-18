package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestInbox_RetryRollbackAndSenderScope(t *testing.T) {
	st := openTestMySQLStore(t)
	st.db.SetMaxOpenConns(1) // 回滚前若从池中另取连接查重，会卡到超时。
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := st.db.ExecContext(ctx, "SELECT LAST_INSERT_ID(999)"); err != nil {
		t.Fatal(err)
	}
	id := fmt.Sprint(time.Now().UnixNano())
	msg := Message{From: "a" + id, To: "b" + id, MsgID: "uk_inbox_seq", Content: "x"}
	first, dup, err := st.SaveMessage(ctx, msg)
	if err != nil || dup || first.Seq != 1 {
		t.Fatalf("first: %+v %v %v", first, dup, err)
	}
	for _, to := range []string{msg.To, "new" + id} {
		retry := msg
		retry.Content = "changed"
		retry.To = to
		got, dup, err := st.SaveMessage(ctx, retry)
		if err != nil || !dup || got != first {
			t.Fatalf("original: %+v %v %v", got, dup, err)
		}
	}
	var count int
	if err := st.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM user_sequences WHERE user_id=?", "new"+id).Scan(&count); err != nil || count != 0 {
		t.Fatalf("failed first insert left row: %d %v", count, err)
	}
	msg.From = "other" + id
	got, dup, err := st.SaveMessage(ctx, msg)
	if err != nil || dup || got.Seq != 2 {
		t.Fatalf("second sender: %+v %v %v", got, dup, err)
	}
}

func TestInbox_ConcurrentPaging(t *testing.T) {
	st := openTestMySQLStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	user := fmt.Sprintf("paging-%d", time.Now().UnixNano())
	const n = 100
	start := make(chan struct{})
	results := make(chan error, n)
	for i := range n {
		go func() {
			<-start
			_, dup, err := st.SaveMessage(ctx, Message{From: "alice", To: user, MsgID: fmt.Sprintf("%s-%d", user, i)})
			if dup {
				err = errors.New("unexpected duplicate")
			}
			results <- err
		}()
	}
	close(start)
	var seen []Message
	done := 0
	for {
		select {
		case err := <-results:
			if err != nil {
				t.Fatal(err)
			}
			done++
		default:
		}
		var cursor int64
		if len(seen) > 0 {
			cursor = seen[len(seen)-1].Seq
		}
		page, err := st.ListOfflineMessages(ctx, user, cursor, 3)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 && done == n {
			break
		}
		seen = append(seen, page...)
	}
	all, err := st.ListOfflineMessages(ctx, user, 0, n+1)
	if err != nil || len(all) != n || len(seen) != n {
		t.Fatalf("final=%d paged=%d err=%v", len(all), len(seen), err)
	}
	for i, m := range all {
		if m != seen[i] || m.Seq != int64(i+1) {
			t.Fatalf("page mismatch: %+v vs %+v", m, seen[i])
		}
	}
}

func TestInbox_ParallelFirstWrites(t *testing.T) {
	st := openTestMySQLStore(t)
	suffix := time.Now().UnixNano()
	for i := range 100 {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			id := fmt.Sprintf("first-%d-%d", suffix, i)
			saved, dup, err := st.SaveMessage(t.Context(), Message{From: "alice", To: id, MsgID: id})
			if err != nil || dup || saved.Seq != 1 {
				t.Fatalf("%+v %v %v", saved, dup, err)
			}
		})
	}
}

func TestInbox_SequenceConflictAndGap(t *testing.T) {
	st := openTestMySQLStore(t)
	ctx := t.Context()
	id := fmt.Sprintf("gap-%d", time.Now().UnixNano())
	// 预置一个缺少版本行的收件箱，模拟发号状态落后导致的 1062。
	_, err := st.db.ExecContext(ctx, `INSERT INTO messages(msg_id,from_user,to_user,inbox_seq,content)
 VALUES ('first',?,?,1,'x'),('third',?,?,3,'y')`, id, id, id, id)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := st.db.Exec("DELETE FROM messages WHERE from_user=? AND to_user=?", id, id); err != nil {
			t.Error(err)
		}
	})
	_, dup, err := st.SaveMessage(ctx, Message{From: id, To: id, MsgID: "other"})
	var mysqlErr *mysql.MySQLError
	if dup || !errors.As(err, &mysqlErr) || mysqlErr.Number != 1062 {
		t.Fatalf("expected original conflict, got dup=%v err=%v", dup, err)
	}
	page, err := st.ListOfflineMessages(ctx, id, 1, 10)
	if err != nil || len(page) != 1 || page[0].Seq != 3 {
		t.Fatalf("gap: %+v %v", page, err)
	}
}

func TestInbox_LockWait(t *testing.T) {
	for _, commit := range []bool{true, false} {
		t.Run(fmt.Sprintf("commit=%t", commit), func(t *testing.T) {
			st := openTestMySQLStore(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			id := fmt.Sprintf("locked-%d", time.Now().UnixNano())
			tx, err := st.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			seq, err := nextInboxSeq(ctx, tx, id)
			if err != nil || seq != 1 {
				t.Fatalf("first: %d %v", seq, err)
			}
			if _, err := tx.ExecContext(ctx, "INSERT INTO messages(msg_id,from_user,to_user,inbox_seq,content) VALUES ('one',?,?,1,'first')", id, id); err != nil {
				t.Fatal(err)
			}
			msg := Message{From: id, To: id, MsgID: "two"}
			short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
			defer stop()
			_, _, err = st.SaveMessage(short, msg)
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("expected lock wait timeout, got %v", err)
			}
			page, err := st.ListOfflineMessages(ctx, id, 0, 5)
			if err != nil || len(page) != 0 {
				t.Fatalf("uncommitted message visible: %+v %v", page, err)
			}
			want := int64(1)
			if commit {
				err = tx.Commit()
				want = 2
			} else {
				err = tx.Rollback()
			}
			if err != nil {
				t.Fatal(err)
			}
			saved, dup, err := st.SaveMessage(ctx, msg)
			if err != nil || dup || saved.Seq != want {
				t.Fatalf("retry: %+v %v %v", saved, dup, err)
			}
		})
	}
}

func TestInbox_DuplicateLookupTimeout(t *testing.T) {
	st := openTestMySQLStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 0)
	defer cancel()
	cause := &mysql.MySQLError{Number: 1062}
	_, dup, err := st.lookupDuplicate(ctx, Message{}, cause)
	if dup || !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, cause) {
		t.Fatalf("lookup failure misclassified: dup=%v err=%v", dup, err)
	}
}

func TestInbox_DeadlockRollback(t *testing.T) {
	// 测试中故意反序申请两个版本行制造死锁。业务每笔仅申请一行。
	st := openTestMySQLStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	users := [2]string{fmt.Sprintf("left-%d", time.Now().UnixNano()), fmt.Sprintf("right-%d", time.Now().UnixNano())}
	for _, id := range users {
		if _, _, err := st.SaveMessage(ctx, Message{From: id, To: id, MsgID: "init"}); err != nil {
			t.Fatal(err)
		}
	}
	var txs [2]*sql.Tx
	for i, id := range users {
		tx, err := st.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		txs[i] = tx
		if _, err := nextInboxSeq(ctx, tx, id); err != nil {
			t.Fatal(err)
		}
	}
	results := make(chan error, 2)
	for i, tx := range txs {
		go func() {
			_, err := nextInboxSeq(ctx, tx, users[1-i])
			results <- err
		}()
	}
	victims := 0
	for range txs {
		err := <-results
		if err == nil {
			continue
		}
		var dbErr *mysql.MySQLError
		if !errors.As(err, &dbErr) || dbErr.Number != 1213 {
			t.Fatal(err)
		}
		victims++
	}
	if victims != 1 {
		t.Fatalf("deadlock victims: %d", victims)
	}
	for _, tx := range txs {
		_ = tx.Rollback()
	}
	for _, id := range users {
		saved, dup, err := st.SaveMessage(ctx, Message{From: id, To: id, MsgID: "retry"})
		if err != nil || dup || saved.Seq != 2 {
			t.Fatalf("after deadlock: %+v %v %v", saved, dup, err)
		}
	}
}
