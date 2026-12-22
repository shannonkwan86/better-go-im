package syncclient

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go-im-v2/internal/service"
	"go-im-v2/internal/store"
)

type fetchReq struct {
	afterSeq int64
	limit    int
}

type fakeFetcher struct {
	mu          sync.Mutex
	calls       []fetchReq
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
	handler     func(ctx context.Context, userID string, afterSeq int64, limit int) (service.SyncResponse, error)
}

func (f *fakeFetcher) FetchPage(ctx context.Context, userID string, afterSeq int64, limit int) (service.SyncResponse, error) {
	cur := f.inFlight.Add(1)
	for {
		prev := f.maxInFlight.Load()
		if cur <= prev || f.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer f.inFlight.Add(-1)

	f.mu.Lock()
	f.calls = append(f.calls, fetchReq{afterSeq: afterSeq, limit: limit})
	fn := f.handler
	f.mu.Unlock()
	return fn(ctx, userID, afterSeq, limit)
}

func (f *fakeFetcher) getCalls() []fetchReq {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]fetchReq, len(f.calls))
	copy(out, f.calls)
	return out
}

func TestSyncer_CoalesceWindowFixedDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fetcher := &fakeFetcher{
			handler: func(_ context.Context, _ string, afterSeq int64, _ int) (service.SyncResponse, error) {
				return service.SyncResponse{
					Messages: []store.Message{{Seq: 105, MsgID: "m105", From: "alice", To: "bob", Content: "hi"}},
					NextSeq:  105,
				}, nil
			},
		}
		inbox := NewMemoryInbox("bob", 100)
		cfg := Config{UserID: "bob", PageLimit: 50, CoalesceWindow: 50 * time.Millisecond}
		s := New(cfg, fetcher, inbox)
		defer s.Close()

		// 105 打开固定 50ms 窗口，后续 103、105 及持续通知不得推迟截止时间。
		s.Notify(105)
		s.Notify(103)
		s.Notify(105)
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()
		if len(fetcher.getCalls()) != 0 {
			t.Fatalf("fetched too early: %+v", fetcher.getCalls())
		}
		s.Notify(104)
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()
		if len(fetcher.getCalls()) != 0 {
			t.Fatalf("fetched too early after 40ms: %+v", fetcher.getCalls())
		}
		time.Sleep(10 * time.Millisecond)
		synctest.Wait()
		calls := fetcher.getCalls()
		if len(calls) != 1 || calls[0].afterSeq != 100 {
			t.Fatalf("want 1 coalesced fetch from 100 at 50ms, got %+v", calls)
		}
		if inbox.Cursor() != 105 {
			t.Fatalf("cursor=%d, want 105", inbox.Cursor())
		}
	})
}

func TestSyncer_InFlightNotifyAndSingleFlight(t *testing.T) {
	t.Run("first page saves 105 then continues for 110", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			release := make(chan struct{})
			fetcher := &fakeFetcher{
				handler: func(_ context.Context, _ string, afterSeq int64, _ int) (service.SyncResponse, error) {
					if afterSeq == 100 {
						<-release
						return service.SyncResponse{
							Messages: []store.Message{{Seq: 105, MsgID: "m105", Content: "a"}},
							NextSeq:  105,
						}, nil
					}
					return service.SyncResponse{
						Messages: []store.Message{{Seq: 110, MsgID: "m110", Content: "b"}},
						NextSeq:  110,
					}, nil
				},
			}
			inbox := NewMemoryInbox("bob", 100)
			s := New(Config{UserID: "bob", PageLimit: 50}, fetcher, inbox)
			defer s.Close()

			s.Notify(105)
			synctest.Wait()
			s.Notify(110)
			synctest.Wait()
			if fetcher.maxInFlight.Load() != 1 {
				t.Fatalf("maxInFlight=%d, want 1", fetcher.maxInFlight.Load())
			}
			close(release)
			synctest.Wait()

			calls := fetcher.getCalls()
			if len(calls) != 2 || calls[0].afterSeq != 100 || calls[1].afterSeq != 105 {
				t.Fatalf("unexpected calls: %+v", calls)
			}
			if inbox.Cursor() != 110 || len(inbox.Messages()) != 2 {
				t.Fatalf("cursor=%d msgs=%+v", inbox.Cursor(), inbox.Messages())
			}
		})
	})

	t.Run("first page already covers 112 so exits without extra fetch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			release := make(chan struct{})
			fetcher := &fakeFetcher{
				handler: func(_ context.Context, _ string, afterSeq int64, _ int) (service.SyncResponse, error) {
					<-release
					return service.SyncResponse{
						Messages: []store.Message{{Seq: 112, MsgID: "m112", Content: "all"}},
						NextSeq:  112,
					}, nil
				},
			}
			inbox := NewMemoryInbox("bob", 100)
			s := New(Config{UserID: "bob", PageLimit: 50}, fetcher, inbox)
			defer s.Close()

			s.Notify(105)
			synctest.Wait()
			s.Notify(110)
			synctest.Wait()
			close(release)
			synctest.Wait()

			if calls := fetcher.getCalls(); len(calls) != 1 {
				t.Fatalf("want 1 fetch when first page already reached 112, got %+v", calls)
			}
			if inbox.Cursor() != 112 {
				t.Fatalf("cursor=%d, want 112", inbox.Cursor())
			}
		})
	})
}

func TestSyncer_ReconnectForcePullWhileInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		callNum := 0
		fetcher := &fakeFetcher{
			handler: func(_ context.Context, _ string, afterSeq int64, _ int) (service.SyncResponse, error) {
				callNum++
				if callNum == 1 {
					<-release
					return service.SyncResponse{NextSeq: afterSeq}, nil
				}
				return service.SyncResponse{
					Messages: []store.Message{{Seq: 101, MsgID: "m101", Content: "after-reconnect"}},
					NextSeq:  101,
				}, nil
			},
		}
		inbox := NewMemoryInbox("bob", 100)
		s := New(Config{UserID: "bob", PageLimit: 50}, fetcher, inbox)
		defer s.Close()

		s.TriggerPull()
		synctest.Wait()
		// 在途期间发生重连，必须补拉一次。
		s.TriggerPull()
		synctest.Wait()
		close(release)
		synctest.Wait()

		if len(fetcher.getCalls()) != 2 || inbox.Cursor() != 101 {
			t.Fatalf("calls=%+v cursor=%d, want 2 calls and cursor=101", fetcher.getCalls(), inbox.Cursor())
		}
	})
}

func TestSyncer_HasMoreAndHoles(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fetcher := &fakeFetcher{
			handler: func(_ context.Context, _ string, afterSeq int64, _ int) (service.SyncResponse, error) {
				if afterSeq == 100 {
					return service.SyncResponse{
						Messages: []store.Message{{Seq: 101, MsgID: "m101"}, {Seq: 103, MsgID: "m103"}},
						NextSeq:  103,
						HasMore:  true,
					}, nil
				}
				return service.SyncResponse{
					Messages: []store.Message{{Seq: 105, MsgID: "m105"}},
					NextSeq:  105,
					HasMore:  false,
				}, nil
			},
		}
		inbox := NewMemoryInbox("bob", 100)
		s := New(Config{UserID: "bob", PageLimit: 2, CoalesceWindow: 50 * time.Millisecond}, fetcher, inbox)
		defer s.Close()

		// 即使通知版本只有 101，has_more=true 时仍须立即续拉且不额外等待合并窗口。
		s.Notify(101)
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()

		calls := fetcher.getCalls()
		if len(calls) != 2 || calls[0].afterSeq != 100 || calls[1].afterSeq != 103 {
			t.Fatalf("unexpected calls: %+v", calls)
		}
		if inbox.Cursor() != 105 || len(inbox.Messages()) != 3 {
			t.Fatalf("cursor=%d msgs=%+v", inbox.Cursor(), inbox.Messages())
		}
	})
}

func TestSyncer_NoProgressBoundedRetryAndCooldown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		shouldReturnMsg := false
		fetcher := &fakeFetcher{
			handler: func(_ context.Context, _ string, afterSeq int64, _ int) (service.SyncResponse, error) {
				if !shouldReturnMsg || afterSeq >= 105 {
					return service.SyncResponse{NextSeq: afterSeq}, nil
				}
				return service.SyncResponse{
					Messages: []store.Message{{Seq: 105, MsgID: "m105"}},
					NextSeq:  105,
				}, nil
			},
		}
		inbox := NewMemoryInbox("bob", 100)
		cfg := Config{
			UserID:       "bob",
			PageLimit:    50,
			RetryInitial: 1 * time.Second,
			RetryMax:     4 * time.Second,
			MaxRetries:   2,
			Cooldown:     10 * time.Second,
			RandFloat:    func() float64 { return 0.5 }, // 固定退避系数，便于精确断言
		}
		s := New(cfg, fetcher, inbox)
		defer s.Close()

		s.Notify(105)
		synctest.Wait()
		// 第 1 次失败后退避 0.5s
		time.Sleep(500 * time.Millisecond)
		synctest.Wait()
		// 第 2 次失败后退避 1.0s
		time.Sleep(1 * time.Second)
		synctest.Wait()
		// 第 3 次失败后超过 MaxRetries=2，进入 10s 冷却。
		if len(fetcher.getCalls()) != 3 {
			t.Fatalf("want 3 attempts (initial + 2 retries), got %d", len(fetcher.getCalls()))
		}
		snap := s.Snapshot()
		if snap.Syncing || snap.CooldownUntil.IsZero() {
			t.Fatalf("expected cooldown state, got %+v", snap)
		}

		// 冷却期内的新通知只能更新目标，不能绕过冷却。
		s.Notify(120)
		synctest.Wait()
		if len(fetcher.getCalls()) != 3 || s.Snapshot().LatestSeq != 120 {
			t.Fatalf("notify bypassed cooldown or lost target: calls=%d snap=%+v", len(fetcher.getCalls()), s.Snapshot())
		}

		// 冷却期内 s.Notify(120) 更新了目标，冷却结束后恢复拉取并追到 105。
		// 后续对 120 的空页会进入有界退避，因此先关闭再断言已保存到 105。
		shouldReturnMsg = true
		time.Sleep(10 * time.Second)
		synctest.Wait()
		s.TriggerPull()
		synctest.Wait()
		s.Close()
		if inbox.Cursor() != 105 {
			t.Fatalf("expected recovery after cooldown, cursor=%d calls=%d", inbox.Cursor(), len(fetcher.getCalls()))
		}
	})
}

func TestSyncer_SaveFailureAndReplayDedup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fetcher := &fakeFetcher{
			handler: func(_ context.Context, _ string, _ int64, _ int) (service.SyncResponse, error) {
				return service.SyncResponse{
					Messages: []store.Message{
						{Seq: 1, MsgID: "same-id", From: "alice", To: "bob", Content: "from-alice"},
						{Seq: 2, MsgID: "same-id", From: "carol", To: "bob", Content: "from-carol"},
					},
					NextSeq: 2,
				}, nil
			},
		}
		inbox := NewMemoryInbox("bob", 0)
		inbox.SetFailSave(func([]store.Message, int64) error { return errors.New("disk full") })
		s := New(Config{
			UserID:       "bob",
			PageLimit:    50,
			RetryInitial: 100 * time.Millisecond,
			RetryMax:     100 * time.Millisecond,
			MaxRetries:   1,
			RandFloat:    func() float64 { return 0.5 },
		}, fetcher, inbox)
		defer s.Close()

		s.Notify(2)
		synctest.Wait()
		if inbox.Cursor() != 0 || len(inbox.Messages()) != 0 {
			t.Fatalf("save failure must not advance cursor: cursor=%d msgs=%+v", inbox.Cursor(), inbox.Messages())
		}

		// 恢复保存后重试成功；同时重放同一页验证按 inbox_seq 去重而非 msg_id。
		inbox.SetFailSave(nil)
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		if inbox.Cursor() != 2 || len(inbox.Messages()) != 2 {
			t.Fatalf("expected 2 messages after retry, cursor=%d msgs=%+v", inbox.Cursor(), inbox.Messages())
		}
		// 显式重放同一页，游标不得回退、消息不得重复。
		if err := inbox.SavePage([]store.Message{{Seq: 1, MsgID: "same-id", From: "alice", Content: "from-alice"}}, 1); err != nil {
			t.Fatalf("replay failed: %v", err)
		}
		if inbox.Cursor() != 2 || len(inbox.Messages()) != 2 {
			t.Fatalf("replay mutated state: cursor=%d msgs=%+v", inbox.Cursor(), inbox.Messages())
		}
	})
}

func TestSyncer_PeriodicRandomOffsetAndNoStacking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fetcher := &fakeFetcher{
			handler: func(_ context.Context, _ string, afterSeq int64, _ int) (service.SyncResponse, error) {
				return service.SyncResponse{NextSeq: afterSeq}, nil
			},
		}
		inbox := NewMemoryInbox("bob", 10)
		s := New(Config{
			UserID:           "bob",
			PeriodicInterval: 60 * time.Second,
			RandFloat:        func() float64 { return 0.25 }, // 首次偏移 15s
		}, fetcher, inbox)
		defer s.Close()

		s.StartPeriodic()
		s.StartPeriodic() // 重复调用不得叠加第二个周期任务
		synctest.Wait()
		time.Sleep(14 * time.Second)
		synctest.Wait()
		if len(fetcher.getCalls()) != 0 {
			t.Fatalf("periodic fired before random offset: %+v", fetcher.getCalls())
		}
		time.Sleep(1 * time.Second)
		synctest.Wait()
		if len(fetcher.getCalls()) != 1 {
			t.Fatalf("want 1 periodic pull at 15s, got %d", len(fetcher.getCalls()))
		}
		time.Sleep(60 * time.Second)
		synctest.Wait()
		if len(fetcher.getCalls()) != 2 {
			t.Fatalf("want 2 periodic pulls at 75s (no stacking), got %d", len(fetcher.getCalls()))
		}
	})
}

func TestSyncer_TokenBucketBurstAndRateLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var seq int64
		fetcher := &fakeFetcher{
			handler: func(_ context.Context, _ string, _ int64, _ int) (service.SyncResponse, error) {
				seq++
				return service.SyncResponse{
					Messages: []store.Message{{Seq: seq, MsgID: "m"}},
					NextSeq:  seq,
					HasMore:  seq < 15,
				}, nil
			},
		}
		inbox := NewMemoryInbox("bob", 0)
		s := New(Config{
			UserID:           "bob",
			PageLimit:        1,
			BucketCapacity:   10,
			BucketRefillRate: 5.0,
		}, fetcher, inbox)
		defer s.Close()

		start := time.Now()
		s.TriggerPull()
		synctest.Wait()
		// 满桶 10 个立即可用，第 11 页阻塞在令牌桶定时器上。
		if len(fetcher.getCalls()) != 10 {
			t.Fatalf("burst calls=%d, want 10", len(fetcher.getCalls()))
		}
		time.Sleep(800 * time.Millisecond)
		synctest.Wait()
		if len(fetcher.getCalls()) != 14 {
			t.Fatalf("calls after 800ms=%d, want 14", len(fetcher.getCalls()))
		}
		time.Sleep(200 * time.Millisecond)
		synctest.Wait()
		elapsed := time.Since(start)
		if len(fetcher.getCalls()) != 15 || elapsed != time.Second {
			t.Fatalf("calls=%d elapsed=%v, want 15 calls and 1s", len(fetcher.getCalls()), elapsed)
		}
	})
}

func TestBackoffPolicy_FullJitterAndCap(t *testing.T) {
	b := newBackoffPolicy(Config{
		RetryInitial: 1 * time.Second,
		RetryMax:     30 * time.Second,
		RandFloat:    func() float64 { return 0.99 },
	})
	d1 := b.NextDelay(1)
	d2 := b.NextDelay(2)
	d10 := b.NextDelay(10)
	d100 := b.NextDelay(100)
	if d1 >= 1*time.Second || d2 >= 2*time.Second || d10 >= 30*time.Second || d100 >= 30*time.Second {
		t.Fatalf("unexpected delays: d1=%v d2=%v d10=%v d100=%v", d1, d2, d10, d100)
	}
	if d10 < 29*time.Second || d100 < 29*time.Second {
		t.Fatalf("expected capped delay near 30s, got d10=%v d100=%v", d10, d100)
	}
}

func TestSyncer_CloseCancelsAndWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fetcher := &fakeFetcher{
			handler: func(ctx context.Context, _ string, _ int64, _ int) (service.SyncResponse, error) {
				<-ctx.Done()
				return service.SyncResponse{}, ctx.Err()
			},
		}
		inbox := NewMemoryInbox("bob", 0)
		s := New(Config{
			UserID:           "bob",
			PeriodicInterval: 10 * time.Second,
			RandFloat:        func() float64 { return 0.5 },
		}, fetcher, inbox)
		s.StartPeriodic()
		s.TriggerPull()
		synctest.Wait()
		s.Close()
		if s.Snapshot().Syncing {
			t.Fatalf("expected syncing=false after Close")
		}
	})
}

func TestSyncer_DefaultFetchTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeFetcher{handler: func(ctx context.Context, _ string, _ int64, _ int) (service.SyncResponse, error) {
			<-ctx.Done()
			return service.SyncResponse{}, ctx.Err()
		}}
		s := New(Config{UserID: "bob", Cooldown: time.Minute}, f, NewMemoryInbox("bob", 100))
		defer s.Close()
		s.Notify(105)
		synctest.Wait()
		time.Sleep(5 * time.Second)
		synctest.Wait()
		got := s.Snapshot()
		if got.Syncing || got.LocalSeq != 100 || got.LatestSeq != 105 || got.ConsecutiveFailures != 1 || got.CooldownUntil.IsZero() {
			t.Fatalf("expected timeout and cooldown without cursor advance: %+v", got)
		}
	})
}
