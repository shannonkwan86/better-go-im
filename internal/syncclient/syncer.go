package syncclient

import (
	"context"
	"errors"
	"sync"
	"time"
)

const defaultPageLimit = 50

var errNoProgress = errors.New("sync returned empty page while latest_seq is ahead")

// Config 配置轻量同步状态机。
type Config struct {
	UserID           string
	PageLimit        int
	CoalesceWindow   time.Duration
	PeriodicInterval time.Duration
	RetryInitial     time.Duration
	RetryMax         time.Duration
	MaxRetries       int
	Cooldown         time.Duration
	BucketCapacity   int
	BucketRefillRate float64
	RandFloat        func() float64
}

// StateSnapshot 用于测试与观测状态机的当前进度。
type StateSnapshot struct {
	LocalSeq            int64
	LatestSeq           int64
	Syncing             bool
	ConsecutiveFailures int
	CooldownUntil       time.Time
}

// Syncer 是单收件箱的轻量同步状态机。
// 共享状态由 mu 保护；任何等待、HTTP 请求和保存操作都在锁外执行。
type Syncer struct {
	cfg     Config
	fetcher PageFetcher
	inbox   InboxStore

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu                  sync.Mutex
	localSeq            int64
	latestSeq           int64
	syncing             bool
	forcePull           bool
	waitWindow          bool
	consecutiveFailures int
	cooldownUntil       time.Time
	closed              bool
}

// New 创建 Syncer，从 inbox.Cursor() 恢复起始游标。
func New(cfg Config, fetcher PageFetcher, inbox InboxStore) *Syncer {
	if cfg.PageLimit <= 0 {
		cfg.PageLimit = defaultPageLimit
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Syncer{
		cfg:      cfg,
		fetcher:  fetcher,
		inbox:    inbox,
		ctx:      ctx,
		cancel:   cancel,
		localSeq: inbox.Cursor(),
	}
}

// Notify 接收服务端 notify(latest_seq) 提示。
// 只保留最大版本；若已有任务运行则仅更新目标，不启动第二个请求。
func (s *Syncer) Notify(seq int64) {
	if seq <= 0 {
		return
	}
	s.mu.Lock()
	if s.closed || seq <= s.localSeq {
		s.mu.Unlock()
		return
	}
	if seq > s.latestSeq {
		s.latestSeq = seq
	}
	if s.syncing {
		s.mu.Unlock()
		return
	}
	s.syncing = true
	s.waitWindow = false
	s.wg.Add(1)
	s.mu.Unlock()

	go s.runSync()
}

// TriggerPull 用于建连、重连或周期兜底：即使 latestSeq == localSeq 也要主动拉取。
func (s *Syncer) TriggerPull() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.forcePull = true
	if s.syncing {
		s.mu.Unlock()
		return
	}
	s.syncing = true
	s.waitWindow = false
	s.wg.Add(1)
	s.mu.Unlock()

	go s.runSync()
}

// Snapshot 返回当前同步状态快照。
func (s *Syncer) Snapshot() StateSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return StateSnapshot{
		LocalSeq:            s.localSeq,
		LatestSeq:           s.latestSeq,
		Syncing:             s.syncing,
		ConsecutiveFailures: s.consecutiveFailures,
		CooldownUntil:       s.cooldownUntil,
	}
}

// Close 取消在途请求与等待，并等待后台同步任务完全退出。
func (s *Syncer) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.wg.Wait()
		return
	}
	s.closed = true
	s.cancel()
	s.mu.Unlock()

	s.wg.Wait()
}

func (s *Syncer) runSync() {
	defer s.wg.Done()

	for {
		afterSeq, shouldStop := s.beginRound()
		if shouldStop {
			return
		}

		resp, err := s.fetcher.FetchPage(s.ctx, s.cfg.UserID, afterSeq, s.cfg.PageLimit)
		if err != nil {
			s.finishFailedRound()
			return
		}
		if err := s.inbox.SavePage(resp.Messages, resp.NextSeq); err != nil {
			s.finishFailedRound()
			return
		}

		noProgress := len(resp.Messages) == 0 && !resp.HasMore
		if !s.finishRound(resp.NextSeq, resp.HasMore, noProgress) {
			return
		}
	}
}

// beginRound 在锁内读取本页起点并消费 forcePull 标记。
func (s *Syncer) beginRound() (afterSeq int64, shouldStop bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		s.syncing = false
		return 0, true
	}
	s.forcePull = false
	return s.localSeq, false
}

// finishRound 在同一临界区内推进游标并决定继续拉取还是退出。
// 这样退出边缘到达的新 Notify 或重连 TriggerPull 要么被当前任务看见，要么启动下一轮。
func (s *Syncer) finishRound(nextSeq int64, hasMore bool, noProgress bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if nextSeq > s.localSeq {
		s.localSeq = nextSeq
	}
	if s.closed {
		s.syncing = false
		return false
	}
	if s.forcePull || hasMore {
		return true
	}
	if s.latestSeq > s.localSeq {
		if noProgress {
			s.syncing = false
			return false
		}
		return true
	}
	s.syncing = false
	return false
}

func (s *Syncer) finishFailedRound() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.consecutiveFailures++
	s.syncing = false
}
