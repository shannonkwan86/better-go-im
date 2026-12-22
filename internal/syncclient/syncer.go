package syncclient

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"
)

const (
	defaultPageLimit        = 50
	defaultFetchTimeout     = 5 * time.Second
	defaultCoalesceWindow   = 50 * time.Millisecond
	defaultPeriodicInterval = 60 * time.Second
	defaultRetryInitial     = 1 * time.Second
	defaultRetryMax         = 30 * time.Second
	defaultMaxRetries       = 5
	defaultCooldown         = 30 * time.Second
	defaultBucketCapacity   = 10
	defaultBucketRefillRate = 5.0
)

// Config 配置轻量同步状态机及请求风暴控制参数。
type Config struct {
	UserID           string
	PageLimit        int
	FetchTimeout     time.Duration // 每次分页请求的超时，非正值使用默认值。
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

// DefaultConfig 返回符合 M3.2 Spec 候选初值的默认配置（未经压测，测试可按需覆盖）。
func DefaultConfig(userID string) Config {
	return Config{
		UserID:           userID,
		PageLimit:        defaultPageLimit,
		FetchTimeout:     defaultFetchTimeout,
		CoalesceWindow:   defaultCoalesceWindow,
		PeriodicInterval: defaultPeriodicInterval,
		RetryInitial:     defaultRetryInitial,
		RetryMax:         defaultRetryMax,
		MaxRetries:       defaultMaxRetries,
		Cooldown:         defaultCooldown,
		BucketCapacity:   defaultBucketCapacity,
		BucketRefillRate: defaultBucketRefillRate,
	}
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
// 共享状态由 mu 保护；任何定时器等待、令牌等待、HTTP 请求和保存操作都在锁外执行。
type Syncer struct {
	cfg     Config
	fetcher PageFetcher
	inbox   InboxStore
	backoff BackoffPolicy
	bucket  *TokenBucket

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu                  sync.Mutex
	localSeq            int64
	latestSeq           int64
	syncing             bool
	forcePull           bool
	waitWindow          bool
	periodicStarted     bool
	consecutiveFailures int
	cooldownUntil       time.Time
	closed              bool
}

// New 创建 Syncer，从 inbox.Cursor() 恢复起始游标。
func New(cfg Config, fetcher PageFetcher, inbox InboxStore) *Syncer {
	if cfg.PageLimit <= 0 {
		cfg.PageLimit = defaultPageLimit
	}
	if cfg.FetchTimeout <= 0 {
		cfg.FetchTimeout = defaultFetchTimeout
	}
	if cfg.RandFloat == nil {
		cfg.RandFloat = rand.Float64
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Syncer{
		cfg:      cfg,
		fetcher:  fetcher,
		inbox:    inbox,
		backoff:  newBackoffPolicy(cfg),
		bucket:   newTokenBucket(cfg.BucketCapacity, cfg.BucketRefillRate),
		ctx:      ctx,
		cancel:   cancel,
		localSeq: inbox.Cursor(),
	}
}

// Notify 接收服务端 notify(latest_seq) 提示。
// 只保留最大版本；空闲时打开固定合并窗口；已有任务或处于冷却期时只更新目标，不启动或绕过等待。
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
	if s.syncing || s.inCooldownLocked(time.Now()) {
		s.mu.Unlock()
		return
	}
	s.startWorkerLocked(s.cfg.CoalesceWindow > 0)
	s.mu.Unlock()

	go s.runSync()
}

// TriggerPull 用于建连、重连或周期兜底：即使 latestSeq == localSeq 也要主动拉取。
// 跳过通知合并窗口，但仍受冷却期与单任务约束。
func (s *Syncer) TriggerPull() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.forcePull = true
	if s.syncing || s.inCooldownLocked(time.Now()) {
		s.mu.Unlock()
		return
	}
	s.startWorkerLocked(false)
	s.mu.Unlock()

	go s.runSync()
}

// StartPeriodic 启动单个低频周期性兜底任务，首次触发使用均匀随机偏移，避免客户端对齐尖峰。
// 重复调用是安全的，重连不会叠加多个周期协程。
func (s *Syncer) StartPeriodic() {
	if s.cfg.PeriodicInterval <= 0 {
		return
	}
	s.mu.Lock()
	if s.closed || s.periodicStarted {
		s.mu.Unlock()
		return
	}
	s.periodicStarted = true
	s.wg.Add(1)
	s.mu.Unlock()

	go s.runPeriodic()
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

// Close 取消在途请求、定时器和等待，并等待所有后台任务完全退出。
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

func (s *Syncer) inCooldownLocked(now time.Time) bool {
	return !s.cooldownUntil.IsZero() && now.Before(s.cooldownUntil)
}

func (s *Syncer) startWorkerLocked(waitWindow bool) {
	if !s.cooldownUntil.IsZero() {
		// 冷却已过期，新一轮重置连续失败计数与冷却截止时间。
		s.cooldownUntil = time.Time{}
		s.consecutiveFailures = 0
	}
	s.syncing = true
	s.waitWindow = waitWindow
	s.wg.Add(1)
}

func (s *Syncer) runPeriodic() {
	defer s.wg.Done()
	offset := time.Duration(s.cfg.RandFloat() * float64(s.cfg.PeriodicInterval))
	if err := sleepWithContext(s.ctx, offset); err != nil {
		return
	}
	s.TriggerPull()

	ticker := time.NewTicker(s.cfg.PeriodicInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			s.TriggerPull()
		}
	}
}

func (s *Syncer) runSync() {
	defer s.wg.Done()

	for {
		waitWin, shouldStop := s.prepareWait()
		if shouldStop {
			return
		}
		if waitWin {
			if err := sleepWithContext(s.ctx, s.cfg.CoalesceWindow); err != nil {
				s.stopSyncing()
				return
			}
		}
		if err := s.bucket.Wait(s.ctx); err != nil {
			s.stopSyncing()
			return
		}

		afterSeq, shouldStop := s.beginFetch()
		if shouldStop {
			return
		}

		// 每页和每次重试单独计时，Close 仍可通过父上下文提前取消。
		fetchCtx, cancel := context.WithTimeout(s.ctx, s.cfg.FetchTimeout)
		resp, err := s.fetcher.FetchPage(fetchCtx, s.cfg.UserID, afterSeq, s.cfg.PageLimit)
		cancel()
		if err == nil {
			err = s.inbox.SavePage(resp.Messages, resp.NextSeq)
		}
		if err != nil {
			if !s.handleFailure() {
				return
			}
			continue
		}

		retry, keepGoing := s.finishRound(afterSeq, resp.NextSeq, resp.HasMore, len(resp.Messages) == 0)
		if retry {
			if !s.handleFailure() {
				return
			}
			continue
		}
		if !keepGoing {
			return
		}
	}
}

func (s *Syncer) prepareWait() (waitWindow bool, shouldStop bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		s.syncing = false
		return false, true
	}
	waitWindow = s.waitWindow && !s.forcePull
	s.waitWindow = false
	return waitWindow, false
}

func (s *Syncer) beginFetch() (afterSeq int64, shouldStop bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		s.syncing = false
		return 0, true
	}
	s.forcePull = false
	return s.localSeq, false
}

// finishRound 在同一临界区内推进游标并决定继续、退避重试或退出。
// 返回 retry=true 表示收到空页但 latestSeq 仍领先，必须走有界退避而不是忙循环。
func (s *Syncer) finishRound(prevSeq int64, nextSeq int64, hasMore bool, empty bool) (retry bool, keepGoing bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if nextSeq > s.localSeq {
		s.localSeq = nextSeq
	}
	if s.closed {
		s.syncing = false
		return false, false
	}
	noProgress := !hasMore && (empty || nextSeq <= prevSeq)
	if noProgress && s.latestSeq > s.localSeq && !s.forcePull {
		return true, false
	}
	s.consecutiveFailures = 0
	s.cooldownUntil = time.Time{}

	if s.forcePull || hasMore {
		s.waitWindow = false
		return false, true
	}
	if s.latestSeq > s.localSeq {
		s.waitWindow = s.cfg.CoalesceWindow > 0
		return false, true
	}
	s.syncing = false
	return false, false
}

// handleFailure 执行有限次数指数退避与冷却。返回 true 表示本任务继续重试，false 表示结束本轮。
func (s *Syncer) handleFailure() bool {
	s.mu.Lock()
	if s.closed {
		s.syncing = false
		s.mu.Unlock()
		return false
	}
	s.consecutiveFailures++
	attempt := s.consecutiveFailures
	if attempt > s.backoff.maxRetries {
		if s.backoff.cooldown > 0 {
			s.cooldownUntil = time.Now().Add(s.backoff.cooldown)
		}
		s.syncing = false
		s.mu.Unlock()
		return false
	}
	s.mu.Unlock()

	delay := s.backoff.NextDelay(attempt)
	if err := sleepWithContext(s.ctx, delay); err != nil {
		s.stopSyncing()
		return false
	}
	return true
}

func (s *Syncer) stopSyncing() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.syncing = false
}
