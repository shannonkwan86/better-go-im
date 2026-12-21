package syncclient

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"
)

// BackoffPolicy 实现封顶指数退避与全抖动（Full Jitter）。
// 第 n 次重试（从 1 开始）在 [0, min(max, initial * 2^(n-1))) 内随机取值。
type BackoffPolicy struct {
	initial    time.Duration
	max        time.Duration
	maxRetries int
	cooldown   time.Duration
	randFloat  func() float64
}

func newBackoffPolicy(cfg Config) BackoffPolicy {
	rf := cfg.RandFloat
	if rf == nil {
		rf = rand.Float64
	}
	return BackoffPolicy{
		initial:    cfg.RetryInitial,
		max:        cfg.RetryMax,
		maxRetries: cfg.MaxRetries,
		cooldown:   cfg.Cooldown,
		randFloat:  rf,
	}
}

// NextDelay 计算第 attempt 次（>=1）重试前的随机退避时长。
func (b BackoffPolicy) NextDelay(attempt int) time.Duration {
	if b.initial <= 0 || attempt <= 0 {
		return 0
	}
	capDelay := b.initial
	for i := 1; i < attempt; i++ {
		if b.max > 0 && capDelay >= b.max/2 {
			capDelay = b.max
			break
		}
		capDelay *= 2
	}
	if b.max > 0 && capDelay > b.max {
		capDelay = b.max
	}
	return time.Duration(b.randFloat() * float64(capDelay))
}

// TokenBucket 是单个收件箱复用的令牌桶，允许短时突发并限制持续分页速率。
// 当桶容量或补充速率 <= 0 时视为不限流，便于测试按需关闭。
type TokenBucket struct {
	capacity   float64
	refillRate float64 // tokens per second

	mu         sync.Mutex
	tokens     float64
	lastRefill time.Time
}

func newTokenBucket(capacity int, refillRate float64) *TokenBucket {
	if capacity <= 0 || refillRate <= 0 {
		return nil
	}
	return &TokenBucket{
		capacity:   float64(capacity),
		refillRate: refillRate,
		tokens:     float64(capacity),
		lastRefill: time.Now(),
	}
}

// Wait 获取 1 个令牌；若当前无令牌则按缺口计算等待时长，等待期间不持有锁。
func (tb *TokenBucket) Wait(ctx context.Context) error {
	if tb == nil {
		return nil
	}
	for {
		tb.mu.Lock()
		now := time.Now()
		elapsed := now.Sub(tb.lastRefill).Seconds()
		if elapsed > 0 {
			tb.tokens += elapsed * tb.refillRate
			if tb.tokens > tb.capacity {
				tb.tokens = tb.capacity
			}
			tb.lastRefill = now
		}
		if tb.tokens >= 1 {
			tb.tokens--
			tb.mu.Unlock()
			return nil
		}
		deficit := 1 - tb.tokens
		wait := time.Duration(deficit / tb.refillRate * float64(time.Second))
		if wait < time.Nanosecond {
			wait = time.Nanosecond
		}
		tb.mu.Unlock()

		if err := sleepWithContext(ctx, wait); err != nil {
			return err
		}
	}
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
