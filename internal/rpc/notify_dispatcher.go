package rpc

import (
	"context"
	"log"
	"sync"
	"sync/atomic"
	"time"

	imv1 "go-im-v2/internal/pb/imv1"
	"go-im-v2/internal/protocol"
	"go-im-v2/internal/route"
	"go-im-v2/internal/service"
)

const (
	defaultNotifyQueueSize  = 1024
	defaultNotifyWorkers    = 8
	defaultNotifyRPCTimeout = 1 * time.Second
)

// NotifyTask 表示一条待异步推送给 Gateway 的收件箱通知。
type NotifyTask struct {
	UserID    string
	LatestSeq int64
}

// NotifyDispatcher 是 Logic 侧的异步有界通知派发器（实现 service.Sender）。
// 通过有界队列 + 固定 worker 池隔离慢 Gateway，队列满时直接丢弃并靠 Notify-Pull 兜底。
type NotifyDispatcher struct {
	client     imv1.GatewayPushServiceClient
	routeStore route.Store
	pool       *GatewayClientPool
	ch         chan NotifyTask
	rpcTimeout time.Duration

	mu     sync.RWMutex
	closed bool

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	dropped atomic.Int64
	failed  atomic.Int64
}

var _ service.Sender = (*NotifyDispatcher)(nil)

// NewNotifyDispatcher 创建静态指向单个 Gateway 的异步通知派发器（M3.3 兼容模式）。
func NewNotifyDispatcher(client imv1.GatewayPushServiceClient, queueSize, workers int, rpcTimeout time.Duration) *NotifyDispatcher {
	return newNotifyDispatcher(client, nil, nil, queueSize, workers, rpcTimeout)
}

// NewRoutedNotifyDispatcher 创建基于 Redis 在线路由 + gRPC 连接池直推的异步通知派发器（M3.4 多网关模式）。
func NewRoutedNotifyDispatcher(routeStore route.Store, pool *GatewayClientPool, queueSize, workers int, rpcTimeout time.Duration) *NotifyDispatcher {
	return newNotifyDispatcher(nil, routeStore, pool, queueSize, workers, rpcTimeout)
}

func newNotifyDispatcher(
	client imv1.GatewayPushServiceClient,
	routeStore route.Store,
	pool *GatewayClientPool,
	queueSize, workers int,
	rpcTimeout time.Duration,
) *NotifyDispatcher {
	if queueSize <= 0 {
		queueSize = defaultNotifyQueueSize
	}
	if workers <= 0 {
		workers = defaultNotifyWorkers
	}
	if rpcTimeout <= 0 {
		rpcTimeout = defaultNotifyRPCTimeout
	}

	ctx, cancel := context.WithCancel(context.Background())
	d := &NotifyDispatcher{
		client:     client,
		routeStore: routeStore,
		pool:       pool,
		ch:         make(chan NotifyTask, queueSize),
		rpcTimeout: rpcTimeout,
		ctx:        ctx,
		cancel:     cancel,
	}
	for range workers {
		d.wg.Add(1)
		go d.worker()
	}
	return d
}

// SendToUser 非阻塞入队 notify 通知。队列满或派发器已关闭时直接返回 false，永不阻塞调用方。
func (d *NotifyDispatcher) SendToUser(userID string, pkt protocol.Packet) bool {
	if pkt.Type != protocol.TypeNotify {
		return false
	}

	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return false
	}

	select {
	case d.ch <- NotifyTask{UserID: userID, LatestSeq: pkt.LatestSeq}:
		return true
	default:
		d.dropped.Add(1)
		log.Printf("[logic] notify queue full, drop user=%s latest_seq=%d", userID, pkt.LatestSeq)
		return false
	}
}

func (d *NotifyDispatcher) worker() {
	defer d.wg.Done()
	for task := range d.ch {
		d.deliver(task)
	}
}

func (d *NotifyDispatcher) deliver(task NotifyTask) {
	client := d.client
	if d.routeStore != nil && d.pool != nil {
		lookupCtx, cancelLookup := context.WithTimeout(d.ctx, d.rpcTimeout)
		r, online, err := d.routeStore.Lookup(lookupCtx, task.UserID)
		cancelLookup()
		if err != nil {
			d.failed.Add(1)
			log.Printf("[logic] route lookup failed user=%s latest_seq=%d err=%v", task.UserID, task.LatestSeq, err)
			return
		}
		if !online {
			return
		}
		client, err = d.pool.Get(r.GRPCAddr)
		if err != nil {
			d.failed.Add(1)
			log.Printf("[logic] get gateway client failed addr=%s err=%v", r.GRPCAddr, err)
			return
		}
	}
	if client == nil {
		return
	}

	callCtx, cancel := context.WithTimeout(d.ctx, d.rpcTimeout)
	_, err := client.PushNotify(callCtx, &imv1.PushNotifyRequest{
		UserId:    task.UserID,
		LatestSeq: task.LatestSeq,
	})
	cancel()
	if err != nil {
		d.failed.Add(1)
		log.Printf("[logic] push notify failed user=%s latest_seq=%d err=%v", task.UserID, task.LatestSeq, err)
	}
}

// Close 停止接收新通知并尽量排空队列；若 ctx 超时则立即取消在途 RPC 并等待 worker 退出。
func (d *NotifyDispatcher) Close(ctx context.Context) error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	close(d.ch)
	d.mu.Unlock()

	done := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		d.cancel()
		return nil
	case <-ctx.Done():
		d.cancel()
		<-done
		return ctx.Err()
	}
}

// DroppedCount 返回因队列满被主动丢弃的通知数。
func (d *NotifyDispatcher) DroppedCount() int64 {
	return d.dropped.Load()
}

// FailedCount 返回调用 Gateway.PushNotify 失败的次数。
func (d *NotifyDispatcher) FailedCount() int64 {
	return d.failed.Load()
}
