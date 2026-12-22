package rpc

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	imv1 "go-im-v2/internal/pb/imv1"
	"go-im-v2/internal/protocol"
)

type fakePushClient struct {
	fn func(ctx context.Context, req *imv1.PushNotifyRequest) (*imv1.PushNotifyResponse, error)
}

func (f *fakePushClient) PushNotify(ctx context.Context, in *imv1.PushNotifyRequest, _ ...grpc.CallOption) (*imv1.PushNotifyResponse, error) {
	return f.fn(ctx, in)
}

func (f *fakePushClient) KickUser(_ context.Context, _ *imv1.KickUserRequest, _ ...grpc.CallOption) (*imv1.KickUserResponse, error) {
	return &imv1.KickUserResponse{}, nil
}

func TestNotifyDispatcher_QueueFullDropsWithoutBlocking(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	client := &fakePushClient{
		fn: func(ctx context.Context, _ *imv1.PushNotifyRequest) (*imv1.PushNotifyResponse, error) {
			select {
			case entered <- struct{}{}:
			default:
			}
			select {
			case <-release:
				return &imv1.PushNotifyResponse{Delivered: true}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	}

	d := NewNotifyDispatcher(client, 1, 1, 2*time.Second)
	defer func() {
		close(release)
		_ = d.Close(context.Background())
	}()

	// 第 1 条被 worker 取走并阻塞
	if !d.SendToUser("bob", protocol.Packet{Type: protocol.TypeNotify, LatestSeq: 1}) {
		t.Fatal("first notify should enqueue")
	}
	<-entered

	// 第 2 条占满容量为 1 的队列
	if !d.SendToUser("bob", protocol.Packet{Type: protocol.TypeNotify, LatestSeq: 2}) {
		t.Fatal("second notify should enqueue")
	}

	// 第 3 条队列满，必须非阻塞丢弃
	if d.SendToUser("bob", protocol.Packet{Type: protocol.TypeNotify, LatestSeq: 3}) {
		t.Fatal("third notify should be dropped when queue is full")
	}
	if d.DroppedCount() != 1 {
		t.Fatalf("dropped=%d, want 1", d.DroppedCount())
	}
}

func TestNotifyDispatcher_CloseDrainsAndPreventsSendPanic(t *testing.T) {
	var delivered atomic.Int64
	client := &fakePushClient{
		fn: func(_ context.Context, _ *imv1.PushNotifyRequest) (*imv1.PushNotifyResponse, error) {
			time.Sleep(5 * time.Millisecond)
			delivered.Add(1)
			return &imv1.PushNotifyResponse{Delivered: true}, nil
		},
	}

	d := NewNotifyDispatcher(client, 16, 2, time.Second)
	for i := int64(1); i <= 6; i++ {
		if !d.SendToUser("bob", protocol.Packet{Type: protocol.TypeNotify, LatestSeq: i}) {
			t.Fatalf("enqueue %d failed", i)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := d.Close(ctx); err != nil {
		t.Fatalf("close drain failed: %v", err)
	}
	if delivered.Load() != 6 {
		t.Fatalf("delivered=%d, want 6", delivered.Load())
	}

	// 关闭后并发入队绝不能 panic，只安全返回 false
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if d.SendToUser("bob", protocol.Packet{Type: protocol.TypeNotify, LatestSeq: 99}) {
				t.Errorf("SendToUser after Close should return false")
			}
		}()
	}
	wg.Wait()
}

func TestNotifyDispatcher_CloseTimeoutCancelsStuckRPC(t *testing.T) {
	entered := make(chan struct{}, 1)
	cancelled := make(chan struct{}, 1)
	client := &fakePushClient{
		fn: func(ctx context.Context, _ *imv1.PushNotifyRequest) (*imv1.PushNotifyResponse, error) {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-ctx.Done()
			select {
			case cancelled <- struct{}{}:
			default:
			}
			return nil, ctx.Err()
		},
	}

	d := NewNotifyDispatcher(client, 4, 1, 5*time.Second)
	if !d.SendToUser("bob", protocol.Packet{Type: protocol.TypeNotify, LatestSeq: 1}) {
		t.Fatal("enqueue failed")
	}
	<-entered

	closeCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := d.Close(closeCtx)
	if err == nil {
		t.Fatal("expected deadline exceeded on Close with stuck RPC")
	}
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("stuck RPC was not cancelled after Close timeout")
	}
}
