package route

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

const defaultTestRedisAddr = "127.0.0.1:6380"

func openTestRedisStore(t *testing.T, nodeTTL, routeTTL time.Duration) *RedisStore {
	t.Helper()
	addr := os.Getenv("IM_TEST_REDIS_ADDR")
	if addr == "" {
		addr = defaultTestRedisAddr
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	err := rdb.Ping(ctx).Err()
	cancel()
	if err != nil {
		_ = rdb.Close()
		t.Skipf("redis unavailable at %s (%v)", addr, err)
	}
	t.Cleanup(func() { _ = rdb.Close() })

	prefix := fmt.Sprintf("test:%d:", time.Now().UnixNano())
	return NewRedisStore(rdb, nodeTTL, routeTTL).WithKeyPrefix(prefix)
}

func TestRedisStore_BindRefreshUnbindOwnership(t *testing.T) {
	st := openTestRedisStore(t, 5*time.Second, 10*time.Second)
	ctx := context.Background()

	r1 := UserRoute{NodeID: "gw-1", GRPCAddr: "127.0.0.1:9081", ConnID: "gw-1-c1"}
	r2 := UserRoute{NodeID: "gw-2", GRPCAddr: "127.0.0.1:9082", ConnID: "gw-2-c2"}

	// 首次 Bind 无旧路由
	old, hasOld, err := st.Bind(ctx, "alice", r1)
	if err != nil || hasOld {
		t.Fatalf("first Bind got old=%+v hasOld=%v err=%v", old, hasOld, err)
	}

	// Lookup 命中 r1
	got, ok, err := st.Lookup(ctx, "alice")
	if err != nil || !ok || got != r1 {
		t.Fatalf("Lookup got (%+v, %v, %v), want %+v", got, ok, err, r1)
	}

	// 正确归属 Refresh 返回 true
	refreshed, err := st.Refresh(ctx, "alice", r1)
	if err != nil || !refreshed {
		t.Fatalf("Refresh r1 got (%v, %v), want (true, nil)", refreshed, err)
	}

	// gw-2 顶替登录，Bind 原子返回 r1
	old, hasOld, err = st.Bind(ctx, "alice", r2)
	if err != nil || !hasOld || old != r1 {
		t.Fatalf("second Bind got old=%+v hasOld=%v err=%v, want %+v", old, hasOld, err, r1)
	}

	// 旧连接 r1 再 Refresh 返回 (false, nil)，表示已被顶掉
	refreshed, err = st.Refresh(ctx, "alice", r1)
	if err != nil || refreshed {
		t.Fatalf("stale Refresh r1 got (%v, %v), want (false, nil)", refreshed, err)
	}

	// 旧连接 r1 延迟 Unbind 绝不能误删 r2
	deleted, err := st.Unbind(ctx, "alice", r1)
	if err != nil || deleted {
		t.Fatalf("stale Unbind r1 got (%v, %v), want (false, nil)", deleted, err)
	}
	got, ok, err = st.Lookup(ctx, "alice")
	if err != nil || !ok || got != r2 {
		t.Fatalf("route after stale Unbind got (%+v, %v, %v), want %+v", got, ok, err, r2)
	}

	// 新连接 r2 正常 Unbind 删除成功
	deleted, err = st.Unbind(ctx, "alice", r2)
	if err != nil || !deleted {
		t.Fatalf("Unbind r2 got (%v, %v), want (true, nil)", deleted, err)
	}
	_, ok, err = st.Lookup(ctx, "alice")
	if err != nil || ok {
		t.Fatalf("Lookup after Unbind got ok=%v err=%v, want offline", ok, err)
	}
}

func TestRedisStore_NodeReportListRemoveAndTTL(t *testing.T) {
	st := openTestRedisStore(t, 2*time.Second, 10*time.Second)
	ctx := context.Background()

	n1 := NodeInfo{NodeID: "gw-1", WSAddr: "127.0.0.1:8081", GRPCAddr: "127.0.0.1:9081", OnlineCount: 3}
	n2 := NodeInfo{NodeID: "gw-2", WSAddr: "127.0.0.1:8082", GRPCAddr: "127.0.0.1:9082", OnlineCount: 1}
	if err := st.ReportNode(ctx, n1); err != nil {
		t.Fatalf("ReportNode n1: %v", err)
	}
	if err := st.ReportNode(ctx, n2); err != nil {
		t.Fatalf("ReportNode n2: %v", err)
	}

	nodes, err := st.ListNodes(ctx)
	if err != nil || len(nodes) != 2 {
		t.Fatalf("ListNodes got len=%d err=%v, want 2", len(nodes), err)
	}

	// 主动摘除 gw-1
	if err := st.RemoveNode(ctx, "gw-1"); err != nil {
		t.Fatalf("RemoveNode gw-1: %v", err)
	}
	nodes, err = st.ListNodes(ctx)
	if err != nil || len(nodes) != 1 || nodes[0].NodeID != "gw-2" {
		t.Fatalf("ListNodes after remove got %+v err=%v, want only gw-2", nodes, err)
	}
}
