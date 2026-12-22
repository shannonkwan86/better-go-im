package route

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"math"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	// luaBind 原子读取旧路由并写入新路由与 TTL，返回旧值（无旧值时返回空串）。
	luaBind = redis.NewScript(`
local old = redis.call('GET', KEYS[1])
redis.call('SET', KEYS[1], ARGV[1], 'EX', tonumber(ARGV[2]))
if not old then
	return ''
end
return old
`)

	// luaRefresh 仅当路由归属仍匹配当前 (node_id|grpc_addr|conn_id) 时才续期。
	luaRefresh = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
	redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
	return 1
end
return 0
`)

	// luaUnbind 仅当路由归属仍匹配当前连接时才删除，防止旧连接延迟退出误删新路由。
	luaUnbind = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
	redis.call('DEL', KEYS[1])
	return 1
end
return 0
`)
)

// RedisStore 基于 Redis String + 独立 TTL + 3 段 Lua 原子脚本实现在线路由与节点表。
type RedisStore struct {
	rdb       *redis.Client
	nodeTTL   time.Duration
	routeTTL  time.Duration
	keyPrefix string
}

var _ Store = (*RedisStore)(nil)

// NewRedisStore 创建 Redis 路由存储；TTL <= 0 时使用默认值（node=15s, route=90s）。
func NewRedisStore(rdb *redis.Client, nodeTTL, routeTTL time.Duration) *RedisStore {
	if nodeTTL <= 0 {
		nodeTTL = DefaultNodeTTL
	}
	if routeTTL <= 0 {
		routeTTL = DefaultRouteTTL
	}
	return &RedisStore{
		rdb:      rdb,
		nodeTTL:  nodeTTL,
		routeTTL: routeTTL,
	}
}

// WithKeyPrefix 设置可选 Key 前缀（主要用于并发测试隔离，默认空前缀即 gw:node:* / route:*）。
func (s *RedisStore) WithKeyPrefix(prefix string) *RedisStore {
	s.keyPrefix = prefix
	return s
}

func (s *RedisStore) nodeKey(nodeID string) string {
	return s.keyPrefix + "gw:node:" + nodeID
}

func (s *RedisStore) routeKey(userID string) string {
	return s.keyPrefix + "route:" + userID
}

func ttlSeconds(d time.Duration) int64 {
	sec := int64(math.Ceil(d.Seconds()))
	if sec < 1 {
		return 1
	}
	return sec
}

// ReportNode 上报网关节点元数据并刷新独立 TTL。
func (s *RedisStore) ReportNode(ctx context.Context, info NodeInfo) error {
	data, err := json.Marshal(info)
	if err != nil {
		return err
	}
	return s.rdb.Set(ctx, s.nodeKey(info.NodeID), data, s.nodeTTL).Err()
}

// RemoveNode 主动摘除网关节点（用于优雅停机第一步）。
func (s *RedisStore) RemoveNode(ctx context.Context, nodeID string) error {
	return s.rdb.Del(ctx, s.nodeKey(nodeID)).Err()
}

// ListNodes 扫描所有活跃 gw:node:* 并返回反序列化后的节点列表。
func (s *RedisStore) ListNodes(ctx context.Context) ([]NodeInfo, error) {
	pattern := s.keyPrefix + "gw:node:*"
	var keys []string
	var cursor uint64
	for {
		batch, next, err := s.rdb.Scan(ctx, cursor, pattern, 100).Result()
		if err != nil {
			return nil, err
		}
		keys = append(keys, batch...)
		cursor = next
		if cursor == 0 {
			break
		}
	}
	if len(keys) == 0 {
		return nil, nil
	}

	vals, err := s.rdb.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, err
	}
	nodes := make([]NodeInfo, 0, len(vals))
	for _, raw := range vals {
		str, ok := raw.(string)
		if !ok || str == "" {
			continue
		}
		var info NodeInfo
		if err := json.Unmarshal([]byte(str), &info); err == nil && info.NodeID != "" {
			nodes = append(nodes, info)
		}
	}
	return nodes, nil
}

// Bind 原子绑定新路由并返回被覆盖的旧路由（若存在）。
func (s *RedisStore) Bind(ctx context.Context, userID string, r UserRoute) (UserRoute, bool, error) {
	res, err := luaBind.Run(ctx, s.rdb, []string{s.routeKey(userID)}, r.Encode(), ttlSeconds(s.routeTTL)).Text()
	if err != nil {
		return UserRoute{}, false, err
	}
	if res == "" {
		return UserRoute{}, false, nil
	}
	old, ok := ParseUserRoute(res)
	return old, ok, nil
}

// Refresh 校验连接归属并续期；返回 (false, nil) 表示路由已被新连接顶掉。
func (s *RedisStore) Refresh(ctx context.Context, userID string, r UserRoute) (bool, error) {
	n, err := luaRefresh.Run(ctx, s.rdb, []string{s.routeKey(userID)}, r.Encode(), ttlSeconds(s.routeTTL)).Int64()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// Unbind 校验连接归属后删除路由；返回 (false, nil) 表示路由已被新连接覆盖而未删除。
func (s *RedisStore) Unbind(ctx context.Context, userID string, r UserRoute) (bool, error) {
	n, err := luaUnbind.Run(ctx, s.rdb, []string{s.routeKey(userID)}, r.Encode()).Int64()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// Lookup 查询用户当前在线路由；离线返回 (zero, false, nil)。
func (s *RedisStore) Lookup(ctx context.Context, userID string) (UserRoute, bool, error) {
	raw, err := s.rdb.Get(ctx, s.routeKey(userID)).Result()
	if errors.Is(err, redis.Nil) {
		return UserRoute{}, false, nil
	}
	if err != nil {
		return UserRoute{}, false, err
	}
	r, ok := ParseUserRoute(raw)
	return r, ok, nil
}

// StartNodeHeartbeat 启动网关节点定时心跳协程，ctx 取消后退出并关闭返回的 done channel。
func StartNodeHeartbeat(
	ctx context.Context,
	st Store,
	nodeID, wsAddr, grpcAddr string,
	onlineCountFn func() int,
	interval time.Duration,
) <-chan struct{} {
	if interval <= 0 {
		interval = DefaultNodeHeartbeat
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				reportCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				err := st.ReportNode(reportCtx, NodeInfo{
					NodeID:      nodeID,
					WSAddr:      wsAddr,
					GRPCAddr:    grpcAddr,
					OnlineCount: onlineCountFn(),
				})
				cancel()
				if err != nil && ctx.Err() == nil {
					log.Printf("[gateway] report node heartbeat failed node=%s err=%v", nodeID, err)
				}
			}
		}
	}()
	return done
}
