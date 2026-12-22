package route

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
)

const (
	DefaultNodeTTL           = 15 * time.Second
	DefaultNodeHeartbeat     = 5 * time.Second
	DefaultRouteTTL          = 90 * time.Second
	DefaultRouteRefreshEvery = 20 * time.Second
)

// NodeInfo 表示活跃网关节点在 Redis gw:node:<node_id> 中保存的元数据。
type NodeInfo struct {
	NodeID      string `json:"node_id"`
	WSAddr      string `json:"ws_addr"`
	GRPCAddr    string `json:"grpc_addr"`
	OnlineCount int    `json:"online_count"`
}

// UserRoute 表示用户在 Redis route:<user_id> 中保存的在线连接归属。
type UserRoute struct {
	NodeID   string
	GRPCAddr string
	ConnID   string
}

// Encode 将路由编码为 "<node_id>|<grpc_addr>|<conn_id>"。
func (r UserRoute) Encode() string {
	return r.NodeID + "|" + r.GRPCAddr + "|" + r.ConnID
}

// ParseUserRoute 解析 "<node_id>|<grpc_addr>|<conn_id>"。
func ParseUserRoute(raw string) (UserRoute, bool) {
	parts := strings.Split(raw, "|")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return UserRoute{}, false
	}
	return UserRoute{
		NodeID:   parts[0],
		GRPCAddr: parts[1],
		ConnID:   parts[2],
	}, true
}

// NewConnID 为每次 WebSocket 建连生成全局唯一 conn_id（不依赖外部 UUID 库）。
func NewConnID(nodeID string) string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%s-%d", nodeID, time.Now().UnixNano())
	}
	return nodeID + "-" + hex.EncodeToString(b[:])
}

// Store 定义 M3.4 共享在线路由与活跃网关节点存储接口。
type Store interface {
	ReportNode(ctx context.Context, info NodeInfo) error
	RemoveNode(ctx context.Context, nodeID string) error
	ListNodes(ctx context.Context) ([]NodeInfo, error)

	Bind(ctx context.Context, userID string, r UserRoute) (old UserRoute, hasOld bool, err error)
	Refresh(ctx context.Context, userID string, r UserRoute) (bool, error)
	Unbind(ctx context.Context, userID string, r UserRoute) (bool, error)
	Lookup(ctx context.Context, userID string) (UserRoute, bool, error)
}
