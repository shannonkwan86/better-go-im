package gateway

import (
	"sync"

	"go-im-v2/internal/protocol"
)

// Hub 维护当前网关实例上所有在线用户的本地 WebSocket 连接表。
// 使用 sync.RWMutex 保护 map：发消息查表（读多）走 RLock 并发执行，上下线（写少）走 Lock。
type Hub struct {
	mu      sync.RWMutex
	clients map[string]*Client
}

func NewHub() *Hub {
	return &Hub{
		clients: make(map[string]*Client),
	}
}

// Register 注册新连接；若同一 userID 已有在线旧连接，则替换并在锁外踢掉旧连接。
func (h *Hub) Register(c *Client) {
	h.mu.Lock()
	old := h.clients[c.UserID]
	h.clients[c.UserID] = c
	h.mu.Unlock()

	// 在锁外踢掉旧连接，避免持锁执行发送/关闭操作拉长临界区或引发潜在死锁。
	if old != nil && old != c {
		old.Kick("logged in from another connection")
	}
}

// Unregister 注销连接。必须校验 map 中当前记录的仍是该连接，防止旧连接退出时误删新连接。
func (h *Hub) Unregister(c *Client) {
	h.mu.Lock()
	if h.clients[c.UserID] == c {
		delete(h.clients, c.UserID)
	}
	h.mu.Unlock()
}

// SendToUser 将消息入队到本机目标用户的发送队列。
// 返回 true 表示目标在线且成功入队；返回 false 表示目标不在线或发送队列满被 Fast-Fail 踢断。
func (h *Hub) SendToUser(userID string, pkt protocol.Packet) bool {
	h.mu.RLock()
	c, ok := h.clients[userID]
	h.mu.RUnlock()

	if !ok {
		return false
	}
	return c.Enqueue(pkt)
}

// KickUserByConnID 仅当本地在线连接的 ConnID 精确匹配时才执行踢下线，防止跨机延迟踢人误踢新连接。
func (h *Hub) KickUserByConnID(userID, connID, reason string) bool {
	if connID == "" {
		return false
	}
	h.mu.RLock()
	c, ok := h.clients[userID]
	h.mu.RUnlock()
	if !ok || c.ConnID != connID {
		return false
	}
	c.Kick(reason)
	return true
}

// OnlineCount 返回当前网关实例的在线用户数。
func (h *Hub) OnlineCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}

// CloseAll 关闭当前网关上的所有本地 WebSocket 连接（用于优雅停机）。
func (h *Hub) CloseAll() {
	h.mu.Lock()
	snapshot := make([]*Client, 0, len(h.clients))
	for _, c := range h.clients {
		snapshot = append(snapshot, c)
	}
	clear(h.clients)
	h.mu.Unlock()

	for _, c := range snapshot {
		c.Close()
	}
}
