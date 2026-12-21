package syncclient

import (
	"sync"

	"go-im-v2/internal/store"
)

// InboxStore 抽象客户端本地收件箱存储与游标管理。
// M3.2 阶段仅提供内存实现（MemoryInbox），用于验证“保存成功后才推进游标”的契约。
type InboxStore interface {
	Cursor() int64
	SavePage(msgs []store.Message, nextSeq int64) error
	Messages() []store.Message
}

// MemoryInbox 是内存模拟收件箱，不提供进程崩溃后的持久化恢复。
// 按收件箱内的 inbox_seq（即 msg.Seq）去重，绝不使用 msg_id 跨发送人去重。
type MemoryInbox struct {
	mu     sync.Mutex
	userID string
	cursor int64
	msgs   []store.Message
	seen   map[int64]struct{}

	// failSave 仅用于测试注入保存失败，验证游标不会提前推进。
	failSave func(msgs []store.Message, nextSeq int64) error
}

// NewMemoryInbox 创建指定用户的内存收件箱，initialCursor 用于模拟重连起点。
func NewMemoryInbox(userID string, initialCursor int64) *MemoryInbox {
	return &MemoryInbox{
		userID: userID,
		cursor: initialCursor,
		seen:   make(map[int64]struct{}),
	}
}

// SetFailSave 注入保存拦截函数，传入 nil 可恢复正常保存。
func (m *MemoryInbox) SetFailSave(fn func(msgs []store.Message, nextSeq int64) error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failSave = fn
}

// Cursor 返回当前已成功保存的游标位置。
func (m *MemoryInbox) Cursor() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.cursor
}

// SavePage 将一页消息和对应游标原子写入内存。
// 保存失败时消息和游标均保持不变；游标只允许单调前进，禁止回退。
func (m *MemoryInbox) SavePage(msgs []store.Message, nextSeq int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failSave != nil {
		if err := m.failSave(msgs, nextSeq); err != nil {
			return err
		}
	}
	for _, msg := range msgs {
		if _, dup := m.seen[msg.Seq]; dup {
			continue
		}
		m.seen[msg.Seq] = struct{}{}
		m.msgs = append(m.msgs, msg)
	}
	if nextSeq > m.cursor {
		m.cursor = nextSeq
	}
	return nil
}

// Messages 返回已保存消息的快照副本，避免调用方在锁外竞争内部切片。
func (m *MemoryInbox) Messages() []store.Message {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]store.Message, len(m.msgs))
	copy(out, m.msgs)
	return out
}
