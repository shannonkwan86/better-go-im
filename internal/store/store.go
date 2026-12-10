package store

import (
	"context"
	"time"
)

// Message 是落库和离线补拉共用的持久化消息模型。
// Seq 由服务端落库时单调分配（M2 对应 MySQL 自增主键 id），用于全局排序和游标分页。
type Message struct {
	Seq       int64     `json:"seq"`
	MsgID     string    `json:"msg_id"`
	From      string    `json:"from"`
	To        string    `json:"to"`
	Content   string    `json:"content"`
	CreatedAt time.Time `json:"created_at"`
}

// MessageStore 隔离上层业务逻辑与底层存储实现（M2 为 MySQL，后续可扩展缓存或分库）。
type MessageStore interface {
	// SaveMessage 幂等写入一条消息：
	// - 首次写入成功：返回 (seq, false, nil)
	// - 命中 msg_id 唯一约束冲突：查出原记录 seq 并返回 (seq, true, nil)
	SaveMessage(ctx context.Context, msg Message) (seq int64, duplicated bool, err error)

	// ListOfflineMessages 按 Seq 升序查询 toUser 在 afterSeq 之后的离线消息，最多返回 limit 条。
	ListOfflineMessages(ctx context.Context, toUser string, afterSeq int64, limit int) ([]Message, error)
}
