package store

import (
	"context"
	"time"
)

// Message 是落库和离线补拉共用的持久化消息模型。
// Seq 是 To 的收件箱版本，只能在同一收件箱内排序和分页。
type Message struct {
	Seq       int64     `json:"seq"`
	MsgID     string    `json:"msg_id"`
	From      string    `json:"from"`
	To        string    `json:"to"`
	Content   string    `json:"content"`
	CreatedAt time.Time `json:"created_at"`
}

// SavedMessage 是首次写入或重试查回的权威结果，供每个并发调用者核对。
type SavedMessage struct {
	Seq     int64
	To      string
	Content string
}

// MessageStore 隔离业务逻辑与持久化实现。
type MessageStore interface {
	// SaveMessage 按 (From, MsgID) 幂等。重复时返回原记录，由调用者判断内容冲突。
	SaveMessage(ctx context.Context, msg Message) (saved SavedMessage, duplicated bool, err error)

	// ListOfflineMessages 按 Seq 升序查询 toUser 在 afterSeq 之后的离线消息，最多返回 limit 条。
	ListOfflineMessages(ctx context.Context, toUser string, afterSeq int64, limit int) ([]Message, error)
}
