package service

import (
	"context"
	"fmt"
	"strings"
	"time"

	"golang.org/x/sync/singleflight"

	"go-im-v2/internal/gateway"
	"go-im-v2/internal/protocol"
	"go-im-v2/internal/store"
)

const defaultSaveTimeout = 3 * time.Second

// Sender 抽象网关下行发送能力，*gateway.Hub 自动满足该接口，便于单测隔离。
type Sender interface {
	SendToUser(userID string, pkt protocol.Packet) bool
}

// ChatService 是  gateway.MessageHandler 的实现：负责幂等落库、ACK 回执与在线推送。
type ChatService struct {
	sender      Sender
	store       store.MessageStore
	sf          singleflight.Group
	saveTimeout time.Duration
}

var _ gateway.MessageHandler = (*ChatService)(nil)

// NewChatService 创建 M2 聊天消息服务。
func NewChatService(sender Sender, st store.MessageStore) *ChatService {
	return &ChatService{
		sender:      sender,
		store:       st,
		saveTimeout: defaultSaveTimeout,
	}
}

// HandlePacket 校验私聊包，通过 singleflight 归并并发写入并完成幂等落库、首次推送与 ACK 回执。
func (s *ChatService) HandlePacket(ctx context.Context, fromUserID string, pkt protocol.Packet) {
	if pkt.Type != protocol.TypeChat {
		s.sender.SendToUser(fromUserID, protocol.Packet{Type: protocol.TypeError, MsgID: pkt.MsgID, Error: "unsupported_packet_type"})
		return
	}
	msgID := strings.TrimSpace(pkt.MsgID)
	if msgID == "" || len(msgID) > 64 {
		s.sender.SendToUser(fromUserID, protocol.Packet{Type: protocol.TypeError, MsgID: pkt.MsgID, Error: "missing_msg_id"})
		return
	}
	to := strings.TrimSpace(pkt.To)
	if to == "" {
		s.sender.SendToUser(fromUserID, protocol.Packet{Type: protocol.TypeError, MsgID: msgID, Error: "missing_to"})
		return
	}

	msg := store.Message{From: fromUserID, To: to, MsgID: msgID, Content: pkt.Content}
	// 长度前缀避免 ("a:b","c") 和 ("a","b:c") 撞键。
	key := fmt.Sprintf("%d:%s:%s", len(fromUserID), fromUserID, msgID)
	val, err, _ := s.sf.Do(key, func() (any, error) {
		return s.saveAndPush(ctx, msg)
	})
	if err != nil {
		s.sender.SendToUser(fromUserID, protocol.Packet{Type: protocol.TypeError, MsgID: msgID, Error: "store_error"})
		return
	}
	// 闭包只返回权威结果。领先请求也可能是冲突请求，等待者必须独立核对。
	saved := val.(store.SavedMessage)
	if saved.To != to || saved.Content != pkt.Content {
		s.sender.SendToUser(fromUserID, protocol.Packet{Type: protocol.TypeError, MsgID: msgID, Error: "msg_id_conflict"})
		return
	}
	s.sender.SendToUser(fromUserID, protocol.Packet{Type: protocol.TypeAck, MsgID: msgID, Seq: saved.Seq})
}

// saveAndPush 在一次归并内只对首次成功提交的消息尝试推送。
func (s *ChatService) saveAndPush(ctx context.Context, msg store.Message) (store.SavedMessage, error) {
	// 首个调用者断线不应取消其他等待者的写入，独立超时限制保存时间。
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.saveTimeout)
	defer cancel()
	saved, duplicated, err := s.store.SaveMessage(saveCtx, msg)
	if err != nil {
		return store.SavedMessage{}, err
	}
	if !duplicated {
		s.sender.SendToUser(saved.To, protocol.Packet{
			Type: protocol.TypeChat, MsgID: msg.MsgID, From: msg.From,
			To: saved.To, Content: saved.Content, Seq: saved.Seq,
		})
	}
	return saved, nil
}
