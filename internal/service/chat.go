package service

import (
	"context"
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

// ChatService 是 M2 阶段 gateway.MessageHandler 的实现：负责幂等落库、ACK 回执与在线推送。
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
	if strings.TrimSpace(pkt.To) == "" {
		s.sender.SendToUser(fromUserID, protocol.Packet{Type: protocol.TypeError, MsgID: msgID, Error: "missing_to"})
		return
	}

	val, err, _ := s.sf.Do(msgID, func() (any, error) {
		saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.saveTimeout)
		defer cancel()

		seq, duplicated, saveErr := s.store.SaveMessage(saveCtx, store.Message{
			MsgID:   msgID,
			From:    fromUserID,
			To:      pkt.To,
			Content: pkt.Content,
		})
		if saveErr != nil {
			return nil, saveErr
		}
		if !duplicated {
			out := pkt
			out.MsgID = msgID
			out.From = fromUserID
			out.Seq = seq
			s.sender.SendToUser(pkt.To, out)
		}
		return seq, nil
	})
	if err != nil {
		s.sender.SendToUser(fromUserID, protocol.Packet{Type: protocol.TypeError, MsgID: msgID, Error: "store_error"})
		return
	}
	s.sender.SendToUser(fromUserID, protocol.Packet{Type: protocol.TypeAck, MsgID: msgID, Seq: val.(int64)})
}
