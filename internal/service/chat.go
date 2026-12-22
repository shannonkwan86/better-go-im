package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"golang.org/x/sync/singleflight"

	"go-im-v2/internal/gateway"
	"go-im-v2/internal/protocol"
	"go-im-v2/internal/store"
)

const defaultSaveTimeout = 3 * time.Second

// 领域哨兵错误，供 WS 协议层与 gRPC 服务层共享同一套错误语义。
var (
	ErrMissingMsgID  = errors.New("missing_msg_id")
	ErrMissingTo     = errors.New("missing_to")
	ErrMsgIDConflict = errors.New("msg_id_conflict")
	ErrStore         = errors.New("store_error")
)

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

// SendMessage 校验私聊消息，通过 singleflight 归并并发写入并完成三层幂等落库与首次通知。
func (s *ChatService) SendMessage(ctx context.Context, fromUserID, msgID, toUser, content string) (int64, error) {
	msgID = strings.TrimSpace(msgID)
	if msgID == "" || len(msgID) > 64 {
		return 0, ErrMissingMsgID
	}
	to := strings.TrimSpace(toUser)
	if to == "" {
		return 0, ErrMissingTo
	}

	msg := store.Message{From: fromUserID, To: to, MsgID: msgID, Content: content}
	// 长度前缀避免 ("a:b","c") 和 ("a","b:c") 撞键。
	key := fmt.Sprintf("%d:%s:%s", len(fromUserID), fromUserID, msgID)
	val, err, _ := s.sf.Do(key, func() (any, error) {
		return s.saveAndPush(ctx, msg)
	})
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrStore, err)
	}
	// 闭包只返回权威结果。领先请求也可能是冲突请求，等待者必须独立核对。
	saved := val.(store.SavedMessage)
	if saved.To != to || saved.Content != content {
		return 0, ErrMsgIDConflict
	}
	return saved.Seq, nil
}

// HandlePacket 兼容单进程模式：校验私聊包并向发送方回写 ACK 或错误帧。
func (s *ChatService) HandlePacket(ctx context.Context, fromUserID string, pkt protocol.Packet) {
	if pkt.Type != protocol.TypeChat {
		s.sender.SendToUser(fromUserID, protocol.Packet{Type: protocol.TypeError, MsgID: pkt.MsgID, Error: "unsupported_packet_type"})
		return
	}
	seq, err := s.SendMessage(ctx, fromUserID, pkt.MsgID, pkt.To, pkt.Content)
	if err != nil {
		msgID := strings.TrimSpace(pkt.MsgID)
		if errors.Is(err, ErrMissingMsgID) {
			msgID = pkt.MsgID
		}
		s.sender.SendToUser(fromUserID, protocol.Packet{Type: protocol.TypeError, MsgID: msgID, Error: errorCodeOf(err)})
		return
	}
	s.sender.SendToUser(fromUserID, protocol.Packet{Type: protocol.TypeAck, MsgID: strings.TrimSpace(pkt.MsgID), Seq: seq})
}

func errorCodeOf(err error) string {
	switch {
	case errors.Is(err, ErrMissingMsgID):
		return ErrMissingMsgID.Error()
	case errors.Is(err, ErrMissingTo):
		return ErrMissingTo.Error()
	case errors.Is(err, ErrMsgIDConflict):
		return ErrMsgIDConflict.Error()
	default:
		return ErrStore.Error()
	}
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
	if !duplicated && s.sender != nil {
		s.sender.SendToUser(saved.To, protocol.Packet{
			Type:      protocol.TypeNotify,
			LatestSeq: saved.Seq,
		})
	}
	return saved, nil
}
