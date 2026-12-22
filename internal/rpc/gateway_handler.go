package rpc

import (
	"context"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go-im-v2/internal/gateway"
	imv1 "go-im-v2/internal/pb/imv1"
	"go-im-v2/internal/protocol"
)

const defaultSendRPCTimeout = 3 * time.Second

// GatewayHandler 实现 gateway.MessageHandler：将上行 WS chat 包通过 gRPC 转发至 Logic。
// 超时或连接断开时返回 result_unknown，绝不自动重试。
type GatewayHandler struct {
	hub        *gateway.Hub
	client     imv1.LogicServiceClient
	rpcTimeout time.Duration
}

var _ gateway.MessageHandler = (*GatewayHandler)(nil)

func NewGatewayHandler(hub *gateway.Hub, client imv1.LogicServiceClient, rpcTimeout time.Duration) *GatewayHandler {
	if rpcTimeout <= 0 {
		rpcTimeout = defaultSendRPCTimeout
	}
	return &GatewayHandler{
		hub:        hub,
		client:     client,
		rpcTimeout: rpcTimeout,
	}
}

// HandlePacket 转发上行消息并按 M3.3 错误分类映射 WS 回包（不自动重试）。
func (h *GatewayHandler) HandlePacket(ctx context.Context, fromUserID string, pkt protocol.Packet) {
	if pkt.Type != protocol.TypeChat {
		h.hub.SendToUser(fromUserID, protocol.Packet{
			Type:  protocol.TypeError,
			MsgID: pkt.MsgID,
			Error: "unsupported_packet_type",
		})
		return
	}

	callCtx, cancel := context.WithTimeout(ctx, h.rpcTimeout)
	defer cancel()

	resp, err := h.client.SendMessage(callCtx, &imv1.SendMessageRequest{
		FromUser: fromUserID,
		MsgId:    pkt.MsgID,
		ToUser:   pkt.To,
		Content:  pkt.Content,
	})
	if err != nil {
		h.hub.SendToUser(fromUserID, protocol.Packet{
			Type:  protocol.TypeError,
			MsgID: strings.TrimSpace(pkt.MsgID),
			Error: mapGRPCErrorToWS(err),
		})
		return
	}

	h.hub.SendToUser(fromUserID, protocol.Packet{
		Type:  protocol.TypeAck,
		MsgID: strings.TrimSpace(pkt.MsgID),
		Seq:   resp.GetSeq(),
	})
}

// mapGRPCErrorToWS 严格区分明确业务失败、明确存储失败与结果未知（超时/断连）。
func mapGRPCErrorToWS(err error) string {
	st, ok := status.FromError(err)
	if !ok {
		return "result_unknown"
	}
	switch st.Code() {
	case codes.InvalidArgument:
		if msg := strings.TrimSpace(st.Message()); msg != "" {
			return msg
		}
		return "invalid_argument"
	case codes.AlreadyExists:
		return "msg_id_conflict"
	case codes.Internal, codes.FailedPrecondition:
		return "store_error"
	default:
		// DeadlineExceeded / Unavailable / Canceled / Unknown 等均视为结果未知
		return "result_unknown"
	}
}
