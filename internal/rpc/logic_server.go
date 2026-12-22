package rpc

import (
	"context"
	"errors"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	imv1 "go-im-v2/internal/pb/imv1"
	"go-im-v2/internal/service"
)

// LogicServer 实现内部 gRPC LogicService，复用 ChatService 的三层幂等与落库逻辑。
type LogicServer struct {
	imv1.UnimplementedLogicServiceServer
	chatSvc *service.ChatService
}

func NewLogicServer(chatSvc *service.ChatService) *LogicServer {
	return &LogicServer{chatSvc: chatSvc}
}

// SendMessage 处理来自 Gateway 的上行私聊请求，并将领域错误映射为明确的 gRPC 状态码。
func (s *LogicServer) SendMessage(ctx context.Context, req *imv1.SendMessageRequest) (*imv1.SendMessageResponse, error) {
	fromUser := strings.TrimSpace(req.GetFromUser())
	if fromUser == "" {
		return nil, status.Error(codes.InvalidArgument, "missing_from")
	}

	seq, err := s.chatSvc.SendMessage(ctx, fromUser, req.GetMsgId(), req.GetToUser(), req.GetContent())
	if err != nil {
		return nil, mapLogicError(err)
	}
	return &imv1.SendMessageResponse{Seq: seq}, nil
}

func mapLogicError(err error) error {
	switch {
	case errors.Is(err, service.ErrMissingMsgID):
		return status.Error(codes.InvalidArgument, service.ErrMissingMsgID.Error())
	case errors.Is(err, service.ErrMissingTo):
		return status.Error(codes.InvalidArgument, service.ErrMissingTo.Error())
	case errors.Is(err, service.ErrMsgIDConflict):
		return status.Error(codes.AlreadyExists, service.ErrMsgIDConflict.Error())
	default:
		return status.Error(codes.Internal, service.ErrStore.Error())
	}
}
