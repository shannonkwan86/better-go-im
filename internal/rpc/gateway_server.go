package rpc

import (
	"context"

	"go-im-v2/internal/gateway"
	imv1 "go-im-v2/internal/pb/imv1"
	"go-im-v2/internal/protocol"
)

// GatewayPushServer 实现内部 gRPC GatewayPushService，接收 Logic 下推的 notify。
type GatewayPushServer struct {
	imv1.UnimplementedGatewayPushServiceServer
	hub *gateway.Hub
}

func NewGatewayPushServer(hub *gateway.Hub) *GatewayPushServer {
	return &GatewayPushServer{hub: hub}
}

// PushNotify 将收件箱版本提示投递至本机在线连接；离线或队列满返回 delivered=false 且 gRPC 返回 OK。
func (s *GatewayPushServer) PushNotify(_ context.Context, req *imv1.PushNotifyRequest) (*imv1.PushNotifyResponse, error) {
	delivered := s.hub.SendToUser(req.GetUserId(), protocol.Packet{
		Type:      protocol.TypeNotify,
		LatestSeq: req.GetLatestSeq(),
	})
	return &imv1.PushNotifyResponse{Delivered: delivered}, nil
}

// KickUser 仅当本地连接的 conn_id 精确匹配时才踢下线，防跨机延迟指令误踢新连接。
func (s *GatewayPushServer) KickUser(_ context.Context, req *imv1.KickUserRequest) (*imv1.KickUserResponse, error) {
	reason := req.GetReason()
	if reason == "" {
		reason = "logged in from another gateway"
	}
	kicked := s.hub.KickUserByConnID(req.GetUserId(), req.GetConnId(), reason)
	return &imv1.KickUserResponse{Kicked: kicked}, nil
}
