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
