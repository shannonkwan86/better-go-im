package rpc

import (
	"errors"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	imv1 "go-im-v2/internal/pb/imv1"
)

var errPoolClosed = errors.New("gateway client pool closed")

// GatewayClientPool 极简按 grpc_addr 缓存的 gRPC 连接池，供 Logic 直推与 Gateway 跨机互踢共用。
type GatewayClientPool struct {
	mu     sync.RWMutex
	conns  map[string]*grpc.ClientConn
	closed bool
}

func NewGatewayClientPool() *GatewayClientPool {
	return &GatewayClientPool{
		conns: make(map[string]*grpc.ClientConn),
	}
}

// Get 获取指定网关地址的 GatewayPushServiceClient（热路径 RLock 命中，未命中再加写锁建连）。
func (p *GatewayClientPool) Get(addr string) (imv1.GatewayPushServiceClient, error) {
	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return nil, errPoolClosed
	}
	conn, ok := p.conns[addr]
	p.mu.RUnlock()
	if ok {
		return imv1.NewGatewayPushServiceClient(conn), nil
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, errPoolClosed
	}
	if conn, ok = p.conns[addr]; ok {
		return imv1.NewGatewayPushServiceClient(conn), nil
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	p.conns[addr] = conn
	return imv1.NewGatewayPushServiceClient(conn), nil
}

// CloseAll 关闭连接池中缓存的所有 gRPC 客户端连接（用于优雅停机）。
func (p *GatewayClientPool) CloseAll() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	snapshot := make([]*grpc.ClientConn, 0, len(p.conns))
	for _, conn := range p.conns {
		snapshot = append(snapshot, conn)
	}
	clear(p.conns)
	p.mu.Unlock()

	for _, conn := range snapshot {
		_ = conn.Close()
	}
}
