package gateway

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"go-im-v2/internal/protocol"

	"github.com/gorilla/websocket"
)

const (
	defaultWriteWait   = 10 * time.Second
	defaultPongWait    = 60 * time.Second
	defaultPingPeriod  = 25 * time.Second
	maxMessageSize     = 64 * 1024 // 64KB
	defaultSendBufSize = 256
	defaultChatBufSize = 16
)

// MessageHandler 隔离网关连接层与消息业务逻辑（“珍珠项链”边界）：
// M1 实现为单机 Hub 转发，M2 演进为先落 MySQL 再转发，M3 演进为跨网关路由，gateway 层无需重写。
type MessageHandler interface {
	HandlePacket(ctx context.Context, fromUserID string, pkt protocol.Packet)
}

// Client 表示一个已鉴权的 WebSocket 长连接。
// 遵循 gorilla/websocket 约束：1 个读协程 (readPump) + 1 个单写协程 (writePump)。
type Client struct {
	UserID  string
	ConnID  string
	conn    *websocket.Conn
	hub     *Hub
	handler MessageHandler

	sendCh    chan []byte          // 有界发送队列，保证 FIFO 顺序并用于背压检测
	chatCh    chan protocol.Packet // 每连接有界上行队列，解耦 readPump 心跳与下游 RPC
	kickCh    chan protocol.Packet // 缓冲为 1 的踢人通知通道，确保 Kick() 永不阻塞
	done      chan struct{}        // 关闭信号（由 closeOnce 保证只关闭一次）
	closeOnce sync.Once

	workerCtx    context.Context
	workerCancel context.CancelFunc
	workerWG     sync.WaitGroup

	writeWait  time.Duration
	pongWait   time.Duration
	pingPeriod time.Duration
}

func NewClient(userID string, conn *websocket.Conn, hub *Hub, handler MessageHandler, sendBufSize int) *Client {
	if sendBufSize <= 0 {
		sendBufSize = defaultSendBufSize
	}
	workerCtx, workerCancel := context.WithCancel(context.Background())
	return &Client{
		UserID:       userID,
		conn:         conn,
		hub:          hub,
		handler:      handler,
		sendCh:       make(chan []byte, sendBufSize),
		chatCh:       make(chan protocol.Packet, defaultChatBufSize),
		kickCh:       make(chan protocol.Packet, 1),
		done:         make(chan struct{}),
		workerCtx:    workerCtx,
		workerCancel: workerCancel,
		writeWait:    defaultWriteWait,
		pongWait:     defaultPongWait,
		pingPeriod:   defaultPingPeriod,
	}
}

// SetChatBufSize 在 Run() 前调整每连接上行队列容量（主要用于测试满载 Fast-Fail）。
func (c *Client) SetChatBufSize(size int) {
	if size > 0 {
		c.chatCh = make(chan protocol.Packet, size)
	}
}

// SetConnID 在 Run() 前设置连接唯一标识（M3.4 用于防误删路由与防误踢）。
func (c *Client) SetConnID(connID string) {
	c.ConnID = connID
}

// Run 启动写协程与上行串行消费协程，并在当前协程阻塞运行读循环，直到连接关闭且 worker 退出。
func (c *Client) Run() {
	go c.writePump()
	if c.handler != nil {
		c.workerWG.Add(1)
		go c.sendWorker()
	}
	c.readPump()
	c.workerWG.Wait()
}

// Enqueue 将消息非阻塞放入发送队列。
// 若队列已满（慢客户端背压），采用 Fast-Fail 直接关闭连接并返 false，绝不阻塞调用方。
func (c *Client) Enqueue(pkt protocol.Packet) bool {
	data, err := json.Marshal(pkt)
	if err != nil {
		return false
	}

	// 先检查连接是否已关闭，避免 select 在 done 与 sendCh 同时就绪时随机选中 sendCh。
	select {
	case <-c.done:
		return false
	default:
	}

	select {
	case <-c.done:
		return false
	case c.sendCh <- data:
		return true
	default:
		// Fast-Fail：发送队列打满，直接踢断慢连接释放资源
		c.Close()
		return false
	}
}

// Kick 通知写协程向客户端下发被踢提示并关闭连接。
func (c *Client) Kick(reason string) {
	pkt := protocol.Packet{
		Type:  protocol.TypeKicked,
		Error: reason,
	}
	select {
	case <-c.done:
		return
	case c.kickCh <- pkt:
	default:
	}
}

// Close 幂等关闭连接与退出信号，可被多协程安全重复调用。
func (c *Client) Close() {
	c.closeOnce.Do(func() {
		c.workerCancel()
		close(c.done)
		_ = c.conn.Close()
	})
}

// readPump 负责从 WebSocket 持续读取消息帧并交给 MessageHandler 处理。
func (c *Client) readPump() {
	defer func() {
		c.hub.Unregister(c)
		c.Close()
	}()

	c.conn.SetReadLimit(maxMessageSize)
	_ = c.conn.SetReadDeadline(time.Now().Add(c.pongWait))
	// 收到客户端对 Ping 的 Pong 回复时，刷新读超时（保活）
	c.conn.SetPongHandler(func(string) error {
		return c.conn.SetReadDeadline(time.Now().Add(c.pongWait))
	})

	for {
		_, raw, err := c.conn.ReadMessage()
		if err != nil {
			return
		}

		var pkt protocol.Packet
		if err := json.Unmarshal(raw, &pkt); err != nil {
			c.Enqueue(protocol.Packet{
				Type:  protocol.TypeError,
				Error: "invalid_packet",
			})
			continue
		}

		if pkt.Type == protocol.TypePing {
			c.Enqueue(protocol.Packet{Type: protocol.TypePong})
			continue
		}

		// 安全规则：强制使用服务端鉴权后的 UserID，防止客户端伪造发送者
		pkt.From = c.UserID

		if c.handler != nil {
			select {
			case <-c.done:
				return
			case c.chatCh <- pkt:
			default:
				// 满载 Fast-Fail：绝不阻塞 readPump，保住 Ping/Pong 心跳保活
				c.Enqueue(protocol.Packet{
					Type:  protocol.TypeError,
					MsgID: pkt.MsgID,
					Error: "busy",
				})
			}
		}
	}
}

// sendWorker 单连接内串行消费上行消息，保序并隔离慢请求，随连接关闭退出。
func (c *Client) sendWorker() {
	defer c.workerWG.Done()
	for {
		select {
		case <-c.done:
			return
		default:
		}
		select {
		case <-c.done:
			return
		case pkt := <-c.chatCh:
			c.handler.HandlePacket(c.workerCtx, c.UserID, pkt)
		}
	}
}

// writePump 是唯一允许调用 c.conn.WriteMessage 的协程（单写协程模型）。
func (c *Client) writePump() {
	ticker := time.NewTicker(c.pingPeriod)
	defer func() {
		ticker.Stop()
		c.Close()
	}()

	for {
		select {
		case pkt := <-c.kickCh:
			if data, err := json.Marshal(pkt); err == nil {
				_ = c.conn.SetWriteDeadline(time.Now().Add(c.writeWait))
				_ = c.conn.WriteMessage(websocket.TextMessage, data)
			}
			_ = c.conn.SetWriteDeadline(time.Now().Add(c.writeWait))
			_ = c.conn.WriteMessage(
				websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, pkt.Error),
			)
			return

		case data := <-c.sendCh:
			_ = c.conn.SetWriteDeadline(time.Now().Add(c.writeWait))
			if err := c.conn.WriteMessage(websocket.TextMessage, data); err != nil {
				return
			}

		case <-ticker.C:
			// 定时发 WebSocket 控制帧 Ping 探测客户端存活
			_ = c.conn.SetWriteDeadline(time.Now().Add(c.writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}

		case <-c.done:
			_ = c.conn.SetWriteDeadline(time.Now().Add(c.writeWait))
			_ = c.conn.WriteMessage(
				websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
			)
			return
		}
	}
}
