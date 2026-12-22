package gateway

import (
	"net/http"
	"strings"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
	CheckOrigin:     func(r *http.Request) bool { return true }, // M1 本地调试放行跨域
}

// NewWSHandler 返回处理 /ws 建连请求的 HTTP Handler：
// 1. 校验 user_id；2. 将 HTTP 升级为 WebSocket；3. 注册到 Hub 并启动读写循环。
func NewWSHandler(hub *Hub, handler MessageHandler) http.HandlerFunc {
	return NewWSHandlerWithChatBuf(hub, handler, defaultChatBufSize)
}

// NewWSHandlerWithChatBuf 允许指定每连接上行队列容量，便于测试满载 Fast-Fail。
func NewWSHandlerWithChatBuf(hub *Hub, handler MessageHandler, chatBufSize int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		userID := strings.TrimSpace(r.URL.Query().Get("user_id"))
		if userID == "" {
			http.Error(w, "missing user_id", http.StatusBadRequest)
			return
		}

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		client := NewClient(userID, conn, hub, handler, defaultSendBufSize)
		client.SetChatBufSize(chatBufSize)
		hub.Register(client)
		client.Run()
	}
}
