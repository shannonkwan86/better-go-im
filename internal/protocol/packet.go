package protocol

const (
	TypeChat   = "chat"
	TypeAck    = "ack"
	TypeNotify = "notify"
	TypePing   = "ping"
	TypePong   = "pong"
	TypeKicked = "kicked"
	TypeError  = "error"
)

// Packet 是客户端与网关之间通过 WebSocket 互发的 JSON 消息结构。
// 注意：From 字段在服务端收到后必须强制覆盖为当前连接鉴权后的 userID，防止客户端伪造发送者。
type Packet struct {
	Type      string `json:"type"`
	Seq       int64  `json:"seq,omitempty"`
	LatestSeq int64  `json:"latest_seq,omitempty"`
	MsgID     string `json:"msg_id,omitempty"`
	From      string `json:"from,omitempty"`
	To        string `json:"to,omitempty"`
	Content   string `json:"content,omitempty"`
	Error     string `json:"error,omitempty"`
}
