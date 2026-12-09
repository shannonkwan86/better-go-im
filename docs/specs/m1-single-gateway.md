# M1 Spec：纯单机 WebSocket IM 网关

- **里程碑**：M1（Single-Node Gateway）
- **状态**：已定稿，待实现

---

## 1. 意图（Intent）与非目标（Non-Goals）

### Intent
构建一台干净、并发安全的单机 WebSocket IM 网关，支持多用户通过 `/ws` 建连上线、一对一私聊实时转发、心跳保活，并明确处理重复登录与慢客户端背压两个核心边界。同时通过极简接口隔离“连接管理”与“消息处理”，确保 M2（MySQL 落库）和 M3（多网关路由）演进时网关层无需重写。

### Non-Goals（M1 明确不做）
- 不接入 MySQL / Redis（无消息持久化、无离线补拉、无跨网关路由）
- 不做群聊、不做复杂 JWT 鉴权（M1 通过 query 参数 `?user_id=alice` 识别身份即可）
- 不引入 Gin、Prometheus 等外围依赖（仅用 Go 标准库 `net/http` + `gorilla/websocket`）

---

## 2. 模块边界与目录结构

```text
go-im-v2/
├── cmd/server/main.go          # 组装 HTTP 入口 (/ws)、Hub 与 M1 单机转发处理器
└── internal/
    ├── protocol/packet.go      # 协议包结构体与常量定义
    └── gateway/
        ├── hub.go              # 本机连接表 (sync.RWMutex + map[userID]*Client)
        ├── client.go           # 单个长连接 (readPump + writePump + 有界 sendCh + 心跳)
        └── server.go           # HTTP -> WebSocket 升级与参数校验
```

### 为 M2/M3 预留的唯一扩展接口（“珍珠项链”边界）

网关层 `Client` 收到业务包后，不直接写死路由/落库逻辑，而是交给一个极简接口：

```go
type MessageHandler interface {
    HandlePacket(ctx context.Context, fromUserID string, pkt protocol.Packet)
}
```

- **M1 实现**：直接调用本机 `Hub.SendToUser(pkt.To, pkt)`；若目标不在线，回传 `error` 包。
- **M2 演进**：替换为“先写 MySQL 幂等落库，再调 `Hub.SendToUser`”，`gateway` 层无需改动。
- **M3 演进**：替换为“落库 → 查 Redis Session → 本机直推或发 Redis Stream”，`gateway` 层基本不动。

---

## 3. 协议格式（JSON）

```json
{
  "type": "chat",
  "msg_id": "m-1001",
  "from": "alice",
  "to": "bob",
  "content": "hello",
  "error": ""
}
```

| 字段 | 说明 |
| :--- | :--- |
| `type` | 包类型：`chat`（聊天）、`ping` / `pong`（应用层心跳，可选）、`kicked`（重复登录被踢通知）、`error`（错误提示） |
| `msg_id` | 消息唯一 ID（M1 透传，M2 用于 MySQL 唯一索引幂等） |
| `from` | 发送方 `user_id`（**安全规则**：服务端收到后必须强制覆盖为当前连接鉴权后的 `client.UserID`，不可信客户端传入值） |
| `to` | 接收方 `user_id` |
| `content` | 消息正文 |
| `error` | 错误码（仅 `type == "error"` 时非空，如 `invalid_packet`、`user_offline`） |

---

## 4. 核心并发模型与边界行为

1. **单连接双协程模型（`Client`）**：
   - 1 个读协程（`readPump`）循环读客户端消息帧并交给 `MessageHandler`；
   - 1 个单写协程（`writePump`）独占底层 `conn.WriteMessage`，从有界队列 `sendCh chan []byte`（例如容量 256）顺序取包发出，规避 `gorilla/websocket` 并发写 panic 与消息乱序。
2. **重复登录（同 `user_id` 新连接上线）**：
   - 在 `Hub.Register` 的写锁临界区内原子完成“查旧连接 → 替换为新连接”；
   - 释放锁后，向旧连接发送 `type: "kicked"` 通知（或关闭帧）并关闭旧连接；
   - 旧连接触发 `Unregister` 时必须校验 `h.clients[userID] == oldClient`，**绝不能误删新连接**。
3. **慢客户端背压（`sendCh` 队列满）**：
   - `Enqueue` 必须非阻塞（`select { case c.sendCh <- data: default: ... }`）；
   - 队列满时采用 **Fast-Fail**：直接触发关闭该慢连接并清理，防止拖垮发送方（M2 接入 MySQL 后由客户端重连按 `lastSeq` 补拉）。
4. **心跳保活（WebSocket 控制帧）**：
   - 服务端定时发送 WebSocket Ping（如每 25s），并在 `SetPongHandler` 中刷新读超时（如 60s）；超时未收到 Pong 自动断开连接并注销。

---

## 5. 验收标准（Acceptance Criteria）

全部测试必须通过 **`go test -race ./...`**（开启数据竞争检测）：

1. **基本私聊**：Alice 和 Bob 同时连上 `/ws`，Alice 给 Bob 发消息，Bob 准确收到且 `from` 强制为 `alice`。
2. **目标不在线**：Alice 给不在线的 Charlie 发消息，Alice 收到 `type: "error"` 提示，服务端不崩溃。
3. **重复登录踢旧**：Alice 用连接 A 登录，再用连接 B 登录，连接 A 被关闭，且 `Hub` 里保留的是连接 B（连接 A 退出时不能误删连接 B）。
4. **慢客户端背压不阻塞**：构造不读消息的慢客户端，持续往其发消息超过 `sendCh` 容量，发送方不阻塞且慢客户端被快速关闭清理。
5. **并发安全**：多协程并发建连、互发消息、随机断开，`-race` 下零数据竞争、无 panic、无明显 goroutine 泄漏。
