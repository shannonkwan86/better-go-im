# M2 Spec：MySQL 消息落库与离线补拉

- **里程碑**：M2（MySQL Persistence & Offline Sync）
- **状态**：已定稿，待实现
- **前置依赖**：M1（`v0.1-m1` 单机 WebSocket 网关）

---

## 1. 意图（Intent）与非目标（Non-Goals）

### Intent
在不改动 M1 `internal/gateway` 网关核心代码的前提下，为 `go-im-v2` 引入 MySQL 消息持久化与离线补拉闭环：
1. 每条私聊消息先幂等落库再推送，保证消息“不丢不重”、全局有序；
2. 结合单机 `singleflight` 归并与 MySQL 唯一索引 `1062` 兜底，防御弱网重发与高并发重复写入；
3. 提供无状态 HTTP 游标分页接口供客户端上线/重连后追平消息空洞，与 WebSocket 实时下行通道物理隔离。

### Non-Goals（M2 明确不做）
- 不引入 Redis（跨节点 `SET NX EX` 前置去重与多网关路由留到 M3）
- 不做群聊、不做读扩散/写扩散拆分、不做分库分表
- 不引入重量级 ORM（直接使用标准库 `database/sql` + `go-sql-driver/mysql`）

---

## 2. 模块边界与目录结构

```text
go-im-v2/
├── cmd/server/main.go             # 组装 MySQL Store、M2 ChatService、/ws 与 /messages
├── migrations/
│   └── 001_create_messages.sql    # messages 表 DDL（聚簇主键 id + uk_msg_id + idx_to_id）
└── internal/
    ├── protocol/packet.go         # 扩展 TypeAck 与 Seq 字段（向后兼容 M1）
    ├── gateway/                   # M1 网关层零改动（复用 MessageHandler 接口）
    ├── store/
    │   ├── store.go               # Message 领域模型与 MessageStore 接口
    │   └── mysql.go               # database/sql 实现（连接池、1062 幂等、游标查询）
    └── service/
        ├── chat.go                # M2 gateway.MessageHandler（singleflight + 落库 + ACK + 推送）
        └── sync_http.go           # GET /messages 离线游标补拉 HTTP Handler
```

### 核心隔离接口（`internal/store/store.go`）

```go
type Message struct {
	Seq       int64     `json:"seq"`
	MsgID     string    `json:"msg_id"`
	From      string    `json:"from"`
	To        string    `json:"to"`
	Content   string    `json:"content"`
	CreatedAt time.Time `json:"created_at"`
}

type MessageStore interface {
	// SaveMessage 幂等写入消息：
	// - 首次写入成功：返回 (seq, false, nil)
	// - 触发 MySQL 1062 唯一键冲突：查出原记录 seq 并返回 (seq, true, nil)
	SaveMessage(ctx context.Context, msg Message) (seq int64, duplicated bool, err error)

	// ListOfflineMessages 按 id 升序游标拉取 toUser 在 afterSeq 之后的消息，最多 limit 条。
	ListOfflineMessages(ctx context.Context, toUser string, afterSeq int64, limit int) ([]Message, error)
}
```

---

## 3. 数据库表结构（`migrations/001_create_messages.sql`）

```sql
CREATE TABLE IF NOT EXISTS messages (
    id         BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    msg_id     VARCHAR(64)     NOT NULL,
    from_user  VARCHAR(64)     NOT NULL,
    to_user    VARCHAR(64)     NOT NULL,
    content    TEXT            NOT NULL,
    created_at TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uk_msg_id (msg_id),
    KEY idx_to_id (to_user, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
```

### 索引设计说明
1. **`PRIMARY KEY (id)`**：单调自增主键，直接作为 M2 全局有序游标 `seq`，聚簇索引尾部追加无页分裂。
2. **`UNIQUE KEY uk_msg_id (msg_id)`**：幂等去重的最终原子防线；契约上推荐客户端使用 **UUIDv7** 生成 `msg_id`（前 48 位毫秒时间戳递增），大幅减少二级唯一索引的 B+ 树页分裂。
3. **`KEY idx_to_id (to_user, id)`**：精准支撑 `WHERE to_user = ? AND id > ? ORDER BY id ASC LIMIT ?` 游标分页范围扫描，避免 `OFFSET` 深翻页退化。

---

## 4. 协议与接口规约

### 4.1 WebSocket 协议扩展（`internal/protocol/packet.go`）

- 新增包类型常量：`TypeAck = "ack"`
- `Packet` 新增字段：`Seq int64 \`json:"seq,omitempty"\``

消息发送闭环：
1. 客户端发 `type: "chat"` **必须**携带非空 `msg_id`（长度 ≤ 64）与非空 `to`；缺失时回 `type: "error"`（`missing_msg_id` / `missing_to`）。
2. 服务端落库成功后，给发送方回 `type: "ack"`（携带 `msg_id` 与服务端分配的 `seq`）：
   ```json
   {"type": "ack", "msg_id": "0195...", "seq": 101}
   ```
3. 首次落库成功时，服务端将带 `seq` 的 `chat` 包尝试通过 `Hub.SendToUser(to, pkt)` 推送给接收方；若接收方不在线，**不再报 `user_offline` 错误**（消息已安全落库，等待上线补拉）。
4. 若落库触发 `1062` 唯一键冲突（重复发送），查出原 `seq` 后**依然给发送方回 `ack`**（让客户端停止重试），但**绝不重复推送给接收方**。
5. 若写库超时或底层异常，回 `type: "error", error: "store_error"`。

### 4.2 离线补拉 HTTP 接口

- **请求**：`GET /messages?user_id=bob&after_seq=100&limit=50`
- **参数防御性校验**：
  - `user_id`：必填且去空格后非空，否则返回 `400 Bad Request`；
  - `after_seq`：可选，默认 `0`；非法整数或 `< 0` 返回 `400 Bad Request`；
  - `limit`：可选，默认 `50`；非法整数返回 `400`；`<= 0` 回退为 `50`；`> 100` 强制钳制为 `100`。
- **响应（`200 OK`）**：
  ```json
  {
    "messages": [
      {"seq": 101, "msg_id": "0195...", "from": "alice", "to": "bob", "content": "hello", "created_at": "..."}
    ],
    "next_seq": 101,
    "has_more": false
  }
  ```
- **`has_more` 精准判断**：内部向 `MessageStore` 请求 `limit + 1` 条记录；若查回 `> limit` 条，说明还有下一页（截断为前 `limit` 条并置 `has_more = true`），避免额外执行一次 `COUNT(*)`。

---

## 5. 防御性工程细节

1. **单机 `singleflight` 并发归并与防重推**：
   - 同一瞬间多个协程携带相同 `msg_id` 打入网关时，由 `singleflight.Group` 归并为 1 次 MySQL 写入；
   - **防连坐取消**：`singleflight.Do` 回调内部使用 `context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)`，避免单个客户端提前断开取消 `ctx` 导致其他共享等待方一起失败；
   - **防重复推送**：在线推送动作在 `singleflight.Do` 回调内仅当 `duplicated == false` 时执行一次（因为 `singleflight.Do` 返回的 `shared` 对包括首个调用者在内的所有并发等待者均为 `true`，不能仅凭 `!shared` 判断）。
2. **`database/sql` 连接池保护**：
   - `SetMaxOpenConns(25)`、`SetMaxIdleConns(10)`、`SetConnMaxLifetime(5 * time.Minute)`，防止突发流量打爆 MySQL 连接数或复用已失效半开连接。
3. **补拉与实时推竞态约定**：
   - 客户端断线重连遵循“先建 WS 连接 → 再循环调 `GET /messages` 追平”的顺序，客户端按 `seq` 去重排序，确保“至少一次送达、展示不重不漏”。

---

## 6. 验收标准（Acceptance Criteria）

全部测试必须通过 **`go vet ./...`** 与 **`go test -race ./...`**：

1. **正常私聊落库与 ACK**：Alice 给在线 Bob 发消息，Alice 收到 `ack(msg_id, seq > 0)`，Bob 收到带相同 `seq` 的 `chat` 包。
2. **离线落库与 HTTP 游标分页补拉**：Alice 给离线 Bob 连续发 5 条消息，均收到递增 `seq` 的 `ack`（不报 `user_offline`）；随后按 `limit=2` 循环调 `GET /messages`，完整追平全部 5 条，验证 `next_seq` 与 `has_more` 准确。
3. **串行重发幂等**：Alice 用同一 `msg_id` 连续发 2 次，MySQL 仅存 1 条，两次均收到相同 `seq` 的 `ack`，在线 Bob 只收到 1 次推送。
4. **高并发同 `msg_id` 压测（50~100 并发）**：多协程并发调用相同 `msg_id` 写入，`-race` 零竞争，MySQL 仅存 1 条，全部返回相同 `seq`，在线 Bob 仅收到 1 次推送。
5. **边界与参数防御**：缺失 `msg_id` 返回 `missing_msg_id`；`GET /messages` 拦截空 `user_id`、负数 `after_seq`，并将超大 `limit` 钳制到 `100`。
