# M3.3 Gateway 与 Logic 独立进程拆分（gRPC）

**2026-12-22 · 已实现**　已完成单 `Gateway` 与单 `Logic` 的进程拆分与内部 gRPC 通信闭环，并在本地默认 MySQL 库通过 `go vet ./...`、`go test -race -count=1 ./...` 与双进程 `SIGTERM` 优雅停机验证；容器化编排（`Dockerfile` + `docker-compose`）、多 `Gateway`、Redis 在线路由与跨机踢人统一留待 M3.4，压测与性能优化留待 M4。

[架构选型 ADR-006](../adr/006-gateway-logic-split.md) · [面试复习](../interview/05-microservices-and-distributed.md) · [M3.2 通知与增量同步](m3-2-notify-pull.md)

## 1. 目标与边界

将原本运行在单进程 [cmd/server](../../cmd/server/main.go) 中的长连接接入层与业务持久化层拆分为两个独立进程：

- **`cmd/gateway`（薄接入层）**：负责客户端 WebSocket 长连接（`/ws`）、心跳保活、本地 `Hub` 管理、上行 `chat` 转发给 `Logic`，以及接收 `Logic` 下推的 `notify` 并投递给本地在线连接。**不直连 MySQL，不存业务正文与同步游标。**
- **`cmd/logic`（业务与存储层）**：负责消息校验、三层幂等落库、逐用户 `seq` 分配、MySQL 持久化、向 `Gateway` 发送 `notify`，以及对外提供离线/增量拉取接口 `GET /messages`。**不维持客户端 WebSocket 长连接。**

**本阶段不做的事（边界护栏）**：
- 不改 MySQL 表结构，继续复用 M3.1 迁移（`uk_sender_msg(from_user, msg_id)` 与 `uk_inbox_seq(to_user, inbox_seq)`）。
- 不引入 Redis、etcd、MQ、多 Gateway 路由表或跨机踢人（M3.4 再做）。
- 不改动客户端的 `GET /messages` 分页契约与同步状态机核心逻辑（仅在测试/客户端适配 `result_unknown` 错误码与双端口配置）。

## 2. 进程布局与配置

沿用 Monorepo（单 `go.mod`），新增两个进程入口，并保留 [cmd/server](../../cmd/server/main.go) 作为单进程对照与历史回归基准：

| 进程 | 对外端口（默认） | 内部 gRPC 端口（默认） | 关键环境变量 |
|---|---|---|---|
| `cmd/logic` | HTTP `:8080`（`GET /messages`） | gRPC `:9080`（`LogicService`） | `LOGIC_HTTP_ADDR`、`LOGIC_GRPC_ADDR`、`GATEWAY_GRPC_ADDR`、`IM_MYSQL_DSN` |
| `cmd/gateway` | WS `:8081`（`/ws`） | gRPC `:9081`（`GatewayPushService`） | `GATEWAY_WS_ADDR`、`GATEWAY_GRPC_ADDR`、`LOGIC_GRPC_ADDR` |

- `LOGIC_GRPC_ADDR` / `GATEWAY_GRPC_ADDR` 在 M3.3 使用环境变量静态配置。
- 内部 gRPC 端口仅在容器内网或本机回环互通，不暴露至公网。

## 3. 内部 gRPC 契约（Protobuf）

在 `proto/im/v1/im.proto` 定义两个内部服务（生成代码放入 `internal/pb/imv1`）：

### 3.1 `LogicService`（Gateway → Logic）

```protobuf
service LogicService {
  rpc SendMessage(SendMessageRequest) returns (SendMessageResponse);
}

message SendMessageRequest {
  string from_user = 1; // 由 Gateway 从已鉴权连接填充，忽略客户端伪造的 from
  string msg_id    = 2; // 发送者维度幂等键，1..64 字节
  string to_user   = 3;
  string content   = 4;
}

message SendMessageResponse {
  int64 seq = 1; // 接收方收件箱递增 seq
}
```

- **事务外异步通知**：`Logic` 在 MySQL 事务提交成功、且确认是首次写入（`!duplicated`）后，立刻给发件人返回成功 `seq`，同时将通知投递到全局有界 `chan`（固定 `N` 个 worker 协程池）异步调用 `GatewayPushService.PushNotify`。单次通知使用独立后台 `ctx` 派生短超时（默认 `1s`，不复用请求 `ctx`）。队列满时 `select ... default` 非阻塞丢弃并记日志/计数，绝不阻塞 ACK 返回，通知失败不回滚已提交消息，靠接收方 Notify-Pull 补齐。

### 3.2 `GatewayPushService`（Logic → Gateway）

```protobuf
service GatewayPushService {
  rpc PushNotify(PushNotifyRequest) returns (PushNotifyResponse);
}

message PushNotifyRequest {
  string user_id    = 1;
  int64  latest_seq = 2;
}

message PushNotifyResponse {
  bool delivered = 1; // 仅作可观测性反馈；false（离线/队列满）不是错误
}
```

- `Gateway` 收到 `PushNotify` 后，只调用本地 `Hub.SendToUser(user_id, {type:"notify", latest_seq})`；用户不在线或发送队列满返回 `delivered=false` 且 gRPC 返回 `OK`，不阻塞 `Logic`。

## 4. 错误分类、超时语义与三层幂等

### 4.1 gRPC 错误映射与 WS 回包规则

`Gateway` 调用 `LogicService.SendMessage` 必须携带 `context.WithTimeout`（默认 `3s`，可配置），并严格区分三类结果——**超时或断连绝不由 Gateway 自动重试**：

| 场景 | Logic 返回 gRPC Code | Gateway 回给客户端的 WS `Packet` | Gateway 是否自动重试 |
|---|---|---|---|
| 参数非法（缺 `msg_id`/`to` 或超长） | `InvalidArgument`（带具体错误原因） | `{type:"error", msg_id, error:"missing_msg_id" / "missing_to"}` | 否（明确业务失败） |
| `msg_id` 复用但 `to` 或 `content` 不一致 | `AlreadyExists` / `FailedPrecondition`（明确映射为冲突） | `{type:"error", msg_id, error:"msg_id_conflict"}` | 否（明确业务失败） |
| 未发送前即失败 / 明确落库失败（未提交） | `Internal` / `FailedPrecondition` | `{type:"error", msg_id, error:"store_error"}` | 否（明确失败） |
| 调用超时、连接断开、服务不可达、结果未知 | `DeadlineExceeded` / `Unavailable` / `Canceled` 等 | `{type:"error", msg_id, error:"result_unknown"}` | **否（绝不自动重试）** |
| 写入成功或合法幂等命中 | `OK`（返回 `seq`） | `{type:"ack", msg_id, seq}` | — |

- **客户端恢复协议**：当客户端收到 `error:"result_unknown"` 或 WS 断连而需要确认结果时，使用**相同的 `msg_id` 与完整的原始 `to`、`content`** 重新发送。

### 4.2 Logic 侧三层幂等防线

每一层职责独立，不能互相替代：

1. **数据库事务 + `(from_user, msg_id)` 唯一约束（正确性最终兜底）**
   - 复用表约束 `UNIQUE KEY uk_sender_msg (from_user, msg_id)`。
   - 同一发送者重复发送相同 `msg_id` 时，数据库层保证绝不生成第二条记录，并返回已存在的原始记录（含原 `inbox_seq`、`to_user`、`content`）。
2. **重复请求内容校验（防 `msg_id` 误用/篡改）**
   - 命中已存在记录后，必须逐字段比对 `saved.To == req.ToUser && saved.Content == req.Content`。
   - 一致：返回原 `seq`（合法重试，不重推 `notify`）。
   - 不一致：返回冲突错误（Gateway 映射为 `msg_id_conflict`），**绝不覆盖原消息**。
3. **`singleflight`（进程内并发降压优化）**
   - 仅用于归并同一 `Logic` 进程内并发到达的相同发送请求，减少无谓数据库事务与锁竞争。
   - Key 必须包含发送者与 `msg_id`，沿用长度前缀编码 `fmt.Sprintf("%d:%s:%s", len(fromUser), fromUser, msgID)` 防止拼接碰撞。
   - 闭包内使用 `context.WithoutCancel(ctx)` 配合独立写库超时，避免首个调用方断连取消其他等待者的写入；每个等待者拿到权威结果后仍独立核对内容冲突。
   - **明确边界**：`singleflight` 不能承担正确性（多实例或重启后失效），正确性始终由第 1、2 层保证。

## 5. 并发模型、满载保护与已知局限

### 5.1 Gateway 侧上行并发模型（每连接生产者-消费者）

- **结构**：每个 WebSocket 连接持有独立的 `chatCh`（有界队列，如容量 `16`）与 `1` 个 `sendWorker` 协程。
- **解耦心跳**：`readPump` 收到 `chat` 后非阻塞写入 `chatCh` 并立刻回到 `ReadMessage()`，保证 `Ping/Pong` 心跳保活不被下游 gRPC 延迟阻塞。
- **串行保序与隔离**：单连接内由 `sendWorker` 串行调用 `LogicService.SendMessage`（带单次 `3s` 超时），天然保住同连接正常发送的落库顺序，且单个发狂客户端不会抢占其他连接的 worker。
- **满载 Fast-Fail**：`select { case chatCh <- pkt: ... default: }` 队列满时绝不阻塞 `readPump`，立即给该连接回 `{type:"error", msg_id, error:"busy"}`。
- **退出清理**：连接断开关闭 `c.done` 时，`sendWorker` 监听 `c.done` 退出，不留僵尸协程。

### 5.2 Logic 侧下行通知模型（全局有界 Worker 池）

- **结构**：全局有界 `chan` + 固定 `N` 个 worker 协程消费并调用 `GatewayPushService.PushNotify`（每次独立 `1s` 超时）。
- **防关闭竞态**：用小锁 + `closed bool` 保护入队与关闭，防止优雅停机强停阶段向已关闭 `chan` 发送导致 `panic`。
- **满载策略**：队列满时非阻塞丢弃并记日志/计数，不反压核心写库与 ACK 链路。

### 5.3 已知局限与后续演进（M4 / 后续阶段）

1. **Gateway 出口无全局硬并发上限**：每连接 1 个 `sendWorker` 可防单连接发狂，但万级正常连接同秒并发仍可能压垮 `Logic`；后续可在出口加全局 semaphore 或在 `Logic` 加限流熔断。
2. **Logic 强杀/崩溃会丢失内存队列里的 `notify`**：仅影响实时性，不影响正确性（数据已入 MySQL，靠 Notify-Pull 补齐）；若需强保实时性再上 Outbox 或 MQ。
3. **极端超时并发重发仍可能乱序**：`msg1` 超时后客户端/重连并发重发 `msg1` 与 `msg2` 可能被 `msg2` 抢先落库；后续由客户端按 ACK 串行推进或服务端会话序号解决。
4. **每连接多占 1 个 goroutine 与小 buffer**：当前规模内存开销极小且代码最直白；压测真打痛后再演进为按 `user_id` 哈希分片的 worker 池。

## 6. 优雅停机与连接生命周期

两个进程均需监听 `SIGINT` / `SIGTERM` 并按顺序收尾（借鉴旧版 `go-im` 的停机实践）：

- **`cmd/gateway`**：停止接收新 WS/gRPC 请求 → `grpcServer.GracefulStop()`（带超时兜底 `Stop()`）→ 关闭本地所有 WS 连接（触发各连接 `sendWorker` 退出）→ 关闭到 `Logic` 的 gRPC Client 连接。
- **`cmd/logic`**：停止接收新 HTTP/gRPC 请求 → `httpServer.Shutdown` 与 `grpcServer.GracefulStop()`（等待在途 `SendMessage` 返回，带超时兜底）→ 关闭异步通知派发器（置 `closed` + `close(ch)`）→ `wg.Wait()` 带超时排空剩余通知，超时则 `cancel()` 立即打断在途 `PushNotify` RPC → 关闭 `Gateway` gRPC Client 与 MySQL 连接池。

## 7. 实施模块划分与验收清单

建议按以下 4 个独立逻辑模块依次实现并原子提交（每模块遵循 `AGENTS.md` 验收门禁）：

1. **模块 1：Protobuf 定义与代码生成**
   - 新增 `proto/im/v1/im.proto` 与生成的 `internal/pb/imv1`，更新 `go.mod`（引入 `google.golang.org/grpc` 与 `google.golang.org/protobuf`）。
2. **模块 2：Logic gRPC 服务与复用 `ChatService` 核心逻辑**
   - 抽离不依赖 `gateway.Hub` 的业务服务接口，实现 `LogicService`、三层幂等与错误码映射，以及调用 `GatewayPushService.PushNotify` 的远程 `Sender` 适配器。
   - 编写 `cmd/logic/main.go`（含优雅停机）。
3. **模块 3：Gateway gRPC 推送接收端与上行转发适配器**
   - 实现 `GatewayPushService`（转调本地 `Hub.SendToUser`）与基于 gRPC Client 的 `MessageHandler`（超时与错误码映射为 `ack` / `msg_id_conflict` / `store_error` / `result_unknown`，绝不自动重试）。
   - 编写 `cmd/gateway/main.go`（含优雅停机）。
4. **模块 4：跨进程测试与收口验证**
   - 补齐单元测试与跨进程集成测试，验证 `go vet ./...` 与 `go test -race -count=1 ./...`（容器化编排延后至 M3.4 与多网关一并落地）。

| 验收场景 | 可观察的验收结果 |
|---|---|
| 正常跨进程单聊 | 客户端经 `Gateway` WS 发消息 → gRPC 到 `Logic` 落库 → `Gateway` 收到 `PushNotify` 推给接收方 → 接收方从 `Logic` HTTP 拉取正文，三处 `seq` 一致 |
| `Gateway → Logic` 超时 | 注入 `Logic` 慢写入（超过调用超时但事务最终提交）：`Gateway` 返回 `result_unknown` 且**不自动重试**；客户端携相同 `msg_id` 与原始内容重发后，拿到原 `seq` 的成功 `ack`，MySQL 中仅 1 条记录 |
| 重复 `msg_id` 内容冲突 | 相同 `from_user + msg_id` 但改了 `to` 或 `content` 重发，返回 `msg_id_conflict`，原消息不被覆盖 |
| 并发重发降压 | 同一 `from_user + msg_id` 并发请求经 `singleflight` 归并，只产生一次有效写库与一次 `PushNotify` |
| `Logic → Gateway` 通知失败 | `Gateway` 不可达或用户离线时，`PushNotify` 失败不回滚 MySQL，发件人仍收到成功 `ack`，接收方重连或周期兜底靠 `GET /messages` 补齐 |
| 明确业务失败 | 缺 `msg_id` 或缺 `to` 直接返回对应错误码，不进入写库，不返回 `result_unknown` |
| 满载 Fast-Fail | 单连接 `chatCh` 打满时，`readPump` 不阻塞且返回 `busy`，心跳仍正常；`Logic` 通知队列打满时直接丢弃且不阻塞发件人 ACK |
| 优雅停机 | 发送 `SIGTERM` 后，两个进程按顺序排空并在超时内干净退出，关闭后入队不 panic，无 goroutine 泄漏与 `-race` 告警 |
