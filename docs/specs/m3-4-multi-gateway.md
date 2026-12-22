# M3.4 多网关分布式路由、直推与接入调度

**2026-12-22 · 已实现**　已完成 **2+ `Gateway` + 1 `Logic` + 1 Redis** 的真实分布式闭环，并通过 `go vet ./...`、`go test -race -count=1 ./...` 与真实三进程 `SIGTERM` 先摘除优雅停机验证；压测与性能优化留待 M4。

[架构选型 ADR-007](../adr/007-multi-gateway-redis-routing.md) · [前置规约 M3.3](m3-3-gateway-logic-split.md) · [面试复习](../interview/05-microservices-and-distributed.md)

## 1. 目标与边界

- **多网关水平扩容**：同时运行多个 `cmd/gateway`（如 `gw-1`、`gw-2`），共享同一套 `cmd/logic`、MySQL 与 Redis。
- **跨网关精准推送**：Alice 连 `gw-1`、Bob 连 `gw-2`，消息落库后 `Logic` 查 Redis 拿到 Bob 所在 `grpc_addr`，通过 gRPC 直推 `gw-2` 下发 `notify`，Bob 走 `GET /messages` 拉取正文。
- **单端登录跨机互踢**：同一用户在 `gw-2` 新建连接时，原子切换路由并尽力而为踢掉 `gw-1` 上的旧连接（按 `conn_id` 精确校验防误踢）。
- **长连接接入调度**：`Logic` 提供 `GET /dispatch`，按活跃网关在线数做随机二选一分配，避免长连接负载倾斜与羊群效应。

**本阶段不做的事（反过度设计护栏）**：
- 不引入 Redis Stream / MQ / etcd；Redis **不存任何聊天消息或 `seq`**，只做轻量通讯录。
- 不做 gRPC 连接池自动驱逐协程、复杂综合负载权重公式、批量 Pipeline 续活或多 `Logic` 负载均衡。
- 不修改 MySQL 表结构与 M3.2 客户端同步状态机核心逻辑。

## 2. Redis Key 契约、TTL 与 Lua 原子脚本

### 2.1 活跃网关表（给 `GET /dispatch` 用）

- **Key**：`gw:node:<node_id>`（`String`，JSON 格式）
- **Value**：`{"node_id":"gw-1","ws_addr":"127.0.0.1:8081","grpc_addr":"127.0.0.1:9081","online_count":12}`
- **心跳与 TTL**：网关启动 1 个后台协程，每 **`5s`** 上报一次（`SET key json EX 15`），**TTL = `15s`**（3 倍原则）；参数可配置，测试中可缩短。

### 2.2 用户在线路由表（给 `Logic` 推送与跨机互踢用）

- **Key**：`route:<user_id>`（`String`）
- **Value**：`"<node_id>|<grpc_addr>|<conn_id>"`（`conn_id` 由网关为每条 WS 连接生成唯一标识）
- **续活与 TTL**：单连接每 **`20s`（加随机抖动，如 ±20%）**续活一次，**TTL = `90s`**（大于 WS `pongWait = 60s` 并留出完整心跳余量，防止活连接路由提前过期）。

### 2.3 三段原子 Lua 脚本（防止并发插队误删/误续）

1. **绑定并返旧（`Bind`）**：读取旧值 → `SET KEYS[1] ARGV[1] EX ARGV[2]` → 返回旧值（供判断是否需要跨机互踢）。
2. **校验归属续活（`Refresh`）**：仅当 `GET KEYS[1] == ARGV[1]` 时执行 `EXPIRE KEYS[1] ARGV[2]` 并返回 `1`，否则返回 `0`。
3. **校验归属删除（`Unbind`）**：仅当 `GET KEYS[1] == ARGV[1]` 时执行 `DEL KEYS[1]` 并返回 `1`，否则返回 `0`。

## 3. gRPC 契约扩展与极简连接池

### 3.1 `GatewayPushService` 新增 `KickUser`

在 [im.proto](../../proto/im/v1/im.proto) 的 `GatewayPushService` 中新增 1 个 RPC：

```protobuf
rpc KickUser(KickUserRequest) returns (KickUserResponse);

message KickUserRequest {
  string user_id = 1;
  string conn_id = 2; // 仅当本地连接 conn_id 匹配时才踢，防误踢新连接
  string reason  = 3;
}

message KickUserResponse {
  bool kicked = 1;
}
```

### 3.2 极简 gRPC 连接池（`GatewayClientPool`）

- 结构：`map[string]*grpc.ClientConn` + `sync.RWMutex`（热路径 `RLock` 命中，未命中再 `Lock` 双重检查后 `grpc.NewClient`）。
- 用途：`Logic` 用来动态直推不同网关的 `PushNotify`；`Gateway` 用来按旧路由 `grpc_addr` 调旧网关的 `KickUser`。
- 停机时统一调用 `CloseAll()` 关闭缓存连接。

### 3.3 跨机互踢与失败处理

1. `gw-2` 收到新连接后生成 `conn_id`，执行 `Bind` 原子写入新路由并拿回 `old`。
2. 若 `old` 非空且 `old.NodeID != gw-2`：异步或带 `1s` 短超时调 `old.GRPCAddr` 的 `KickUser(user_id, old.ConnID)`。
3. **踢人失败绝不拒绝新登录**：`KickUser` 超时或连接失败只记日志，新连接照常保留（避免旧网关宕机导致 90s 内无法重连的级联故障）；若旧网关未死只是网络抖动，其下次 `Refresh` 返回 `0` 时会自检主动断开旧连接。
4. 旧网关收到 `KickUser` 时，必须核对本地 `Hub` 中该用户当前连接的 `ConnID == req.ConnId` 才执行 `Kick`。

## 4. 接入调度器（`GET /dispatch`）

- 挂载在 `cmd/logic` 的 HTTP 入口：`GET /dispatch`。
- 返回 JSON：`{"node_id":"gw-2","ws_addr":"127.0.0.1:8082"}`。
- 选点策略：从 Redis 扫描 `gw:node:*` 获取所有活跃网关：
  - 无活跃节点或 Redis 不可用 → 返回 `503 Service Unavailable`；
  - 仅有 1 台 → 直接返回；
  - 有 2 台及以上 → **Power of Two Choices（随机抽 2 台活跃节点，返回 `online_count` 更低的那台；相等时随机选 1 台）**，既向低负载倾斜又防止新扩容空节点遭遇羊群效应。

## 5. Redis 短暂故障时的边界策略

| 链路 | Redis 不可用时的行为 |
|---|---|
| `Logic.SendMessage`（发消息写库） | **完全不受影响**，正常写 MySQL 并回 ACK；异步 `NotifyDispatcher` 查路由失败记日志跳过推送，靠客户端 Notify-Pull 补齐 |
| `GET /dispatch` 与 `/ws` 首次建连 | 快速失败返回 `503`，客户端退避重连，不放行无路由的半残连接 |
| 在线连接定期 `Refresh` | **严格区分两类结果**：`err != nil`（Redis 闪断/超时）只记日志，**绝不踢断活连接**；`err == nil && ok == false`（Lua 返回 0，明确已被新 `conn_id` 顶掉）自检主动断开旧连接 |

## 6. 多网关优雅停机顺序（先摘除，再断开）

`cmd/gateway` 收到 `SIGINT` / `SIGTERM` 后严格按以下顺序执行：

1. **节点摘除**：停止 `5s` 节点心跳协程，并立即 `DEL gw:node:<node_id>`（从此 `GET /dispatch` 不再分配新流量过来）。
2. **停止新接入**：`httpSrv.Shutdown`（5s 超时），拒绝在途 WS 握手。
3. **停止 gRPC 并断开本地连接**：`grpcSrv.GracefulStop`（5s 超时兜底 `Stop()`）→ `hub.CloseAll()`（各连接退出时走 `Unbind` Lua，仅当 `node_id + conn_id` 匹配才删路由，绝不误删已重连到其他网关的新路由）。
4. **释放外部连接**：关闭到 `Logic` 的 gRPC Client、跨机踢人连接池与 Redis Client，干净退出。

## 7. 实施模块划分与验收清单

按 3 个小步模块推进（每步写完精讲核心 20~30 行代码，验证通过后原子提交）：

1. **模块 1：Redis 路由与节点注册（`internal/route`）**
   - 实现 `gw:node` 心跳上报/摘除/列表查询，以及 `route` 的 `Bind` / `Refresh` / `Unbind`（3 段 Lua）与 `Lookup`。
2. **模块 2：gRPC `KickUser`、极简连接池与 `GET /dispatch`**
   - 扩展 `im.proto` 并重新生成 `imv1`；实现 `GatewayClientPool`；改造 `NotifyDispatcher` 为查 Redis 路由动态直推；在 `Logic` 挂载 `GET /dispatch`。
3. **模块 3：Gateway 接入路由/续活/互踢/先摘除停机 + 多网关 E2E 验收**
   - 接入 `conn_id`、建连 `Bind` + 跨机 `KickUser`、带抖动 `Refresh`（区分 `err` 与 `res==0`）、先摘除优雅停机，并补齐双网关真实集成测试。

| 验收场景 | 可观察的验收结果 |
|---|---|
| 接入调度 | 起 `gw-1`、`gw-2`，`GET /dispatch` 返回活跃节点 WS 地址；负载高的一台被选中概率显著低于低负载节点 |
| 跨网关收发 | Alice 连 `gw-1`、Bob 连 `gw-2`，发消息后 `Logic` 查 Redis 直推 `gw-2`，Bob 收到 `notify` 并从 `Logic` HTTP 拉取正文，三处 `seq` 一致 |
| 跨机互踢与防误踢 | Alice 在 `gw-1` 在线后又连 `gw-2`：`gw-1` 旧连接收到 `kicked` 并断开；带旧 `conn_id` 的延迟 `KickUser` 不会误踢新连接 |
| 旧连接延迟断线防误删 | Alice 切到 `gw-2` 后 `gw-1` 延迟执行 `Unbind`，Redis 中 `route:alice` 仍指向 `gw-2` 不被误删 |
| 旧网关宕机不拒新登录 | `gw-1` 停服后 Alice 重连 `gw-2`，`KickUser` 失败不阻止 `gw-2` 登录，发消息与收通知恢复正常 |
| 先摘除优雅停机 | `gw-1` 收到 `SIGTERM` 后立刻从 `GET /dispatch` 消失，用户重连自动落到 `gw-2` 并靠 `cursor` 补齐消息，不丢不重 |
| Redis 闪断边界 | Redis 不可用时发消息仍正常写 MySQL 回 ACK；续活遇 `err != nil` 不误踢活连接；`GET /dispatch` 返回 `503` |
