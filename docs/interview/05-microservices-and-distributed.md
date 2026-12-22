# M3.3 面试复习｜微服务、分布式与 Gateway/Logic 拆分

[架构决策 ADR-006](../adr/006-gateway-logic-split.md) · [ADR-007 多网关路由与调度](../adr/007-multi-gateway-redis-routing.md) · [M3.3 拆分规约](../specs/m3-3-gateway-logic-split.md) · [M3.4 多网关规约](../specs/m3-4-multi-gateway.md) · [后续可选方向：多 Logic 与 etcd](../future-work.md) · [术语辨析清单](00-terminology-disambiguation.md) · [前置知识：通知与增量同步](04-notify-pull.md)

M3.3 规约已定稿（A1 + B2：WS 上行经 Gateway 通过 gRPC 转发至 Logic）；本文沉淀概念讨论、旧版 `go-im` 复盘与跨进程 gRPC 容错的高频追问。易混淆概念（单体/分布式/微服务/容器、Redis vs etcd、终端客户端 vs gRPC 客户端）统一维护在 [00-terminology-disambiguation.md](00-terminology-disambiguation.md)。

## 1. 单体到分布式一定要上微服务吗？

不一定。最常见的第一步是**同构多副本扩容**：前面加负载均衡，后面跑多份一模一样的单体进程。这已经是分布式系统（要处理共享状态、锁和数据库压力），但不是微服务。只有当不同模块的发版节奏、扩容指标或数据库连接管理明显不对称时，才值得拆微服务。

## 2. 老项目 `go-im` 的“网关”和 `go-im-v2` 有什么区别？

- 第一版 `go-im` 是**同构多实例部署**：节点虽叫 `gateway-1/2`，但每个进程里同时包含 WebSocket 接入、业务逻辑和 MySQL 直连，目的是先跑通多节点路由、心跳续租、带 `connID` 防误删与跨机踢人。代价是副本越多，MySQL 连接池越难收敛，也容易与“薄接入层网关”混淆。
- `go-im-v2` 将 `Gateway`（长连接接入、心跳、本地 `Hub`、下推 `notify`，不碰数据库）与 `Logic`（校验、幂等、`seq`、MySQL、同步拉取）真正拆成两个独立进程，并借用老项目的路由与优雅停机经验。

## 3. 为什么拆成 `Gateway` + `Logic`，而不继续按单一职责把 `Logic` 拆碎？

拆 `Gateway` 和 `Logic` 有三条硬依据：发版代价不对称（避免改业务重启长连接引发重连风暴）、扩容指标不同（连接数/FD vs QPS/CPU/DB 连接）、收敛 MySQL 连接池。

单一职责不是按接口拆，而是按**变化原因和业务内聚边界**划分。当前只有单聊收发与游标同步一个核心域，硬拆成校验、发号、存储、拉取多个服务只会制造纳米服务反模式（串行网络跳转 + 分布式事务）。未来出现账号、群聊、离线推送、搜索等独立域再剥离。

## 4. 单网关的 Notify-Pull 到了分布式多网关还有什么价值？

它是多网关做稳的前提：

- **容忍通知丢失、乱序、重复**：`notify` 只提示版本不带正文，跨网关推丢或切网关错过时，靠客户端带本地 `cursor` 拉取自然补齐。
- **网关极薄、不怕宕机**：不存正文和游标，单节点挂掉后用户重连到另一台网关带着 `cursor` 接着拉即可，无需跨网关迁移状态。
- **降低跨节点带宽压力**：跨网关只传极小提示信号，避免大消息或群消息打爆内网通道。

单网关推拉**没解决**的是“如何把 `notify` 精准送到用户所在的网关”，这部分在 M3.4 用 Redis 在线路由 + 按节点投递通道补齐。

## 5. 对外 RESTful/HTTP 和对内 gRPC 怎么选？

RESTful/HTTP 在对外 API 领域没有过时。标准 gRPC 依赖 HTTP/2 底层二进制帧与 Trailers，浏览器 JS 的 `fetch` 无法直接控制，需 `gRPC-Web` + 代理转换。行业常见组合是黄金搭档：对外用 HTTP/RESTful + JSON（及 WebSocket）重兼容与调试；对内微服务互调用 gRPC + Protobuf（或内网 HTTP）重强类型契约与性能。

## 6. 为什么 Go 微服务常见 `gRPC + etcd`？为什么现在不引入 `etcd`？

- **为什么常见**：gRPC 基于 HTTP/2 长连接，放在传统四层（TCP）负载均衡后面会导致所有请求粘死在一条连接/同一台实例上。因此常用**客户端直连 + 客户端负载均衡**：`etcd` 提供强一致（Raft）注册、Lease 租约过期剔除和 Watch 实时通知，配合 gRPC 内置 `resolver` 和 `round_robin` 动态更新连接池。
- **为什么暂不引入**：当前只有 1 个 `Logic` 实例，不需要服务发现；多 `Gateway` 阶段高频变化的用户在线路由应放 Redis 而非 `etcd`。等后续真的扩多个 `Logic` 实例时再按 [future-work.md](../future-work.md) 评估接入。

## 7. 拆成两个 Go 进程后，Docker 怎么打包？

代码保留 Monorepo（单 `go.mod`，`cmd/gateway` + `cmd/logic` 共享 `internal/`）。Docker 用单份多阶段 `Dockerfile` + `ARG SERVICE` 分别打出 `go-im-gateway` 和 `go-im-logic` 两个独立精简镜像，遵循一容器一进程、配置走环境变量、`SIGTERM` 优雅停机、且不把 `internal/*` 暴露到公网。

## 8. 跨进程通信最关键的边界和错误处理是什么？

1. **超时控制**：所有内部调用带 `context.WithTimeout`，防止下游卡顿拖死上游。
2. **超时 ≠ 失败（幂等防重）**：写消息超时可能下游已落库，返回 `result_unknown` 且不由 Gateway 自动重试，由客户端原样重发并靠 `(from_user, msg_id)` 唯一约束兜底。
3. **通知失败不回滚写库**：`Logic → Gateway` 推 `notify` 必须在事务外执行，失败（或网关重启、用户离线）只记日志，由 Notify-Pull 补齐。
4. **防误删路由与优雅停机**：清理在线路由同时校验 `nodeID + connID`；停机按“停接入 → 关连接清会话 → 等后台协程带超时退出”收尾。

## 9. Gateway 调用 Logic 的 gRPC 写消息超时了，为什么不能当成失败或由 Gateway 自动重试？三层幂等怎么配合？

- **为什么不能直接判失败**：超时或断连只代表“没在时限内收到回包”，请求可能已经在 `Logic` 提交成功只是响应丢了。因此不能判成明确失败，应区分三类结果：明确业务失败 / 明确未发送成功 → 返回失败且不重试；超时或断连 → 返回 `result_unknown`。
- **为什么不由 Gateway 自动重试**：无脑自动重试在下游慢或过载时会放大流量（重试风暴），也容易混淆客户端状态。正确做法是由客户端在需要确认时，使用**相同的 `msg_id` 与完整的原始 `to`、`content`** 重发。
- **三层幂等各司其职（不能互相替代）**：
  1. **数据库事务 + `(from_user, msg_id)` 唯一约束**：正确性最终兜底，保证同一发送者不会重复创建消息（必须包含 `from_user`，避免不同用户撞 ID）。
  2. **重复请求内容校验**：命中原记录后比对 `to_user` 和 `content`，一致返回原 `seq` 和成功 ACK（不重推通知）；不一致返回 `msg_id_conflict`，绝不覆盖原消息。
  3. **`singleflight`（长度前缀 key）**：仅用于同一 `Logic` 进程内并发请求的降压优化，减少数据库锁竞争；多实例或重启后失效，不能承担正确性。

## 10. Gateway 上行调 Logic 与 Logic 下行推 Notify 的并发模型怎么设计？有哪些已知局限？

- **Gateway 侧上行（每连接有界 `chatCh` + 1 个 `sendWorker`）**：`readPump` 收到 `chat` 后非阻塞入队立即回 `ReadMessage()`，保住 Ping/Pong 心跳不被 3s gRPC 超时卡死；单连接内由 `sendWorker` 串行调 `Logic`，保序且隔离发狂邻居；队列满时立即回 `busy`（Fast-Fail）；断连关闭 `done` 清理 worker。
- **Logic 侧下行（先回 ACK + 全局有界 `chan` + 固定 `N` 个 worker 池）**：MySQL 提交即回 ACK，通知用独立后台 `ctx` + 短超时异步推；队列满直接丢弃记日志（Notify-Pull 兜底）；停机先停接入等在途写完成 → 加锁置 `closed` 并 `close(ch)` 防 panic → `wg.Wait()` 带超时排空，超时 `cancel()` 强退卡死 RPC。
- **主动承认的 4 个已知局限（体现工程取舍意识）**：
  1. Gateway 出口暂无全局硬并发上限（万级正常用户同秒发消息仍可能打满 Logic，后续加全局 semaphore 或 Logic 限流熔断）。
  2. Logic 被 `SIGKILL`/OOM 会丢内存队列中的 `notify`（仅影响实时性，数据在 MySQL 靠拉取兜底；强保实时性再上 Outbox/MQ）。
  3. 极端超时后客户端/重连并发重发 `msg1`/`msg2` 仍可能乱序（后续靠客户端按 ACK 推进或会话级序号）。
  4. 每连接多占 1 个 goroutine 与小 buffer（当前规模几十 MB 可接受，压测打痛后再演进为按 `user_id` 哈希分片 worker 池）。

## 11. 为什么 v2 跨网关投递选“查 Redis 路由 + gRPC 直推”，而不是沿用 v1 的 Redis Stream？

- **老项目 `go-im`（v1）**跨节点直接推消息正文，怕丢消息、且当时没有独立 gRPC 通道，因此把 Redis 同时当“通讯录 + 邮局（Stream）”来暂存和解耦。
- **新版 `go-im-v2`（M3.4）**升级为 **Notify-Pull**，跨网关只传允许丢失、过几秒就没价值的轻量提示 `notify(latest_seq)`，且已经具备 `GatewayPushService` gRPC 通道。
- 因此 Redis 只当“通讯录”（存极轻路由，不存消息），`Logic` 查到 `grpc_addr` 后直推目标网关：**少一跳网络延迟、无需维护消费组/`MAXLEN`/死节点僵尸信箱，也避免了高频推送把 Redis 打成瓶颈**。

## 12. 为什么在线路由和活跃网关用独立 Key + `String` + Lua？路由 TTL 为什么设 90s（大于 `pongWait` 60s）？

- **为什么用独立 Key 而不是大 Hash / ZSet**：Redis 的 TTL 默认挂在 Key 粒度，塞进同一个大 Hash 或 ZSet 无法让掉线用户或宕机网关自动过期，容易残留死数据。且这两张表每次写入都是整条覆盖，用 `String` 配合 3 行 Lua 整串比对最直白。
- **为什么必须用 Lua**：Redis 单线程原子执行 Lua，把“读取比对 `node_id + conn_id` → 删除或续期”合成一步，防止在 `GET` 和 `DEL` 的间隙被新连接插队导致误删新路由。
- **为什么路由 TTL 设 90s（> `pongWait 60s`）且续活加抖动**：若 TTL 等于 `pongWait`，网络轻微抖动可能导致 WS 仍存活但 Redis 路由提前过期（“幽灵在线”）；多留 30s 余量可彻底规避。续活周期（20s）加随机抖动（Jitter）防止大量用户同时重连引发周期性 QPS 共振尖峰。
- **Redis 闪断时续活怎么防误踢**：必须严格区分 `err != nil`（Redis 超时/断连，只记日志绝不踢活连接，靠 90s TTL 扛过闪断）和 `err == nil && res == 0`（Lua 明确查到路由已被新 `conn_id` 顶掉，才自检主动断开旧连接）。

## 13. 长连接接入调度器（`GET /dispatch`）、跨机互踢失败与优雅停机怎么配合？

- **接入调度防羊群效应**：WS 长连接用 Nginx 轮询会导致新旧节点负载倾斜；但如果 `GET /dispatch` 死板永远返回连接数最小的节点，新扩容的 0 连接节点会在下一次心跳前被并发重连瞬间打爆。采用 **Power of Two Choices（随机抽 2 台活跃节点，选 `online_count` 更低的）**，代码极简即可兼顾低负载倾斜与抗羊群效应。
- **跨机互踢失败绝不拒绝新登录**：旧网关真宕机时 `KickUser` 必然超时，如果因此拒绝新登录，死网关会让上面所有用户在 90s TTL 过期前都登不上活网关（级联雪崩）。互踢应作为尽力而为（Best-Effort）清理，失败只记日志；旧网关收到 `KickUser` 时也必须核对 `conn_id` 一致才踢，防误踢新连接。
- **多网关优雅停机顺序**：必须**先停心跳并 `DEL gw:node:<node_id>` 摘除节点** → 再停 WS 新连接入口 → 再停 gRPC 并 `CloseAll()`（触发各连接走 Lua 按 `conn_id` 清理路由）。若先踢人再摘除，被踢用户重连调 `/dispatch` 会看到该节点连接数跌为 0，全又撞回正在关机的旧节点。
