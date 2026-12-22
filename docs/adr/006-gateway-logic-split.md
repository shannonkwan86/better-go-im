# ADR-006 拆分 Gateway 与 Logic 进程

**已采纳（M3.3：A1 + B2）**　2026-12-22。依赖 [ADR-005 单聊纯 Notify + Pull](005-notify-pull.md)。落地规约见 [M3.3 Gateway/Logic 拆分规约](../specs/m3-3-gateway-logic-split.md)，未排期的多 Logic 扩展见 [后续可选方向](../future-work.md)。

## 背景

M1～M3.2 中，WebSocket 长连接接入、业务逻辑与 MySQL 存储均运行在单个 `cmd/server` 进程内。旧版 `go-im` 采用同构多实例部署（容器名为 `gateway-1/2`，但每个进程都包含业务并直连 MySQL），虽然跑通了多节点路由，却无法收敛数据库连接池，也容易与行业默认的“薄接入层网关”混淆。

如果唯一目标是突破单机连接容量上限，同构多网关扩容即可满足；但结合本项目明确的微服务演进与求职目标，将 `Gateway` 与 `Logic` 拆为两个独立进程具备实际工程依据。

## 决策与取舍

| 议题 | 草案倾向 | 舍弃方案与原因 |
|---|---|---|
| 拆分边界 | `Gateway`（连接生命周期、心跳、本地 `Hub`、下推 `notify`）与 `Logic`（校验、幂等、`seq`、MySQL、`GET /messages`） | 继续把 `Logic` 拆成校验/发号/存储/拉取会沦为纳米服务（串行网络跳转 + 分布式事务）。未来有独立业务域（账号、群聊、离线推送、搜索）再剥离 |
| 仓库与镜像 | Monorepo（`cmd/gateway` + `cmd/logic` 共享 `internal/`）+ 单份多阶段 `Dockerfile`（`ARG SERVICE`）构建两个独立精简镜像 | 过早拆多 Git 仓库会放大接口联调成本；单镜像塞两二进制会导致改 `Logic` 仍重打 `Gateway` 镜像 |
| 演进节奏 | **M3.3** 单 `Gateway` + 单 `Logic`（gRPC 跨进程通信与容错）→ **M3.4** 多 `Gateway` + Redis 路由与投递 → **M4** 压测与性能优化 | 一次性塞入拆进程、RPC、Redis 路由、etcd 会让概念与排障混成一锅 |
| 上行路径（A1） | 客户端继续通过 WebSocket 发 `chat`，由 `Gateway` 通过内部 gRPC 转发给 `Logic` | 方案 A2（HTTP 直连 `Logic`）需改动客户端发消息协议；A1 保持统一长连接上行，更贴近实际 IM 网关演进 |
| 内部通信协议（B2） | 内部双向采用 **gRPC + Protobuf**（`Gateway → Logic` 写消息，`Logic → Gateway` 推 `notify`） | 方案 B1（内部 HTTP + JSON）虽零依赖，但缺少强类型接口契约，且后续扩展多 Logic 客户端负载均衡仍需切 gRPC |
| 服务发现 | M3.3 用环境变量 `LOGIC_GRPC_ADDR` / `GATEWAY_GRPC_ADDR`；M3.4 用户路由用 Redis | 当前仅 1 个 `Logic` 实例，且高频用户路由不适合写入 etcd（Raft）。多 `Logic` + etcd + gRPC 负载均衡见 [future-work.md](../future-work.md) |

### 拆分依据（发版、扩容与连接池）

1. **发版代价不对称**：`Gateway` 挂着海量长连接，重启触发连接重建（重连风暴风险），需极少变动；`Logic` 业务变化频繁，需独立发版。
2. **扩容指标不同**：`Gateway` 看在线连接数、内存和文件描述符；`Logic` 看消息 QPS、CPU 和数据库连接数。
3. **收敛数据库连接池**：仅 `Logic` 直连 MySQL，避免网关多副本把连接池撑爆。

## 复用与借鉴

- **复用 `go-im-v2` 已有优势**：Notify-Pull 与 `per-user seq` 把跨网关投递降级为“可丢、可重复的轻量通知信号”，网关不存业务正文与同步游标。
- **借鉴旧版 `go-im` 已有实践**：`registry` 节点租约注册与心跳续租、`session` 同时校验 `nodeID + connID` 防误删新路由、跨机踢人前反查归属、按 `nodeID` 消费 Redis Stream、以及按顺序的优雅停机（停接入 → 关 WS 清会话 → 等后台协程带超时退出）。

## 跨进程基本护栏（M3.3 必带）

1. 所有内部 gRPC 调用必须携带 `context.WithTimeout`。
2. **超时语义与不自动重试**：`Gateway → Logic` 写消息超时或断连属于“结果未知”，返回 `result_unknown`，**不由 Gateway 自动重试**；客户端需要确认时，携相同 `msg_id` 与完整原始内容重发。明确业务失败与明确未发送成功直接返回失败，不重试。
3. **三层幂等防线**：数据库事务 + `(from_user, msg_id)` 唯一约束做最终兜底；命中原记录后校验 `to_user` 与 `content`，一致返回原 `seq`、冲突返回 `msg_id_conflict` 绝不覆盖；`singleflight`（长度前缀 key）仅作进程内并发降压，不承担正确性。
4. `Logic → Gateway` 推 `notify` 必须在数据库事务提交后执行；通知失败绝不回滚已提交消息（记录日志，由客户端 Notify-Pull 补齐）。
5. 内部 gRPC 端口不暴露公网，仅在容器内网或本机回环互通。
