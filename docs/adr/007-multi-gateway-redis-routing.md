# ADR-007 多网关在线路由、gRPC 直推与接入调度（M3.4）

**已采纳（M3.4）**　2026-12-22。依赖 [ADR-006 拆分 Gateway 与 Logic 进程](006-gateway-logic-split.md)。落地规约见 [M3.4 多网关分布式规约](../specs/m3-4-multi-gateway.md)。

## 背景

M3.3 已将 `Gateway` 与 `Logic` 拆为两个独立进程，但 `Logic` 通过环境变量静态指向唯一 `Gateway` 地址，尚未实现多 `Gateway` 水平扩容。M3.4 引入 Redis 作为共享在线路由表与活跃节点表，跑通“选点接入 → 跨网关推送 → 跨机互踢 → 节点摘除”的完整分布式闭环。

## 决策与取舍

| 议题 | 采纳方案 | 舍弃方案与原因 |
|---|---|---|
| 跨网关通知通道 | **查 Redis 路由 + gRPC 直推**（Redis 只当通讯录，复用 M3.3 `GatewayPushService`） | 舍弃 Redis Stream（老 `go-im` 方案）：v1 推消息正文需队列暂存；v2 已是 Notify-Pull，跨网关仅传可丢的轻量 `latest_seq` 信号，gRPC 直推少一跳延迟、免去消费组/`MAXLEN`/僵尸信箱治理，且不把高频推送流量压在 Redis 上 |
| Redis 数据结构 | 两个独立 Key 均用 **`String` + 独立 TTL**（`route:<user_id>` 存 `"node\|grpc_addr\|conn_id"`，`gw:node:<node_id>` 存 JSON） | 舍弃“单大 Hash / ZSet 装全量数据”：Redis TTL 挂在 Key 粒度，单大 Hash/ZSet 无法让掉线用户或宕机网关自动过期；本场景每次写入均为整条覆盖，`String` 配合 3 行 Lua 整串比对最直白 |
| 心跳与 TTL 配比 | `gw:node`：5s 上报 / **15s TTL**；`route`：20s 带抖动续活 / **90s TTL**（> WS `pongWait 60s`） | 舍弃 `TTL == pongWait (60s)`：避免网络抖动导致 WS 仍存活但 Redis 路由提前过期的“幽灵在线”；加随机抖动防止重连共振尖峰 |
| 接入调度器 | `Logic` 提供极简 **`GET /dispatch`**，按 `online_count` 使用 **Power of Two Choices（随机二选一）** | 舍弃 Nginx 轮询（长连接不断开导致新旧节点负载倾斜）与“死板永远选最小”（新节点 0 连接触发羊群效应打爆） |
| 跨机互踢策略 | Lua 原子写新返旧 → 尽力而为调旧网关 `KickUser(user_id, old_conn_id)`；失败只记日志，**绝不拒绝新登录** | 舍弃“踢旧失败则拒绝新登录”：旧网关真宕机时 `KickUser` 必然超时，拒绝登录会导致 90s 内无法重连的级联雪崩；旧连接下次续活 Lua 返回 0 会自检退出 |
| Redis 短暂故障边界 | 写 MySQL 100% 正常（降级跳过实时推送）；建连/调度 Fail-Fast `503`；续活严格区分 `err != nil`（不踢活连接）与 `res == 0`（自检踢旧连接） | 避免 Redis 闪断拖死核心写库或误踢全网活连接 |

## 明确暂不做（防止 M3.4 过度设计）

1. **不做**连接池的“连续失败 N 次自动剔除 + 空闲驱逐后台协程”（M3.4 仅 2~3 台网关，用极简 `map + RWMutex` + 停机 `CloseAll()` 即可）。
2. **不做**结合 CPU/内存/吞吐量的复杂负载权重公式（先只按 `online_count` 调度）。
3. **不做**十万连接批量 Pipeline 续活（当前规模单连接带抖动续活足够直白）。
4. **不做**多 `Logic` 实例与 `etcd` 服务发现（见 [future-work.md](../future-work.md)）。
