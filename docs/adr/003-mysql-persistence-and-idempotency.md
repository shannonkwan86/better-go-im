# ADR-003：MySQL 数据访问层、离线游标补拉与幂等防重选型

- **状态**：已采纳（M2）
- **日期**：2026-12-10

## 1. 背景（Context）

M1 完成了单机 WebSocket 实时转发，但消息仅在内存中流转，接收方离线、弱网断连或慢客户端被踢断后会直接丢消息。M2 需要引入 MySQL 持久化与离线补拉能力，核心面临 3 个架构决策：
1. MySQL 数据访问层选用标准库 `database/sql`、ORM（GORM）还是代码生成（`sqlc`）；
2. 离线消息补拉走 HTTP 游标分页还是复用 WebSocket 长连接；
3. 消息幂等去重与高并发重复写入的防线设计。

## 2. 备选方案（Options）

### 2.1 MySQL 数据访问层

| 方案 | 优点 | 缺点 |
| :--- | :--- | :--- |
| **`database/sql` + `go-sql-driver/mysql`** | 零反射开销、依赖最轻、SQL 与 MySQL 原生错误码（如 `1062`）完全透明、连接池参数直接可控 | 需手写少量 `rows.Scan` 样板代码 |
| `GORM` | 常规业务 CRUD 开发快、生态熟悉 | 反射开销与黑盒 SQL、隐式钩子多；高危 `AutoMigrate` 不宜直接上生产；错误码需二次翻译 |
| `sqlc` | 手写 SQL + 编译期生成零反射强类型代码，适合现代 Go 核心链路 | 需引入额外代码生成工具链，M2 仅 2 条 SQL 收益有限 |

### 2.2 离线补拉通道

| 方案 | 优点 | 缺点 |
| :--- | :--- | :--- |
| **HTTP 游标分页（`GET /messages`）** | 读写分离：WS 专注实时小包推送，HTTP 专注批量拉取；完全不碰 WS `sendCh`（256 有界队列），不会误触发慢客户端背压踢断；无状态易扩展、自带 `r.Context()` 取消语义 | 客户端需同时维护 WS 和 HTTP 两种请求 |
| WebSocket 协议内 `sync` 包 | 单通道复用 | 积压消息多时直接打满 `sendCh` 触发断连死循环；若改批量帧则沦为在 WS 上重造 HTTP 请求-响应与分页协议，且易阻塞 `readPump` |

### 2.3 幂等去重与防打穿

| 方案 | 优点 | 缺点 |
| :--- | :--- | :--- |
| `INSERT IGNORE` / `ON DUPLICATE KEY UPDATE` | SQL 简洁 | `INSERT IGNORE` 会静默吞掉字段超长、`NOT NULL` 等非唯一键错误，掩盖真实故障 |
| **单机 `singleflight` + 普通 `INSERT` 捕获 MySQL `1062`** | 精确识别 `ER_DUP_ENTRY(1062)` 不误吞其他错误；单机瞬时并发同 `msg_id` 由 `singleflight` 合并为 1 次写入；查出原 `seq` 幂等回 `ack` 且不重推 | 无法防跨网关节点并发（留待 M3 补 Redis `SET NX EX`） |

## 3. 最终决策（Decision）

1. **数据访问层选用 `database/sql` + `go-sql-driver/mysql`**，并通过极简 `MessageStore` 接口与业务/网关层彻底解耦。
2. **离线补拉选用无状态 HTTP 游标分页**（`WHERE to_user = ? AND id > ? ORDER BY id ASC LIMIT ?`），配合联合索引 `(to_user, id)` 与 `limit + 1` 精准判断 `has_more`。
3. **幂等防重采用双 ID 分工 + 两层落地（预留第三层）**：
   - 客户端必传非空 `msg_id`（推荐 UUIDv7，减少 `uk_msg_id` 二级索引 B+ 树页分裂）；
   - 服务端分配自增主键 `id` 作为全局有序 `seq`；
   - M2 落地 **单机 `singleflight` 归并 + MySQL `UNIQUE KEY uk_msg_id` 捕获 `1062` 兜底**；M3 引入 Redis 后在其间补入 `SET NX EX` 跨节点前置挡板。

## 4. 权衡与演进（Trade-offs）

- **当前定位**：单库单表 M2，自增主键 `id` 兼任全局 `seq` 简单且无号段锁竞争。
- **未来演进**：
  - M3 多网关部署时，在 `singleflight` 与 MySQL 之间增加 Redis `SET dedup:<msg_id> 1 NX EX 60`，挡掉跨节点 99%+ 重复流量；
  - 若未来数据量突破单库上限进入分库分表，再将全局自增 `id` 演进为按会话维度的 `conv_seq`（发号器/号段模式）。
