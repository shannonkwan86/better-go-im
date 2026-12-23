# 双网关消息链路

```mermaid
sequenceDiagram
    participant A as Alice
    participant G1 as Gateway 1
    participant L as Logic
    participant DB as MySQL
    participant R as Redis
    participant G2 as Gateway 2
    participant B as Bob
    B->>G2: 登录
    G2->>R: 绑定 Bob 的节点和连接 ID
    A->>G1: chat
    G1->>L: SendMessage
    L->>DB: 收件箱序号与消息同事务提交
    DB-->>L: seq
    par 确认
        L-->>G1: seq
        G1-->>A: ack
    and 首次写入后尝试通知
        L->>R: 查询 Bob 路由
        L->>G2: PushNotify
        G2-->>B: notify
    end
    B->>L: GET /messages
    L->>DB: 按收件人和游标读取
    L-->>B: messages, next_seq, has_more
```

- 同一收件人的序号分配通过数据库行锁串行化。唯一键 (from_user, msg_id) 负责跨进程幂等，(to_user, inbox_seq) 确保同一收件箱序号唯一。
- Logic 使用有界队列异步发通知。队列满、离线、路由查询或推送失败都不会撤销已提交消息。客户端可参考 [syncclient](../../internal/syncclient)。
- 网关每 5 秒报告节点，TTL 为 15 秒。连接路由约每 20 秒续约，TTL 为 90 秒。旧连接退出时按连接身份条件删除，避免误删新路由。
- Redis 存在线信息，MySQL 存消息。单 Logic、单 MySQL 与单 Redis 都存在单点故障风险。设计依据见 [ADR-007](../adr/007-multi-gateway-redis-routing.md)。
