# 客户端协议 · M3.4

以下地址用于本机 `make up`。身份直接取自查询参数，仅供受信环境。WebSocket 使用 JSON 文本帧。

## 建连与发送

1. `GET http://127.0.0.1:18080/dispatch` 返回如 `{"node_id":"gw-2","ws_addr":"127.0.0.1:18082"}`。无活跃网关或 Redis 查询失败时为 503，稍后重试。
2. 连接 `ws://<ws_addr>/ws?user_id=alice`。缺少用户返回 400。为验证跨节点，可分别在 18081 登录 alice、18082 登录 bob。
3. 以下依次为 Alice 发出的消息、Alice 收到的确认和 Bob 可能收到的通知。后两个事件到达顺序不固定，示例假设 Bob 收件箱为空。

```jsonl
{"type":"chat","msg_id":"a-001","to":"bob","content":"你好"}
{"type":"ack","msg_id":"a-001","seq":1}
{"type":"notify","latest_seq":1}
```

发送者由连接决定。按发送者生成唯一 msg_id，用户标识和消息 ID 均应控制在 64 字符内。ACK 表示已持久化。通知没有正文，可能丢失。收到 `{"type":"kicked", ...}` 时旧连接退出，避免自动重连互踢。应用层 `ping` 返回 `pong`，客户端还应响应 WebSocket 控制帧 Ping。

错误帧示例为 `{"type":"error","msg_id":"a-001","error":"msg_id_conflict"}`。同 ID 改收件人或内容会冲突。遇到 result_unknown 时提交结果未知，用原 ID 和相同载荷退避重试。重复成功返回原 seq。

## 按收件人补拉

```sh
curl 'http://127.0.0.1:18080/messages?user_id=bob&after_seq=0&limit=50'
```

```json
{"messages":[{"seq":1,"msg_id":"a-001","from":"alice","to":"bob","content":"你好","created_at":"2026-12-23T00:00:00Z"}],"next_seq":1,"has_more":false}
```

只读 seq 大于 after_seq 的记录，升序分页。默认 50，最大 100。空页保留原游标。非法游标、缺少用户或非数字 limit 返回 400，查询失败返回 500。先保存消息，再持久化 next_seq。has_more 为真时继续拉取。通知、重连与周期补偿都从已保存的游标出发，直接跳到 latest_seq 会漏消息。

内部 RPC 字段见 [im.proto](../../proto/im/v1/im.proto)。
