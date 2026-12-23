# better-go-im

[![verify](https://github.com/shannonkwan86/better-go-im/actions/workflows/ci.yml/badge.svg)](https://github.com/shannonkwan86/better-go-im/actions/workflows/ci.yml)

用 Go 实现的多网关私聊服务。发送端收到 ACK 后可以确认消息已入库。接收端通过 WebSocket 收到收件箱版本，再用 HTTP 拉取正文。断线期间的消息也能按游标补齐。

## 一条命令验收

需要 Go 1.26、GNU Make、Docker Engine 与 Compose v2（支持 --wait）、curl。已在 Linux 上验证。首次运行会下载 Go 模块、MySQL 8.0 和 Redis 7 镜像。

```sh
git clone https://github.com/shannonkwan86/better-go-im.git
cd better-go-im
make verify
```

验收会启动独立测试服务、执行竞态测试和 vet、构建并启动双网关、检查监控与调度接口，最后用两个真实 WebSocket 客户端发消息。看到以下输出即完成演示。

```text
PASS chat/ack/notify/retry/pull/kick pairs=1 messages=1 ...
```

| 命令 | 用途 |
|---|---|
| make up | 构建并启动演示栈，宿主机仅开放回环端口 18080–18082 |
| make demo | 检查跨网关收发、同 ID 重试、末条补拉和跨节点顶号 |
| make bench | 20 对客户端各发 100 条，详见[实测报告](benchmarks/README.md) |
| make check | 启动测试 MySQL 3308 和 Redis 6381，运行未缓存的 race 测试与 vet |
| make down | 停止演示栈，保留演示 MySQL 数据卷 |
| make test-down | 停止测试栈，释放临时数据 |
| make build | 编译各入口到 bin/ |

运行后打开[监控面板](http://127.0.0.1:18080/dashboard)，或查看 [Prometheus 指标](http://127.0.0.1:18080/metrics)。启动失败时先检查端口和 Docker 权限，再运行 `docker compose -f compose.demo.yml logs --tail 80`。测试服务的日志使用 compose.test.yml。

## 消息如何到达另一台网关

```mermaid
flowchart LR
    A[Alice] <-->|WebSocket 18081| G1[Gateway 1]
    B[Bob] <-->|WebSocket 18082| G2[Gateway 2]
    G1 <-->|gRPC| L[Logic]
    G2 <-->|gRPC| L
    B -->|HTTP 18080| L
    L --> M[(MySQL)]
    L --> R[(Redis)]
    G1 --> R
    G2 --> R
```

- **接入**　Logic 从活跃节点中随机选两个，优先返回在线数较少的网关。连接绑定携带 conn_id，旧连接退出不能清除新路由。
- **持久化**　每个收件箱独立分配 seq。相同发送者重发同一 msg_id 时核对收件人和正文，匹配则返回原序号。
- **通知与恢复**　首次写入后异步通知。队列满或推送失败时，客户端仍可通过周期补拉或重连补拉恢复。

[消息时序](docs/architecture/README.md) · [客户端协议](docs/api/README.md) · [内部 RPC](proto/im/v1/im.proto) · [端到端演示](cmd/demo/main.go)

## 本机开发

演示栈使用独立的 Docker 网络和数据卷。单独开发进程时可用原有 `docker compose up -d --wait` 启动开发 MySQL 3307 和 Redis 6380。空卷按顺序运行 [SQL 迁移](migrations/)，已有旧库请先阅读 [002 的停写和备份要求](migrations/002_per_user_seq.sql)。

可复制 [.env.example](.env.example) 为 .env，分别在三个终端执行以下命令。Make 按 Makefile 语法加载可信的 .env，命令行变量优先。直接 go run 需要自行提供环境变量。

```sh
make logic
make gateway
make gateway GATEWAY_NODE_ID=gw-2 GATEWAY_WS_ADDR=:8083 GATEWAY_GRPC_ADDR=:9083
```

使用默认配置时本机 Logic HTTP 监听 8080，Gateway 监听 8081 和 8083。若手工指定通告地址，也要按节点分别设置。单体基线 `make server` 与 Logic 默认端口冲突，应分开运行。

修改 Proto 后执行 `make proto` 并提交生成文件。本仓库生成版本为 protoc 5.29.3、protoc-gen-go v1.36.12、protoc-gen-go-grpc v1.6.2。普通构建无需安装这些工具。

## 范围与限制

当前进度为 M3.4。演示使用查询参数作为身份、允许跨域 WebSocket，内部 gRPC 使用明文，开发数据库使用示例密码。请在可信环境运行，勿对公网开放。演示和压测会写入演示库。测试地址可通过 IM_TEST_MYSQL_DSN 和 IM_TEST_REDIS_ADDR 覆盖，只应指向隔离实例。

[里程碑](docs/specs/) · [架构决策](docs/adr/) · [面试问答](docs/interview/) · [后续方向](docs/future-work.md)

## 许可

本项目自有内容采用 [MITNC-1.0](LICENSE)，使用 [The Shop 发布的许可文本](https://github.com/the-shop/mitnc)。该许可排除 Anthropic 等第 2 条定义的主体，独立用户可按第 2(c) 条选择工具。第三方依赖遵循各自许可。
