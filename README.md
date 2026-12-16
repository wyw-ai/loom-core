# Loom Core

供 Loom 各产品嵌入的公共事件与插件运行库。宿主保留各自的领域数据和授权规则，通过统一协议发布事实、发出命令、接收回执，在自己定义的扩展点上装载插件。

**开发入口。** 首版同时面向 Remote Agent、OIS 与 Chat。下列规范写明各方需要通过的验收。Rust 和 Go 均已提供调用身份结构与绑定核对方法，各宿主仍需接入并联验身份来源和资源授权。

- [已确认的项目目标](docs/goal-shaping/current/loom-core/design.md)
- [事件、身份与插件契约、宿主接入及首版验收](docs/spec/README.md)
- [存储、命名空间与事务](docs/spec/storage.md) · [共享与隔离验收](docs/spec/storage.md#tests)
- [统一事件协议与可靠交付](docs/spec/protocol.md)
- [主体引用与调用身份](docs/spec/identity.md) · [ActorRef 与 InvocationContext 结构](docs/spec/identity.v1.schema.json)
- [路由、Subscription 与 Ownership](docs/spec/routing.md) · [Windows 重连接管验收](docs/spec/routing.md#windows-reconnect)
- [跨宿主实现说明](docs/proposals/cross-host/README.md) · [互通样例](docs/proposals/cross-host/interop.md#vectors)
- [抽取过程中的历史源码依据](docs/goal-shaping/drafts/loom-core/initial/design.md)

## 开发和联验

Rust 宿主使用 [Journal](src/journal.rs)、[传输](src/bus.rs)和 [Lua 插件接口](src/plugin.rs)。Go 宿主使用 [wire](wire)、[transport](transport) 和 [storage](storage)。两个实现共享 [v1 信封和签名规则](docs/spec/protocol.md#wire-v1)，跨语言互通须同时满足双方的接收限制。部署身份、连接、扩展点和业务校验由宿主提供。运行时无需启动 Core 服务。

在仓库根目录运行以下命令。`LOOM_TEST_PG` 和 `LOOM_TEST_REDIS` 分别指向专用的 PostgreSQL 和 Redis 测试实例，测试会创建临时命名空间、表和消费组。用一次性数据库，避免接入生产存储。

```powershell
$env:LOOM_TEST_REDIS_URL = $env:LOOM_TEST_REDIS
$env:LOOM_TEST_PEER = Join-Path $env:TEMP "loom-interop.exe"
go test -count=1 ./...
go vet ./...
go build -o $env:LOOM_TEST_PEER ./cmd/interop
cargo test --locked -- --include-ignored
```

- [跨语言测试](tests/protocol.rs) 启动临时 Go 进程，双向交换事件、命令和回执。覆盖签名、错误对端、乱序、租约过期和重投。`cmd/interop` 只用于协议测试。
- [Rust 身份测试](tests/identity.rs)与 [Go 身份测试](wire/identity_test.go)读取[同一组 JSON 样例](tests/fixtures/)，可在离线环境运行。
- [存储测试](tests/storage.rs) 同时打开三个独立的 PostgreSQL 连接池，核对同一事件只提交一次效果。SQLite 用连接中断和不兼容版本验证升级保护。
- [插件测试](tests/plugins.rs) 验证不可变包版本、实例修订、撤权、事务回滚和重启后继续消费。
- [可重复投递的接管测试](storage/delivery_test.go)核对未确认的消息和普通外部操作采用不同的恢复方式。
- 相关宿主测试位于 `loom-remote-agent/tests/upgrade_e2e.py`、`loom-oi/scripts/e2e/` 和 `loom-chat/tests/core-host/`。各仓库分别维护产品协议与验收数据。Chat 测试宿主可验证基础收发，但使用简化的本地身份。完整的[宿主验收](docs/spec/README.md#首版验收)还需从各自公开入口核实。
