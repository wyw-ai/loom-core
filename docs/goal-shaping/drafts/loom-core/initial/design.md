# Loom Core 首版目标草案

首版交付独立发版的嵌入式运行库。Loom Remote Agent 和 Loom Chat 各自在本服务进程中使用同一版本的 Core，独立部署、持有状态，并在各自仓库实现领域行为。跨部署互通、路由、资源归属和[调用身份](../../../../spec/identity.md)见[已确认目标](../../../current/loom-core/design.md)和[首版验收](../../../../spec/README.md#首版验收)。协议和路由以[统一事件协议](../../../../spec/protocol.md)及[路由与资源归属](../../../../spec/routing.md)为准，存储边界以[存储与事务](../../../../spec/storage.md)为准，接口示意见[实现草稿](../../../../proposals/cross-host/README.md)。

## 宿主验收

| 验收入口 | 通过条件 |
| --- | --- |
| 启动现有 Remote Agent，从对外 API 创建会话并发起 Run | 由真实运行时通过 Core 登记和分发事件、调用已启用插件。既有事件与插件契约的回归用例通过，包括模型回复、工具回执后续跑、进程重启恢复及重复投递。验收核对这些路径实际使用的公共实现及其版本。 |
| 单独启动零插件 Chat，由普通客户端发起单聊、群聊 | Chat 使用同一版本 Core 提交和分发消息变化。零外部订阅者时可发言，离线接收者可补读并回复，群成员可按权限接收更新。验收环境只需 Chat 及其运行依赖。 |
| 两个程序获准代表同一主体发言，换执行实例后撤销其一 | 按完整 ActorRef 核验调用者与作者。撤销影响对应的委托。换调用者不能沿用旧委托或取回其他程序的回执。 |
| RA 内嵌 OIC SDK，复用本进程 Core 直连 OIS 的 Redis，Windows OIC 从 B 重连到 C | [同一 Session 两次读取](../../../../spec/routing.md#windows-reconnect)分别由当时持有连接的实例派发。工具配置及订阅不变。旧实例不能按旧代次继续派发。 |
| 独立 OIC 上的应用经 OIS 调用 RA 通过同一接入协议登记的 Action | [收件与重投](../../../../proposals/cross-host/interop.md#agent-entry)按固定来源和原请求核对。无独占资源时由 RA 的同组实例竞争接手，重复决定只形成一次有效投递。 |

宿主用例与适配代码由各宿主维护。发布验收记录 Core 版本、协议版本和各宿主的版本与结果。下面的故障用例另在 Core 仓库用中性数据验证。

## Core 自身验收

| 条件与操作 | 通过条件 |
| --- | --- |
| 一个最小宿主只定义一个计数值，插件和订阅均为零 | 宿主可以原子提交计数值的变化与一个自定义事件。事务回滚后两者均不可见。 |
| 数据提交后、通知发布前退出进程 | 宿主重启后可以查询原事件，以原事件 ID 完成分发。 |
| 两个独立订阅处理同一事件，其中一个失败；另一次在处理结果提交后、传输确认前退出 | 成功订阅的持久结果保留，失败订阅可独立恢复。相同订阅对同一事件重试时，事务内的持久效果只生效一次。 |
| 同一测试更换本地传输和 Redis Streams | 使用同一套发布与订阅契约通过上述恢复用例。 |
| 宿主暴露一个读能力，插件尝试调用未获授的写能力，随后被停用 | 写调用被拒绝，停用完成后不再开始该实例的新回调，宿主仍可提交事件。 |
| 两个部署独立存储，接收端有多个实例 | 验证[跨语言互通](../../../../spec/protocol.md#interop)、[独立订阅、竞争、资源交接与旧代次隔离](../../../../spec/routing.md#routing-tests)。 |

已确认的机制见[事件与插件契约](../../../../spec/README.md)。下文保留源码依据、接口示意和建议的迁移顺序。

## 历史抽取依据与宿主接入说明

下文保留 Remote Agent `ce08c12` 的历史源码定位和抽取动机。当前实现入口见[开发和联验](../../../../../README.md#开发和联验)，身份与回执须按[统一事件协议](../../../../spec/protocol.md)核验。Rust 库参与本地数据库事务，保留既有事件与插件入口。只传事件 ID 的做法限于共享同一事件存储的消费者。不同语言、不同存储的部署间使用统一信封，具体产品的适配和验收分别放在各自仓库。

### 存储怎样复用

独立使用时由 Core 打开 SQLite。接入宿主时可以注入现有连接池和事务适配器。Core 管理自己的表与迁移，领域表由宿主管理。联合写入复用同一个本地事务。多实例使用同一 PostgreSQL 数据库和命名空间共享 Core 状态，进程身份及实际连接保持独立。不同部署可同库隔离。[存储验收](../../../../spec/storage.md#tests)

### 事件如何提交和消费

| 接口职责 | Core 实现 | 宿主提供 |
| --- | --- | --- |
| 在已有事务里追加事件 | 登记稳定事件 ID，把事件及待发布记录和宿主写入一起提交或回滚 | 传入当前事务、事件内容及事件存取适配器。Remote Agent 继续在原事件记录中保存正文。Chat 可以把已落库消息的引用写入事件。 |
| 领取、过滤、确认 | SQLite 本地总线从 outbox 领取，Redis 模式把事件 ID 发布到 Stream。收到引用后回库读取原事件，按逻辑订阅独立处理、重试、确认 | 登记稳定订阅键、匹配条件及授权策略。宿主内部订阅由宿主创建，插件只能在授权范围内订阅。 |
| 只提交一次本地处理结果 | 在一个事务内先登记 `(订阅键, 事件 ID)`。首次登记时调用宿主处理器，成功后一并提交，随后确认传输回执。重复项跳过已提交处理；处理报错则事务回滚 | 在传入的同一事务内判断领域条件并更新状态。需在外部执行的动作可以在此事务登记待办，然后由宿主执行。客户端推送、模型调用和外部工具各自有自己的交付或恢复语义。 |

例如 `append_in(tx, event)` 和 `subscribe(key, filter, apply_in_tx)` 就能表达这两个接入位置，名称仅用于讨论。保留现有公开 Event JSON、来源幂等键和历史查询。Core 只要求能稳定识别和取回事件；宿主可以按自身协议补充类型、来源或访问范围。总线回执仅用于确认一次运输，不能充当事件 ID 或聊天历史游标。[事件写入与订阅去重](https://github.com/wyw-ai/loom-remote-agent/blob/ce08c1282c2be26ec53ad62e7cc3492328178282/src/store.rs#L220) · [总线收发循环](https://github.com/wyw-ai/loom-remote-agent/blob/ce08c1282c2be26ec53ad62e7cc3492328178282/src/bus.rs#L122)

### 插件如何装载和调用

| 环节 | Core 实现 | 宿主提供 |
| --- | --- | --- |
| 安装和启用 | 包、版本、实例、配置修订及启停；装载受限 Lua，收集声明，检查所需扩展点和已授能力 | 可用扩展点的名称、入参、结果约束、授权和执行代码。宿主选择包目录及默认安装项。 |
| 宿主主动调用插件 | 在指定实例、扩展点和调用上下文中执行回调，返回结果 | 决定调用时机、当前版本或快照要求，以及如何使用结果。例如 Remote Agent 组装模型请求时调用上下文扩展点。 |
| 插件订阅事件 | 保留 `plugin:subscribe` 声明，登记稳定订阅，随实例启停或升级更新处理器；重试时可重新计算，持久结果按订阅与事件去重 | 宿主界定数据可见性和可执行能力。处理积压时复查实例和授权。Lua 订阅返回可持久化的值，具有外部副作用的动作需采用宿主的交付机制。 |

Remote Agent 继续提供原 Lua 名称，包括 `register_tool`、`register_context`、`register_goal_strategy`、`register_compaction_prompt`；已有包可原样装载。Toolset、模型消息、Goal、Note 和 WebUI 归 Remote Agent。RA 保留自身管理和上下文工具，外部能力接入由 OI 负责。Chat 基础收发允许装载零个插件。新增扩展点的判断标准是，宿主能自己定义、调用并验证它，Core 无需添加按产品名称分支的代码。[Lua 装载及宿主钩子](https://github.com/wyw-ai/loom-remote-agent/blob/ce08c1282c2be26ec53ad62e7cc3492328178282/src/catalog/lua.rs#L93) · [实例和包版本](https://github.com/wyw-ai/loom-remote-agent/blob/ce08c1282c2be26ec53ad62e7cc3492328178282/src/catalog/resources.rs#L446) · [Lua 事件订阅](https://github.com/wyw-ai/loom-remote-agent/blob/ce08c1282c2be26ec53ad62e7cc3492328178282/src/bus/lua_subscriptions.rs#L69)

### 两个宿主的事务与恢复边界

**Remote Agent 的异步工具回执**

1. Remote Agent 校验回执来源及对应的工具调用，在事务 A 更新工具状态与历史，调用 Core 追加事件和 outbox。
2. Core 将已提交事件交给 Remote Agent 登记的 `runtime` 订阅。在事务 B 先写消费标记，再调用 Remote Agent 的处理器。这样现有 `check_wait` 在事务里能看见当前回执。等同一 Run 所需回执全部满足，Remote Agent 才将它放回运行队列。回执先于 Run 进入等待到达时，Remote Agent 在写等待状态的路径也检查同一条件。
3. 事务 B 提交后 Core 才 ACK。若提交后、ACK 前退出，重投会命中消费标记，Run 只入队一次。之后由 Remote Agent 的 worker 领取 Run 并继续推理。公开 Event 接收、显式 Delivery、Run 流、工具恢复及条件和定时 Dispatch 保持各自原有语义。[现有消费事务](https://github.com/wyw-ai/loom-remote-agent/blob/ce08c1282c2be26ec53ad62e7cc3492328178282/src/store.rs#L455) · [等待判定](https://github.com/wyw-ai/loom-remote-agent/blob/ce08c1282c2be26ec53ad62e7cc3492328178282/src/store/work.rs#L55)

**Chat 的消息发送和在线通知**

1. Chat 依据已认证的连接或调用核验实际调用者、必要的代发委托和作者的发言权，解析目标 Scope。在同一事务写消息、确定 Scope 内顺序，调用 Core 追加消息变化事件。提交后向发送者返回消息 ID。零插件、对方离线时同样成立。
2. Chat 的连接管理模块消费该事件，从引用定位消息和 Scope，只向当前仍有读取权的订阅连接推送消息引用。推送由 Chat 在数据库写事务外执行。连接可以用消息 ID 识别重复通知；掉线后按 Scope 历史位置分页补读。
3. 每个宿主有自己的数据库和分发进度。接入方经 Chat 的公开协议订阅、补读和发言。若 Chat 部署多个在线网关，必须把通知送达持有目标连接的网关；一个竞争消费组只能保证组内有一个处理者领到，不能保证每个网关收到。拓扑由 Chat 决定。[Chat 的收发和恢复契约](https://github.com/wyw-ai/loom-chat/blob/main/docs/spec/README.md)

### 宿主接续验收

1. 核对单机 Remote Agent 在原数据库上使用 Core 的事件实现，沿用 `runtime` 和插件订阅的逻辑键，保留 SQLite 领取状态、Redis Stream 名称及消费组。保留 `objects.seq` 的 Dispatch 历史位置、`outbox.seq` 的发布位置，以及原 HTTP 的可选字段和来源幂等规则。Catalog 激活 Agent 修订时可用它自己已打开的事务写 prompt 事件。验收用旧 HOME 制造未发布和已提交未 ACK 两种中断，重启接续处理。[Dispatch 扫描](https://github.com/wyw-ai/loom-remote-agent/blob/ce08c1282c2be26ec53ad62e7cc3492328178282/src/store/dispatch.rs#L162) · [Catalog 的提交入口](https://github.com/wyw-ai/loom-remote-agent/blob/ce08c1282c2be26ec53ad62e7cc3492328178282/src/catalog/store.rs#L200)
2. 核对 Remote Agent 通过 Core 装载现有 Lua 包的行为，原名称经宿主适配到相同的工具、钩子和订阅。验收旧包、升级后接续原订阅、运行中停用和撤权。验收时测试并发停用与回调准入的先后，验证停用完成后不会开始新的回调。验收已生成的模型工具快照在授权变更后的行为。
3. Chat 在自己的进程和库上接入同一 Core 版本。以普通客户端验证单聊、群聊、零在线接收者、提交后撤销读取权及断线补读。两个产品的测试分别执行，Core 的测试只用中性事件和自定义扩展点。
4. 由 RA 与 OIS 共同验证双向调用、回执和通道接管。OIS 制定的接入协议和 OIC SDK 由 OI 维护，Core 保持通用。该路径与原 RA 本地事件流隔离，协议互通、设备派发和入口收件分别取证。
