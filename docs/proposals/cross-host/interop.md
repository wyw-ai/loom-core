# 跨宿主接入与验证

本页用产品案例检验[统一事件协议](../../spec/protocol.md)和[资源归属规则](../../spec/routing.md)。实现选项见[跨宿主草稿](README.md)。示例中的业务消息名和参数归各自项目定义，验收描述目标行为。两次 OI 互通共用 `loom-oi/docs/spec/reference/ois-access.md` 中的 Service 绑定。消费工具与开放入口分别授权，RA 仅消费工具时无需登记自己的 App。

## 1. Windows OIC 从 OIS-B 重连至 OIS-C，RA 继续读文件

RA 内嵌 OIC SDK，复用本进程的 Core 直连目标 OIS 的 Redis。部署 `ois-office` 有两个实例 OIS-B 和 OIS-C。两者的通道管理声明相同的定向命令订阅。Windows OIC 连上哪个实例，哪个实例就在核验连接后登记相应的 Ownership。RA 从已授权的 `project-docs` 工具绑定取得 `realm=office`、`to=ois-office` 和 `routing_key=channel:windows`。RA 无须知道两个实例的地址、身份或代次，也无须随重连重配工具。

HTTP API、MCP 与对外 SSE 继续服务各自的客户。RA 的原生工具调用、回执与唤醒不经过这些适配器。现有 HTTP 目录与配对流程可用于引导。Agent、Session 和 Lua 都不接触 Redis 地址或凭据。

```mermaid
sequenceDiagram
    participant R as RA · OIC SDK + Core
    participant X as ois-office 的 Redis
    participant B as OIS-B 通道管理 + Core
    participant C as OIS-C 通道管理 + Core
    participant H as Windows OIC / 文件 App
    Note over B,C: 两个实例共享同一订阅、归属记录与调用状态
    H->>B: 建立 WS/WSS，登记 Windows 通道
    B->>X: 核验后取得 channel:windows 的归属
    R->>X: req-41，发往 ois-office，键为 channel:windows
    X->>B: Core 按当前归属交付读取命令
    B->>B: 核验授权、工具绑定与当前代次，登记派发
    B->>H: WS/WSS 调用 read_file
    H-->>B: 返回 call-97 和文件内容 Loom
    B-->>X: 保存结果后发送 req-41 回执
    X-->>R: 匹配原 ToolCall
    Note over H: 将 README.md 改为 Loom Core
    H->>C: 断开旧连接后重连，通道标识不变
    C->>X: 核验后接管同一键，更新代次
    Note over B,C: B 的旧代次失效，迟到的释放不得删除 C 的归属
    R->>X: req-42，发往同一部署，沿用同一键
    X->>C: Core 按当前归属交付读取命令
    C->>C: 核验授权、工具绑定与当前代次，登记派发
    C->>H: 通过新连接调用 read_file
    H-->>C: 返回 call-98 和文件内容 Loom Core
    C-->>X: 保存结果后发送 req-42 回执
    X-->>R: 匹配第二次 ToolCall
```

图中的分发箭头表示接收端 Core 按归属交付给处理器。Redis 负责传输，普通消费组领取条目不授予执行权。每次读取都由 RA 在同一事务登记 ToolCall 与待发命令。OIS 持久接收后才确认传输，核验结果并在同一事务保存结果与待发回执。RA 收件去重，提交对应 ToolCall 和本地运行事件后确认回执。两次读取各有独立的请求键。

| 判定 | 规则 |
| --- | --- |
| 发给谁 | RA 沿用发现得到的路由键与预期来源。OIS 依据当前授权、Service 成员、实际通道、Host、App 实例及适用的工作区修订复核目标，检查路由键与绑定一致。通道重连可换持有实例。若已改绑另一业务目标则拒绝 |
| 怎样认回结果 | RA 保存 ToolCall 与请求键的映射。OIS 在收件事务中分配自己的 `call_id`，冻结调用身份、来源和反向路由。同一请求重复到达只查原记录。执行回执须匹配已登记的执行目标与有效连接 |
| 是否等待 | 普通工具可挂起 Run。回执先到或等待先登记，两侧都会检查该轮全部工具是否到齐。Code Mode 的 `tools.call` 挂起当前协程直至拿到实际结果或明确异常。并行调用按子请求归位。等待过程不占住 Redis 或 WS 的读取循环 |
| 如何恢复 | 进程重启按原子调用标识及已保存结果恢复。不能把受理回执当成文件内容，也不能只凭重新运行 Lua 就假定控制流相同。重放到同一子调用位置时核对参数和绑定，遇到分歧或未知的写入结果就停止并核对 |

**断点检验。** 若断线时原请求可证尚未派发，保留原请求键，在期限内由新持有者复核后接手。若可能已执行，RA 用同一请求键查 OIS。若 OIS 已保存结果，重投原回执。若仅有派发记录且执行者无法核对，状态保持未知，不自动再发。收到过期的进度回执不得覆盖已确认结果。若命令在 Redis 积压到过期且从未派发，OIS 明确拒绝。

<a id="agent-entry"></a>

## 2. 微信消息、两个订阅者和一次唤醒

这次 RA 是被调用方。独立 OIC 和 RA 内嵌的 OIC SDK 按同一份 OIS 接入协议登记能力。示例中，OIS 将 `one.call_agent` 绑定到固定来源 `(ra-main, remote-agent, call_agent)`。其中 `ra-main` 是 OI 逻辑通道，登记指向已配对的 Core 端点 `ra-a`。RA 的合格实例共享收件记录和待发回执，无需独占某条 WS 连接。Core 按同一逻辑订阅组内竞争，OIS 和 RA 分别核实该调用的权限和实际目标。

```mermaid
sequenceDiagram
    participant A as 微信与 OIC A
    participant O as ois-office
    participant B as OIC B 与本机 App
    participant X as OIS Redis
    participant R as ra-a · OIC SDK + Core
    R->>X: 登记允许开放的 Action
    X->>O: 交付能力登记
    O->>O: 核验登记，按授权发布 one.call_agent
    A->>O: WS/WSS 上报微信事实
    O->>O: 核实来源，匹配两份订阅
    par 已有 Action
        O->>B: WS/WSS 调用 Today Use
        B-->>O: 返回该 Action 结果
    and 规则订阅
        O->>B: WS/WSS 投递给规则 App
        B->>O: 命中后调用 one.call_agent
        O->>O: 核验主体与固定来源，保存请求映射
        O->>X: command 发往 ra-a
        X->>R: 交给一个合格实例
        R->>R: 核权、去重，提交 Delivery 与待发回执
        R-->>X: receipt 已可靠收件
        X-->>O: 交回原请求
        O-->>B: WS/WSS 返回规则 App
    end
```

1. 微信 App 只发布群消息事实。OIC 依据 worker 连接核对来源实例，OIS 按登记关系核验上报。Today Use 与规则引擎各有稳定订阅、授权和处理位置。两者都经 OIC 收件，不需要自己连接 Redis 或 SSE。同一 OIS 内的 App 投递可以直接由其 Core 本地分发。
2. One 管理 watch。发布规则时按来源选择订阅提供者。设备事实来自 OIS，RA 私有运行事实需由 RA 显式给出获准投影。规则引擎是 Host 上的 OIApp，按自己的版本处理输入。暂停一条 watch 不会关闭 Today Use 的订阅。
3. 规则只获得当前实例、该 watch 修订与材料用途共同允许的取证能力。跨身份读取图片时，File Store 要先授权指定对象给 OCR 身份，或使用已授权的同一存储范围。`file_ref` 只用于定位。回放和预演只展示意图，不发命令。
4. “规则已命中”可以作为事实保存。要求入口收件时，规则在同一事务保存判断、消费进度与待发意图。提交后经 OIC 调用已发布的 `one.call_agent`。OIS 按获准绑定代理发出命令，持久保留原调用者、稳定决定键和反向路径。Core 不解释 Agent、watch 或 Session。
5. RA 用可信来源、稳定意图键和目标范围去重。按 One v1 字段约束，只有需要投给入口时才把必要的来源凭据幂等登记为 RA 本地事件，再以其 ID 作为命中的 `cause_event_id`。保存可恢复的 Delivery 后返回成功。调用完成表示入口已可靠收件，Run 何时结束由 RA 决定。多条 watch 合并为同一决定时只交一次。面向不同 Agent 的独立决定分别交付。
6. 规则 App 下线时，OIC 报告生命周期，OIS 暴露订阅进度和缺口，One 管理侧独立察觉。恢复按持久位置补读，来源无法补齐时明示缺口。App 自身不依赖一条正在该 App 内运行的规则才能报告故障。一次工具失败如需维护者观察，另行发布经过授权裁剪的故障事实，保留原调用引用。

## 3. Chat 零插件收发

Chat 的发送事务提交消息、Scope 位置、本地 `message.created` 和待发记录后即可返回消息 ID。在线连接管理器按 Actor 当前权限推送。离线者按 Scope 位置补读。不开通跨部署路由、没有任何外部订阅者、没有插件时，单聊和群聊都照常工作。

需要给另一个受信部署推送消息可用通知时，Chat 可为其登记受限订阅。按 Actor 和 Scope 核权后，只发送允许的消息定位信息。接收者通过 Chat 的公开读取契约取原文。通知和历史补读按 Chat 部署、Actor 视图、Scope 和消息 ID 识别同一消息。失去读权后不得借旧通知取得正文。跨宿主消息不赋予任何 Actor 成员资格。

<a id="vectors"></a>

## 4. 三份线协议样例

下列三个 JSON 对象均须通过 [v1 信封 Schema](envelope.v1.schema.json)。前两个为同一调用，第三个为一条独立、已获准订阅的事实。样例中的类型名、业务字段和日期用于协议演练。

```json
{
  "v": 1, "kind": "command", "type": "oi.action.invoke", "schema_version": 1,
  "realm": "office", "from": "ra-a", "to": "ois-office",
  "routing_key": "channel:windows",
  "message_id": "m-101", "request_id": "req-41",
  "created_at": "2026-12-12T01:00:00Z", "deadline": "2026-12-12T01:00:30Z",
  "payload": {
    "service": "project-docs", "action": "read_file",
    "expected_source": {"channel": "windows", "app": "files-a", "action": "read_file"},
    "arguments": {"path": "README.md"}
  }
}
```

```json
{
  "v": 1, "kind": "receipt", "type": "oi.action.result", "schema_version": 1,
  "realm": "office", "from": "ois-office", "to": "ra-a",
  "message_id": "m-555", "request_id": "req-41",
  "created_at": "2026-12-12T01:00:01Z", "status": "succeeded", "seq": 1,
  "payload": {"call_id": "call-97", "result": {"text": "Loom"}}
}
```

```json
{
  "v": 1, "kind": "event", "type": "oi.host.availability_changed", "schema_version": 1,
  "realm": "office", "from": "ois-office", "to": "one-a",
  "message_id": "m-556", "created_at": "2026-12-12T01:02:00Z",
  "event_ref": {"realm": "office", "producer": "ois-office", "id": "evt-27"},
  "subscriptions": [{"id": "sub-3", "revision": "2", "position": "p-57"}],
  "payload": {"host": "windows", "available": false}
}
```

Schema 检查字段结构。去掉第一例的 `routing_key` 后仍符合普通命令的结构。若订阅声明该操作必须定向，运行时须拒绝缺键的命令。回执和事实加上该字段均应被 Schema 拒绝。身份、类型许可、业务字段、期限、同键异参、回执顺序及当前有效绑定需在运行时校验。

## 5. 开工后的验收

| 输入或故障 | 通过条件 |
| --- | --- |
| [Windows OIC 从 OIS-B 重连至 OIS-C](../../spec/routing.md#windows-reconnect)，RA 在同一 Session 两次读取同一文件 | 第一次仅 B 派发，第二次仅 C 派发。`ois-office`、`channel:windows`、订阅和工具配置不变。两次请求分别返回更改前后的内容 |
| B 在 C 接管后迟到续期、释放或尝试派发。切换时有未派发和可能已执行的两种请求 | 旧代次无效，C 归属仍在。可证未派发者可按原键接续，已可能执行者先核对。失去持有者时不得把请求交给任意实例执行 |
| Rust 发命令，Go 收件并用同一 Redis 回执。再用中性示例交换语言角色 | 两端只连接自己的数据库和授权 Redis，在无 HTTP / SSE 中转的条件下完成一次往返。双方对有效和畸形信封的判断一致 |
| RA 同时接入两个域，两端恰好都有同名 Service 与 Host | 调用只进入所选 OIS。来自另一条路径的同号回执、伪造来源及越权的绑定均被拒绝 |
| 在本地提交后发送前、写入 Redis 后更新发送进度前、收件提交后确认前分别杀进程 | 三处均可恢复。同一次业务效果只登记一份。需要外部执行时，不能凭未确认传输推出尚未执行 |
| 接收端在回执已提交但尚未发出时退出，RA 也重启 | 请求方能按原键得到相同结果。原 ToolCall 完成，原 Run 只续跑一次，无额外 Session |
| Code Mode 依次读取再写入，文件结果晚于受理到达。多工具并行时回执倒序到达 | 后一行取得实际文件内容。子调用无串线，Run 只在整组条件满足后继续 |
| 微信事件被两条独立订阅匹配，其中一个离线。规则决定重发两次 | 在线订阅独立推进，离线订阅恢复或报告缺口。同一决定只产生一次目标 Delivery，原始群消息不需要批量复制进 RA |
| RA 实例提交收件后在发送回执前退出，另一合格实例接手。随后撤销该入口调用权，发送新请求 | 原决定的重投得到同一份收件结果，原调用方无需等待 Run 结束。新请求被拒绝，不能改发到同名入口，Today Use 的独立订阅仍有效 |
| 同 Host 两条通道、同 App 多个 worker、规则进程在待回执期间重启 | 仅绑定通道执行。新进程不能靠重用局部请求编号领取旧回执。恢复须依靠已核验的持久请求记录 |
| 旧 HOME、旧 Lua 包、无插件 Chat | [原验收](../../spec/README.md#首版验收)全部继续成立。原 ID 流、消费位置和未确认项可接续 |

## 6. 与现行设计的衔接

- 旧 RA 的私有流只含 `event_id`，收件端按本库查询。跨宿主信封必须使用单独的流和收件逻辑，不能给原有 `runtime` 组混入外部消息。[发布逻辑](https://github.com/wyw-ai/loom-remote-agent/blob/f3e4e022373c9d904b6cdc569960e30f2e399299/src/bus/redis_stream.rs#L88-L98) · [本地消费](https://github.com/wyw-ai/loom-remote-agent/blob/f3e4e022373c9d904b6cdc569960e30f2e399299/src/bus.rs#L132-L165)
- RA 可沿用原有的工具登记、回执提交和等待条件检查。将 OIS 在途请求与跨宿主待发记录接入同一事务，回执进入现有 ToolCall 处理。不得同时由旧 HTTP 路径再执行一次。[回执事务](https://github.com/wyw-ai/loom-remote-agent/blob/f3e4e022373c9d904b6cdc569960e30f2e399299/src/store/work.rs#L463-L530) · [Code Mode 调用点](https://github.com/wyw-ai/loom-remote-agent/blob/f3e4e022373c9d904b6cdc569960e30f2e399299/src/engine/tools.rs#L524-L578)
- 现行 OIS 的调用关联在内存中，OIC 的近期结果缓存有容量和期限。要满足本稿的恢复目标，OIS 需要持久受理、派发状态和结果记录。[OIS 调用](https://github.com/wyw-ai/loom-oi/blob/13c1c7adbb678d93b2b85bae15707091ca0fef0c/internal/ois/invoke.go#L86-L107) · [OIC 缓存](https://github.com/wyw-ai/loom-oi/blob/13c1c7adbb678d93b2b85bae15707091ca0fef0c/internal/oic/host.go#L615-L631)
- RA 的 OIC SDK 按[统一事件协议](../../spec/protocol.md)复用本进程 Core，双向调用和回执走 Redis Streams。普通外部消费者协议、RA 自己的 Run 输出流、独立 OIC 的 WS/WSS 和 Chat 客户端 RPC 均保留。
