# AGENTS.md（kit）

共享库与插件设施的规则，对所有使用 kit 的模块生效。全仓通用契约（§0–§12、§16–§18）在仓库根的 `../AGENTS.md`，
两份同时遵守；章节编号全仓唯一，本文件是 §13.6 与 §14。各包的用途与用法见 `README.md`。

## 13.6 共享库 kit（backend/kit）

- 两个以上模块已各写一份、或确定都要用的代码才进 kit；kit 包不得 import 任一模块（含其 internal）。
- 新加 kit 包时在 `README.md` 的包清单里补一行（用途、哪一层可用），并在使用方的 depguard 里按层放行或禁止。
- 分层边界随包走：`kit/dbx`（含 pgx）仅 data 层；`kit/httpx` 仅 server/cmd；`idgen`/`paging`/`notifycontract` biz 可用（depguard 强制）。
- 与 core 对齐的任何契约（jsonb json 标签、状态/来源字面量、事件正则、`InsertEventSQL`/`DedupGateSQL`）只改 `kit/notifycontract`，禁止在 notify 或 core 里复制字面量（其它 `kit/<x>contract` 同理）；biz 侧用类型别名/常量再导出保持包内名称不变。
- notify 的 `SilenceWindow` 以契约结构为底层类型（非别名）以挂 `Contains` 方法，json 标签随契约。
- 后台处理与入口限量的公共构件（2026-12 起，biz 可用）：
  - `kit/workq.Runner`：租约批处理（一条语句 SKIP LOCKED 领取并推后下次可领取时间 → 逐条处理 → 围栏落账）。
    领取次数超限不执行直接放弃、永久失败放弃、暂时失败退避重试、落账失败按一次失败处理、停机不计尝试并放回、
    同批续租、并发批内处理、处理器 panic 兜住——这些规则只在这里写一份。各域只提供 `Store`（Claim / Done /
    Drop / Retry，可选 Renew / Release）与「处理一条」的 `Handler`，策略以 `Policy` 给出。
  - `kit/workq.Drain`：逐行事务处理（事务内行锁领取一行、处理、同事务提交；失败回滚后用 `RecordFailure`
    独立记一次失败；连续失败收手）。给「处理 = 几条写入」的发件箱用；含外部调用的用 Runner。
  - `kit/workq.Rotation`：「看一批、下一轮接着看、看到头从头来」的轮转游标（全量巡检用，不再只取最早 N 条）。
  - `kit/workq.Walk`：水位线读取（按键严格升序分页；只在处理成功后越过；失败停在那条之前；读满页数报积压）。
    回看 / 去重由调用方按需在水位线之前一段距离重读并自行去重。
  - `kit/throttle.Window` / `Gate`：按来源键的固定窗口计数（请求数 + 失败数）与并发闸。匿名与机器入口
    （登录、分享链接、开放接口、Web 终端票据、回调）一律接上，不自己写限速器。
  - `kit/dbx.LeaseQueue`（仅 data 层）：租约队列表的领取 / 续租 / 落账 / 重试 SQL 与围栏只写一份；新的队列表按
    `status / attempts / next_time / last_error / done_time` 建列（部分索引 `(next_time) WHERE status = 待处理`），
    仓储只写 RETURNING 的列与 Scan。列名不同的表用 `ErrorCol / DoneCol / TouchCol` 映射，不要再手写这四条语句。
  - `kit/eventbus`（信封 / 主题 / 门闩 SQL，biz 可用）、`kit/eventbus/natsbus`（NATS 连接、发布、订阅、死信；data / worker 层）、
    `kit/eventbus/pgoutbox`（发件箱 relay；data / worker 层）、`kit/eventbus/events`（各主题的载荷结构，两端引用）：
    跨服务的「发生了什么」走总线，不再加「表 + 对方轮询」。规矩：发布只在业务事务里写发件箱（`PublishTx` / `OutboxInsertSQL`），
    每服务一张发件箱表（core 的按命名护栏叫 `system_event_outbox`）、一条 relay；消费处理器在业务事务里先过 `Consume` 门闩再写业务，重复投递按成功返回；不可能成功的
    返回 `ErrDrop` 进死信；有先后关系的主题订阅时 `Ordered: true`；消费者随所属域的循环分组登记（`SERVER_LOOPS`）；
    命令类工作队列（要租约 / 围栏 / 按条件领取）不上总线。每个服务一个 NATS 用户，发布权限限定自己的主题前缀。
    每个发布服务都要有一条 `HousekeepOutbox` 循环（接没接总线都跑：待发布超过 7 天放弃并告警、落定超过 7 天删除），
    发件箱的待发布数进积压指标。
  - 环境变量前缀是项目名 `REBORN_`（`kit/bootstrap.EnvPrefix`），不是框架名；旧前缀 `KRATOS_` 只在过渡期被读取（新名优先、
  启动 WARN），新代码、文档、脚本一律用新名。项目级的命名（流名、主题、请求头、指标 meter、进程名）也都用 `reborn`。
- `kit/txrun`（biz 可用）：事务句柄的窄视图与 `Manager`，各服务的 data 层以 pgx 适配（core 直接 import 它，别名包已删除）。
  - `kit/planeid`（server / service / data）：core 与各数据面之间的签名身份头（用户身份或服务身份，每请求现签：签名绑定方法 + URI + 请求体摘要 + nonce，60 秒有效，校验方拒绝重放；密钥环支持 `新,旧` 轮换）；
    `k8scontract` 的身份校验已改为经它实现。新的数据面不要再写一份签名 / 校验。
  - `kit/aicontract`（两端引用）：core ↔ AI 数据面的路由、信封、错误体、工具目录与内部接口的请求 / 响应结构。
    助手 / 智能体接口的消息类型沿用 core 的 `api/assistant/v1`、`api/agent/v1`（ai 模块只引用 core 的 api 包，depguard 禁止其 internal）。

## 14. 插件（kit/plugin + kit/plugin/host + kit/pluginhost）接入契约

本机插件：把可替换的出站适配器（采集器、通知渠道）放进独立的子进程，宿主服务经本机 unix socket 调用。
通用设施在 `kit/plugin`（插件侧 + 协议）、`kit/plugin/host`（进程隔离、限额、热替换）、`kit/pluginhost`（登记表对接、自动发现、清单与签名核对；纯数据契约在子包 `pluginhost/contract`）、
`kit/cmd/pluginctl`（发布工具）；管理面在 core 的 `plugin` 域。发布与运维约定见 `kit/README.md`。

### 14.1 什么可以做成插件

- 只有「纯出站 I/O、失败时宿主已有重试 / 降级兜底」的适配器接缝可以：目前是资源采集器（`cmdb` 分组）与
  通知渠道（`notify` 分组）。
- 禁止做成插件：鉴权 / 权限 / 会话、事务与状态流转（工作流、工单、事件）、管道的路由 / 聚合 / 去重 / 死信、
  租约与选主。插件调用**不得出现在数据库事务内或持锁期间**。
- 内置实现留在宿主进程里，插件只做增量：加入插件路径的改动不得改变任何内置实现的行为、存储格式与接口形状。
- 插件没有沙箱（与宿主同一系统用户）：只接入自研或受信的插件；安全靠「强制签名 + cgroup + 部署隔离」，
  不靠对插件代码的信任之外的任何假设。

### 14.2 分层

- 插件宿主（`pluginhost.Host`、`host.Manager`）只出现在 **data 层与 cmd 装配**；biz 只定义窄接口
  （如 `PluginProvider` / `ChannelSender` / `PluginSyncer`），由 data 实现。`kit/pluginhost/contract` 与各域的
  `kit/*contract/plugin.go` 不依赖驱动，biz 可用；core 的 depguard 禁止 biz import `kit/plugin`、`kit/plugin/host`
  与 `kit/pluginhost` 根包。
- 宿主装配走 wire；未启用插件运行时（`plugin.enabled: false`）时接口值为 nil 或适配器报「本实例做不了」，
  **缺省关闭且关闭时行为与接入前完全一致**。
- 登记信息（版本、文件、摘要、签名、插件清单）只来自宿主发现的文件（`RegisterDiscovery`），任何接口不得
  接受手工录入；宿主对登记表只读，只写自己的心跳、发现结果与实例状态。

### 14.3 新增一个分组要改的地方（缺一不可）

1. `kit/pluginhost/contract` 的分组清单 + 迁移里 `ck_plugin_bundle_group`（新迁移）+ 给该服务的数据库角色授权。
2. `kit/<域>contract/plugin.go`：调用契约（方法名、请求 / 响应结构、上限），附契约测试。
3. 宿主服务：`kitconf.Plugin` 配置段、`pluginhost.NewFromConf`（给出本分组的缺省上限）、比对循环（随执行
   该工作的角色启动）、data 层适配器、`configs/config.yaml` 里带注释的示例。
4. core：引用插件名的业务域实现 `bizplugin.UsageChecker`（保留名、仍被引用的插件名），在
   `core/internal/biz/biz.go` 的 `NewPluginUsageCheckers` 登记；业务数据引用插件名的写入路径要在同一事务里
   对 `plugin_item` 加共享锁复核（与删除插件互斥）。
5. 一个可编译的示例插件（`<服务>/examples/`）与端到端测试（测试二进制自身充当插件，走真实进程）。

### 14.4 宿主侧必须遵守

- 每次调用带超时；调用超时要短于调用方自己的时限（否则卡死的插件永远不会被判定并重启）。
- 凭据只随调用传入并用 `plugin.WithSecrets` 声明；插件拿不到 DSN、主密钥、JWT 密钥。
- 插件的输出一律当作不可信：结构、大小、取值范围逐项校验，任何一项不合格整次操作按失败处理。
- 多实例：各实例的插件可以不同。领取工作前先判断本实例做不做得了（采集任务按 `ClaimScope` 过滤；通知任务
  由适配器报 `ErrChannelNotReady` 放回、不计尝试、不计入熔断），不得把「本实例没有这个插件」记成业务失败。
- 插件操作必须幂等或可重入：进程崩溃后在途调用会重来。

### 14.5 测试与评审

- 第 10 节的清单之外，涉及插件的改动另须：`kit/plugin`、`kit/pluginhost` 在 Linux + cgroup 下跑一遍
  （macOS 上是降级的采样隔离）；端到端测试覆盖「未加载 / 停用 / 崩溃后恢复 / 不合规输出」四种情形；
  回归确认内置实现的既有测试未改且通过。
- 评审时逐项确认 14.1 的「禁止」与 14.2 的「缺省关闭」。
