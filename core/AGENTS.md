# AGENTS.md（core）

控制面 core 特有的规则。全仓通用契约（§0–§12、§16–§18）在仓库根的 `../AGENTS.md`，两份同时遵守；
章节编号全仓唯一，本文件只有 §15。共享库与插件的规则（§13.6、§14）在 `../kit/AGENTS.md`。

## 15. core 代码结构约束（2026-12 整理后生效；由 `core/internal/arch_test.go` 把关）

- 单个手写源文件不超过 1200 行（生成的 .pb.go / wire_gen 不算）。超过的按功能块拆到同包的别的文件（纯移动，
  不改逻辑），不要调高上限。
- `internal/biz/<域>` 之间不得互相 import；只有 `notify`、`file` 这两个基础设施性质的域可以被任何域直接依赖，
  既有的 `aiplane → system`、`ticket → workflow` 在白名单里（只减不增）。新的跨域需求走顶层 `internal/biz`
  （组合根）的窄接口 + 适配器。
- 组合根里每个提供域一份端口 `ports_<提供域>.go`（`CIPort` / `OncallPort` / `TicketPort` / `WorkflowPort` /
  `PermissionGates`）：带身份的查询一律收 userID、权限与数据范围在端口里解析一次；适配器按「消费域_adapters_提供域.go」
  分文件（如 `incident_adapters_cmdb.go`），只做类型与签名的对接（一行转发端口），不写业务规则——业务规则放回
  提供域（如 `bizticket.FillTextFields`）或消费域。提供方用例 / 端口能直接满足窄接口时用 `wire.Bind`，不写适配器；
  接口权限判定用 `AuthzUsecase.Gate(rpc)` 构造，不要再写只有一行 `Allowed` 的适配器类型。
- 构造函数的参数超过六个就改收依赖结构体（`Deps` / `XxxDeps`），wire 用 `wire.Struct(new(Deps), "*")` 填充；
  必填项用 `kit/deps.Require` 在启动时校验（工单域是样板；`internal/pkg/deps` 只是转发），可选能力的字段 nil = 功能关闭。
- 分层由 `core/.golangci.yml` 的 depguard 把关：biz 禁止 import data / service / server / `kratos/transport` / pgx /
  `kit/dbx` / `kit/httpx`，以及 `kit/plugin`、`kit/plugin/host`、`kit/pluginhost` 根包（插件只认纯数据契约
  `kit/pluginhost/contract`）。数据面也用得上、与 core 无关的小工具放 kit（`kit/operator` / `kit/deps` / `kit/storage`），
  core 的 `internal/pkg` 同名包只保留转发。配置一律经 `kit/bootstrap` 进 `conf.Bootstrap`（如可信代理清单
  `server.trusted_proxies` 由 wire 注入 `*clientip.Proxies`），业务包里不读环境变量、不留进程级单例。
- 后台循环按域分组（`internal/worker/groups.go`），新加的循环挂到所属域的 `XxxLoops`，不要另起分组；
  进程以 `server.roles` / `server.loops` 决定跑哪些。
- 「流程结束后业务侧要做什么」只有两种写法：表单驱动的动作登记为工单的 `ActionHandler`（`biz.NewTicketActionHandlers`，
  `Strict()` 声明是否「审批即授权」），已经准备好、只等放行的操作用流程监听器 `OnInstanceFinished`；放行与否只调
  `bizworkflow.OutcomeOf(in).Granted(strict)`（规则只在 workflow 域）。不要再各自读 `Instance.Approval`、补查审批证据
  或各自实现动作队列。
- 新加一个「出队处理」的循环（表里有待处理状态、循环领取执行）时，把它的队列加进
  `core/internal/data/backlog_stats.go` 的积压查询（指标 `core_loop_backlog{loop}`，loop 名与循环名一致），
  并给待处理状态建部分索引；`TestIntegration_LoopBacklogs` 会核对清单里的每个队列都查得出来。
- 模块级的结构说明在根 `AGENTS.md` §17；改了模块职责或跨模块依赖时同步更新那里。各域职责、跨域依赖图与循环分组的
  详细说明在 `docs/architecture.md`（仅本地，不入库），本地有这份文件时一并更新。
- 新的出队循环一律用 `kit/workq.Runner`（租约批处理）或 `kit/workq.Drain`（逐行事务），不要再手写领取 /
  重试 / 放弃 / 放回；按位置扫表的用 `Rotation`（轮转）或 `Walk`（水位线）；匿名 / 机器入口的限量用
  `kit/throttle`。评审清单第 17 条的四个复发模式，用这些构件就是答案。
- 新的跨服务链路一律上事件总线（`kit/eventbus`）：主题与载荷先定在 `kit/eventbus/events`，发布方在业务事务里写
  发件箱，消费者在 `worker/<域>.go` 里随分组登记并在业务事务里过门闩。不要再新建「对方轮询的表」。
- 通知事件：新事件先在 `core/internal/biz/notify/events` 定义事件名常量与载荷 struct（json tag 就是模板里
  `{{ .Payload.xxx }}` 的键，发布后不改；一个 struct 对应多个事件名时带 `Event` 字段并实现 `Validate`），各域经
  `NotificationWriter.NotifyEvent(ctx, tx, biznotify.Notice{Payload: 该 struct})` 写入，不再传裸 map / 字节；模板只引用
  struct 里有的键，`events` 包的守护测试核对迁移预置模板的键与事件名、以及 `events.Raw / RawJSON` 只出现在白名单入口。
- 面向用户的接口只在 core：新功能缺省留在 core，只有确有性能瓶颈或会拖累 core 的重活（模型、集群、作业执行）才做成
  数据面服务（判断标准见根 `AGENTS.md` §17.8）；拆出后 core 保留 proto、路由、鉴权、授权、校验、
  限流，service 层只做转发（样板 `biz/aiplane` + `service/aiplane.Forward`，身份头 `kit/planeid`，流式用 `relaySSE`）。
  数据面主动调 core 只有两类：以委托 / 机器令牌回环公开接口，带身份头调 `/internal/v1/plane/*`。用户的访问令牌不出 core。
- AI 域（`backend/ai` 的 `biz/agent`、`biz/assistant`）的对抗性回归在 `adversarial_test.go`：模型读到的文字里夹带指令时，
  故障域工具的 id 恒为当前故障、写工具只认结构化来源里的对象、注入的放行 / 自动执行 / 发布参数被剥掉、范围外的
  写工具一律拒绝、交互式写工具没有确认不执行、目录外工具不执行、403 如实记为无权限、工具输出只是数据。
  改提示词、工具目录或裁决规则时这些用例必须过；新加一类工具先补对应的注入场景。
- 接口的「元数据」全部写在 rpc 的方法选项上（`api/system/v1/annotations.proto`），Go 里不再维护任何接口清单：
  `perm`（稳定权限码 `<域>.<服务>.<动作>`，授权存储 / 判定 / 登录档案 / 工具目录只认它；码一经发布不可改，改码 =
  新权限要配迁移；rpc 名字可以改）、`anonymous`（免登录）、`self_service`（需登录免接口授权）、`no_tool` /
  `secret_response` / `tool_allowed` / `read_only` / `resident`（助手工具目录）、`body_limit_bytes`（请求体上限 /
  流式透传）。注册表 `core/internal/pkg/opcode` 在包 init 核对每个 rpc 都有唯一的 perm，新加 api 文件要追加进
  `opcode.Files`（`TestRegistryCoversAllServices` 把关）；`service/aiplane` 的守护测试按响应字段名核对 `secret_response`
  没有漏标。core 启动时把注册表对齐到 `system_operation`，并把角色上已无 rpc 对应的孤儿码写进日志。
- 写操作审计：所有非 GET、未标 `read_only` 的接口调用（含被授权拒绝的、匿名入口）由 `server/audit.go` 自动记进
  `system_operation_log`（`kit/audit` 异步缓冲，凭据字段打码），不要在各域再各写一份"操作记录"；需要与业务同事务的
  变更留痕写统一的变更记录表（见下一条）。
- 配置类对象的变更留痕（谁、何时、对哪个对象、改了什么）一律写统一表 `audit_event`（`kit/auditevent`，迁移 0162），
  不得再为某个域新建留痕表：
  - 域的 biz 包用 `auditevent.MustModule` 声明模块码、对象类型、动作及其中文名，导出 `AuditModule()`，并登记进
    `core/internal/biz/audit_modules.go`（`audit_modules_test.go` 核对没有漏登记）。模块码、对象类型码、动作码发布后不改。
  - 写入：与业务写入同一事务用 `Module.Record`；仓储自己开事务、用例层拿不到事务句柄时用 `Module.RecordDetached`
    （提交后旁路写，失败只记日志，不影响业务结果）；数据层已持有 `pgx.Tx` 时用 `Module.Statement`。
  - 操作人 ID / 登录名 / 来源 IP / 请求 ID 缺省取自 ctx（`kit/operator`），不要自己传；后台任务没有操作人与请求 ID。
  - 明细用 `auditevent.Diff` 只记变化的键；凭据类字段由 `auditevent.SecretField` 打码，密码、密钥、令牌不得进明细。
    内容没有变化的保存不写记录。
  - 直连库的数据面进程（cmdb / cicd 等）要写时，在迁移里给它的数据库角色授 `INSERT`。
  - 保留期统一由 `data.audit_retention.config_change` 管；审计中心的「变更记录」页与筛选项由模块清单驱动，前端不用改。
  - 例外：量大或形态特殊的流水（资源实例变更历史、容器操作审计、日志链路查询审计）仍用各自的表，新增这类表须在
    评审里说明为什么不能用 `audit_event`。
  - 并入之前的四张旧表（`cmdb_schema_audit` / `plugin_audit` / `oncall_change_log` / `cicd_identity_log`）已停用，
    只为滚动升级保留，不得再读写。
- 各域变更留痕与操作日志的关联：审计中间件为每个写请求生成服务端请求 ID（= 那一行操作日志的主键），放在 ctx 里
  （`kit/operator.RequestID`）。各域的变更留痕表要有 `request_id` 列并填它（`audit_event`、资源变更历史、容器操作审计已如此），前端
  据此从变更记录跳到操作日志（`/audit/operation-log?id=`）。上一条例外里的独立留痕表按同一口径取列：操作人 ID + 登录名快照 +
  来源 IP + `request_id` + 时间；后台任务产生的留痕没有请求 ID，留空或填任务标识，并用来源列区分。
- core 与数据面之间的身份头（`kit/planeid`）签名绑定方法 + URI + 请求体摘要 + nonce，校验方拒绝重放；新的内部接口
  用 `Signer.SignRequest` / `Verifier.Verify`，不要自己拼头。凭据密文（`kit/secretbox`）带版本与 kid，主密钥与内部密钥
  都支持 `新,旧` 轮换；只做加密的仓储注入 `secretbox.Sealer`、只做解密的注入 `Opener`。
- 数据面服务没有证书时必须显式 `allow_plaintext: true` 才能明文监听（job runner API、k8s 隧道），与插件的
  `allow_unsigned` 同口径：危险的缺省一律关闭。
- 事务边界：事务由用例层 `txrun.Manager.WithinTx` 开启，经 ctx（`txrun.NewContext`）或 `txrun.Tx` 参数传给仓储；biz 永远只见
  `txrun.Tx` 窄视图（Exec / QueryRow）。data 仓储只在**单个仓储方法内部的多语句原子性**（如写配置行 + bump 版本号）时自开
  `dbx.WithTx`，不得在自开事务里调用别的仓储对象；`basedata.PgxTx` 只给确实需要多行结果集（Query / `FOR UPDATE` 多行）、
  `pgx.Batch`、`CopyFrom` 的仓储方法用，并在调用处上一行注明原因（`// PgxTx：……`）；只要执行面的用 `basedata.Execer(tx)`。
