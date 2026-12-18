# kit — core / notify 共享基础库

单仓多模块：被 `backend/core`、`backend/notify` 以 `replace ../kit` 引用（不发版本号）。
只收纳**两个模块已经各自写了一份**的代码（README「共享工具提取规则」：第二个使用方出现才提取）。

| 包 | 内容 | 允许 import 的层 |
|---|---|---|
| `bootstrap` | 配置加载：内嵌的共享基线 `shared.yaml`（全部服务必须一致的键只写这一处）→ 服务 `configs/` → `REBORN_` 环境变量；`Run[B](Options, plan)` 是数据面 main 的全部流程（`-conf` 标志 → slog 日志 → `Load` 进服务自己的 `conf.Bootstrap` → `keycheck`（清单取 `conf.Bootstrap.SharedKeys()`，配置类型不实现 `kitconf.SharedKeySource` 编译不过；再经 `keycheck.Audit` 核对配置里没有漏登记的密钥）→ wire 注入 → kratos App，`StopTimeout` 缺省 30s）：各 main 只剩服务名与 `wireApp`；`NewApp` 单独可用 | cmd |
| `kitconf` | 各服务 `internal/conf/conf.proto` 共用的配置结构（`HTTP`（含 `pprof` 开关）/ `Database` / `Master` / `Plugin` / `Bus` / `Outbound`（出站地址策略：`allow_private` / `allow_loopback` / `allow_cidrs` / `allow_hosts`，经 `netguard.FromConf` 变成 `Policy`）），源文件 `proto/kitconf/common.proto`，`make gen` 生成；服务侧经符号链接 `<服务>/kitproto → ../kit/proto` 引入。另有配置取值辅助 `Dur(d, def)` / `Num[T](v, def)`（非正值取缺省）与 `Retention(d) (keep, set)` / `RetentionOr(d, def)`（保留期：未设置取缺省，显式 0 = 不删除——全部服务只用这一种写法）；手写的 `SharedKey` / `SharedKeyMaster·K8sInternal·AIInternal` / `SharedKeySource`（各服务 `internal/conf/keys.go` 实现，不依赖驱动；核对在 `keycheck`） | conf / data / worker / cmd |
| `roles` | 进程角色解析：`Set`（`Has` / `List(order...)`）、`Resolve`：`SERVER_ROLES` 优先于配置 `server.roles`，空 = 全部角色，未知角色名报错；`Legacy` 在配置键迁移期读旧键并 WARN。各服务不再自带 `Roles` 类型 | server / conf |
| `keycheck` | 共享密钥一致性核对：core 把主密钥 / 内部签名密钥的指纹登记进 `system_key_check`，其余服务启动时比对，不一致启动失败。核对清单由各服务 `conf.Bootstrap` 实现 `kitconf.SharedKeySource`（手写 `internal/conf/keys.go`）声明，`bootstrap.Run` 缺省取它，main 不再手列；`Audit(cfg, keys)` 用反射核对配置里按约定一定是共享密钥的值（`kitconf.Master.key`、名为 `internal_key` 的字段）都在清单里，漏登记即启动失败 | cmd |
| `httpx` | protojson 编解码、8MiB body 上限（413）、protovalidate 钩子、日志敏感字段掩码、服务器超时加固、slog 日志装配；`NewPlaneServer(c *kitconf.HTTP, PlaneOptions)` 是数据面 HTTP 监听的唯一装配入口：recovery → tracing → 访问日志 → validate → rate-limit → 业务中间件、过滤器 → 限体、`/healthz`（`Probes` 按序执行，任一失败 503 且应答只有固定文案、错误原文只进日志）、`/livez`、`/metrics`、`pprof` 配置开关（只应答回环地址）、切断 kratos 对 `http.DefaultServeMux` 的回退；`StopAfter(srv, wait)` / `StopHook(fn)` 表达停机顺序；`AuthFailureFilter(window, keyFn, statuses...)` 机器入口按来源的认证失败窗口（常量 `AuthFailureLimit = 20` / `AuthFailureWindow = 1m`，与 core 同口径：处理器以 401 / 403 结束记一次失败，封禁期内 429 `RATELIMIT` 带 `Retry-After`；`NewAuthFailureWindow()` 每个监听一份；`SourceKey(trusted)` / `ClientIP` / `LimitKey`（IPv6 按 /64）/ `ParseTrustedProxies` 取来源键，只在对端落在可信代理网段时采信 `X-Forwarded-For`）。notify ingress、cmdb webhook、job 执行节点协议、ai / k8s 内部接口与 Agent 隧道入口都接了它 | server / cmd |
| `netguard` | 出站地址防护（SSRF）：`Policy{BlockPrivate, BlockLoopback, BlockLinkLocal, Allow []netip.Prefix, AllowHosts}`（`Strict()` 三类全拒；`FromConf(*kitconf.Outbound)` 由配置放宽；链路本地 / 云元数据 / NAT64 / 6to4 / IPv4 映射按内含地址判定；未指定、组播、保留段任何策略都拒）、`Policy.Check / Blocked / UnsafeHost`（保存配置时的字面量门）、`NewDialer(policy, timeout)`（先解析、逐地址判定、任一不允许整体拒绝——免疫 DNS 重绑定与混合记录；`Check` 钩子叠加调用方规则）、`Dialer.Transport(base)` / `Transport(policy, base)` / `NewClient(policy, timeout)`（不跟随跳转、不读环境变量代理；调用方自带 `Proxy` 时判定的是代理地址）。兼容入口 `BlockedIP` / `UnsafeHost` = Strict。**守护测试** `TestNoBareOutboundClients` 扫全仓非测试代码里的 `http.Client{` / `http.Transport{` / `net.Dialer{` / `net.Dial(`：不在白名单（平台内部地址、纳管集群 API Server、工具 / 示例）内、又没 import 本包的即失败 | biz / data |
| `breaker` | 熔断器（进程内 `Breaker` + 跨实例 `Shared`）：按键记出站调用结果，比例判定（滑窗 / 最少样本 / 失败率）与连续失败判定可选其一或并用，打开一段时间后半开放**一个**探测（探测方失联满 `ProbeTimeout` 再放一个），探测成功关闭、失败再开；`Do(ctx, key, fn)` 包住一次调用（开着直接 `ErrOpen`，调用方 cancel 不计、给这次调用设的超时计失败），或 `Allow / Report / CancelProbe` 自己围住；`Observer` 钩子（`LogObserver` 记日志）出指标；`Shared` 以 `Store`（通知管道的 `notify_channel_health` 表实现它）共享视图、存储故障退化为本地。通知渠道（60s 滑窗 ≥10 样本 >50% → 60s）、监控数据源（连续 3 次慢失败 → 30s）、CMDB 采集源（提供方:采集源）、k8s 集群连接（传输层错误）、AI 模型（按模型）都接在它上面；新接入用 `Default()`（连续 5 次失败 → 30s） | biz / data |
| `dbx` | pgxpool 构造 + Ping、`WithTx/WithTxOptions`、`LikeContains` 转义、`NilIfEmpty/NilIfEmptyBytes/TextArray`、advisory lock 专用连接（持锁连接探针经 `kit/probe` 交给 `loop.Leader`）；**错误口径**：`Constraint` / `IsUniqueViolation` / `IsForeignKeyViolation` / `IsExclusionViolation`（约束名可选）、`MapUniqueViolation(err, 约束名→哨兵)`、`OrNotFound` / `OrNotFoundf`（ErrNoRows → 业务哨兵，找不到一律哨兵、不用 `nil, nil`）、`MissingOrConflict`（乐观锁 0 行时区分不存在 / 版本冲突）；**jsonb**：`JSON[T]`（Scan / Value 适配）、`DecodeJSON`；**列表查询**：`Cond`（`Where()/WhereArgs()` → `And("col = ?", v)` / `Keyword` / `UUIDs` / `Alive` / `Raw` / `Add`，占位符自动编号）+ `Page(ctx, db, PageQuery{...})` 一次包掉 count + LIMIT/OFFSET，`ORDER BY` 只能从 `Sort` 白名单取（`NewestFirst` 为缺省）；**租约队列** `LeaseQueue`（经 `NewLeaseQueue` 构造，表名 / 列名不合法 panic，`Pending` 支持整型 / 字符串枚举）、`ValidIdent`；**时间分区维护** `Partitioner{Table, Column, Granularity(Monthly/Daily), Owner, OnCreate}`：`Ensure / EnsureAhead`（独立建表 + CHECK、属主对齐父表、短事务 lock_timeout 2s 锁 DEFAULT → 迁出 → ATTACH，边界字面量带 `+00`）、`DropBefore`（上界 ≤ cutoff 的分区逐个短事务 DROP，按模式名 + 表名匹配）、`PurgeDefault`（DEFAULT 里过期的行）、`Current`（数据库时钟下的当期）——通知运行表、CMDB 历史、判定记录、k8s 审计四处只用这一份 | **仅 data**（含 pgx 依赖，depguard 禁止 biz/service import） |
| `loop` | kratos 托管的后台循环 `Loop`（忙则连续、闲则按周期、出错退避、panic 兜底；**两段式停机**：Stop 先关准入、在途迭代在不受取消的 ctx 上跑完、Stop ctx 超时才硬中止）、选主 `Leader`（持锁连接每轮探活，连接断即失主）、`PurgeBatched`。各服务不再自带循环实现 | biz / worker |
| `probe` | `loop` 与 `dbx` 之间的极小契约：持锁连接的健康探针槽位（只有标准库） | data / biz |
| `obs` | 指标底座 `NewMeter(service)`：一个 MeterProvider + `<svc>_loop_runs_total` / `<svc>_loop_items_total`（`loop.Recorder`）+ `<svc>_queue_outcomes_total`（`workq.Recorder`，装成进程级钩子）+ `Meter()` 给服务登记自己的指标；各服务的 `Metrics` 嵌入它 | server |
| `instance` | 进程实例标识 `ID(maxLen)`：主机名 + 启动随机串（截长时保留随机串），做心跳主键 / 属主令牌前缀 / 实例登记 | server / worker |
| `secretbox` | AES-256-GCM 凭据加密（key = sha256(主密钥)；密文 v2 = `SB`‖ver‖kid(4)‖nonce‖ct，旧格式 nonce‖ct 仍可 Open）；主密钥支持逗号分隔多把（"新,旧"）轮换，第一把用于 Seal、其余只 Open；`Sealer` / `Opener` 接口区分只写 / 只读面（core 只 Seal、数据面只 Open）；`HashToken` / `TokenMatches` / `ParseToken` 是接入令牌（`<id>.<secret>`，sha256 落库、常数时间比对）的公共工具 | data |
| `secretmask` | 凭据掩码：`New(凭据…)` 得到 `Masker`，把文本里出现的凭据（含按行拆开的私钥、JSON 转义与 URL 编码变体）替换为 `********`；`Mask` 一次性处理完整文本（只读、可并发），`Write` / `Flush` 流式处理一条输出流（不把凭据或 UTF-8 字符切成两半）；短于 4 字节的值不掩码；`BasicAuth` 给出请求头里的编码供调用方列为掩码目标。哪些值算凭据由各域的执行节点自己给出（job / cicd / provision 的执行节点共用） | 任何层 |
| `logbuf` | 执行节点上报日志的有界缓冲 `Buffer`：输出攒够或定时封成带序号的块（`Chunk`），封好的块保留到引擎确认（失败后从确认序号之后重传）；缓冲满时 `Append` / `AppendUntil` 阻塞（背压）、不丢日志，租约失效时 `Discard`。job / cicd / provision 三个域的节点共用这一份骨架，各自把 `Chunk` 转成本域的协议块（根 AGENTS.md §4.5：复用骨架，不复用节点） | runner |
| `workq` | 后台出队处理的公共构件（规矩见 [AGENTS.md](AGENTS.md) 13.6）：`Runner`（租约批处理：一条语句 SKIP LOCKED 领取、批内并发、续租、围栏落账、失败退避 / 放弃）、`Drain`（逐行事务：事务内领取一行、处理、同事务提交，失败回滚后单独记失败、连续失败收手）、`Rotation`（轮转游标）、`Walk`（水位线读取：只在处理成功后越过）、`Truncate` | 不限（dbx / httpx 的层限制除外） |
| `throttle` | 入口限量，进程内计数，只算实例自我保护（N 个实例就是 N 倍阈值；全局口径要落共享存储）：`Window`（按键的固定窗口计数：请求数 + 失败数）、`Gate`（并发闸）、`Known`（「调用方声明的标识是否存在」的短时缓存；可选负向缓存 `NegativeTTL`，让同一个伪造标识在有效期内不再查库） | 不限（dbx / httpx 的层限制除外） |
| `idgen` / `paging` | UUIDv7；分页规整（缺省 20、上限 100、页码夹紧防 OFFSET 溢出） | biz |
| `operator` | 请求上下文里的「当前操作者用户 ID」：传输层鉴权后 `WithID` 注入，data 层写审计列时 `FromContext` 读取；不依赖传输层与 JWT（core 的 `internal/pkg/operator` 已改为转发） | biz / data |
| `deps` | 依赖结构体的必填校验 `Require(what, fields)`：构造函数参数超过六个改收 `Deps` 后，漏填不再被编译器发现，由它在启动时报出（core 的 `internal/pkg/deps` 已改为转发） | 任意层 |
| `storage` | 对象存储最小抽象 `ObjectStore`（Put / Get / Delete，`ErrObjectNotFound`）：驱动实现在各服务 data 层（本地磁盘、S3 兼容——签名见 `sigv4`）（core 的 `internal/pkg/storage` 已改为转发） | biz（接口）/ data（实现） |
| `monitorpipeline` | 告警事件流水线里与 I/O 无关的**引擎逻辑**（标签改写、CMDB 关联与富化、丢弃表达式、模板、规则间 / 拓扑抑制、升级计算），core 的模拟触发与 `backend/monitor` 的评估引擎两边同源；数据形状在 `monitorcontract`。**改动要过 `contract_test.go` 的契约向量**（固定输入 → 固定输出，覆盖全部主要导出函数）：向量失败即语义变化，两边要一起改 | biz / data |
| `notifycontract` | core 控制面与管道共享的**数据契约**：jsonb 结构体、状态常量、事件类型/模式正则与匹配（`MatchPattern/TagsMatch/WindowContains`）、限流语义（`RateLimit.Rate/Capacity`、按类型缺省）、模板白名单函数 `TemplateFuncs`、SSRF 判定 `PrivateIP/UnsafeWebhookHost`、`notify_event` INSERT 与 `notify_dedup` 门闩 SQL | biz / data |
| `plugin` | 本机插件运行库的**插件侧与协议**（只依赖标准库）：插件侧 `Serve` / `Handler` / `WithMeta` / `MetaFlag`；协议元素 `Error` 与错误码、宿主调用错误哨兵 `ErrNotFound / ErrUnavailable / ErrTimeout / ErrTooLarge / ErrDisabled / ErrClosed`、`WithSecrets / Secrets`（调用方声明凭据，宿主脱敏）、`SignedMessage`（签名覆盖什么）、`Handshake`。插件二进制只 import 本包，不会编进宿主代码；宿主与插件共用的线上细节在 `plugin/internal/protocol` | 插件的 `main`；调用插件的 data 适配器（只认错误哨兵与 `WithSecrets`） |
| `plugin/host` | 本机插件运行库的**宿主侧**：`Manager`（准入校验 SHA-256 / ed25519、按需拉起与空闲回收、进程数上限、调用超时 / 并发 / 大小上限、崩溃退避与隔离、卡死检测、内存 / CPU / 进程数限额、热替换、`Disable / Enable / Restart`）、`Spec` / `Limits` / `Options` / `Status` 与状态常量、`Isolation`（Linux 配了 `CgroupParent` 时由 cgroup v2 强制，否则是周期采样超限即杀——生产应设 `RequireCgroup`）。一个插件包（一个可执行文件）承载多个插件、共用一个进程。详见包注释 | data（宿主适配器）/ cmd |
| `pluginhost` | 把 `plugin/host` 接到共享的登记表上（迁移 0096 / 0097）。子包 **`pluginhost/contract`** 是 core 与宿主服务共享的纯数据契约（分组 `notify` / `cmdb`、`Limits`、`ItemMeta`、插件清单 `Manifest` / `DecodeManifest`、命名正则、实例状态常量），只依赖标准库，biz 层只 import 它（core 的 depguard 禁止 biz 引用 `kit/plugin`、`kit/plugin/host` 与 `kit/pluginhost` 根包）；根包保留同名转发。`Host.Sync` 每轮：上报心跳（含实例标识冲突检测）→ 扫描本机插件目录并上报发现的文件（摘要、清单、签名；文件稳定两轮才报）→ 对齐登记表（加载 / 热替换 / 启停 / 重启 / 卸载）→ 上报本实例状态。加载时拉起进程并核对：进程握手自报的清单必须与登记信息逐项一致，否则不生效。`NewFromConf` 按 `kitconf.Plugin` 一步装配，**缺省强制签名与 cgroup**（开发环境用 `allow_unsigned` / `allow_no_cgroup` 放行）。登记表读不到时保持现状 | `contract`：biz；根包：data / cmd |
| `txrun` | 事务句柄的窄视图（`Tx.Exec/QueryRow`）与 `Manager.WithinTx`；各服务 data 层以 pgx 适配，biz 用例跨域同事务写业务与事件 | biz / data |
| `provisioncontract` | core 控制面与资源编排引擎 / 执行节点（`backend/provision`）共享的**数据契约**：栈 / 运行 / 计划 / 未采纳状态的状态字面量、jsonb 结构（变量、引用快照、状态输出、中性变更集 `ChangeSet` 及其规范化与摘要、守卫结论、结果摘要）、各项上限、引擎 ↔ 节点协议（路径、请求头、任务与上报结构、接入令牌、契约版本）、模板文件摘要 `FilesDigest`、输出值摘要 `OutputDigest`（引用快照里的 `Digest`，两端都用它算）、状态写入的资源集合规则 `CheckStateDelta` | biz / service / data |
| `planeid` | core 与各数据面之间的签名身份头：`Identity`（用户身份或服务身份）、`Signer` / `Verifier`（HMAC-SHA256，签名覆盖身份 + 请求方法 + 请求 URI + 请求体摘要 + 一次性 nonce，60 秒有效；校验方记住窗口内的 nonce，重放即拒）；密钥环 `ParseKeyring`（配置值逗号分隔多把：第一把签名、全部校验，轮换时两边同时配 `新,旧`）；`k8scontract` 的身份校验经它实现 | server / service / data |
| `aicontract` | core ↔ AI 数据面（`backend/ai`）的协议：内部路由、信封（protojson 请求 + 委托令牌 + 可用工具 + 操作者 + 页内上下文）、错误体、工具目录、core 对数据面开放的内部接口的请求 / 响应 | biz / service / data |
| `eventbus` / `eventbus/natsbus` / `eventbus/pgoutbox` / `eventbus/events` | 事件总线（见 [AGENTS.md](AGENTS.md) 13.6）。`pgoutbox.NewRelay(…, RelayOptions{Ordered})`：`Ordered: true` 时 relay 内部选主单实例（`Locker` + `LockKey` 必填）、一批内按入箱顺序发布、某条失败就停在它那里（它退避重试、后面的放回不越过）——同一对象的先后事件要按写入顺序到达时用（monitor）；`Ordered: false`（core / job）多实例并发、失败条目单独退避，调用方须注释为什么消费者不依赖顺序。不连总线的数据面把事件写进自己的发件箱、由 core 的 relay 代发（资源管理数据面的 `cmdb_event_outbox`：对账改了同步资源的属性时写 `cmdb.ci.synced`，循环 `event-relay-cmdb`，保留期维护与积压指标也在 core） | biz（信封）/ data、worker（骨干） |
| `cmd/busctl` | 总线运维工具：死信查看 / 重放、消费者积压 | 命令行 |
| `cmd/pluginctl` | 插件发布工具：`keygen`（生成 ed25519 密钥对）、`sign`（写出 `<文件>.sig`）、`verify`（按宿主的规则自检摘要、清单、签名） | 命令行 |

`plugin` / `plugin/host` / `pluginhost` 是「第二个使用方出现才提取」的例外：先于使用方落地（2026-12-01）。目前接入的是 `backend/cmdb`（采集器插件，调用契约见 `cmdbcontract` 的 `Plugin*` 类型）；`notify` 分组已在登记表与契约里预留，通知管道尚未接入。

插件的发布与登记（没有手工录入的环节）：插件程序用 `plugin.WithMeta(contract.Manifest{…})` 自描述 → `<文件> -plugin-meta > <文件>.manifest.json` 生成清单 → `pluginctl sign` 签名 → 三个文件放进各实例的 `plugin.source_dir` → 宿主自动发现并上报 → 在「插件管理」里确认。信任链：签名私钥只在构建流水线里，公钥在各宿主的配置文件里，所以拿到管理后台的账号也引入不了未签名的代码；宿主对登记表只读，只上报事实。

发布与运维约定：
- 原子发布：文件先写成临时名（`.tmp` / `.part` / `.partial` 后缀会被宿主忽略），写完再改名。宿主另有「连续两轮不变才上报」的兜底，但只有改名才能保证它永远看不到半截的文件。
- 升级要改版本号：同名插件包、版本号相同而内容不同的文件会被判为不可用（要么文件被改过，要么忘了改版本号）。
- 签名覆盖程序与清单：`pluginctl sign` 签的是「可执行文件的摘要 + 清单的规范字节」，所以要先生成清单再签名；之后两者任何一个有改动都要重新签。清单只是换了字段顺序、空白，或多了平台不认识的字段，不用重签。只签了可执行文件摘要的旧式签名不再认。
- 凭据脱敏：宿主调用插件时把凭据声明为敏感值（`plugin.WithSecrets`，脱敏在 `plugin/host` 实现），它在插件的输出进日志之前、在插件返回的错误信息里都会被换成星号。只挡得住原样输出。
- 密钥轮换：`plugin.trusted_keys` 可以配多把。先把新公钥加进各实例的配置并重启 → 用新私钥重新签名并发布（或只替换 `.sig` 文件，然后在「待登记」里重新登记以更新登记表里的签名）→ 全部插件包都换成新签名后，再从配置里去掉旧公钥。
- 插件不要打印请求内容：插件的标准输出 / 标准错误会进宿主日志，而凭据就在每次调用的请求里。
- 各实例能力可以不同：数据面只领取本实例做得了的任务（内置采集器 + 已加载的插件）；所有实例都做不了的任务等 2 分钟后才会被领走并判失败。
- 停用即不运行：登记表里停用的插件包不会被加载（加载要拉起进程核对清单），启用时才按当时的规格加载。
- 内核要求：cgroup 隔离需要 Linux 5.7 及以上（进程在创建时直接放进 cgroup）。

平台代码管不了、要靠部署保证的：宿主服务以独立的低权限用户运行、插件目录只对发布账号可写、用网络策略限制出口——插件与宿主同一系统用户，文件与网络的访问权限相同（没有沙箱），所以只适合自研或受信的插件。

契约包的守护：两模块的 proto 里重复的正则字面量由各模块的守护测试与 `notifycontract` 常量比对。

约束：kit 不 import 任一模块的 `internal`；本地多模块开发可建 `backend/go.work`（`use ./core ./kit ./notify`，已 gitignore）。
数据面骨架（2026-12 收口）：六个数据面（notify / monitor / job / cmdb / k8s / ai）的 main、HTTP 监听、健康检查、指标、角色、循环都只用上面 `bootstrap.Run` / `httpx.NewPlaneServer` / `obs.NewMeter` / `roles` / `loop` / `instance` / `kitconf.Dur·Num·Retention` 这一份实现；新数据面照抄 `ai` 的 `cmd/ai/main.go` 与 `internal/server` 即可。
守护测试：`core/internal/biz/notify/contract_guard_test.go` 比对 proto 正则字面量；`secretbox` 向量测试锁定密文格式（两端互通）。

