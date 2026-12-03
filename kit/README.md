# kit — core / notify 共享基础库

单仓多模块：被 `backend/core`、`backend/notify` 以 `replace ../kit` 引用（不发版本号）。
只收纳**两个模块已经各自写了一份**的代码（README「共享工具提取规则」：第二个使用方出现才提取）。

| 包 | 内容 | 允许 import 的层 |
|---|---|---|
| `bootstrap` | 配置加载：内嵌的共享基线 `shared.yaml`（全部服务必须一致的键只写这一处）→ 服务 `configs/` → `REBORN_` 环境变量 | cmd |
| `kitconf` | 各服务 `internal/conf/conf.proto` 共用的配置结构（`HTTP` / `Database` / `Master`），源文件 `proto/kitconf/common.proto`，`make gen` 生成；服务侧经符号链接 `<服务>/kitproto → ../kit/proto` 引入 | conf / data / cmd |
| `roles` | 进程角色解析：`SERVER_ROLES` 优先于配置，空 = 全部角色，未知角色名报错 | server / conf |
| `keycheck` | 共享密钥一致性核对：core 把主密钥 / 内部签名密钥的指纹登记进 `system_key_check`，其余服务启动时比对，不一致启动失败 | cmd |
| `httpx` | protojson 编解码、8MiB body 上限（413）、protovalidate 钩子、日志敏感字段掩码、服务器超时加固、slog 日志装配 | server / cmd |
| `dbx` | pgxpool 构造 + Ping、`WithTx/WithTxOptions`、`LikeContains` 转义、`NilIfEmpty/NilIfEmptyBytes/TextArray`、advisory lock 专用连接 | **仅 data**（含 pgx 依赖，depguard 禁止 biz/service import） |
| `secretbox` | AES-256-GCM 凭据加密（key = sha256(主密钥)，密文 nonce‖ct）；core 只用 Seal、管道只用 Open——"只写不读"靠调用面约束 | data |
| `idgen` / `paging` | UUIDv7；分页规整（缺省 20、上限 100、页码夹紧防 OFFSET 溢出） | biz |
| `notifycontract` | core 控制面与管道共享的**数据契约**：jsonb 结构体、状态常量、事件类型/模式正则与匹配（`MatchPattern/TagsMatch/WindowContains`）、限流语义（`RateLimit.Rate/Capacity`、按类型缺省）、模板白名单函数 `TemplateFuncs`、SSRF 判定 `PrivateIP/UnsafeWebhookHost`、`notify_event` INSERT 与 `notify_dedup` 门闩 SQL | biz / data |
| `plugin` | 本机插件运行库（只依赖标准库，不提供远程调用）：插件代码跑在独立子进程里，宿主经 unix socket 调用。宿主侧 `Manager`（准入校验 SHA-256 / ed25519、按需拉起与空闲回收、进程数上限、调用超时 / 并发 / 大小上限、崩溃退避与隔离、卡死检测、内存 / CPU / 进程数限额、热替换），插件侧 `Serve`。一个插件包（一个可执行文件）承载多个插件、共用一个进程。资源隔离分两级：Linux 配了 `CgroupParent` 时由 cgroup v2 强制，否则是周期采样超限即杀——生产应设 `RequireCgroup`。详见包注释 | data（宿主适配器）/ cmd；插件的 `main` |
| `pluginhost` | 把 `plugin` 接到共享的登记表上（迁移 0096 / 0097）。`contract.go` 是 core 与宿主服务共享的数据契约（分组 `notify` / `cmdb`、`Limits`、`ItemMeta`、插件清单 `Manifest`、命名正则），不依赖驱动。`Host.Sync` 每轮：上报心跳（含实例标识冲突检测）→ 扫描本机插件目录并上报发现的文件（摘要、清单、签名；文件稳定两轮才报）→ 对齐登记表（加载 / 热替换 / 启停 / 重启 / 卸载）→ 上报本实例状态。加载时拉起进程并核对：进程握手自报的清单必须与登记信息逐项一致，否则不生效。`NewFromConf` 按 `kitconf.Plugin` 一步装配，**缺省强制签名与 cgroup**（开发环境用 `allow_unsigned` / `allow_no_cgroup` 放行）。登记表读不到时保持现状 | `contract.go`：biz；其余：data / cmd |
| `txrun` | 事务句柄的窄视图（`Tx.Exec/QueryRow`）与 `Manager.WithinTx`；各服务 data 层以 pgx 适配，biz 用例跨域同事务写业务与事件 | biz / data |
| `planeid` | core 与各数据面之间的签名身份头：`Identity`（用户身份或服务身份）、`Sign` / `Verify`（HMAC-SHA256，60 秒有效）；`k8scontract` 的身份校验经它实现 | server / service / data |
| `aicontract` | core ↔ AI 数据面（`backend/ai`）的协议：内部路由、信封（protojson 请求 + 委托令牌 + 可用工具 + 操作者 + 页内上下文）、错误体、工具目录、core 对数据面开放的内部接口的请求 / 响应 | biz / service / data |
| `eventbus` / `eventbus/natsbus` / `eventbus/pgoutbox` / `eventbus/events` | 事件总线（见 AGENTS.md 13.6） | biz（信封）/ data、worker（骨干） |
| `cmd/busctl` | 总线运维工具：死信查看 / 重放、消费者积压 | 命令行 |
| `cmd/pluginctl` | 插件发布工具：`keygen`（生成 ed25519 密钥对）、`sign`（写出 `<文件>.sig`）、`verify`（按宿主的规则自检摘要、清单、签名） | 命令行 |

`plugin` / `pluginhost` 是「第二个使用方出现才提取」的例外：先于使用方落地（2026-12-01）。目前接入的是 `backend/cmdb`（采集器插件，调用契约见 `cmdbcontract` 的 `Plugin*` 类型）；`notify` 分组已在登记表与契约里预留，通知管道尚未接入。

插件的发布与登记（没有手工录入的环节）：插件程序用 `plugin.WithMeta(pluginhost.Manifest{…})` 自描述 → `<文件> -plugin-meta > <文件>.manifest.json` 生成清单 → `pluginctl sign` 签名 → 三个文件放进各实例的 `plugin.source_dir` → 宿主自动发现并上报 → 在「插件管理」里确认。信任链：签名私钥只在构建流水线里，公钥在各宿主的配置文件里，所以拿到管理后台的账号也引入不了未签名的代码；宿主对登记表只读，只上报事实。

发布与运维约定：
- **原子发布**：文件先写成临时名（`.tmp` / `.part` / `.partial` 后缀会被宿主忽略），写完再改名。宿主另有「连续两轮不变才上报」的兜底，但只有改名才能保证它永远看不到半截的文件。
- **升级要改版本号**：同名插件包、版本号相同而内容不同的文件会被判为不可用（要么文件被改过，要么忘了改版本号）。
- **签名覆盖程序与清单**：`pluginctl sign` 签的是「可执行文件的摘要 + 清单的规范字节」，所以要先生成清单再签名；之后两者任何一个有改动都要重新签。清单只是换了字段顺序、空白，或多了平台不认识的字段，不用重签。只签了可执行文件摘要的旧式签名不再认。
- **凭据脱敏**：宿主调用插件时把凭据声明为敏感值（`plugin.WithSecrets`），它在插件的输出进日志之前、在插件返回的错误信息里都会被换成星号。只挡得住原样输出。
- **密钥轮换**：`plugin.trusted_keys` 可以配多把。先把新公钥加进各实例的配置并重启 → 用新私钥重新签名并发布（或只替换 `.sig` 文件，然后在「待登记」里重新登记以更新登记表里的签名）→ 全部插件包都换成新签名后，再从配置里去掉旧公钥。
- **插件不要打印请求内容**：插件的标准输出 / 标准错误会进宿主日志，而凭据就在每次调用的请求里。
- **各实例能力可以不同**：数据面只领取本实例做得了的任务（内置采集器 + 已加载的插件）；所有实例都做不了的任务等 2 分钟后才会被领走并判失败。
- **停用即不运行**：登记表里停用的插件包不会被加载（加载要拉起进程核对清单），启用时才按当时的规格加载。
- **内核要求**：cgroup 隔离需要 Linux 5.7 及以上（进程在创建时直接放进 cgroup）。

平台代码管不了、要靠部署保证的：宿主服务以独立的低权限用户运行、插件目录只对发布账号可写、用网络策略限制出口——插件与宿主同一系统用户，文件与网络的访问权限相同（没有沙箱），所以只适合自研或受信的插件。

契约包的守护：两模块的 proto 里重复的正则字面量由各模块的守护测试与 `notifycontract` 常量比对。

约束：kit 不 import 任一模块的 `internal`；本地多模块开发可建 `backend/go.work`（`use ./core ./kit ./notify`，已 gitignore）。
守护测试：`core/internal/biz/notify/contract_guard_test.go` 比对 proto 正则字面量；`secretbox` 向量测试锁定密文格式（两端互通）。

