# AGENTS.md

本文件是后端仓库 AI 编码代理（Codex / Cursor / Copilot / Claude 等）的强制行为契约，对所有模块生效
（ai、cicd、cmdb、core、job、k8s、kit、monitor、notify、provision、telemetry）。
所有规则按优先级排序：稳定性 > 安全性 > 正确性 > 性能 > 可维护性 > 交付速度。
与项目实际情况冲突时，先停下询问维护者，不得自行猜测。

文件怎么分：

- 本文件：全仓通用契约（§0–§12）、帮助文档同步（§16）、全仓结构与跨模块约定（§17）、规则由什么把关（§18）。
- 模块目录下的 `AGENTS.md` 只写该模块特有的规则，与本文件同时遵守：`notify/AGENTS.md`（§13 通知管道）、
  `kit/AGENTS.md`（§13.6 共享库、§14 插件）、`core/AGENTS.md`（§15 core 代码结构）。
- 各目录下的 `CLAUDE.md` 只有一行 `@AGENTS.md`，作用是让 Claude Code 加载同目录的 `AGENTS.md`（它只认 `CLAUDE.md` 这个文件名）。
  规则只写在 `AGENTS.md`，不写进 `CLAUDE.md`；新增模块级 `AGENTS.md` 时同时补一个这样的 `CLAUDE.md`。
- 前端仓库（`../frontend/`）有自己的契约 `../frontend/AGENTS.md`；改动涉及前端代码或帮助文档（§16）时同时遵守。
- 章节编号全仓唯一且不重排：代码注释、README、lint 配置里的「AGENTS.md §x / 第 x 节」按编号到上面对应的文件里找。
  新增章节往后编号，不复用旧号。

## 0. 项目概览

- 语言/运行时：各模块 go.mod 声明 go 1.26.0（k8s、telemetry 为 1.27.0），toolchain 统一 go1.27.5，CI 用同一版本；
  禁止把 go 指令放宽到更低版本，升 toolchain 时全部模块一起升
- 框架：Kratos github.com/go-kratos/kratos/v3 v3.x（HTTP 协议、Wire DI、OTel 可观测；gRPC 已停用——无调用方，proto 保留 service 定义，需要时加回 protoc-gen-go-grpc 插件与 server/grpc.go 即可恢复）
- IDL：Protobuf，通过 Buf v2（buf.yaml / buf.gen.yaml）生成代码
- DI：github.com/google/wire（编译期依赖注入，禁止引入运行时 DI 库如 dig/fx）
- 日志：标准库 log/slog，经 Kratos log.NewLogger / log.NewHandler 包装
- 可观测：OpenTelemetry（trace/metrics/logs），OTel 日志走 contrib otel handler
- 存储/中间件：以 internal/data 内实现为准，禁止在 biz/service 层直接 import 驱动包
- 部署形态：默认多副本水平部署，滚动发布期间多版本实例共存；一切设计默认多实例成立（见第 8 节）

## 1. 目录结构与分层契约（高内聚、低耦合的核心）

每个服务模块的目录结构（kit 是库，没有 cmd / internal 分层；telemetry、monitor 等不对外暴露 proto 的模块没有 `api/`；
core 的 `internal/{biz,data,service}` 下再按域分子包，见 §15）：

    .
    ├── api/                    # Protobuf 契约（api/<domain>/v1/*.proto），只定义，不实现
    ├── cmd/<server>/main.go    # 极简入口：只组装 wire，禁止业务逻辑
    ├── configs/                # 配置文件（YAML）
    └── internal/
        ├── server/             # http.go：Server 构造、路由注册、中间件挂载
        ├── worker/             # 把 biz 用例包成后台循环（kit/loop），按角色 / 分组启停
        ├── service/            # 实现 proto 生成的接口，只做参数校验+编排，调用 biz
        ├── biz/                # 业务核心：定义 Repo 接口 + Usecase；零框架/驱动 import
        ├── data/               # 实现 biz 定义的 Repo 接口；唯一允许 import DB/Redis 驱动
        └── pkg/                # 只有本模块用的小工具；两个以上模块要用的放 kit（§17.5）

分层依赖方向（只允许单向向下，禁止反向/跨层）：

    api → service → biz → data

- service 层：薄编排层。禁止 import internal/data，禁止 import 任何数据库/缓存驱动。
- biz 层：业务规则与事务边界。定义 Repo interface（依赖倒置），禁止 import Kratos 传输层（transport/http、transport/grpc）与任何具体驱动。
- data 层：实现 biz 的 Repo interface。数据模型（PO/DO）与 API 模型（proto 生成）必须显式转换，禁止结构体直接复用跨层传递。
- main.go / wire：只做装配，禁止出现 if/for 业务分支。
- worker 层：只做循环的装配与启停，业务规则在 biz；与 server 同级，不被 biz / data import。
- 违反依赖方向的一律退回重写。
- 表命名随域走：数据库表名前缀必须等于其所属 api 域名（`api/system` → `system_*`，`api/notify` → `notify_*`，`api/assistant` → `assistant_*`），分区子表、索引、约束名同样带域前缀；一个域不得把表挂到别的域前缀下（如 assistant 域的表不得命名为 `system_assistant_*`）。新增域即新增前缀。此契约由 `core/migrations/naming_test.go` 扫描全部 `*.up.sql` 的 CREATE TABLE 锁死，前缀清单直接取自 `core/api/` 目录。

## 2. 构建与常用命令

    # 依赖与工具（首次 / go.mod 变更后）
    go mod download
    make init

    # 生成 proto / wire / errors（改动 .proto 或 provider 后必须执行）
    make gen

    # 重新生成 Kratos 生成文件（v3 生成代码不再 import 已移除的 http binding 包）
    go generate ./...

    # 本地运行（必须用 kratos CLI，不要直接 go run main.go）
    kratos run

    # 静态检查 + 安全扫描（提交前必须全绿）
    golangci-lint run ./...
    govulncheck ./...

    # 测试（分层执行）
    go test ./internal/biz/... -race -count=1
    go test ./internal/data/... -race -count=1 -tags=integration
    go test ./... -race -shuffle=on

    # 依赖治理
    go mod tidy
    go mod verify

以上命令在模块目录里执行；各模块 Makefile 把它们收成 `make init / gen / format / lint / vuln / test / tidy / check`
（`check` = format + lint + vuln + test；ai、telemetry 目前没有 `tidy` / `check`，逐个执行）。

全仓命令在 `backend/` 根目录执行（根 `Makefile`）：

    make dev-up        # 起 PostgreSQL + NATS，跑迁移（开发库 + 集成测试库）
    make dev-run       # 前台起全部服务（SERVICES="core ai" 只起一部分）
    make migrate       # 只跑迁移
    make check-all     # 各模块 build + vet + lint + 单测（不含 govulncheck，不含 cicd）
    make integration   # 全仓集成测试（scripts/integration-test.sh，分片并行；库名须含 test）

命令准则：只使用上面列出的命令与各 Makefile 已有的目标；修改命令本身属于架构变更，需先与维护者确认。
`make deps-update`（依赖升级）与任何迁移命令只在维护者明确要求时执行。

## 3. 通用 Go 代码风格

- 遵循 Uber Go Style Guide + 本仓库既有风格；新增文件必须通过 gofumpt 格式化。
- 错误处理：
  - 使用 fmt.Errorf("%w", err) 包装，保留错误链；禁止用 _ 丢弃 error。
  - 包级错误用 errors.New 哨兵变量；跨层业务错误用 Kratos errors 包返回带 code 的结构化错误。
  - panic 只允许在进程初始化阶段（配置缺失等不可恢复场景）；运行期一律返回 error。
- 并发：优先用 errgroup 管理生命周期；每个 goroutine 必须有明确的退出路径，禁止裸 go func() 不加管理；共享状态优先用不可变值 / atomic，必要时 mutex 并注释不变式。
- context：所有跨层方法第一个参数必须是 context.Context；所有 IO/DB/RPC 调用必须透传 ctx；请求链路中禁止 context.Background()（后台任务用 context.WithoutCancel 并注明）。
- 资源：所有 io.Closer / 连接 / 事务必须 defer 关闭；事务必须 defer rollback，成功路径显式 commit。
- 注释：导出符号必须有 godoc 注释，以符号名开头；TODO 格式为 TODO(owner): 描述。
- 命名：接口名与实现名的依赖方向统一（biz 定义 Repo，data 实现 repo）；禁止拼音或不一致缩写。

## 4. Go 封装规范（用类型系统锁住不变式）

封装服务于"让错误用法在编译期暴露"，其优先级低于稳定性与性能（见文件头排序）。
任何抽象（接口 / 泛型 / 包装类型）引入前先过三问，任何一问答不上来就不抽象：

1. 它让哪类错误从运行期提前到了编译期？
2. 热路径是否引入额外成本（any 装箱、itab 间接调用、逃逸、实例化膨胀）？
3. 是否已有 ≥ 2 个可预见的具体实现或明确复用场景（YAGNI）？

### 4.1 最小导出面

- 标识符默认 unexported；导出即冻结的公共契约，未稳定前一律小写。
- struct 字段默认不导出，通过方法暴露只读视图。例外：data 层 PO/DO、proto 生成类型、需序列化的配置结构。
- 禁止导出可变全局变量（slice/map/指针）；包级可变状态收敛为 unexported 变量 + 受控方法，或改为构造注入。
- 构造函数 New* 必须完成全部校验并返回完全初始化的对象，禁止半初始化对象外泄；零值可用的类型必须在 godoc 标注。
- 遵循 accept interfaces, return concrete types：参数收窄为当前包用到的最小接口，返回具体类型；接口在消费侧定义（biz 定义 Repo），实现侧用编译期断言锁住契约：

    var _ biz.RuleRepo = (*ruleRepo)(nil)

### 4.2 内部状态防泄漏

- 对外方法禁止返回内部 slice/map 的直接引用（调用方 append/改写会污染内部状态）：返回 slices.Clone / maps.Clone 拷贝，或 iter.Seq 只读迭代器。
- 大对象热路径拷贝代价高时：允许只读视图或所有权转移约定，但必须在 godoc 显式注明"返回值禁止修改 / 所有权已转移"，且不得出现在跨团队公共 API。
- 构造函数 / Setter 接收 slice/map 并存储时必须克隆，或以参数命名与注释显式约定所有权。
- 迭代器（iter.Seq / iter.Seq2）禁止在持锁状态下执行 yield：调用方代码不可控（死锁、长临界区，违反第 6 节锁规则）；先快照再迭代，稳定性优先于一份拷贝。

```go
// Registry.All 返回只读迭代器：临界区内只做快照，
// 绝不在持锁状态下执行调用方的 yield（稳定性 > 一份 map 拷贝的成本）。
func (r *Registry) All() iter.Seq2[string, Rule] {
    r.mu.RLock()
    snap := maps.Clone(r.rules)
    r.mu.RUnlock()
    return maps.All(snap)
}
```

### 4.3 接口与泛型取舍（能且值得用才用）

- 接口方法数 ≤ 3，超过即拆分；热路径避免 any/interface{} 装箱与 itab 间接调用，类型转换收敛到边界处一次完成。
- 泛型优先用于三类场景：
  1. 替代 any 装箱的类型安全工具/容器：Unique / Filter、Set、LRU、分页结果、泛型 singleflight / batcher；
  2. 与业务类型无关的通用算法：环形缓冲、双缓冲、滑动窗口限流；
  3. 幽灵类型 ID（type ID[T any] string 派生 RuleID / SilenceID），编译期防传错实体 ID，零运行时成本。
- 约束能窄则窄：优先 comparable / cmp.Ordered / 最小约束接口；禁止随手写 any 约束（等于放弃类型安全）。
- 单一实现且无复用计划禁止上泛型/接口抽象（YAGNI）；禁止用泛型模拟继承或虚方法派发（方法不能带类型参数，不得用包装类型绕过）。
- 标准库优先（slices / maps / cmp），其次 internal/pkg 既有实现，最后才自研。

### 4.4 泛型性能红线（承接第 6 节）

- 泛型 vs 接口：值类型场景泛型通常省去装箱与堆分配；但每个类型参数组合会实例化独立代码（二进制膨胀），指针类型共享 gcshape 实例化、内联受限。
- 热路径泛型函数警惕闭包捕获与参数逃逸；不确定时保留具体类型特化 fast path。
- 泛型抽象的引入/替换一律附 go test -bench 对比（无基准不合并，同第 6 节）。

```go
// 好：类型安全、零装箱、容量预分配，泛型价值明确
func Unique[T comparable](s []T) []T {
    seen := make(map[T]struct{}, len(s))
    out := make([]T, 0, len(s))
    for _, v := range s {
        if _, ok := seen[v]; ok {
            continue
        }
        seen[v] = struct{}{}
        out = append(out, v)
    }
    return out
}

// 坏：any 装箱 —— 编译期丢失类型信息，调用方被迫类型断言
func First(s []any) any { return s[0] }

// 坏：T 永远只有一个实参的"炫技泛型"，纯增加复杂度
type ruleCache[T any] struct{ v T }
```

### 4.5 复用与去重（DRY，尽可能避免重复造轮子）

前提：去重服务于可维护性，不得以牺牲稳定性、安全性、正确性、性能为代价（见文件头优先级）。口径是「尽可能避免重复造轮子」，
不是「凡能共用就必须共用」：复用会破坏隔离、放大故障面或把两种失败语义揉在一起时，不复用才是对的（见本节「复用的边界」）。
在此前提下，无理由的重复代码零容忍。

- 动手前先检索：新写函数 / 类型前，依次查共享库 `kit`（包清单见 `kit/README.md`，公共构件见 §13.6）、同层既有代码、本模块的
  internal/pkg（尚不存在时新建该包沉淀）；已有实现直接复用或在原处扩展，禁止平行再造一份。别的模块里已有一份而 kit 里没有时，
  把它提到 kit 两边共用（§17.5），不在本模块再抄一份。
- 第二份即提取：同一逻辑出现第 2 份时立即提取（同层提私有函数，跨包提到 internal/pkg），不要等第 3 份。与 4.3 节"≥2 个实现才抽象"不冲突：去重提取的是普通函数，不引入新的接口 / 泛型抽象层。
- 重复高发区重点自查：PO/DO ↔ proto 转换、错误码与错误文案映射、分页与参数校验片段、SQL 查询构造、常量与魔法数字。转换函数按实体各保留一对（toProto / toDO），禁止散落多份。
- 改代码时优先收敛：改动某处发现既有重复，顺手合并，禁止再新增第 3 个变体；复制粘贴后仅改命名 / 文案同样计为重复。
- 去重不得引入新的错误面：禁止为凑通用引入 any 装箱或"配置大杂烩"参数（参数超过 5 个改用选项模式或拆分函数）；行为有差异的两段代码宁可保留两份明确实现，也不做布尔参数分叉的伪合并。
- 热路径豁免：为保证内联 / 零分配而保留的少量重复，必须加 `// dup: <理由>` 注释并控制在同一文件内；无注释的重复一律按违规处理。
- 复用的边界——可复用骨架，不能复用节点：复用的对象是代码（库、协议骨架、公共构件），不是别的域正在运行的进程、
  执行节点（runner）、队列或协议。
  - 可以复用（提到 `kit` 共用）：与引擎通信的领取 / 心跳 / 续租 / 上报客户端骨架、日志缓冲与敏感值打码、租约队列、
    凭据加解密、对象存储、签名转发这类与业务无关的通用部分。
  - 不得复用：另一个域的执行节点与它的任务协议。一个域要在节点上执行东西，就定义自己的任务结构、执行器与失败语义，
    部署自己的节点；不把任务塞进 job / cicd 的 runner，也不往它们的任务结构里加本域的字段。
  - 判断依据（命中任一条即不得共用节点）：信任级别不同（一边执行用户提交的任意代码，另一边持有高权限凭据）；失败语义
    不同（一边失联后重跑是对的，另一边重跑会造成重复副作用）；部署与发布节奏会被绑在一起（为了用 A 被迫部署 B）；
    任务形态对不上，共用后协议变成两种任务的杂烩。
  - 因此而保留的相似代码不算违规：通用部分已提到 `kit` 的前提下，各域节点里剩下的任务结构、执行器、失败处理各写各的；
    通用部分暂时来不及提取时按 `// dup: <理由>` 标注并说明何时收敛。
  - 新增执行节点属于新增进程角色，先过 §17.8，并须维护者同意（§12、§17.6）。

## 5. Kratos v3 专项规则

- 模块路径：所有 import 一律使用 github.com/go-kratos/kratos/v3；contrib 模块同样以 /v3 结尾（如 contrib/middleware/jwt/v3）。禁止出现任何 /v2 残留 import。
- 日志：统一使用 log/slog。经 Kratos 包装：log.NewLogger(slog.NewJSONHandler(...), log.WithFilter(...))，并用 .With() 附加 service.name / service.version 等固定属性；app 与中间件选项接收 *slog.Logger（kratos.Logger(logger)）。禁止使用 v2 的 log.Helper / log.NewStdLogger / log.Valuer；禁止 fmt.Println / log.Print 直接输出业务日志。日志中输出请求/响应前必须用 log.WithFilter(log.FilterKey(...)) 脱敏。
- JSON 编解码：v3 拆分为 encoding/json（标准库语义）与 encoding/protojson（protobuf JSON 语义），二者必须显式注册 import。规则：proto.Message 响应一律走 protojson；普通 Go 值走 encoding/json。禁止在同一进程注册 contrib/encoding/json/v3 兼容编解码器（那是迁移期过渡方案，新代码禁用），更禁止两个 json 编解码器同时注册导致初始化顺序覆盖。
- HTTP 绑定：v3 已移除 transport/http/binding 包。生成代码无需手改（重新生成即可）；手写代码中：路径参数用 http.BuildPath("/v1/users/{id}", req)，请求绑定用 transport/http.Context 的 Bind / BindVars / BindQuery / BindForm。禁止手写 query 拼接。
- JWT 中间件：使用 github.com/go-kratos/kratos/contrib/middleware/jwt/v3；只在真正用到 JWT 的服务引入（v3 已将其移出核心以减少依赖）。
- 熔断：v3 默认熔断不再依赖 aegis，默认用法 circuitbreaker.Client()(next) 零改动。仅当注入自定义 breaker 时，显式添加 aegis 依赖并用 circuitbreaker.WithBreakerFactory(func() circuitbreaker.CircuitBreaker { return newBreaker() })。
- 接口契约：所有对外方法必须先在 api/<domain>/v1/*.proto 定义，再生成代码；禁止手写 HTTP handler 或手写 gRPC 方法签名。
- 参数校验：统一用 proto 的 validate 规则（[(validate.rules)...]）在边界完成校验；不要在 service 层重复手写 if 校验，也不要引入第三方 binding 包。
- 中间件：统一挂载在 internal/server/http.go（或 Group 级），顺序：recovery → tracing → logging → validate → rate-limit → 业务。日志中间件注入 *slog.Logger。
- 错误码：proto 内集中定义 enum ErrorReason，由 protoc-gen-go-errors 生成，service 层禁止手拼 JSON 错误响应。
- 配置：全部走 configs/*.yaml + config.Load，禁止硬编码 IP/端口/密钥/魔法数字。
- Wire：新增依赖时在对应 internal/*/provider.go 补充 ProviderSet，并运行 make gen / go generate ./... 重新生成 wire_gen.go；禁止手改 wire_gen.go（生成文件顶部注释声明）。
- 生成代码升级：从 v2 迁移过来的文件，改完 import 后必须执行 go generate ./... 重新生成（v3 生成代码不再引用已移除的 http binding 包），并核对 git diff 中生成文件的变化符合预期。

## 6. 性能硬指标（高性能）

- 热路径（每请求都执行的代码）禁止：反射、fmt.Sprintf 拼日志、深拷贝大结构、请求内新建大缓冲。
- 批量：DB 查询禁止 N+1；列表接口必须分页且默认有上限（如 page_size ≤ 100）。
- 池化：高频大对象使用 sync.Pool，并在 Get 后重置状态。
- 锁：临界区只包含必要写操作，禁止在持锁状态下做网络/磁盘 IO。
- goroutine 数量：受控（固定 worker / errgroup.SetLimit），禁止无上限 fan-out。
- 序列化：proto 优先；如需 JSON，按第 5 节选对编解码器（protojson vs encoding/json），并预热 encoder。
- 任何性能敏感改动必须附带基准测试（go test -bench）对比结果，无基准不合并。

## 7. 安全红线（高安全，一票否决）

- 密钥/凭证：禁止写入代码、配置文件明文、日志、注释、错误信息。一律从环境变量/Secret 管理读取；日志脱敏用 log.WithFilter(log.FilterKey("password")) 在 handler 构建处统一挂载，禁止逐条手删。
- SQL：禁止字符串拼接 SQL；必须使用参数绑定或 query builder；动态字段名走白名单。
- 输入校验：所有外部输入（HTTP/gRPC/消息）必须在 proto validate 规则里约束长度/范围/格式，默认不信任。
- 反序列化：proto 以外的反序列化需限制深度/大小，防资源耗尽。
- 网络：出站请求必须带超时（默认 ≤ 3s）与重试上限；禁止无超时的 http.Client{}。
- 依赖：新增第三方依赖必须过 govulncheck 与 license 审查；锁死版本，禁止 @latest 提交。
- CI 安全：govulncheck、golangci-lint（含 gosec 规则）全绿是合并前置条件。

## 8. 多实例部署约束（设计期强制，一票否决）

所有服务模块（core 与各数据面的每个进程角色，含 job / cicd 的执行节点 runner）默认多副本水平部署，滚动发布期间多版本
实例共存；没有「只会部署一个实例」的服务。任何功能设计与实现，必须先回答一个问题：
"这段代码 / 这份数据 / 这个任务被 N 个实例同时执行或访问时，结果是否仍然正确？"——回答不了即视为设计未完成。

- 进程内状态：跨请求、跨实例共享的状态（登录态、验证码、幂等去重表、序列号、任务队列）禁止放进程内存，必须落共享存储（当前为 PG，接入 Redis 后同理）；进程内存仅允许作带 TTL 的只读缓存，且逻辑正确性不得依赖各实例间缓存一致。
- 互斥与锁：跨实例互斥必须用分布式锁或 DB 原子约束（唯一索引、条件更新 UPDATE ... WHERE version = ...、PG Advisory Lock）；sync.Mutex / 进程内标记只保护单进程。分布式锁必须带 TTL 与属主校验（释放时比对 token），实例崩溃不得造成永久死锁。
- 定时与后台任务：cron / ticker / 轮询等长驻任务默认每个副本都会启动一份，必须二选一：分布式锁 / 选主保证同一时刻仅一个实例执行，或任务幂等 + 可分片（多副本并发安全）。不做任何处理直接上线视为缺陷。
- 幂等：所有写入口（HTTP / gRPC / 消息消费 / 回调）默认会被重复触发（客户端重试、超时重发、消费者 rebalance），必须以唯一键（可用客户端生成的 UUIDv7）、乐观锁版本号或状态机保证幂等；DB 唯一约束是最后防线，冲突路径返回确定结果而不是 500。
- 并发写：同一行的并发修改依赖事务 + 乐观锁（version 列）或行锁（SELECT ... FOR UPDATE）；禁止无保护的 check-then-act（先查后写）竞态；跨实例长事务禁止。
- 限流与配额：单机限流只用于实例自我保护；全局配额、频控、防刷必须基于共享存储实现。
- 发布兼容：任意实例可被随时杀死替换——后台任务必须响应 ctx 取消并在期限内退出；接口与表结构变更必须向后兼容（先加列后删列、双写灰度），禁止假设"全部实例同时升级"。
- 交付物：设计方案 / PR 描述必须包含一段"多实例影响说明"：新增了哪些共享状态、锁、后台任务，幂等如何保证；写不出这段说明按设计未完成退回。
- 时钟：到期、租约、重试时刻这类判定一律用数据库 `now()` 写入并比较，不拿各实例的本机时钟相互比较；确实要用本机时钟的
  （签名有效期校验等）必须留出容差，并以「各实例时钟偏差在几秒内」为部署前提。
- 多实例的部署前提（写代码时不得破坏，改动涉及时同步运维文档，§16）：
  - 选主用会话级 PG advisory lock，绑定专用连接：服务必须直连 PostgreSQL，前面不能放事务级连接池（PgBouncer 的
    transaction 模式下两个实例会同时当主）。leader-only 的 SQL 自身仍须幂等，不把「只有一个主」当作正确性的唯一保证。
  - 数据库连接数按实例数预留；新增连接池、专用连接或长连接时在「多实例影响说明」里写明每实例多占几条。
  - 各实例的插件、配置可以不同：领取工作前先判断本实例做不做得了，不把「本实例做不了」记成业务失败（§14.4）。
- 限流的两种用途要分清：`kit/throttle`（§13.6）是进程内计数，只算实例自我保护，N 个实例就是 N 倍阈值；凡是「全局只许
  这么多」的口径（防爆破的失败次数、配额、频控、冷却）必须落共享存储，样板是登录失败计数 `system_login_throttle`、
  生产者配额。
- 存量例外（只减不增，新代码不得照此写）：刷新令牌、分享链接、集群代理、通知测试这几个入口目前只有每进程计数，
  阈值随实例数放大。改到这些入口时评估它是不是全局口径，是就迁到共享存储。

## 9. 禁止清单（红线，违反即重做）

1. 修改/手写任何生成文件：*.pb.go、*_grpc.pb.go、*_http.pb.go、*errors.pb.go、wire_gen.go、buf.lock（除通过 make gen / go generate 再生成）。
2. 跨层依赖：service 直接 import data；biz import 传输层或驱动。
3. 引入 gin / echo / dig / fx 或其它 DI、Web 框架。
4. 绕过 proto 契约新增对外 HTTP/gRPC 方法。
5. 删除/跳过测试、linter、-race 以"让构建通过"。
6. 提交含密钥、私钥、token 的任何文件。
7. go.mod 使用 @latest 或主分支伪版本而不锁版本。
8. 修改 .github/workflows、Makefile、任一 AGENTS.md（需维护者批准）。
9. 在 main.go / server 层写业务逻辑。
10. 使用任何 github.com/go-kratos/kratos/v2 的 import 路径（v3 仓库禁止 v2 混用）。
11. 在同一进程注册 contrib/encoding/json/v3 兼容编解码器，或同时注册两个 json codec。
12. 导出可变全局变量；对外方法返回内部 slice/map/指针字段的可写引用（godoc 明确标注所有权转移/只读的除外）。
13. 为单一实现引入接口/泛型抽象层；用 any 装箱或 any 约束的泛型替代具体类型与窄约束泛型。
14. 忽略本文件任何一条而不说明理由。
15. 功能设计或实现基于单实例假设：用进程内存承载跨实例共享状态、用本地锁做跨实例互斥、后台任务在多副本下重复执行且不幂等（详见第 8 节）。
16. 未尽可能避免重复造轮子：明知已有可复用的实现仍另写一份；同一逻辑出现第 2 份拷贝而不提取（带 `// dup:` 豁免注释的
    热路径、第 4.5 节「复用的边界」允许各写各的部分除外）。
17. 为了复用而共用别的域的执行节点（runner）、进程或任务协议：可复用骨架，不能复用节点（详见第 4.5 节）。

## 10. 多轮 Code Review 强制闭环（核心流程，不可跳过）

任何代码变更（无论大小）在提交给用户/PR 之前，必须循环执行以下评审流程，
直到连续一轮零错误、零告警、零建议为止。单轮通过不算完成，最少执行 2 轮。

### 每轮评审的固定检查清单（逐项确认，输出到最终答复）

1. go build ./... 通过
2. go vet ./... 无输出
3. golangci-lint run ./... 退出码 0（不允许任何无理由跳过）
4. govulncheck ./... 无漏洞（或已确认误报并说明）
5. go test ./... -race -shuffle=on 全绿
6. 新增/修改的函数有对应测试（覆盖率不低于同层平均水平）
7. 分层依赖方向逐文件核查（可用 go list -deps 抽查 import）
8. 生成文件未被手改（git diff --name-only 与 make gen / go generate 后 diff 一致）
9. 无 TODO/FIXME 残留（或已在答复中列明）
10. 无 v2 残留 import（grep -r "kratos/v2" 输出为空）
11. JSON 编解码器注册正确（仅 encoding/json + encoding/protojson，二者职责不混用）
12. 安全清单逐项自查（第 7 节）
13. 性能红线逐项自查（第 6 节）
14. 封装规范逐项自查（第 4 节）：最小导出面、内部状态无泄漏、泛型与接口取舍符合约束。
15. 多实例部署逐项自查（第 8 节）：无进程内跨实例状态、互斥用分布式锁/DB 原子约束、后台任务多副本安全、写路径幂等、变更说明含"多实例影响说明"。
16. 复用与去重逐项自查（第 4.5 节）：已尽可能避免重复造轮子——新增代码未复制既有实现，不存在未标注 `// dup:` 豁免的
    第 2 份相同逻辑；同时没有越过复用的边界——只复用了代码骨架，没有共用别的域的执行节点、进程或任务协议。
17. 后台处理与并发的四个复发模式逐项自查（2026-12 全量审计里反复出现，每一条都出过真问题；对每个新加 / 改动的
    循环、查询、写路径逐一回答，答案写进最终答复）：
    - **分页只取前 N 条会不会轮不到后面的**：一轮只处理 `LIMIT N` 的循环，积压超过 N 时后面的条目是否永远排不上
      （要么按游标 / 时间推进，要么 n>0 立即续跑，要么把已处理的标掉）。
    - **游标 / 水位线在积压时怎么走**：按时间或 ID 推进的读取，一批里同一时刻的多条、处理失败的那条、跨批重复的那条
      分别怎么处理；水位线是否只在成功落账后推进。
    - **并发写是不是用事务外的快照在判定**：「先查后写」的唯一性 / 配额 / 状态机判定必须在同一事务里用行锁 /
      唯一约束 / 条件 UPDATE 收口；两个实例同时跑这段代码得到的结果要与串行一致。
    - **匿名或机器账号入口有没有限量**：登录、回调、Webhook 入口、Agent 工具调用这类不经人工的入口，
      有没有并发闸 / 配额 / 范围约束（读工具只能读本次运行里出现过的对象），不能靠调用方自觉。

### 循环终止条件

连续一整轮上述清单全绿 + 自我复查未发现任何新问题，方可结束。
若第 N 轮发现新问题，修复后回到第 1 轮重新计数（不累计）。

### 评审产出格式（最终答复必须包含）

1. 变更摘要（涉及文件 + 行数）
2. 每轮评审的检查表结果与发现的问题
3. 修复记录（问题 → 修复 → 验证）
4. 最终一轮全绿证明（粘贴关键命令输出尾部 5 行）

### 明确禁止

- 只跑一轮就宣称"无 bug"。
- 跳过 lint/test 以加速交付。
- 用 nolint / nosec 注释压制问题而不写明理由与豁免范围。
- 在未完成闭环前提交 commit 或创建 PR。

## 11. Git 提交与交付

- 分支：feat/<ticket>-<slug> / fix/<ticket>-<slug>；禁止直接 push 主干。
- Commit message：遵循 Conventional Commits（feat: / fix: / refactor: / test: / chore:），正文说明"为什么"。
- 交付前自检：git status 干净、go mod tidy 无 diff、第 10 节闭环已完成并附证据。

## 12. 上下文外事项

- 依赖升级、框架大版本迁移、目录结构调整、删除公共工具函数：一律先提问确认，不要直接动手。
- 任何与本文件冲突的既往代码：先报告冲突点，由维护者裁决以哪边为准。


## 13. 通知管道服务（backend/notify）实现契约

见 `notify/AGENTS.md`。其中 13.6（共享库 kit 与公共构件）在 `kit/AGENTS.md`，对所有模块生效。

## 14. 插件接入契约

见 `kit/AGENTS.md`。改任何插件宿主、插件分组或插件契约之前必读。

## 15. core 代码结构约束

见 `core/AGENTS.md`。其中事务边界、统一变更记录、接口元数据写在 proto 方法选项上、新循环用 `kit/workq`、
新跨服务链路上事件总线这几条，数据面模块在适用处同样遵守。

## 16. 帮助文档同步（硬性规则，不可跳过）

产品自带的帮助文档必须时刻与当前功能一致。只要后端的改动新增了功能，或改变了用户 / 运维人员能观察到的任何行为，
就必须在同一次改动里同步更新帮助文档，不得留到以后。

- 需要同步的改动：新增或下线功能；接口字段、取值范围、默认值、上限 / 配额、校验规则变化；权限码与授权口径变化；
  流程 / 状态机变化；错误提示与失败行为变化；配置项的新增、改名、默认值变化；安装、升级、备份恢复步骤变化。
- 文档在前端仓库（`../frontend/`），不在本仓库：
  - 使用说明、开发扩展：`../frontend/src/features/help/content/zh-CN/<section>/<name>.md`。新增一篇还要补加载器
    （`content/zh-CN/index.ts`）、`manifest.ts` 里的一行、三个语言包里的 `help.doc.<slug>`，口径见
    `../frontend/AGENTS.md` 的 Help docs 一节，由 `help.test.ts` 把关。
  - 运维文档（配置参考、安装、升级、备份恢复等）：改源文件 `../frontend/deploy/docs/*.md`，再在前端执行
    `pnpm help:sync` 生成 `content/zh-CN/ops/`；不要直接改生成的副本。
- 功能下线时删除或删减对应文档；改了某篇文档而它有其他语言的译本时，译本一并更新，或删掉译本让它回退到中文，
  不得留下过期的译本。
- 文档随前端一起打包发布，不得写入真实的密钥、地址、账号。
- 只有对外无任何可见差异的改动（重构、性能优化、测试）可以不改文档。
- 交付时说明改了哪几篇文档；判断不需要改时写明理由。未同步帮助文档的改动视为未完成。

## 17. 全仓结构与跨模块约定

### 17.1 模块与职责

单仓多模块：每个模块自己的 `go.mod`（`replace ../kit`），共用一个 PostgreSQL、一套迁移（`core/migrations`，
唯一的 schema 事实源）。

| 模块 | 角色 | 读写的表 |
|---|---|---|
| `core` | 控制面：登录、授权、全部面向用户的接口、跨域编排与后台循环；内部按域分包（见 §15） | 全部 |
| `notify` | 通知管道：路由匹配、聚合、投递、重试、死信、分区维护 | `notify_*` |
| `monitor` | 告警评估引擎；要通知 / 建单 / AI 摘要时只写 outbox，由 core 执行 | `monitor_*` |
| `job` | 作业执行引擎 + 执行节点 runner（不连库、不持主密钥） | `job_*` |
| `cicd` | 持续交付执行引擎 + runner（不连库、不持主密钥） | `cicd_*` |
| `provision` | 资源编排执行引擎（状态后端、派发、租约清扫）+ 执行节点 runner（不连库、不持主密钥） | `provision_*` |
| `k8s` | 容器平台数据面：集群连接、资源缓存、日志 / 终端流 | `k8s_*` |
| `cmdb` | CMDB 数据面：采集器（含插件）与对账 | `cmdb_*` |
| `ai` | AI 数据面：助手会话运行时、智能体运行；不接用户流量 | `assistant_*`、`agent_*` 的运行表 |
| `telemetry` | 日志与链路数据面：查询、脱敏、限额；没有 `api/` 目录，协议在 `kit/telemetrycontract` | — |
| `kit` | 共享库：进程骨架、传输装配、数据访问、凭据、循环与队列构件、事件总线、各数据面的数据契约 `*contract` | — |

### 17.2 模块之间怎么依赖

- 数据面模块不 import core 的 `internal`，也不互相 import；kit 不 import 任何模块。唯一的例外是 ai 引用 core 的
  `api` 包（消息类型），其 `internal` 仍禁止。
- 与 core 共享的只有两样：表结构，以及 `kit/<x>contract` 里的数据契约（jsonb 结构体、状态字面量、SQL 片段）。
  契约只在 kit 改一处，两端引用，禁止在模块里复制字面量。
- 跨进程协作不走 RPC：命令类的工作队列走表（SKIP LOCKED / 租约 / 状态机），「发生了什么」走事件总线
  （`kit/eventbus`，PG 仍是事实源）。新链路按 §13.6、§15 的规矩选其一，不新建「对方轮询的表」。
- 面向用户的接口只在 core。数据面只接受 core 签名转发的请求（`kit/planeid`），用户的访问令牌不出 core。
- 是否独立按业务域（表前缀）判断，不按进程：数据面是从控制面拆出去的性能瓶颈，同一个域的两个进程共用该域的表
  不算耦合；一个域去读写别的域前缀的表才算。要不要拆见 §17.8。

### 17.3 迁移与内置数据

- 迁移只在 `core/migrations`，全仓统一编号。新迁移取当前最大编号加一；动手前先看目录，别人可能已占用下一个号。
- 已发布的迁移只增不改：要修正就写新迁移。表结构变更向后兼容（先加列后删列），不假设全部实例同时升级（§8）。
- 表名前缀等于所属域名（§1，`core/migrations/naming_test.go` 把关）。
- 内置 / 预置数据只用 `ON CONFLICT DO NOTHING` 补齐，不覆盖用户改过的配置。
- 直连库的数据面进程要读写某张表时，在迁移里给它的数据库角色授权，授最小权限。
- 迁移由人执行：代理写完迁移后在交付说明里写明「需执行迁移到第几号」，不擅自对开发库执行。

### 17.4 配置与环境变量

- 配置基线在 `kit/bootstrap`，各模块 `configs/config.yaml` 只写自己的部分；业务包不读环境变量、不留进程级单例。
- 环境变量前缀是 `REBORN_`；旧前缀 `KRATOS_` 只在过渡期被读取，新代码、文档、脚本一律用新名。
- 本地变量在 `backend/.env`（不入库），模板是 `.env.example`；新增变量同时补模板与运维文档（§16）。
- 危险的缺省一律关闭（明文监听、未签名插件、无 cgroup 等须显式打开）；新加的限制缺省保持升级前的行为。

### 17.5 新加东西该放哪

| 要做的事 | 放哪 |
|---|---|
| 新业务域 | `core/internal/{biz,data,service}/<域>` + 组合根接线 + `worker/<域>.go` 的循环分组（§15） |
| core 内跨域调用 | 消费域声明窄接口，组合根用适配器或 `wire.Bind` 接线（§15） |
| 重活（模型、集群、作业执行） | 缺省留在 core；确有性能瓶颈或会拖累 core 时才做成数据面模块（判断标准见 §17.8），拆出后 core 保留 proto、路由、鉴权、校验、限流，service 层只转发（§15） |
| 只是想把重活挪到别的机器 | 不拆服务；worker 进程用 `SERVER_LOOPS` 只跑那个分组 |
| 出队处理的后台循环 | `kit/workq`（§13.6），并加进积压指标（§15） |
| 发通知 | 先定义事件名与载荷 struct，经 `NotificationWriter` 写入（§15） |
| 配置类对象的变更留痕 | 统一表 `audit_event`（`kit/auditevent`），不建新表（§15） |
| 可替换的出站适配器（采集器、通知渠道） | 插件（§14），不改宿主 |
| 两个以上模块都要用的代码 | `kit`；只有一个模块用的留在该模块的 `internal/pkg` |
| 要在执行节点上跑东西的新域 | 自己的任务结构、执行器与节点；与引擎通信的通用骨架用 `kit` 里的（没有就先提到 `kit`），不借用 job / cicd 的 runner（§4.5） |

### 17.6 新增一个模块要改的地方（缺一不可）

1. 模块目录：`go.mod`（`replace ../kit`，Go 与 toolchain 版本与其它模块一致）、`kitproto` 符号链接、
   `cmd/` + `internal/` 按 §1 分层，进程骨架用 `kit/bootstrap.Run` 与 `httpx.NewPlaneServer`，不另写一份。
2. `Makefile`：与其它模块同一组目标（`init / gen / run / format / lint / vuln / test / tidy / check`），工具版本锁定。
3. `.golangci.yml`：带 depguard 的分层规则（照 `job/.golangci.yml` 改）。
4. 根 `Makefile` 的 `MODULES`、`.github/workflows/ci.yml` 的矩阵、本地 `go.work`（不入库）。
5. 集成测试接进 `scripts/integration-test.sh`；本地启动接进 `scripts/dev-env.sh`。
6. 本文件 §17.1 的模块表、模块 `README.md`、部署包与运维文档（§16）。

第 2–4 步属于 §9 第 8 条的范围，须先得到维护者同意。新增数据面模块之前先过 §17.8。

### 17.7 不入库的东西

`docs/`（设计与审查文档，仅本地）、`go.work`、`.env`、构建产物、上传目录（`uploads/`）、`__pycache__`。
规范性的内容必须写进 AGENTS.md 或模块 README，不能只写在 `docs/` 里——别人克隆下来看不到。

### 17.8 要不要拆数据面

拆数据面只为一件事：某块功能有性能瓶颈，或者它的负载、故障会影响主程序（core）。没有这种情况就不拆，留在 core 里
按域分包。拆服务不是缺省做法，也不是做新功能的第一步。

- 缺省不拆：新功能先做成 core 的一个域（§15）。域的边界靠分包、窄接口、表前缀来保证，不靠进程。
- 以下理由不构成拆分依据：功能多或代码量大、想让模块「独立」或边界更清楚、别的域已经拆了所以照着拆、
  预计将来可能会有压力。
- 满足下面任一条才考虑拆，并且要有依据（压测 / 线上指标 / 能说清楚的资源模型），不凭感觉：
  1. 它的 CPU、内存、连接数或长连接占用，会挤占 core 处理用户请求的资源（大模型流式会话、集群资源缓存与
     日志 / 终端流、大批量采集与对账、日志链路查询）。
  2. 它的故障要与 core 隔开：会 OOM、会被外部系统拖住、要加载第三方代码，出事时不能连带登录和其它接口不可用。
  3. 它的扩缩容节奏与 core 明显不同，要单独按负载加副本，或必须部署在别的网络位置（执行节点、靠近集群）。
- 先用轻的办法，够用就停：
  1. 重活本来就是后台循环：不拆，worker 进程用 `SERVER_LOOPS` 只跑那个分组，挪到别的机器（§17.5）。
  2. 压力来自个别接口：先在 core 里做限流、并发闸、分页、缓存、查询优化（§6）。
  3. 以上都解决不了，才新增数据面模块（§17.6）。
- 拆的代价要算进去：多一个进程的部署与升级、多一跳签名转发、多一份配置与数据库连接、多一套集成测试，
  以及 core 与它版本不一致时的兼容（§8）。收益盖不过这些就不拆。
- 交付物：提出新增数据面的设计方案必须写明命中上面哪一条、依据是什么、为什么轻的办法不够；写不出来按不拆处理。
  新增模块本身须维护者同意（§12、§17.6）。
- 存量数据面（notify、monitor、job、cicd、k8s、cmdb、ai、telemetry）维持现状，不因本节回并；但也不把它们当作
  新功能的样板照搬。已拆出的域如果后来确认没有瓶颈，可以提出回并，由维护者裁决。

## 18. 规则由什么把关

写在这里的规则分两类：机器把关的（改坏了构建或测试会失败）和靠评审把关的（§10 的清单）。改规则时两边一起改。

| 规则 | 把关方式 | 覆盖范围 |
|---|---|---|
| 分层依赖方向（§1） | 各模块 `.golangci.yml` 的 depguard | 除 cicd、kit 外的全部模块 |
| 表名前缀随域（§1） | `core/migrations/naming_test.go` | 全部迁移 |
| 文件 ≤1200 行、域间 import、构造函数参数 ≤6（§15） | `core/internal/arch_test.go` | 仅 core，且不含测试文件 |
| 每个 rpc 都有唯一权限码（§15） | `core/internal/pkg/opcode` 包 init + `TestRegistryCoversAllServices` | core |
| 变更记录模块没有漏登记（§15） | `core/internal/biz/audit_modules_test.go` | core |
| 通知模板键与事件载荷一致（§15） | `core/internal/biz/notify/events` 的守护测试 | core |
| 出队循环都进了积压指标（§15） | `TestIntegration_LoopBacklogs` | core |
| 插件契约与分组清单（§14） | `kit/pluginhost/contract_guard_test.go`、core `biz/plugin/contract_guard_test.go` | kit、core |
| 出站地址校验、SQL 守卫 | `kit/netguard`、`kit/sqlguard` 的守护测试 | 使用方 |
| AI 注入场景下的边界（§15） | `ai/internal/biz/assistant` 的 `adversarial_test.go` | ai |
| 集成测试只连测试库 | `kit/dbx/dbtest.DSN`（库名须含 `test`） | 全部集成测试 |
| 帮助文档清单与内容对得上（§16） | 前端 `help.test.ts` | 前端 |

已知缺口（如实记录，补齐前靠评审把关；补齐属于 §9 第 8 条，须维护者同意）：

- `cicd` 没有 `.golangci.yml`，不在根 `Makefile` 的 `MODULES` 里，也不在 CI 矩阵里：分层与 lint 无机器把关。
- `telemetry` 在 `MODULES` 里但不在 CI 矩阵里。
- `ai`、`telemetry` 的 Makefile 没有 `tidy` / `check` 目标；这两个模块按 `make format lint vuln test` 逐个执行。
- 根 `make check-all` 与 CI 都不跑 govulncheck：§10 第 4 条要在模块目录里 `make vuln` 单独执行。
- 文件行数、构造函数参数上限只在 core 有测试；其它模块按同一上限自查。
- 多实例安全（§8）、去重（§4.5）、帮助文档是否同步（§16）没有机器把关，只靠 §10 的清单。
- §8 的存量例外：四个入口的限流仍是每进程计数（见 §8 末条）。
