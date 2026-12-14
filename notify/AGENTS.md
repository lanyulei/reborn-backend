# AGENTS.md

本文件是本仓库 AI 编码代理（Codex / Cursor / Copilot / Claude 等）的强制行为契约。
所有规则按优先级排序：稳定性 > 安全性 > 正确性 > 性能 > 可维护性 > 交付速度。
与项目实际情况冲突时，先停下询问维护者，不得自行猜测。

## 0. 项目概览

- 语言/运行时：Go 1.26.x（go.mod 中声明 go 1.26，禁止放宽到更低版本）
- 框架：Kratos github.com/go-kratos/kratos/v3 v3.x（HTTP 协议、Wire DI、OTel 可观测；gRPC 已停用——无调用方，proto 保留 service 定义，需要时加回 protoc-gen-go-grpc 插件与 server/grpc.go 即可恢复）
- IDL：Protobuf，通过 Buf v2（buf.yaml / buf.gen.yaml）生成代码
- DI：github.com/google/wire（编译期依赖注入，禁止引入运行时 DI 库如 dig/fx）
- 日志：标准库 log/slog，经 Kratos log.NewLogger / log.NewHandler 包装
- 可观测：OpenTelemetry（trace/metrics/logs），OTel 日志走 contrib otel handler
- 存储/中间件：以 internal/data 内实现为准，禁止在 biz/service 层直接 import 驱动包
- 部署形态：默认多副本水平部署，滚动发布期间多版本实例共存；一切设计默认多实例成立（见第 8 节）

## 1. 目录结构与分层契约（高内聚、低耦合的核心）

目录结构：

    .
    ├── api/                    # Protobuf 契约（api/<domain>/v1/*.proto），只定义，不实现
    ├── cmd/<server>/main.go    # 极简入口：只组装 wire，禁止业务逻辑
    ├── configs/                # 配置文件（YAML）
    └── internal/
        ├── server/             # http.go：Server 构造、路由注册、中间件挂载
        ├── service/            # 实现 proto 生成的接口，只做参数校验+编排，调用 biz
        ├── biz/                # 业务核心：定义 Repo 接口 + Usecase；零框架/驱动 import
        └── data/               # 实现 biz 定义的 Repo 接口；唯一允许 import DB/Redis 驱动

分层依赖方向（只允许单向向下，禁止反向/跨层）：

    api → service → biz → data

- service 层：薄编排层。禁止 import internal/data，禁止 import 任何数据库/缓存驱动。
- biz 层：业务规则与事务边界。定义 Repo interface（依赖倒置），禁止 import Kratos 传输层（transport/http、transport/grpc）与任何具体驱动。
- data 层：实现 biz 的 Repo interface。数据模型（PO/DO）与 API 模型（proto 生成）必须显式转换，禁止结构体直接复用跨层传递。
- main.go / wire：只做装配，禁止出现 if/for 业务分支。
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

命令准则：只使用上面列出的命令；修改命令本身属于架构变更，需先与维护者确认。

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

### 4.5 复用与去重（DRY，零重复）

前提：去重服务于可维护性，不得以牺牲稳定性、正确性、性能为代价（见文件头优先级）。在此前提下，重复代码零容忍。

- 动手前先检索：新写函数 / 类型前，先查同层既有代码与 internal/pkg（尚不存在时新建该包沉淀）；已有实现直接复用或在原处扩展，禁止平行再造一份。
- 第二份即提取：同一逻辑出现第 2 份时立即提取（同层提私有函数，跨包提到 internal/pkg），不要等第 3 份。与 4.3 节"≥2 个实现才抽象"不冲突：去重提取的是普通函数，不引入新的接口 / 泛型抽象层。
- 重复高发区重点自查：PO/DO ↔ proto 转换、错误码与错误文案映射、分页与参数校验片段、SQL 查询构造、常量与魔法数字。转换函数按实体各保留一对（toProto / toDO），禁止散落多份。
- 改代码时优先收敛：改动某处发现既有重复，顺手合并，禁止再新增第 3 个变体；复制粘贴后仅改命名 / 文案同样计为重复。
- 去重不得引入新的错误面：禁止为凑通用引入 any 装箱或"配置大杂烩"参数（参数超过 5 个改用选项模式或拆分函数）；行为有差异的两段代码宁可保留两份明确实现，也不做布尔参数分叉的伪合并。
- 热路径豁免：为保证内联 / 零分配而保留的少量重复，必须加 `// dup: <理由>` 注释并控制在同一文件内；无注释的重复一律按违规处理。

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

本服务默认多副本水平部署，滚动发布期间多版本实例共存。任何功能设计与实现，必须先回答一个问题：
"这段代码 / 这份数据 / 这个任务被 N 个实例同时执行或访问时，结果是否仍然正确？"——回答不了即视为设计未完成。

- 进程内状态：跨请求、跨实例共享的状态（登录态、验证码、幂等去重表、序列号、任务队列）禁止放进程内存，必须落共享存储（当前为 PG，接入 Redis 后同理）；进程内存仅允许作带 TTL 的只读缓存，且逻辑正确性不得依赖各实例间缓存一致。
- 互斥与锁：跨实例互斥必须用分布式锁或 DB 原子约束（唯一索引、条件更新 UPDATE ... WHERE version = ...、PG Advisory Lock）；sync.Mutex / 进程内标记只保护单进程。分布式锁必须带 TTL 与属主校验（释放时比对 token），实例崩溃不得造成永久死锁。
- 定时与后台任务：cron / ticker / 轮询等长驻任务默认每个副本都会启动一份，必须二选一：分布式锁 / 选主保证同一时刻仅一个实例执行，或任务幂等 + 可分片（多副本并发安全）。不做任何处理直接上线视为缺陷。
- 幂等：所有写入口（HTTP / gRPC / 消息消费 / 回调）默认会被重复触发（客户端重试、超时重发、消费者 rebalance），必须以唯一键（可用客户端生成的 UUIDv7）、乐观锁版本号或状态机保证幂等；DB 唯一约束是最后防线，冲突路径返回确定结果而不是 500。
- 并发写：同一行的并发修改依赖事务 + 乐观锁（version 列）或行锁（SELECT ... FOR UPDATE）；禁止无保护的 check-then-act（先查后写）竞态；跨实例长事务禁止。
- 限流与配额：单机限流只用于实例自我保护；全局配额、频控、防刷必须基于共享存储实现。
- 发布兼容：任意实例可被随时杀死替换——后台任务必须响应 ctx 取消并在期限内退出；接口与表结构变更必须向后兼容（先加列后删列、双写灰度），禁止假设"全部实例同时升级"。
- 交付物：设计方案 / PR 描述必须包含一段"多实例影响说明"：新增了哪些共享状态、锁、后台任务，幂等如何保证；写不出这段说明按设计未完成退回。

## 9. 禁止清单（红线，违反即重做）

1. 修改/手写任何生成文件：*.pb.go、*_grpc.pb.go、*_http.pb.go、*errors.pb.go、wire_gen.go、buf.lock（除通过 make gen / go generate 再生成）。
2. 跨层依赖：service 直接 import data；biz import 传输层或驱动。
3. 引入 gin / echo / dig / fx 或其它 DI、Web 框架。
4. 绕过 proto 契约新增对外 HTTP/gRPC 方法。
5. 删除/跳过测试、linter、-race 以"让构建通过"。
6. 提交含密钥、私钥、token 的任何文件。
7. go.mod 使用 @latest 或主分支伪版本而不锁版本。
8. 修改 .github/workflows、Makefile、本 AGENTS.md（需维护者批准）。
9. 在 main.go / server 层写业务逻辑。
10. 使用任何 github.com/go-kratos/kratos/v2 的 import 路径（v3 仓库禁止 v2 混用）。
11. 在同一进程注册 contrib/encoding/json/v3 兼容编解码器，或同时注册两个 json codec。
12. 导出可变全局变量；对外方法返回内部 slice/map/指针字段的可写引用（godoc 明确标注所有权转移/只读的除外）。
13. 为单一实现引入接口/泛型抽象层；用 any 装箱或 any 约束的泛型替代具体类型与窄约束泛型。
14. 忽略本文件任何一条而不说明理由。
15. 功能设计或实现基于单实例假设：用进程内存承载跨实例共享状态、用本地锁做跨实例互斥、后台任务在多副本下重复执行且不幂等（详见第 8 节）。
16. 明知已有实现仍重复造轮子；同一逻辑出现第 2 份拷贝而不提取（带 `// dup:` 豁免注释的热路径除外，详见第 4.5 节）。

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
16. 复用与去重逐项自查（第 4.5 节）：新增代码未复制既有实现；不存在未标注 `// dup:` 豁免的第 2 份相同逻辑。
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


## 13. 管道服务（backend/notify）P1 实现契约

本章随 P1 骨架落地新增（2026-11），是 §1-§12 通用契约在管道服务上的具体化；设计依据
`backend/docs/notify-design.md`（§12 工程规范、§14 多实例影响说明）。core 的 Makefile /
.golangci.yml / README 引用的 `../notify/AGENTS.md §x` 仍指本文件 §0-§12。

### 13.1 分层与依赖方向

Kratos 四层：`api → service → biz → data`（非 DDD 四层）。
- `biz` 定义领域模型、仓储/骨干接口与用例；禁止 import `data`/`service`/`server`/
  `kratos/transport`/`pgx`（depguard 构建期强制）。
- `data` 是唯一允许 import 数据库驱动与出站 I/O 的层：PG 仓储、渠道适配器
  （`internal/data/channel`）、advisory lock。
- `service` 只做 proto ↔ 领域模型转换与错误透传；鉴权在 `server` 中间件。
- `worker` 把 biz 用例包成 kratos `transport.Server` 循环；角色门控在 `server.NewServers`。
- 与 core **不跨模块 import**：共享的只有数据库 schema 与 jsonb 编码契约
  （`internal/biz/config.go` 的 json 标签与 core `internal/biz/notify` 完全一致）。

### 13.2 多实例强制（设计 §14）

- 无进程内共享状态作为正确性依赖：熔断器与「渠道跳过至」缓存是优化（N 副本 = N 组），
  正确性由 PG 保证。
- 所有状态流转为**原子条件更新**，禁止 check-then-act：
  - router：`FOR UPDATE SKIP LOCKED` 声明一批事件，匹配/聚合/生成任务与事件终态
    **同一事务**提交；崩溃即回滚、事件仍 pending。
  - sender：声明 = `status→2, attempts+1, next_retry_time=now()+lease`；所有后续写
    以 `(id, create_time, status=2, attempts=声明值)` 围栏；租约过期由回收器转重试。
  - 聚合：批内按 `group_key` 排序后 upsert（确定锁序）；sweeper `UPDATE…RETURNING`
    为汇总唯一数据源。
  - dedup：单语句 `INSERT … ON CONFLICT DO UPDATE … RETURNING`。
  - dlq 重放：`UPDATE…RETURNING` + 新 dispatch 同事务。
- 选主：PG advisory lock 绑定 `Hijack` 的专用连接；连接断即失主；leader-only SQL 自身幂等。
- 时间列以数据库 `now()` 写入，与到期判定同一时钟源（应用/DB 时钟偏差不影响可见性）。

### 13.3 可靠性口径（设计 §7）

- 先落库后应答；at-least-once + `send_key` 幂等键（同一 dispatch 重试同键，重放新键）。
- 退避 `30s→2m→8m→30m→2h` + 0~20% jitter，首发 + 5 次重试；`retryable=false` 立即死信。
- 每次尝试都写 `notify_delivery_log`（含租约回收与死信那次）。
- 限流/熔断/渠道停用/secret 不可用 → 放回 pending 且**不计尝试**。

### 13.4 代码规范补充

- 无裸 goroutine：并发用 `errgroup`；后台任务 ctx 用 `context.WithoutCancel`。
- 出站超时 ≤3s（渠道 `timeout_s` 不得超过）；渲染 100ms、输出 64KB。
- 日志 slog JSON，`password/token/secret/authorization/signature` 字段打码；webhook
  凭据类请求头由 core 写入校验拒绝。
- 工具版本锁定（Makefile），`make check` 全绿后提交；`nolint` 必须写明理由。
- 迁移在 `backend/core/migrations` 统一编号（单库单一 schema 事实源）。

### 13.5 测试

- 单测：biz 用例经接口桩；适配器经 httptest / 进程内 SMTP 桩。
- 集成（`-tags=integration`，`TEST_DATABASE_SOURCE` 库名须含 `test`，会 TRUNCATE）：
  真实 PG 验证声明/围栏/回滚/聚合/门闩/重放/分区维护，以及端到端
  「事件 → router → sender → webhook 收到签名请求」与 1 万事件对账。
- 夹具一律用 `kit/dbx/dbtest`：`DSN(t)` 取连接串（未设置跳过、库名不含 test 失败，不要再各写一遍护栏）；
  会清到迁移预置数据（通知模板 / 路由、系统账号 / 角色 / 权限、内置流程 / 工单模板、CMDB 内置模型、监控根分组 /
  日历、作业策略 / 高危规则）的夹具在 TRUNCATE 之前调用 `Keep(t, pool, 表…)`，用例结束时整表放回——各包、各模块的
  集成测试之间由此没有顺序依赖，可以任意交错。只读（不清表）的用例不要进会清表的夹具，`scripts/integration-test.sh`
  把它们直接并行跑在模板库上。

### 13.6 共享库 kit（backend/kit）

- core 与 notify 已各写一份的代码才进 kit；kit 包不得 import 任一模块的 internal。
- 分层边界随包走：`kit/dbx`（含 pgx）仅 data 层；`kit/httpx` 仅 server/cmd；`idgen`/`paging`/`notifycontract` biz 可用（depguard 强制）。
- 与 core 对齐的任何契约（jsonb json 标签、状态/来源字面量、事件正则、`InsertEventSQL`/`DedupGateSQL`）只改 `kit/notifycontract`，禁止在本模块复制字面量；biz 侧用类型别名/常量再导出保持包内名称不变。
- `SilenceWindow` 以契约结构为底层类型（非别名）以挂 `Contains` 方法，json 标签随契约。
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

### 13.7 停机与落账

- 循环 Stop 只关闭准入，在途迭代用不受取消的 ctx 跑完；Stop ctx 超时才硬中止。
- 消息发出后的落账（Finish/Release/熔断 Record）一律 `context.WithoutCancel` + 独立超时（10s）。
- 发送前的瞬时错误走 Release（不计尝试、5s 延后），只有不可重试错误走 Finish。
- 重试到期时刻 `now() + interval` 由数据库计算（FinishResult.RetryAfter 为间隔，不传时刻）。
- 分区边界字面量带显式 `+00`。
- 批内多行写一律 pgx.Batch 或 unnest 单语句（ingress 门闩/插入、router 终态、sender 落账），禁止循环逐行往返。
- 围栏在落账时判定（渲染快照随 Finish 写入，不再有发送前的独立快照语句）。
- webhook 出站必须经 `WebhookSender.dialContext`（解析后私网校验）；新增出站类渠道同样不得直连未校验地址。
- 模板只允许 `kit/notifycontract.TemplateFuncs` 的函数，两端注册同一集合；平台限长按字节算。

### 13.8 NATS 骨干

- PG 恒为事实源：任何 NATS 消费路径都必须经过与 pg 路径相同的条件 UPDATE 门闩/围栏，不得仅凭消息内容改状态。
- relay 是唯一发布者；`publish_state` 只由 relay 翻转（0→1）与回拨（1→0）；消费侧不碰该列。
- Msg-Id 带代际；去重窗口 ≤ AckWait；超期回拨阈值 ≥ 2×AckWait。
- 新骨干实现只能替换 `biz.EventSource` / `biz.DispatchRepo` / `biz.Relayer` 三个接口，不改 router/sender 用例。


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
- 整体结构与各域边界的说明在 `backend/docs/architecture.md`；改了域的职责、跨域依赖或循环分组时同步更新。
- 新的出队循环一律用 `kit/workq.Runner`（租约批处理）或 `kit/workq.Drain`（逐行事务），不要再手写领取 /
  重试 / 放弃 / 放回；按位置扫表的用 `Rotation`（轮转）或 `Walk`（水位线）；匿名 / 机器入口的限量用
  `kit/throttle`。评审清单第 17 条的四个复发模式，用这些构件就是答案。
- 新的跨服务链路一律上事件总线（`kit/eventbus`）：主题与载荷先定在 `kit/eventbus/events`，发布方在业务事务里写
  发件箱，消费者在 `worker/<域>.go` 里随分组登记并在业务事务里过门闩。不要再新建「对方轮询的表」。
- 通知事件：新事件先在 `core/internal/biz/notify/events` 定义事件名常量与载荷 struct（json tag 就是模板里
  `{{ .Payload.xxx }}` 的键，发布后不改；一个 struct 对应多个事件名时带 `Event` 字段并实现 `Validate`），各域经
  `NotificationWriter.NotifyEvent(ctx, tx, biznotify.Notice{Payload: 该 struct})` 写入，不再传裸 map / 字节；模板只引用
  struct 里有的键，`events` 包的守护测试核对迁移预置模板的键与事件名、以及 `events.Raw / RawJSON` 只出现在白名单入口。
- 面向用户的接口只在 core：新的重活（模型、集群、作业执行）做成数据面服务，core 保留 proto、路由、鉴权、授权、校验、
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

## 16. 帮助文档同步（硬性规则，不可跳过）

产品自带的帮助文档必须时刻与当前功能一致。只要后端的改动新增了功能，或改变了用户 / 运维人员能观察到的任何行为，
就必须在同一次改动里同步更新帮助文档，不得留到以后。

- 需要同步的改动：新增或下线功能；接口字段、取值范围、默认值、上限 / 配额、校验规则变化；权限码与授权口径变化；
  流程 / 状态机变化；错误提示与失败行为变化；配置项的新增、改名、默认值变化；安装、升级、备份恢复步骤变化。
- 文档在前端仓库（`frontend/`），不在本仓库：
  - 使用说明、开发扩展：`frontend/src/features/help/content/zh-CN/<section>/<name>.md`。新增一篇还要补加载器
    （`content/zh-CN/index.ts`）、`manifest.ts` 里的一行、三个语言包里的 `help.doc.<slug>`，口径见 `frontend/CLAUDE.md` 的
    Help docs 一节，由 `help.test.ts` 把关。
  - 运维文档（配置参考、安装、升级、备份恢复等）：改源文件 `frontend/deploy/docs/*.md`，再在前端执行 `pnpm help:sync`
    生成 `content/zh-CN/ops/`；不要直接改生成的副本。
- 功能下线时删除或删减对应文档；改了某篇文档而它有其他语言的译本时，译本一并更新，或删掉译本让它回退到中文，
  不得留下过期的译本。
- 文档随前端一起打包发布，不得写入真实的密钥、地址、账号。
- 只有对外无任何可见差异的改动（重构、性能优化、测试）可以不改文档。
- 交付时说明改了哪几篇文档；判断不需要改时写明理由。未同步帮助文档的改动视为未完成。
