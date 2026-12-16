# provision — 资源编排执行引擎与执行节点（数据面）

Kratos v3 单二进制，按 `SERVER_ROLES` 启用两种角色：

- engine（执行引擎）：与 core 共用 PostgreSQL，面向执行节点提供 HTTP 协议（心跳 / 领取 / 上报 / 结束）与
  状态后端（读写状态、上传未采纳状态），持有栈锁与围栏令牌，清扫失联的运行，把人批准的未采纳状态写入为状态版本，
  清理过期的日志与计划文件。
- runner（执行节点）：向引擎领取运行，在隔离环境里调用执行器（OpenTofu）。**不连接数据库、不持有主密钥**。
  实现在 `internal/runner`；接进进程的唯一位置是 `internal/server/runner.go`（尚未接入时启用该角色会启动失败并
  说明原因，不会静默地什么都不跑）。

引擎**只读写 `provision_*` 表**，权限以数据库角色 `provision_engine_role` 为准（`core/migrations/0184_provision_init`）：
配置表只读；栈只改锁、围栏与状态序号；运行只推进、不建单；状态版本、资源清单、未采纳状态、日志、进度事件、
计划文件由引擎写。不 import core 或别的数据面，也不借用 job / cicd 的执行节点与任务协议（根 `AGENTS.md` §4.5）。
与 core 共享的只有表结构与契约包 `backend/kit/provisioncontract`。工程规范见 [`../AGENTS.md`](../AGENTS.md)。

状态文件与计划文件存放在 PostgreSQL（`provision_state_version` / `provision_pending_state` / `provision_run_blob`），
内容先 gzip 再经主密钥加密（`kit/secretbox`），摘要与字节数按明文记录。

## 组件与角色

| 角色 | 组件 | 职责 |
|---|---|---|
| `engine` | 执行节点协议监听（8101，可配 TLS） | `provisioncontract` 的六个路径；每个请求都校验接入令牌 |
| `engine` | `lease-sweep` 循环（5s，每个实例都跑） | 租约到期未续的运行 → 结果未知，释放栈锁；会写状态的运行给栈设围栏期。**绝不重新排队、绝不自动重跑**。进程启动后的一个租约时长内不清扫 |
| `engine` | `pending-adopt` 循环（5s，每个实例都跑） | 已批准采纳的未采纳状态 → 新的状态版本；谱系或序号对不上的标为采纳失败 |
| `engine` | `purge` 循环（1h，选主） | 分批删除结束超过保留期的运行的日志与进度事件、计划结束超过 7 天的计划文件。状态版本不在这里清理 |
| — | HTTP 恒启动（8100） | `/healthz`（数据库可达；只作就绪探针）、`/livez`（存活探针）、`/metrics` |

`SERVER_ROLES`（逗号分隔，优先于 `server.roles`）为空 = 两种角色都启动。

## 执行节点协议

全部在 `server.runner` 监听上，`Authorization: Bearer <节点 ID>.<密钥>`（core 登记节点时签发，库里只存摘要）。

| 路径 | 方法 | 说明 |
|---|---|---|
| `/runner/v1/heartbeat` | POST | 记录版本、主机名、容量、是否排空、契约版本；应答节点是否启用 |
| `/runner/v1/claim` | POST | 至多领取一个任务；没有可执行的应答 `{}` |
| `/runner/v1/report` | POST | 续运行租约与栈锁租约，追加日志块与进度事件，应答是否已请求停止与已确认的序号 |
| `/runner/v1/finish` | POST | 结束运行并释放栈锁；计划类运行以 `ok` 结束时带变更集与计划文件 |
| `/runner/v1/state` | GET / POST | 状态后端；头 `X-Provision-Run` / `X-Provision-Lease` / `X-Provision-Fence` |
| `/runner/v1/pending-state` | POST | 上传未采纳状态（只看运行与领取令牌，不看围栏令牌与运行状态） |

状态码：200 成功；204 读状态而栈从未写过状态；400 请求不合法；401 令牌无效；403 节点已停用；409 租约或围栏令牌
已失效；413 请求体超限；422 状态内容不被接受；429 同一来源认证失败过多，或同一节点的大请求过多；503 与另一次
状态写入撞上（可重试）；其余 5xx 是引擎故障。

入口限量（机器入口）：监听层按来源计认证失败（20 次 / 分钟，之后 429）；每个接口有各自的请求体上限；结束、状态
读写、未采纳状态这几个带大请求体的接口另有按节点的并发闸（在途 4、排队 8）。这些都是进程内计数，只是实例的
自我保护。接入令牌、任务内容（含云凭据与敏感变量的明文）、状态文件、计划文件不写日志。

### 领取

一次请求至多一个任务。候选顺序：人发起的先于定时发起的，同类按提交时间。每个候选在**一个事务**里判定并落账：

- 留在队列里（跳过，不是失败）：恢复纪元与全局不一致；全局或云账号暂停（只拦执行类）；云账号执行中的运行数已到
  `max_concurrency`；栈已加锁、已删除、在途运行不是这一条；会写状态的运行遇到栈的围栏期未过。
- 置为失败（不派发）：栈的状态序号与运行提交时的不一致（`stale`，「状态在提交之后变过」）；引用的下层栈输出与
  修订里的快照不一致（`stale`，「引用的下层栈输出已变化」）；执行类运行的计划不存在、不在执行中、不是由这次运行
  执行、恢复纪元不符（`stale`）；修订、模板版本、计划文件缺失或摘要不符、凭据解不开、生产环境的栈而云账号
  未获准（`error`）。
- 其余：拿栈锁（围栏令牌加一）、把运行置为执行中、组装任务。计划、核对、状态跟随实际下发只读凭据，执行下发写凭据。

节点正在排空或契约版本低于引擎的，应答没有任务（先心跳再领取：领取看的是最近一次心跳上报的值）。读不出来的
候选（数据库错误）本次跳过、留在队列里，不会被判为失败，也不会挡住后面的运行。

### 状态后端的三条不变式

1. **读不到绝不当空**。只有栈的状态序号为零才应答 204。版本行缺失、解密失败、解压失败、摘要不符一律 500——
   执行器把「没有状态」理解为全新的栈，会计划把全部资源再建一遍。
2. **身份不变、序号只增**。谱系标识在第一次写入时登记，之后必须一致；文件内的序号必须大于当前版本的。内容与
   当前版本完全相同的重复写入直接成功，不追加版本。
3. **资源集合的变化可由计划解释**（`provisioncontract.CheckStateDelta`）。执行类：新出现的资源必须是计划里新建
   或替换的，消失的必须是销毁或替换的；状态跟随实际：不得出现新资源。计划类与核对类运行不允许写状态。

读写都要求：运行在执行中、领取令牌与节点相符、栈锁在这次运行手里、围栏令牌是当前值、锁的租约未过期，否则 409。
写入在事务里锁住栈行再复核一遍。被拒（422）或租约失效之后，节点把工作目录里的最终状态传到 `pending-state`：
引擎原样加密存下（解析不了的也收，并记明原因），由人在控制面审核；批准后由 `pending-adopt` 循环写入，采纳时
只核对谱系与序号，不核对资源集合。

状态后端不实现执行器的加锁 / 解锁：节点本机的转发口自己应答，互斥靠栈锁与围栏令牌。

### 失联

租约（缺省 60 秒，上报即续）到期未续 → 运行置为结果未知、释放栈锁。失联的运行不会恢复为执行中，迟到的上报、
结束、状态写入一律 409；节点此时应停下执行器并上传未采纳状态（接收期：运行开始后 24 小时与最迟结束时间之后
1 小时两者取晚）。会写状态的运行失联后，栈的围栏期设到该运行的最迟结束时间（开始 + 时限 + `engine.stop_grace`）：
这之前只派发只读的运行。

## 配置

见 [`configs/config.yaml`](configs/config.yaml)；数据库与主密钥来自共享基线 `kit/bootstrap/shared.yaml`。

| 键 | 缺省 | 说明 |
|---|---|---|
| `server.roles` / `SERVER_ROLES` | 全部 | 启用的角色 |
| `server.http.addr` | — | 健康检查 / 指标监听（开发配置 8100） |
| `server.runner.addr` | `0.0.0.0:8101` | 执行节点协议监听 |
| `server.runner.timeout` | 60s | 单个请求的处理超时 |
| `server.runner.cert_file` / `key_file` | 空 | 成对配置即启用 TLS（1.2+） |
| `server.runner.allow_plaintext` | false | 没有证书时必须显式打开才明文监听；否则启动失败 |
| `engine.lease` | 60s（最小 10s） | 运行租约，也是栈锁的租约 |
| `engine.sweep_interval` | 5s | 租约清扫周期 |
| `engine.stop_grace` | 300s | 节点收尾宽限，计入运行的最迟结束时间；不得小于节点的 `runner.stop_grace` |
| `engine.adopt_interval` | 5s | 采纳循环周期 |
| `engine.log_retention` | 90 天 | 日志与进度事件的保留期；`0s` = 永久保留 |
| `engine.purge_interval` | 1h | 保留期清理周期 |
| `runner.*` | — | 执行节点的配置（`REBORN_PROVISION_RUNNER_ENGINE_URL` / `_TOKEN` / `_WORKDIR` 等） |

engine 角色必须有主密钥（`REBORN_NOTIFY_MASTER_KEY`，与 core 相同，启动时按指纹核对）：没有它既解不开云凭据，
也读写不了任何状态，启动即失败。

## 多实例

引擎可以多副本部署，实例之间没有进程内共享状态，到期判定一律用数据库 `now()`。

- 领取：候选行 `FOR UPDATE SKIP LOCKED`；云账号并发上限用事务级 advisory lock（按账号）串行化后再计数；栈锁是
  条件更新，从不抢占。
- 状态写入：事务里锁栈行，复核锁、围栏令牌与状态序号；唯一索引 `(stack_id, serial)` 是最后一道防线。
- 租约清扫是单条条件更新，采纳是每份一个事务（`SKIP LOCKED` 取行 + 栈行锁），都可以多实例同时跑。保留期清理
  用会话级 advisory lock 选主，因此引擎必须直连 PostgreSQL（前面不能放事务级连接池）。
- 连接数：每实例一个连接池（基线 16）加选主的一条专用连接。

## 指标

`provision_runner_api_requests_total{op,result}`、`provision_runs_total{event}`、`provision_loop_runs_total{loop,result}`、
`provision_loop_items_total{loop}`。标签只有固定枚举值。

## 开发

    make init / gen / format / lint / vuln / test / tidy / check

- 单元测试：`go test ./... -race -count=1`（biz 用 `internal/biztest` 的内存仓储）。
- 集成测试：`TEST_DATABASE_SOURCE=<库名含 test 的 DSN> go test ./internal/data/... -tags=integration -race -count=1 -p 1`。
  测试以 `provision_engine_role` 成员的身份连接，超出迁移授权的读写会直接报错。
- 用真实执行器验证状态后端：`TOFU_BIN=<tofu 路径> go test ./internal/service/ -run TestTofuStateBackendE2E -count=1`
  （只用内置的 `terraform_data`，不访问网络）。
