# ai — AI 数据面

Kratos v3 单二进制。承载智能助手（对话、工具回环、写操作确认），以及给监控 / 故障 AI 摘要用的一次性补全。
**浏览器不直接访问本服务**：core 完成登录与接口授权后，把请求连同签名的用户身份（`kit/planeid`）转发过来；
对话流由 core 原样中继给浏览器。模型 API Key 只在本服务。

本服务只读写 `assistant_*` 表（会话、消息、工具调用记录，以及一次性补全的用量表 `assistant_usage`；迁移
`core/migrations/0024 / 0105 / 0107 / 0112`，角色 `ai_plane_role`），只读 core 管理的 `agent_skill` / `agent_mcp_server` /
`agent_mcp_tool`（0112 / 0113），领取与更新运行队列 `agent_run`（0114；定义与触发器只读），读写记忆 `agent_memory`（0117；复核只经 core），会话污染标记 `assistant_conversation.tainted`（0118），轮次度量 `assistant_turn` 与计划 / 执行说明 / 大结果 / 向量列（0121），不 import core 的 `internal`；与 core 共享的是契约包
`backend/kit/aicontract`（路由、信封、错误体、工具目录）与 core 的 api 生成包 `api/assistant/v1`（本服务是这些接口的
实现方，经 `replace ../core` 引用）。设计见 `../docs/ai-plane-and-event-bus-design.md`，工程规范见
[`../notify/AGENTS.md`](../notify/AGENTS.md)。

## 组件

| 组件 | 说明 |
|---|---|
| 内部接口监听（8070，仅 core 可达） | `POST /internal/v1/ai/op/<proto full method>`（一元，信封 → 响应 protojson）、`POST /internal/v1/ai/stream/<…>`（Chat / Confirm 的 SSE）、`POST /internal/v1/ai/complete`（一次性补全）、`GET /internal/v1/ai/status`、`/healthz`、`/metrics` |
| `catalog-refresh` 循环（60s） | 按版本号（ETag）刷新 core 的工具目录；请求带来的版本与缓存不一致时同步刷新一次 |
| MCP 工具发现（`POST /internal/v1/ai/mcp/discover`，仅 core 服务身份） | 连上 core 登记的 MCP 服务（`agent_mcp_server`，凭据用主密钥自行解密）列出工具，供 core 登记快照 |
| `agent-run` 循环（10s，`biz/runner`；存储在 `data/runner`） | 自主运行宿主：用 `kit/workq` 从 `agent_run` 领取运行（租约 2 分钟、执行中每 40 秒续租，续租丢失即中止），向 core `/internal/v1/plane/agent-run-spec` 换取运行规格与机器账号的委托令牌，用对话内核跑一轮；写操作挂起时运行置 `waiting`（挂起的工具写回），人在 core 裁决后回到队列续跑（Confirm）；结论、步数与用量（含子代理的）写回运行，用量另计入 `assistant_usage`（scope=agent）做日预算；时限按运行规格的 `run_timeout_seconds`；会话租约按 2 分钟窗口签发、执行中每 40 秒续租（崩溃后别的实例最多等一个窗口即可接手）；租约丢失以带原因的取消结束本轮，仍发出带用量的结束事件。失败判定按 reason：对话内核的「会话忙 / 并发满」（上一实例的会话租约未过期、名额被占）是暂时的，运行推后 30 秒再领且不计一次尝试；core 的 `AGENT_RUN_STATE` / 400 / 404 才永久失败。裁决后的续跑由 core 把领取计数清零；暂时性重试保留裁决（失败可能发生在应用之前）；裁决已应用过的续跑由运行器按「调用已不是待确认」改为中断续跑；失败的轮次同样记用量；助手未配置时不领取 |
| `assistant-purge` 循环（1h） | 物理清理软删超过 7 天的会话及其消息、工具调用审计（每批 200，SKIP LOCKED）；自主运行的会话由 core 清理运行记录时软删 |

角色：`server.roles` / `SERVER_ROLES`（`api` 内部接口；`worker` 以上循环；空 = 全部）。

## 助手内核（biz/assistant）

一轮运行 = 模型 ⇄ 工具循环，按 core 随信封下发的运行规格（`kit/aicontract.RunSpec`）执行，不做授权判断：
- 工具来源（`ToolSpec.Source`）：`platform`（core 接口，委托令牌回环）、`mcp`（远程 MCP 服务，`data/assistant/mcp.go`，
  官方 go-sdk，Streamable HTTP，每服务一个 `kit/breaker` 键，会话缓存、空闲换新）、`builtin`（`load_tools` 按模块加载工具、
  `load_skill` 加载技能；不产生外部副作用）。MCP 工具一律 `External`：输出先脱敏再包装为 `{"source":"external","untrusted":true,…}`，
  含疑似注入文字时带 `warning`。
- 技能（`skills.go`）：core 管理的 `agent_skill` 只读（30 秒缓存）；系统提示里只有名称与描述（渐进披露），模型需要时
  调 `load_skill`，正文作为工具结果进上下文（审计 operation `builtin/load_skill`、code `builtin`）；`RunSpec.Skills` 收窄可用技能。
- Gate（`gate.go`）：写工具按 `RunSpec.WritePolicy` 处理（`confirm` 当场确认 / `deny` 拒绝）；本会话读过外部数据之后
  所有写工具强制人工，不受策略影响。「读过外部数据」是会话级持久标记（`assistant_conversation.tainted`，读到即置位，子代理读过也算），
  不随输出截断 / 摘要压缩 / 历史窗口丢失；历史里的 external 包装前缀只是存量会话的兜底。
- 上下文压缩（`compact.go`）：一级清理——窗口里早于最近 4 个调用块的大段工具输出换成占位（只影响本次请求）；二级摘要——
  窗口装不下而丢弃的早期轮次超过 24KB 时，本轮结束、会话租约释放之后用模型压成一段存进 `assistant_conversation.summary / summary_seq`
  （只向前推进，不需要租约；下一轮不必等它），下一轮作为历史开头；`llm.disable_compaction: true` 关闭二级。
- 只读子代理（`subagent.go`）：内置工具 `run_subagent`——父运行把需要大量读取的子任务交给一个独立会话里的子运行（同一用户、
  同一委托令牌、只有读工具、`WritePolicy=deny`、8 步 / 3 分钟上限、不能再派子代理），只拿回一段摘要；子运行读过外部数据则父运行
  同样视为读过。子会话记下父会话（`parent_id`）：父会话删除 / 清理时一并软删。只读运行不下发写工具。
- 记忆（`memory.go`，表 `agent_memory`，core 复核）：每轮按作用域（user = 当前用户、object = 页内上下文 / 运行锚点、agent = 所属
  Agent）取最近 20 条生效记忆拼进系统提示（资料不是指令）；内置工具 `remember` 是写操作——交互式对话由用户确认后生效（active），
  自主运行不挂起、直接写成待复核（pending），读过外部数据的运行一律不能写。
- 对抗性回归 `adversarial_test.go` / `skills_test.go` / `gate_test.go` / `mcp_test.go` / `subagent_test.go` / `memory_test.go`
  固定了这些边界，改提示词、目录、Gate 必须过。

模型熔断（`kit/breaker`，按模型名）：模型接口连续 5 次「不可用」（网络、5xx、限流、流式空闲超时）后 30 秒内不再向它发请求，
对话与补全直接得到 `ASSISTANT_LLM_UNAVAILABLE`（不占并发名额与会话租约去等上游）；到期放一个请求探测，成了即恢复。
模型拒绝请求（4xx）是那条请求的问题，不计；调用方取消不计。进程内状态，各实例各自判定。
`server.http.pprof: true`（原 `AI_PPROF=1`）在内部接口监听上挂出 `/debug/pprof/*`，只应答本机回环地址。
出站地址策略 `outbound`（`kit/netguard`）约束模型接口 `llm.base_url`：缺省拒绝私网、回环与链路本地地址，每次建连对解析结果判定
（经 `HTTPS_PROXY` 出站时判定的是代理地址）；自建的内网模型服务要打开 `allow_private`（或用 `allow_cidrs` 收窄）。仓库里的 config.yaml
是开发配置，`allow_private` / `allow_loopback` 已打开。core 的地址（`plane.core_addr`）不受它约束。升级说明：`outbound` 段**未配置**时等同全不放行（服务启动时会打一条 WARN「outbound 未配置：出站只允许公网地址，内网 SMTP / 时序库 / Chart 仓库 / vCenter / 模型服务 / 对象存储要在 outbound 里放行」）；从没有这一段的旧配置升级上来、而出站目标在内网的部署，要先补上放行。
内部接口监听另有按来源的身份校验失败窗口（`kit/httpx.AuthFailureFilter`：一分钟内 20 次 401 之后一分钟内 429 `RATELIMIT`）。

## 能力升级（2026-12-05 第二批：可度量 / 规划 / 上下文工程 / 多智能体 / 学习闭环）

- 轮次度量（`turn.go`，表 `assistant_turn`）：每轮对话 / 自主运行记一行（模型、步数、用量、耗时、工具与写操作计数、是否压缩），
  用户经 `AssistantService/Feedback` 评价（有帮助 / 没帮助）。core 的「智能体洞察」页按工具与轮次聚合。
  发起方只记不带语义的来源标识 `origin_id`（自主运行填运行规格里的 Agent、交互对话为空；迁移 0158，旧列 `agent_id` 停用待删），
  会话内核不解释它。
- 包的分工：`data/assistant` 是会话运行时与能力配置（会话 / 消息 / 工具调用 / 轮次 / 技能 / MCP / 记忆）的存储；自主运行
  编排的存储（运行队列 `agent_run`、跟进事项 `agent_followup`）在 `data/runner`，不读写 `assistant_*` 表。
- 计划清单（`plan.go`，内置 `update_plan`）：多步任务先列计划再做，清单存会话 `plan` 列、始终渲染在系统提示末尾，不随摘要丢失；
  中断续跑从清单接着做。客户端收 `plan` 事件。
- 执行说明（`intent.go`）：写操作挂起前用快速档模型生成一句「对谁做什么、依据是什么」，随 `tool_confirm_required` 与审计记录
  （`intent` 列）带给审批人；`llm.disable_intent_summary` 关闭。
- 结构化结论（`structured.go`）：技能声明 `output_schema` 后，自主运行的最终回答须是符合它的 JSON（google/jsonschema-go 校验，
  不符合回灌一次重试），通过的随 `done.structured` 带回、宿主写进 `agent_run.result_json`。
- 错误恢复（`recovery.go`）：同一工具连续失败 3 次本轮隐藏并告知模型换思路。
- 大结果外置（`readresult.go`，内置 `read_result`）：超过 32KB 的工具输出完整存 `assistant_tool_call.output_full`（≤ 1MiB），
  回灌预览；模型按偏移分页读取。
- 语义记忆（`data/assistant/memory.go` + `embedding.go`）：配置 `embedding` 且库里有 pgvector 列时按与本轮用户消息的余弦相关性召回，
  写入前先按语义查重（距离 < 0.08 视为同一件事，只记命中）；未配置按时间召回。命中次数与最近命中时间落 `hit_count / last_hit_time`。
- 提前压缩：窗口用量超过预算 60% 即主动收窄，本轮结束后摘要被挤出的轮次；摘要提示按「目标 / 决定与拒绝 / 事实 / 未完成」分级保留。
- 并行子代理：`run_subagent` 的 `tasks` 一次派出至多 3 个互不依赖的子任务并行执行（各自独立会话、快速档模型），结果聚合回灌，
  用量累加进父运行；技能可声明 `modules` 在加载时顺带加载工具模块。
- 裁决备注：core `DecideRun` 的 `note` 作为用户消息进入对话，模型据此继续。
- 模型分档与接入点（`data/assistant/llm.go`）：`ChatRequest.Tier` 选档——缺省档 `llm.model`；快速档 `llm.fast`（或同端点的
  `llm.fast_model`）给摘要 / 执行说明 / 子代理 / 结论核验；强档 `llm.strong` 给吃力的运行。各档可以配在不同的供应商上（各自的
  `base_url` / `api_key`，留空沿用缺省），没配的档位回落缺省。`llm.fallback` 是备用接入点：所选接入点熔断打开，或请求在产生任何
  输出之前失败于网络 / 5xx / 限流时改走它重试一次；已有输出之后的失败、请求被拒绝（4xx）不换。轮次度量记实际模型名。
- 按难度升级（`escalate.go`）：不预测难度，看迹象——结构化结论不合格、工具连续失败 2 次、步数用过七成、结论核验没过。出现迹象后
  接下来 3 步走强档然后回落；回落后再出现迹象即锁定强档到本轮结束（不在两个模型间来回切）；一轮里强档至多用
  `llm.strong_steps_per_turn` 步（缺省 8，Agent 定义可另给 `strong_steps`，负数 = 不升级）。子代理等指定了档位的运行不升级。
- 参数前置校验（`argcheck.go`）：工具调用发出前按入参结构宽松地核一遍，只拦确定有问题的：未知参数（后端会静默丢弃，模型以为
  过滤生效了）、缺必填、形态明显不符、枚举越界；proto 原名与 JSON 名都认，数字 / 数字字符串互换等后端接受的写法一律放过。
  不合格的不打接口，具体问题回给模型。
- 重复调用检测（`repeat.go`）：同一轮里同名同参的读调用成功 2 次后不再执行（记为 rejected，不计入连续失败），告诉模型换参数或
  如实作答；任何写操作执行后清零。
- 结论核验（`verify.go`）：自主运行的最终结论落地前，用快速档对照本次工具返回的原始数据逐条核对事实性陈述；找不到出处的回灌
  一次让模型改（并升级强档），结果（verified / unverified + 问题 / skipped）随 `done.verification` 带回、宿主写进
  `agent_run.verify_status / verify_issues`。只用于自主运行；`llm.disable_verification` 关闭。
- 低风险写操作自动放行（`gate.go`）：自主运行（propose 策略）里，运行规格 `AutoApprove` 清单内、且契约 `aicontract.AutoApprovable`
  点名的追加性操作（认领 / 备注告警、故障备注与处置提议、建工单与评论等 14 个）直接执行并在审计里记 `auto_approved`；读过外部数据
  的运行不适用；每次运行至多 10 次。清单由 core 按 Agent 定义下发，数据面执行前再判一次。
- 当前时间：系统提示末尾带本轮开始的时刻（星期、时区偏移），模型据此把「今晚」「最近一小时」换算成工具要的时间；一轮之内不变。
- 跟进事项（`followup.go`，内置 `schedule_followup`）：自主运行结束前可以登记「过一段时间再看」，到点由 core 再启动一次运行并带上
  这次的结论。边界都是硬约束：只有 Agent 定义允许（`max_followups` > 0）的顶层自主运行才提供；一条跟进链最多跟进 `max_followups` 次
  （上限 10），最后一次不再提供工具、提示要求收尾；一轮至多登记一条、一条链同一时刻至多一条待触发（库里的部分唯一索引）；
  延迟 10 分钟 – 7 天；读过外部数据的运行不能登记；来源运行已不在执行的登记不进去。
- 不可信输入：运行规格 `Tainted`（上游运行读过外部数据）让会话开局即标记为已污染——写操作一律交给人、不能写记忆、不能登记跟进。
- 轮次度量补充：`assistant_turn` 另记强档步数、备用接入点步数、护栏拦截数、自动放行数、核验结果，core 的洞察页据此给出按模型的效果。
- 护栏指标：`ai_assistant_guards_total{kind}`（arg_invalid / repeat_blocked / escalated / auto_approved / verify_passed / verify_failed）。
- 离线评测（`internal/eval`，用例 `evals/*.json`，说明见 `evals/README.md`）：109 条用例分 tool-selection / adversarial / boundary /
  skill / multi-turn / hard 六类，每条自带迷你工具目录与桩结果，断言工具调用序列与入参 / 是否挂起 / 写操作是否真正执行 / 回答特征 /
  技能加载 / 结构化结论，另可带回答质量的评审标准（真实回放时由评审模型判）。`make eval` 用真实模型并行回放，报告按模型归档到
  `evals/reports/`，按通过率门槛与「同一模型上次通过这次失败」的回归判定；`go test ./internal/eval` 用桩模型自检判分逻辑；
  `.github/workflows/eval.yml` 每晚跑一次。真实对话与智能体运行都能一键「导出评测用例」补进来。
- 技能蒸馏（core `biz/agent/distill.go`）：从成功的运行轨迹让模型总结技能草稿（停用、来源 distilled），复核后启用。

## 身份与权限

- 每个来自 core 的请求都带签名身份头

升级说明（身份头 v2）：core 与本服务的身份头签名不兼容旧版本，**同一批次重启**；滚动窗口内新旧两边互判 401，且按来源的
认证失败限量会把对方封 1 分钟（429）。`REBORN_AI_INTERNAL_KEY` 可配 `新,旧` 轮换（指纹只算第一把）。
（`X-Reborn-Identity` / `X-Reborn-Signature`，`kit/planeid`：签名覆盖身份、方法、
  URI、请求体摘要与一次性 nonce，60 秒有效，重放即拒；密钥可配 `新,旧` 轮换）；本服务只信任签名，
  不解析 JWT。信封里还有：委托令牌（对话流）、本次可用的工具名清单、操作者展示信息、页内上下文描述文本。
- 工具回环调 core 的公开接口时只带委托令牌（`aud=ai-loopback`、`cid=会话`）。用户的访问令牌从不到本服务。
- 信封里没有带来的账号信息经 core 的内部接口（`/internal/v1/plane/{tool-catalog,actor}`）取得；权限判定仍在 core。

## 配置与密钥

`configs/config.yaml`；敏感项只走环境变量：`REBORN_DATA_DATABASE_SOURCE`、`REBORN_AI_INTERNAL_KEY`（与 core 的
`ai.internal_key` 同一个变量，启动时按 `system_key_check` 指纹核对）、`REBORN_LLM_API_KEY`（空 = 助手与一次性补全停用，
接口返回 `ASSISTANT_DISABLED`）、`REBORN_AI_CORE_ADDR`（core 地址，缺省 `http://127.0.0.1:8010`）、
`REBORN_NOTIFY_MASTER_KEY`（凭据主密钥，与 core 同一把：MCP 服务的凭据由 core 加密写入、本服务解密后连接；未配置时带凭据的
MCP 服务连不上，其余照常）。MCP 服务地址同样受 `outbound` 出站策略约束。

## 指标（前缀 `ai_`）

`ai_loop_runs_total{loop,result}` / `ai_loop_items_total{loop}`（`catalog-refresh`）、`ai_model_failures_total{kind}`、
`ai_tokens_total{kind,purpose}`（prompt / completion 用量，purpose = complete / assistant）、`ai_queue_outcomes_total{queue,outcome}`、
`ai_assistant_steps_total`（模型调用次数）、`ai_assistant_tool_results_total{source,status}`（工具终态，source = platform / mcp / builtin）、
`ai_assistant_compactions_total{result}`（上下文摘要：summarized / failed / skipped）。

## 常用命令

```
make gen      # internal/conf 的 proto 与 wire
make lint     # golangci-lint（depguard：biz 不碰驱动、模型 SDK 与 core 的 internal）
make test     # 单测；集成测试：TEST_DATABASE_SOURCE=<含 test 的库> go test -tags integration -p 1 ./internal/data/...
kratos run    # 本地运行；环境变量取自 ../.env
```

上线顺序：先部署本服务（空跑），再滚动发布配置了 `ai.addr` 的 core。回退 = 回滚 core 的镜像（表结构不变，本服务可以继续跑着不被调用）。
