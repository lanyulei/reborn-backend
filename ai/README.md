# ai — AI 数据面

Kratos v3 单二进制。承载智能助手（对话、工具回环、无人值守裁决）与运维 Agent（Profile、任务队列、分阶段运行器、
预算与统计），以及给监控 / 故障 AI 摘要用的一次性补全。**浏览器不直接访问本服务**：core 完成登录与接口授权后，
把请求连同签名的用户身份（`kit/planeid`）转发过来；对话流由 core 原样中继给浏览器。模型 API Key 只在本服务。

本服务只读写 `assistant_*` / `agent_*` 八张表与自己的总线表 `agent_event_outbox` / `agent_event_consumed`
（迁移 `core/migrations/0024 / 0082 / 0105`，角色 `ai_plane_role`），不 import core 的 `internal`；与 core 共享的是
契约包 `backend/kit/aicontract`（路由、信封、错误体、工具目录）与 core 的两个 api 生成包（`api/assistant/v1`、
`api/agent/v1`：本服务是这些接口的实现方，经 `replace ../core` 引用）。设计见 `../docs/ai-plane-and-event-bus-design.md`，
工程规范见 [`../notify/AGENTS.md`](../notify/AGENTS.md)。

## 组件

| 组件 | 说明 |
|---|---|
| 内部接口监听（8070，仅 core 可达） | `POST /internal/v1/ai/op/<proto full method>`（一元，信封 → 响应 protojson）、`POST /internal/v1/ai/stream/<…>`（Chat / Confirm 的 SSE）、`POST /internal/v1/ai/complete`（一次性补全）、`/healthz`、`/metrics` |
| `agent-runner` 循环（5s） | 领取任务（SKIP LOCKED，多实例无需选主）分阶段运行；停机 drain 等在途任务收尾 |
| `agent-purge` 循环（1h） | 按保留期清理运行记录及其助手会话、终态任务 |
| `catalog-refresh` 循环（60s） | 按版本号（ETag）刷新 core 的工具目录；请求带来的版本与缓存不一致时同步刷新一次 |
| `event-relay` / `event-consumed-prune` | 发件箱 → NATS（平台自监控事件 `reborn.ai.runner.alert`）；消费门闩清理 |
| 消费者 `ai-incident-task` | 消费 core 的 `reborn.core.incident.opened` / `incident.postmortem`，在同一事务里过门闩并入队任务 |

角色：`server.roles` / `SERVER_ROLES`（`api` 内部接口；`worker` 以上循环与消费者；空 = 全部）。

## 身份与权限

- 每个来自 core 的请求都带签名身份头（`X-Reborn-Identity` / `X-Reborn-Signature`，60 秒有效）；本服务只信任签名，
  不解析 JWT。信封里还有：委托令牌（对话流）、本次可用的工具名清单、操作者展示信息、页内上下文描述文本。
- 工具回环调 core 的公开接口时只带**委托令牌**（对话，`aud=ai-loopback`、`cid=会话`）或**机器令牌**（智能体，
  经 core 的 `/internal/v1/plane/machine-token` 签发，只给启用的 Profile 登记过的机器账号）。用户的访问令牌从不到本服务。
- 无人值守运行需要的账号 / 权限 / 故障信息经 core 的内部接口（`/internal/v1/plane/{actor,names,incident}`）取得；
  权限判定仍在 core（机器账号权限不够即 403）。

## 配置与密钥

`configs/config.yaml`；敏感项只走环境变量：`REBORN_DATA_DATABASE_SOURCE`、`REBORN_AI_INTERNAL_KEY`（与 core 的
`ai.internal_key` 同一个变量，启动时按 `system_key_check` 指纹核对）、`REBORN_LLM_API_KEY`（空 = 助手与智能体停用，
接口返回 `ASSISTANT_DISABLED` / `AGENT_DISABLED`）、`REBORN_AI_CORE_ADDR`（core 地址，缺省 `http://127.0.0.1:8010`）、
`REBORN_BUS_USER_AI` / `REBORN_BUS_PASSWORD_AI`（NATS 用户：发布 `reborn.ai.>`，订阅 `reborn.core.incident.>`）。
**NATS 是本服务的必要依赖**：`bus.url` 为空时故障不会自动起诊断任务（人工召唤与对话照常）、自监控通知只记日志。

## 指标（前缀 `ai_`）

`ai_loop_runs_total{loop,result}` / `ai_loop_items_total{loop}`、`ai_loop_backlog{loop}` / `ai_loop_backlog_oldest_seconds{loop}`
（`agent-runner`、`event-relay`）、`ai_agent_tasks_total{status}`、`ai_agent_stage_seconds{stage,status}`、
`ai_agent_model_failures_total{kind}`、`ai_agent_tokens_total{kind}`（智能体任务与一次性补全同一口径）、
`ai_bus_published_total` / `ai_bus_consumed_total`、`ai_queue_outcomes_total{queue,outcome}`。

## 常用命令

```
make gen      # internal/conf 的 proto 与 wire
make lint     # golangci-lint（depguard：biz 不碰驱动、模型 SDK 与 core 的 internal）
make test     # 单测；集成测试：TEST_DATABASE_SOURCE=<含 test 的库> go test -tags integration -p 1 ./internal/data/...
kratos run    # 本地运行；环境变量取自 ../.env
```

上线顺序：先部署本服务（空跑），再滚动发布配置了 `ai.addr` 的 core。回退 = 回滚 core 的镜像（表结构不变，本服务可以继续跑着不被调用）。
