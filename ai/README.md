# ai — AI 数据面

Kratos v3 单二进制。承载智能助手（对话、工具回环、写操作确认），以及给监控 / 故障 AI 摘要用的一次性补全。
**浏览器不直接访问本服务**：core 完成登录与接口授权后，把请求连同签名的用户身份（`kit/planeid`）转发过来；
对话流由 core 原样中继给浏览器。模型 API Key 只在本服务。

本服务只读写 `assistant_*` 表（会话、消息、工具调用记录，以及一次性补全的用量表 `assistant_usage`；迁移
`core/migrations/0024 / 0105 / 0107`，角色 `ai_plane_role`），不 import core 的 `internal`；与 core 共享的是契约包
`backend/kit/aicontract`（路由、信封、错误体、工具目录）与 core 的 api 生成包 `api/assistant/v1`（本服务是这些接口的
实现方，经 `replace ../core` 引用）。设计见 `../docs/ai-plane-and-event-bus-design.md`，工程规范见
[`../notify/AGENTS.md`](../notify/AGENTS.md)。

## 组件

| 组件 | 说明 |
|---|---|
| 内部接口监听（8070，仅 core 可达） | `POST /internal/v1/ai/op/<proto full method>`（一元，信封 → 响应 protojson）、`POST /internal/v1/ai/stream/<…>`（Chat / Confirm 的 SSE）、`POST /internal/v1/ai/complete`（一次性补全）、`GET /internal/v1/ai/status`、`/healthz`、`/metrics` |
| `catalog-refresh` 循环（60s） | 按版本号（ETag）刷新 core 的工具目录；请求带来的版本与缓存不一致时同步刷新一次 |

角色：`server.roles` / `SERVER_ROLES`（`api` 内部接口；`worker` 以上循环；空 = 全部）。

模型熔断（`kit/breaker`，按模型名）：模型接口连续 5 次「不可用」（网络、5xx、限流、流式空闲超时）后 30 秒内不再向它发请求，
对话与补全直接得到 `ASSISTANT_LLM_UNAVAILABLE`（不占并发名额与会话租约去等上游）；到期放一个请求探测，成了即恢复。
模型拒绝请求（4xx）是那条请求的问题，不计；调用方取消不计。进程内状态，各实例各自判定。
`server.http.pprof: true`（原 `AI_PPROF=1`）在内部接口监听上挂出 `/debug/pprof/*`，只应答本机回环地址。
出站地址策略 `outbound`（`kit/netguard`）约束模型接口 `llm.base_url`：缺省拒绝私网、回环与链路本地地址，每次建连对解析结果判定
（经 `HTTPS_PROXY` 出站时判定的是代理地址）；自建的内网模型服务要打开 `allow_private`（或用 `allow_cidrs` 收窄）。仓库里的 config.yaml
是开发配置，`allow_private` / `allow_loopback` 已打开。core 的地址（`plane.core_addr`）不受它约束。
内部接口监听另有按来源的身份校验失败窗口（`kit/httpx.AuthFailureFilter`：一分钟内 20 次 401 之后一分钟内 429 `RATELIMIT`）。

## 身份与权限

- 每个来自 core 的请求都带签名身份头（`X-Reborn-Identity` / `X-Reborn-Signature`，`kit/planeid`：签名覆盖身份、方法、
  URI、请求体摘要与一次性 nonce，60 秒有效，重放即拒；密钥可配 `新,旧` 轮换）；本服务只信任签名，
  不解析 JWT。信封里还有：委托令牌（对话流）、本次可用的工具名清单、操作者展示信息、页内上下文描述文本。
- 工具回环调 core 的公开接口时只带**委托令牌**（`aud=ai-loopback`、`cid=会话`）。用户的访问令牌从不到本服务。
- 信封里没有带来的账号信息经 core 的内部接口（`/internal/v1/plane/{tool-catalog,actor}`）取得；权限判定仍在 core。

## 配置与密钥

`configs/config.yaml`；敏感项只走环境变量：`REBORN_DATA_DATABASE_SOURCE`、`REBORN_AI_INTERNAL_KEY`（与 core 的
`ai.internal_key` 同一个变量，启动时按 `system_key_check` 指纹核对）、`REBORN_LLM_API_KEY`（空 = 助手与一次性补全停用，
接口返回 `ASSISTANT_DISABLED`）、`REBORN_AI_CORE_ADDR`（core 地址，缺省 `http://127.0.0.1:8010`）。

## 指标（前缀 `ai_`）

`ai_loop_runs_total{loop,result}` / `ai_loop_items_total{loop}`（`catalog-refresh`）、`ai_model_failures_total{kind}`、
`ai_tokens_total{kind}`（一次性补全的 prompt / completion 用量）、`ai_queue_outcomes_total{queue,outcome}`。

## 常用命令

```
make gen      # internal/conf 的 proto 与 wire
make lint     # golangci-lint（depguard：biz 不碰驱动、模型 SDK 与 core 的 internal）
make test     # 单测；集成测试：TEST_DATABASE_SOURCE=<含 test 的库> go test -tags integration -p 1 ./internal/data/...
kratos run    # 本地运行；环境变量取自 ../.env
```

上线顺序：先部署本服务（空跑），再滚动发布配置了 `ai.addr` 的 core。回退 = 回滚 core 的镜像（表结构不变，本服务可以继续跑着不被调用）。
