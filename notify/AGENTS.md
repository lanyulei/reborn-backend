# AGENTS.md（notify）

通知管道服务特有的规则。全仓通用契约（§0–§12、§16–§18）在仓库根的 `../AGENTS.md`，两份同时遵守；
章节编号全仓唯一，本文件只有 §13。13.6（共享库 kit 与公共构件）已移到 `../kit/AGENTS.md`。

## 13. 通知管道服务（backend/notify）实现契约

本章是根 `AGENTS.md` §1–§12 通用契约在管道服务上的具体化。设计依据是 `docs/notify-design.md`
（仅本地，不入库；下文括号里的「设计 §x」指它的章节）。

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
- 夹具一律用 `kit/dbx/dbtest`（全部模块的集成测试同此口径）：`DSN(t)` 取连接串（未设置跳过、库名不含 test 失败，不要再各写一遍护栏）；
  会清到迁移预置数据（通知模板 / 路由、系统账号 / 角色 / 权限、内置流程 / 工单模板、CMDB 内置模型、监控根分组 /
  日历、作业策略 / 高危规则）的夹具在 TRUNCATE 之前调用 `Keep(t, pool, 表…)`，用例结束时整表放回——各包、各模块的
  集成测试之间由此没有顺序依赖，可以任意交错。只读（不清表）的用例不要进会清表的夹具，`scripts/integration-test.sh`
  把它们直接并行跑在模板库上。


### 13.6 共享库 kit（backend/kit）

见 `../kit/AGENTS.md`。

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

