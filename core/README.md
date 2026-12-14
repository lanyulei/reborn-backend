# monitor-backend / core

用户管理中心服务（**单服务多域 / 模块化单体**路线，模块路径 `github.com/lanyulei/reborn/backend/core`）：
用户管理、角色管理与用户-角色绑定（一个用户可绑定多个角色）、认证授权、系统配置与登录审计。
后续新业务域（如 workflow）在同一服务内以 `internal/<layer>/<domain>/` 子包接入，不拆分部署。

基于 [Kratos v3](https://github.com/go-kratos/kratos)。
本仓库的行为契约见根目录的 [AGENTS.md](../AGENTS.md) 与本模块的 [AGENTS.md](AGENTS.md)（§15），优先级：稳定性 > 安全性 > 正确性 > 性能 > 可维护性 > 交付速度。

## 技术栈

| 项 | 选型 |
| --- | --- |
| 语言/运行时 | Go 1.26 |
| 框架 | Kratos v3（HTTP、Wire DI、OTel 可观测；gRPC 已停用，proto 保留可随时生成） |
| IDL | Protobuf + Buf v2（`buf.yaml` / `buf.gen.yaml`） |
| DI | google/wire（编译期注入，禁止运行时 DI） |
| 数据库 | PostgreSQL（pgx v5 连接池，手写参数化 SQL，无 ORM） |
| 密码存储 | Argon2id（PHC 格式，参数走配置并校验 OWASP 下限） |
| 日志 | 标准库 log/slog，经 Kratos `log.NewLogger` 包装，JSON 输出、统一脱敏 |
| 可观测 | OpenTelemetry（tracing 走 `contrib/otel/v3`，未配置 Provider 时自动降级 noop） |
| 校验 | protovalidate（规则集中在 `.proto` 的 `(buf.validate.field)` 注解） |

## 目录结构

```
.
├── api/system/v1            # Protobuf 契约（system 域：User/Role/Auth/SystemConfig/LoginLog 五个 Service + ErrorReason）
├── buf.yaml                 # Buf v2 工作区：api + internal + third_party
├── buf.gen.yaml             # api 生成配置（go / go-http / go-errors / openapiv2；gRPC 插件已停用）
├── buf.gen.config.yaml      # internal/conf 生成配置
├── cmd/server               # 入口：main.go + wire（仅装配，无业务）
├── configs/config.yaml      # 配置文件（密钥一律环境变量注入）
├── migrations/              # SQL 迁移脚本（手动执行）
└── internal/
    ├── conf/                # 配置结构（conf.proto → conf.pb.go）
    ├── server/              # HTTP Server 构造、中间件、编解码（跨域共享）
    ├── service/
    │   ├── service.go       # service 层聚合 ProviderSet（各域在此追加）
    │   └── system/          # system 域 proto 接口实现（参数编排 + 模型转换）
    ├── biz/
    │   ├── biz.go           # biz 层聚合 ProviderSet（各域在此追加）
    │   └── system/          # system 域业务核心（领域模型 + Repo 接口 + 用例）
    ├── data/
    │   ├── data.go          # 跨域共享连接池 Data（域子包引用，字段导出）
    │   └── system/          # system 域 Repo 实现（pgx + PostgreSQL，唯一允许 import 驱动的层）
    └── testfake/            # 仓储内存实现（仅供单测组装链路）
```

依赖方向（只允许单向向下）：`api → service → biz → data`。

**分域规则（单服务多域 / 模块化单体）**：api 与 internal 三层（service/biz/data）均按
`<layer>/<domain>/` 子包分域，子包包名保持层名（biz/data/service）不变；server/conf 为跨域
共享设施不分会。域内代码同包互引不加前缀，跨域引用加别名（如 `basedata`、`bizsystem`）。
跨域协作走依赖倒置：消费方域在 biz 定义窄接口，另一域实现；禁止跨域 JOIN（表归属唯一）。
注意 data 层因域子包需引用顶层共享的 `Data` 类型，ProviderSet 不在顶层聚合（避免 import 环），
各域 data ProviderSet 在 `cmd/server/wire.go` 显式列出；biz/service 顶层正常聚合。

## 数据模型（库 reborn，表前缀 system_，单数）

| 表 | 说明 |
| --- | --- |
| `system_user` | 用户：id(UUIDv7)/username/password(Argon2id)/nickname/email/phone/gender/is_admin/status（1=可用 2=停用 3=暂停 4=离职） |
| `system_role` | 角色：id/name/code(不可改)/status |
| `system_user_role` | 绑定关系：id/user_id/role_id + create_time/create_user（物理删除） |
| `system_login_log` | 登录日志（append-only 审计）：id/user_id(可空，无外键)/username/result（1=成功 2=用户不存在 3=密码错误 4=账号禁用 5=签发令牌失败 … 8=二次验证未通过，完整取值见 login_log.proto）/ip/user_agent/create_time |
| `system_mfa_totp` | 登录二次验证·动态口令（迁移 0159，一个用户至多一行）：user_id/secret（secretbox 密文）/confirm_time（NULL=未确认）/last_step（只接受更大的时间步，防重放） |
| `system_mfa_passkey` | 登录二次验证·通行密钥（WebAuthn，单用户 ≤10）：id/user_id/name/credential_id（全局唯一）/credential（jsonb：公钥、签名计数等，每次验证后写回）/last_used_time |
| `system_mfa_recovery_code` | 登录二次验证·一次性恢复码（一组 10 个，只存 SHA-256）：user_id/code_hash/used_time |
| `system_mfa_challenge` | 登录二次验证的票据（只存 SHA-256，过期行在新建时清理）：token_hash/user_id/purpose（1=登录第二步 2=登记通行密钥 3=管理前通行密钥验证 4=管理票据）/password_stamp/session/attempts/expire_time |
| `system_dept` | 部门（组织架构树，软删）：id/parent_id/path（物化路径，层级 ≤10）/name（同一上级下唯一）/code（可空，唯一）/sort/status（1=启用 0=停用）/description；总数 ≤2000 |
| `system_dept_leader` | 部门负责人（一个部门可多人，按 sort 排序，物理删除）：id/dept_id/user_id/sort；负责人不要求是本部门成员 |
| `system_user_dept` | 用户所属部门（一个用户可属多个部门，至多一个主部门，物理删除）：id/user_id/dept_id/is_primary；单用户 ≤20 个部门 |

- 业务表软删除（`delete_time` 置位），唯一约束（username/email/phone/code）只约束未删除行；
- 关联表仅保留 create_time/create_user，解绑即物理删除；
- 审计字段：`create_time, update_time, delete_time, create_user, update_user, delete_user`
  （关联表仅前两者中的 create_time/create_user）。操作者 ID 由鉴权后的 `operatorMiddleware`
  注入中性上下文 `internal/pkg/operator`（data 层 `operator.FromContext` 读取，不触碰 claims）：
  notify 域六张配置表的写路径已落库；system_permission/system_grant/system_user_role 写路径
  尚未接入（create_user 仍为 NULL，待补）。

## 快速开始

一键本地环境（在 `backend/`，需要 Docker）：`make dev-up` 起 PostgreSQL（pgvector）+ NATS 并把开发库与集成测试库
迁到最新，`make dev-run` 前台起全部服务（`SERVICES="core ai" make dev-run` 只起一部分），`make check-all` 跑 kit 与七个服务模块的
build / vet / lint / 单测，`make integration` 跑全仓集成测试。没有 `backend/.env` 时用一组固定的开发密钥（见
`scripts/dev-env.sh`）；有 `.env` 则以它为准——注意它里面的 `REBORN_DATA_DATABASE_SOURCE` 指向哪个库，迁移就打到哪个库。
以下是手工步骤。

部署与运维文档在前端仓库的 `frontend/deploy/docs/`：[安装](../../frontend/deploy/docs/install.md)、
[配置参考](../../frontend/deploy/docs/configuration.md)、[升级](../../frontend/deploy/docs/upgrade.md)、
[备份与恢复](../../frontend/deploy/docs/backup-restore.md)。

```bash
# 1. 安装依赖与锁定版本的工具链
go mod download
make init        # golangci-lint / govulncheck / gofumpt

# 2. 初始化数据库（库 reborn 需已存在）：迁移脚本在 migrations/，数量多且持续增加，不要逐个 psql 执行，用下面的 make 目标
# 0001 内置超级管理员：admin / Admin123!（生产环境部署后应立即改密或停用）
# golang-migrate，脚本随二进制 embed，DSN 取环境变量 REBORN_DATA_DATABASE_SOURCE（../.env），
# 版本记录在 schema_migrations 表，执行期 pg_advisory_lock 互斥，可重复运行：
make migrate                     # 应用全部未执行版本
make migrate-version             # 当前版本与 dirty 状态
make migrate-down                # 回退最近一个版本
# 已手工执行到 0023 的旧库先设基线（只写版本号不执行 SQL），之后 make migrate 只跑新增脚本（如 0024）
make migrate-force VERSION=23
# 某个脚本执行失败会把版本标为 dirty：修复数据库后 make migrate-force VERSION=<失败前的版本> 再重跑

# 3. 生成代码（修改 .proto 或 provider 后必须执行）
make gen

# 4. 本地运行（make run = kratos run 指向 cmd/server；cmd/ 下另有 migrate 子命令，裸 kratos run 会交互询问）
make run

# 5. 静态检查 + 安全扫描（提交前必须全绿）
golangci-lint run ./...
govulncheck ./...

# 6. 测试（data 集成测试需 TEST_DATABASE_SOURCE 指向专用测试库；未设置时自动跳过）
#    集成测试会 TRUNCATE 全部业务表——测试入口有护栏：库名不含 "test" 直接失败，
#    严禁指向开发库（REBORN_DATA_DATABASE_SOURCE 指的那个）（曾因此清空过开发数据）。
createdb -h 127.0.0.1 -U postgres reborn_test
for f in migrations/*.up.sql; do psql -h 127.0.0.1 -U postgres -d reborn_test -f "$f"; done
export TEST_DATABASE_SOURCE="host=127.0.0.1 user=postgres password=<你的密码> dbname=reborn_test port=5432 sslmode=disable"
go test ./internal/biz/...  -race -count=1
go test ./internal/data/... -race -count=1 -tags=integration -p 1   # -p 1：system/notify 两包共用同一测试库且都会 TRUNCATE，须串行
go test ./...               -race -shuffle=on

# 6b. 全仓集成测试并行跑（约 3 倍提速）：以上面已迁移好的测试库为模板克隆出 N 个分片库，各包分到不同分片、
#     分片内串行、分片间并行，跑完删除分片库；只需 psql 在 PATH 里。详见脚本头部注释。
../scripts/integration-test.sh            # 默认 3 个分片；INTEGRATION_SHARDS=4 调并行度（别把本机 PG 打满）
```

## 配置与密钥

- 配置按三层合并，后者覆盖前者：`../kit/bootstrap/shared.yaml`（全部服务共用的基线：数据库连接、
  凭据加密主密钥，编译进二进制）→ `configs/config.yaml`（本服务特有的段）→ `REBORN_` 前缀环境变量
  （占位符 `${FOO_BAR}` 的取值，如 `REBORN_DATA_DATABASE_SOURCE`）。
- 口令与密钥只走环境变量，**禁止提交进仓库**：本地写在 `backend/.env`（不入库，模板
  `backend/.env.example`，各服务 Makefile 自动读取），部署时对应一份共享的 Secret。
- AI 能力（助手对话、监控 / 故障 AI 摘要）由独立的数据面服务 `backend/ai` 执行：core 只配 `ai.addr`
  （`REBORN_AI_ADDR`，空 = 未部署，助手接口返回 503 `AI_PLANE_UNAVAILABLE`）与 `ai.internal_key`
  （`REBORN_AI_INTERNAL_KEY`，与数据面同一把，至少 32 字节）；模型 API Key 只在数据面的配置里。
- 必须与其它服务一致的密钥（主密钥、与容器平台 / AI 数据面的内部签名密钥）在启动时核对：core 把指纹登记进
  `system_key_check`（迁移 0079，首次写入为准），其余服务比对，不一致直接启动失败。轮换密钥时先停服务、
  删除对应行，再用新密钥启动 core。
- 知识库检索重排（可选，`knowledge.rerank`，迁移无关）：全文 + 向量 + 标题三路召回经 RRF 融合后，把靠前的 20 个候选交给重排服务
  （Jina / Cohere / SiliconFlow 兼容的 `POST {base_url}/rerank`）按与查询的相关性重新排序；超期未复审的折扣在重排后仍生效；
  未配置 `REBORN_KNOWLEDGE_RERANK_API_KEY`、超时（缺省 3s）、出错或熔断打开时保持融合排序。查询改写不在检索侧做：助手调用检索
  工具时查询词本来就是模型按对话上下文写的。
- 出站地址策略 `outbound`（`kit/netguard`）：流程 Webhook、故障 Webhook、知识库 embedding 与重排接口、S3 endpoint、监控数据源的测试连接 /
  即时查询，以及通知渠道 / 流程 Webhook 保存时的字面量校验共用一段配置，缺省拒绝私网、回环与链路本地（云元数据）地址，
  每次建连对解析结果判定（免疫 DNS 重绑定）。`allow_private` / `allow_loopback` 放行私网 / 回环，`allow_cidrs` / `allow_hosts` 精确放行；
  `monitor.block_loopback: true` 时监控数据源仍拒绝回环。各数据面（notify / monitor / cmdb / k8s / ai）各有自己的 `outbound` 段，
  部署时应保持一致。仓库里的 config.yaml 是开发配置，两个开关都打开（本机 docker 里的 webhook 接收端 / MinIO / Prometheus）。
  数据面与执行节点等平台内部地址不受它约束。升级说明：`outbound` 段**未配置**时等同全不放行（服务启动时会打一条 WARN「outbound 未配置：出站只允许公网地址，内网 SMTP / 时序库 / Chart 仓库 / vCenter / 模型服务 / 对象存储要在 outbound 里放行」）；从没有这一段的旧配置升级上来、而出站目标在内网的部署，要先补上放行。
- 日志侧由 `log.WithFilter(log.FilterKey("password", "token", "secret", "authorization"))`
  在 handler 构建处统一脱敏。
- 通知渠道凭据主密钥经 `REBORN_NOTIFY_MASTER_KEY` 注入（config.yaml 占位
  `${NOTIFY_MASTER_KEY}`；`openssl rand -hex 32` 生成）。AES-256-GCM 加密落库；
  **留空时服务照常启动**，仅在写入带 secret 的渠道处报 `NOTIFY_SECRET_UNAVAILABLE`
  （不阻断未启用通知能力的部署），webhook 等 secret 渠道不受影响。
- 登录二次验证 `security.mfa`（迁移 0159）：动态口令（TOTP，RFC 6238）、通行密钥（WebAuthn）与一次性恢复码，口令 / LDAP / 三方登录
  一律生效。`require`（`REBORN_SECURITY_MFA_REQUIRE`：`off` 缺省 / `admin` / `all`）决定谁必须开启——被要求而未开启的账号除
  「当前登录者 / 改密 / 登出 / 二次验证自助」外一律 403 `MFA_ENROLLMENT_REQUIRED`（每请求查库，无进程内状态）；`issuer` 是验证器 App
  里显示的名称；通行密钥要同时配置 `rp_id`（站点域名）与 `rp_origins`（浏览器来源，须 https，主机等于 rp_id 或其子域），留空 = 不启用。
  这几项写错即启动失败。动态口令密钥用凭据加密主密钥（`REBORN_NOTIFY_MASTER_KEY`）加密落库，没有主密钥时不能绑定动态口令。
  访问日志与操作审计对二次验证请求里的验证码 / 恢复码 / 票据 / 浏览器凭据一律打码（`api/system/v1/mfa_redact.go`、`server/audit.go`）。
- 容器平台 kube 代理入口的认证失败限速以来源地址为键。缺省（`server.trusted_proxies` 为空时）对端是
  回环 / 私网地址就采信 `X-Forwarded-For`——部署在会改写该头的反向代理后面时，直连的调用方可以伪造它换限速键。
  配置项 `server.trusted_proxies`（可信代理清单：CIDR 或 IP，一项里可逗号分隔多个；`configs/config.yaml` 用占位符接
  环境变量 `REBORN_TRUSTED_PROXIES`，如 `10.0.0.0/8,192.168.1.10`）配置后，只有 TCP 对端属于清单时才采信该头，其余一律
  用对端地址。只在启动时读取（wire 注入一份 `clientip.Proxies`，HTTP 过滤器对每个请求判定一次放进 ctx）；清单里没有
  有效条目时按未配置处理并打 WARN。

## API 概览（HTTP）

```
用户：
  POST   /api/v1/system/user                     创建用户
  PUT    /api/v1/system/user/{id}                更新资料（可选字段；username 不可改）
  POST   /api/v1/system/user/{id}/status         变更状态（1=可用 2=停用 3=暂停 4=离职）
  POST   /api/v1/system/user/{id}/password       管理员重置密码
  POST   /api/v1/system/user/{id}/mfa/reset      管理员重置二次验证（守卫同重置密码；清空验证方式 / 恢复码 / 票据与失败锁定，吊销刷新令牌）
  DELETE /api/v1/system/user/{id}                删除（软删，级联清绑定）
  GET    /api/v1/system/user/{id}                详情（绝不返回密码）
  GET    /api/v1/system/user                     分页列表（keyword/status 过滤，page_size ≤ 100）
  PUT    /api/v1/system/user/{id}/role          全量覆盖角色绑定（空数组清空）
  GET    /api/v1/system/user/{id}/role          查询用户角色
  守卫（service 层，身份取 claims）：授予/撤销 is_admin、停用/删除/重置超管账号须由超管操作（否则 403
  PERMISSION_DENIED）；不能停用/删除自己、不能改自己的 is_admin（400 USER_SELF_OPERATION）；
  重置密码/停用/撤销超管后吊销该用户全部刷新令牌，停用账号的 access token 立即失去授权。

登录二次验证（迁移 0159；自助接口只需登录，不需要授权）：
  POST   /api/v1/login/mfa/passkey               （匿名）登录第二步：凭 mfa_token 取通行密钥断言选项
  POST   /api/v1/login/mfa                       （匿名）登录第二步：mfa_token + code（动态口令 / 恢复码）或 credential（通行密钥断言）换双令牌
  GET    /api/v1/me/mfa                          本人的二次验证状态
  POST   /api/v1/me/mfa/verify/passkey           管理前验证：取通行密钥断言选项（返回一次性 challenge）
  POST   /api/v1/me/mfa/verify                   管理前验证：用现有验证方式换管理票据 ticket（10 分钟内可多次使用；不接受口令）
  POST   /api/v1/me/mfa/totp                     开始绑定动态口令（返回密钥与 otpauth 地址，仅此一次）
  POST   /api/v1/me/mfa/totp/confirm             确认绑定；是账号第一种验证方式时返回恢复码（仅此一次）
  POST   /api/v1/me/mfa/totp/remove              移除动态口令
  POST   /api/v1/me/mfa/passkey                  开始登记通行密钥（返回一次性 challenge 与创建选项）
  POST   /api/v1/me/mfa/passkey/confirm          完成登记；是账号第一种验证方式时返回恢复码
  POST   /api/v1/me/mfa/passkey/{id}/remove      移除通行密钥
  POST   /api/v1/me/mfa/recovery-codes           重新生成恢复码（旧的全部作废）
  口径：账号开启后，登录 / 外部登录 / LDAP 登录的应答改为 mfa_required + mfa_token（5 分钟、至多试 5 次、口令被改即作废），不含令牌；
  账号还没有验证方式时开启第一种不需要 ticket，之后的增加 / 移除 / 重新生成都要；删掉最后一种即关闭（恢复码与票据一并清除）。
  同一账号 15 分钟内累计失败 5 次，之后 15 分钟一律 429（登录第二步与管理前验证共用计数，存 system_login_throttle，多实例一致）。
  动态口令的时间步、恢复码、票据的消耗都是单条条件语句（并发 / 多实例下只成功一次）；验证方式的增删按用户加事务级 advisory lock，
  「账号还没有验证方式所以不需要 ticket」也在这把锁里复核（与第一种验证方式生效互斥，并发下不能绕过 ticket）。
  一个用户同一用途的未过期票据至多保留 20 张（再多挤掉最早的），过期行在新建票据时清理。

部门（组织架构；迁移 0056。树结构写——新建/移动/删除——经同一把事务级 advisory lock 跨实例串行）：
  POST   /api/v1/system/dept                     创建部门（可带 parent_id / code / sort / leader_ids；同一上级下名称唯一，层级 ≤10）
  PUT    /api/v1/system/dept/{id}                更新（可选字段；leaders 出现即整组替换负责人，空列表 = 清空；返回更新后的实体）
  POST   /api/v1/system/dept/{id}/move           调整上级（连同整棵子树；不传 parent_id = 移为根；移到自身/下级之下 400 DEPT_MOVE_INVALID）
  DELETE /api/v1/system/dept/{id}                删除（软删；仍有下级/成员返回 409 DEPT_HAS_CHILDREN / DEPT_HAS_MEMBERS）
  GET    /api/v1/system/dept/{id}                详情（含负责人与直属成员数）
  GET    /api/v1/system/dept                     全部部门（平铺不分页，上级在前；前端按 parent_id 组树）
  POST   /api/v1/system/dept/{id}/member         添加成员（已在部门内的跳过；用户尚无主部门时该部门成为主部门）
  GET    /api/v1/system/dept/{id}/member         分页查询成员（最小披露：不含邮箱/手机号；include_sub_depts 含下级；keyword 只匹配登录名/昵称）
  GET    /api/v1/system/dept-user-candidate      可选用户（可用用户的 ID 与显示名，≤50；供选负责人/加成员，不需要用户管理权限）
  DELETE /api/v1/system/dept/{id}/member/{user_id}  移出成员（幂等；移出主部门时最早加入的其余部门顶替）
  用户侧：创建/更新用户可带 depts{dept_ids, primary_dept_id}（与资料写同事务整组替换；不传 = 不改）；
  用户详情/列表返回 depts（主部门在前）；列表支持 dept_id + include_sub_depts 过滤。删除用户同事务清除其部门归属与负责人身份。

通用附件（file 域；迁移 0057。元数据表 file_object，内容经存储驱动存取：local（本地磁盘 <upload.dir>/files，缺省）
  或 s3（S3 兼容对象存储：AWS S3 / MinIO / 阿里云 OSS 的 S3 兼容端点；手写 SigV4，无第三方 SDK）。
  `internal/pkg/storage.ObjectStore` 为驱动接口，新增驱动只需在 data/file.NewStores 登记。
  切换：upload.driver 置为 s3 并填 upload.s3（endpoint / region / bucket / path_style / prefix），凭据经
  REBORN_DATA_UPLOAD_S3_ACCESS_KEY / REBORN_DATA_UPLOAD_S3_SECRET_KEY 注入；配置不全装配阶段快速失败。桶须事先建好。
  每个文件记录自己的驱动，切换只影响新上传的文件，旧文件仍按原驱动读取（不迁移存量，两边的存储都要保留）：
  POST   /api/v1/file                            上传（JSON：filename + Base64 data，≤5MiB；类型按内容嗅探并校验白名单，不含 HTML/SVG；
                                               单用户未绑定的临时文件 ≤100 个，超出 429 FILE_QUOTA_EXCEEDED）
  GET    /api/v1/file/{id}                       文件元数据
  GET    /api/v1/file/{id}/content               下载（恒以附件方式返回：attachment + nosniff + CSP sandbox，不进共享缓存）
  三个接口免接口授权但须登录；访问控制按归属判定：未绑定的临时文件仅上传者本人可读，已绑定文件由所属业务域登记的
  AccessChecker 判定（biz.NewFileAccessCheckers，未登记的业务类型一律拒绝）。业务域在自己的写事务里调
  bizfile.Usecase.Bind/Release 绑定/释放附件。后台循环 file-purge 每 10 分钟清理超过 24h 未绑定的临时文件与
  软删超过 24h 的文件（SKIP LOCKED 领取，多实例安全；本地驱动多实例须共享卷）。

流程引擎（workflow 域；迁移 0058。通用引擎，不认识任何上层业务：实例只记 business_type + business_id + 变量）：
  流程定义（草稿可反复保存，发布生成不可变版本；实例绑定发起时的版本）：
  POST   /api/v1/workflow/definition                       创建（key 创建后不可改；草稿为开始/结束骨架）
  PUT    /api/v1/workflow/definition/{id}                  更新名称/分类/说明/启停
  PUT    /api/v1/workflow/definition/{id}/draft            保存草稿流程图（可未完成；revision 乐观锁；响应带校验问题清单）
  POST   /api/v1/workflow/definition/{id}/publish          发布（草稿须通过校验；revision 须与所见一致）
  DELETE /api/v1/workflow/definition/{id}                  删除（软删；有进行中的实例返回 409）
  GET    /api/v1/workflow/definition[/{id}]                列表 / 详情（含草稿与校验问题）
  GET    /api/v1/workflow/definition/{id}/version[/{n}]    版本列表 / 某版本的流程图
  流程实例与任务：
  POST   /api/v1/workflow/instance                         发起独立流程（发起部门缺省取主部门，发起时固化；可带 request_id 幂等键，重复提交返回首次发起的实例）
  GET    /api/v1/workflow/instance/{id}                    实例详情（流程图 + 任务 + 流转历史；参与者可看，持 ListInstances 权限者可看全部）
  GET    /api/v1/workflow/my-instance | /instance          我发起的 / 全部（管理视图）
  POST   /api/v1/workflow/instance/{id}/cancel|terminate   发起人撤回 / 管理员终止（原因必填）
  GET    /api/v1/workflow/task/todo|done|cc                我的待办 / 已办 / 抄送
  POST   /api/v1/workflow/task/{id}/approve|reject|return|transfer|reassign   同意 / 拒绝 / 退回 / 转办 / 管理员改派
  GET    /api/v1/workflow/task/{id}/return-target          可退回到的节点
  GET    /api/v1/workflow/user-candidate                   可选用户（最小披露）
  流程图 DSL（internal/biz/workflow/graph.go）：节点 start / end / userTask / cc / exclusiveGateway / parallelGateway；
  处理人规则 user / role / initiator / deptLeader(level) / deptLeaderOf / formUser（排除发起人本人）/ formDeptLeader / formOncall（表单里值班表字段所选值班表的当班人，排除发起人本人）/ handlerDeptLeader（处理部门的负责人：处理部门由业务域在发起时经流程变量 _handler_dept 给出，工单 = 模板上配置的处理部门；本级没有负责人则向上找）/ deptMember · formDeptMember · handlerDeptMember（指定部门 / 表单所选部门 / 处理部门的全部可用成员：只取该部门自己的成员，includeSub 时连同全部下级部门；excludeInitiator 时去掉发起人；名单在到达节点时确定，一个任务至多 100 个处理人）/ superAdmin（系统管理员，见「流程引擎增强」），多人模式 any（或签）/
  all（会签）/ sequential（依次）；分支条件为 CEL（变量 form / initiator / initiatorDept，有成本上限，求值出错视为不命中走默认分支）。
  一致性：每条写命令 = 一个事务（实例行 FOR UPDATE → 状态机推进 → 回写 → 通知事件直插 → 业务监听器），失败整体回滚；
  同一实例的命令因行锁串行，重复提交返回 409 WORKFLOW_TASK_NOT_PENDING。上限：单实例 500 个任务、单次推进 200 步。
  同一业务对象同一时刻至多一个进行中的流程，结束后可再次发起。回写只写变化的执行位置 / 任务；事务内的只读查询
  （定义、组织目录）经 txrun.NewContext 复用事务连接，一条命令只占一条数据库连接。
  发布校验要求并行网关成严格的块结构（分叉 / 汇聚一一配对、分支互不相交、连线不得穿越并行分支边界），
  否则执行位置会等不齐或提前合并。
  接入方式（进程内）：业务域在自己的写事务里调 RuntimeUsecase.StartTx 发起；在 biz.NewWorkflowListeners 登记监听器，
  实例结束时同事务回调。通知事件类型 workflow.task.assigned / workflow.task.cc / workflow.instance.finished
  实例结束时同事务回调；在 biz.NewWorkflowViewers 登记查看权限，让业务侧的管理视图也能看流程进度。
  通知事件类型 workflow.task.assigned / workflow.task.cc / workflow.instance.finished
  （biz = default，显式收件人；投递需在通知管理里为这些事件类型配置路由与模板）。

进程角色（可选的分开部署；缺省单进程承担全部角色，行为与以往一致）：
  同一份程序按角色启动：api = 对外提供业务接口；worker = 运行后台循环（值班延展 / 提醒 / 汇总 / 巡检、
  附件清理、流程作业与清理、工单 SLA 巡检）。配置 server.roles，或环境变量 SERVER_ROLES=api / worker / api,worker
  （与 cmdb、notify 服务同名同语义）；角色名写错则启动失败。两种角色连同一个数据库、用同一个版本，
  后台循环处理每件事仍是一个本地事务（领取均为 SKIP LOCKED，多实例不重复），数据一致性与单进程部署相同。
  注意：
  - 至少要有一个进程承担 worker 角色，否则定时节点、任务超时、自动任务、SLA 通知、值班提醒都不会发生且不报错；
  - 只承担 worker 角色的进程不注册任何业务接口，只保留 /healthz 与 /metrics；
  - 数据库连接总数 = 各进程数 × data.database.max_conns，须小于 PostgreSQL 的 max_connections；
  - 发布时两种角色一起升级（共用表结构）；停机宽限期应大于 15 秒（自动任务单次调用的上限）。进程收到 SIGTERM 后
    最多再等 30 秒（kratos StopTimeout，与数据面一致）：HTTP 监听给在途请求（含 SSE / 长请求）、后台循环给在途迭代
    收尾，到期硬中止并退出；systemd 的 `TimeoutStopSec` / K8s 的 `terminationGracePeriodSeconds` 不要低于它。
  worker 角色还可以只跑一部分后台循环分组（把知识库入库这类重活放到单独的进程 / 机器上）：配置
  server.loops，或环境变量 SERVER_LOOPS=incident,knowledge（分组：oncall / file / workflow / ticket / monitor / k8s /
  job / knowledge / incident / bus；留空 = 全部；名字写错则启动失败）。bus 分组是事件总线的 relay
  （core 发件箱 → NATS）与消费门闩清理，未配置总线时为空；各域的总线消费者随各自的分组一起启停。循环都是多实例安全的，同一分组可以在
  多个进程里同时跑；分开部署时每个分组都要有进程在跑，少了一个分组那个域的后台工作就不发生且不报错。
  探活与指标（任何角色都有；只应对集群内的探针 / 采集器开放，不要经网关暴露到公网）：
  GET /healthz   数据库连通返回 200 ok，否则 503；接入事件总线后第二行报 bus 状态（not configured / unavailable）
                 数据库结构版本与本程序内嵌迁移不一致时再多一行 schema: …（只是提示，仍是 200；data.schema_check 控制，
                 off / warn（缺省）/ strict，strict 时落后或 dirty 直接拒绝启动并提示执行 make migrate）
  GET /metrics   Prometheus 指标：core_loop_runs_total{loop,result} / core_loop_items_total{loop}（各后台循环的
                 迭代次数与处理条数）、core_workflow_jobs_overdue（到期超过一分钟仍待执行的流程作业数）、
                 core_workflow_jobs_overdue_seconds（其中最早一条拖了多久）、core_workflow_jobs_dead（死信数）、
                 core_loop_backlog{loop} / core_loop_backlog_oldest_seconds{loop}（各出队循环还有多少待处理、最早一条
                 已等了多久；loop 取值同 core_loop_runs_total，覆盖 ticket-action / incident-action / incident-webhook /
                 monitor-action / monitor-action-ai / monitor-notify / monitor-engine-notify /
                 knowledge-ingest / knowledge-index / job-signal / event-relay）、core_queue_outcomes_total{queue,outcome}（各队列每条的
                 处置结果：done / retried / dropped / released / skipped）、core_table_rows_estimate{table}（只增表的估算行数）
  建议告警：core_workflow_jobs_overdue > 0 持续 5 分钟（worker 没起来或处理不过来）；
  core_loop_runs_total{result="error"} 持续增长；core_workflow_jobs_dead > 0（有作业等人工处理）；
  core_loop_backlog_oldest_seconds > 300 持续 5 分钟（对应 SERVER_LOOPS 分组没进程在跑，或处理不过来）；
  rate(core_queue_outcomes_total{outcome="dropped"}[10m]) > 0（有条目被放弃，去看对应队列的日志）。

流程引擎增强（迁移 0060 / 0062）：
  节点：inclusiveGateway（包容网关：走全部条件成立的分支，都不成立走默认分支；须与汇聚成对）、timer（定时 / 等待：
  延时、等到表单里的某个时刻、等外部信号）、serviceTask（自动任务：调用已登记的 Webhook 端点）、subProcess（子流程）；
  userTask 可配 timeout（处理时限：仅提醒 / 自动同意 / 自动拒绝 / 转交流程管理员，可提前提醒）与
  formPermissions（字段码 → hidden / readonly / editable / required，由上层业务域解释）。
  超时「自动同意」与人工同意走同一道业务校验：业务域不放行（如工单本环节必填的字段还空着）时不自动同意，改为提醒。
  人工任务「审批人为空时」（assignee.onEmpty）：只有明确选了 skip 才跳过该节点，其余一律拦住——缺省（没写 onEmpty，
  等同 block），以及 admin（转交流程管理员 settings.admins）在没有可用的流程管理员时（没填，或都不可用）。抄送节点
  没有收件人时照旧跳过。拦住 = 解析不出处理人的那一次推进以 WORKFLOW_NO_ASSIGNEE（409）失败，节点不会被跳过：
  发起则发起失败，同意则同意不生效，由作业驱动的推进（定时到期、超时自动同意、子流程结束）直接转死信并通知流程管理员，
  管理员的「跳过等待节点」也过不去。没填流程管理员的草稿不能发布（问题码 ADMINS_REQUIRED，保存草稿 / 模拟运行 /
  详情页都会报）；此前已发布的版本照常执行、运行时同样按这条规则处置（没写 onEmpty 的审批节点从跳过变为拦住）。
  被拦住之后：处理人规则能解析出人了（如补上了部门负责人）就重试作业或重新发起；因为没填流程管理员而被拦住的存量流程，
  要补上流程管理员发布新版本后再发起。模拟运行把被拦住的节点标为 blocked。
  审批人规则 superAdmin（系统管理员）：当前全部可用的超管，不依赖账号 / 角色 / 部门，新装机也能找到审批人；
  不排除发起人（只有一名管理员的环境里要能自己走通流程）。
  内置流程（builtin = true，标识以 builtin_ 开头；当前版本不预置任何内置流程）：可以修改、停用，不能删除
  （WORKFLOW_DEFINITION_BUILTIN，409）；用户自建流程的标识不得以 builtin_ 开头（WORKFLOW_DEFINITION_INVALID）。
  作业队列 workflow_job：定时到期、任务超时、自动任务、父子流程衔接都排成作业，由后台执行器领取
  （SKIP LOCKED + 租约，多实例安全；每条作业只锁自己所属的实例；作业天然幂等）。两个循环分开领取：
  workflow-job 逐条执行引擎内部作业，workflow-service 并发（上限 4）执行自动任务——外部端点再慢也不会
  挡住定时与超时。自动任务在事务外调用端点，
  投递语义为至少一次（请求头 X-Workflow-Job-Id 供接收端去重；配置了密钥时带 X-Workflow-Signature =
  sha256=HMAC-SHA256(secret, 时间戳.请求体)），失败退避重试，耗尽进死信并通知流程管理员，管理员可重试或跳过。
  端点只能是 https、不跟随跳转，连接前对解析出的真实地址做内网校验；地址与密钥在 workflow_webhook 里维护
  （密钥 AES-256-GCM 加密，与通知渠道共用主密钥），流程图里只引用端点 ID。
  子流程：在父流程的事务里发起，继承发起人 / 发起部门 / 变量；父子之间只经作业衔接（子流程结束唤醒父流程、
  父流程结束终止子流程），任何事务都只锁一个实例。嵌套深度上限 5，发布时拒绝互相调用成环。
  子流程自己不挂业务对象，但带着根流程的引用（root_id / root_business_type / root_business_id）：子流程里
  的待办按业务类型能查到、其处理人算作业务对象的参与者，字段权限与同意前校验照常生效；业务域的
  「实例结束」监听只对顶层流程触发。父子实例各有一份变量（发起时拷贝，之后互不同步）。
  协作：加签（前 / 后）、委派（对方只给意见，决定权回到自己）、代理设置（一段时间内新到的待办交给代理人，
  只转一层）、交接（把某人名下全部未了结的待办换给另一人）。
  工作日历（全局一份）：时区、每周工作日、每日工作时段、节假日与调休；按工作时间计的时限据此推算。
  POST   /api/v1/workflow/task/{id}/add-sign|delegate              加签 / 委派
  POST   /api/v1/workflow/instance/{id}/signal                     投递外部信号（可带数据并入流程变量）
  POST   /api/v1/workflow/instance/{id}/job/{job_id}/retry|skip    重试死信作业 / 跳过定时或自动任务节点
  POST   /api/v1/workflow/handover                                 交接待办（一次至多 100 个实例，more=true 时再调）
  POST   /api/v1/workflow/definition/{id}/simulate                 模拟运行（内存里走一遍，不落库、不通知、不外调）
  GET|PUT /api/v1/workflow/calendar                                工作日历
  GET|POST|DELETE /api/v1/workflow/delegation[/{id}]               我的代理设置
  GET|POST|PUT|DELETE /api/v1/workflow/webhook[/{id}]              Webhook 端点
  GET|POST|PUT|DELETE /api/v1/workflow/client[/{id}]、POST …/{id}/token   接入凭据（令牌明文只在创建 / 重置时返回一次）
  开放接口（供其他系统接入；不走用户登录，请求头 Authorization: Bearer <接入令牌>；库内只存令牌的 SHA-256）：
  POST   /api/v1/open/workflow/instance                    发起（只能发起凭据允许的流程；以凭据的代表用户为发起人；建议带 request_id）
  GET    /api/v1/open/workflow/instance/{id}               查询（只能查自己发起的）
  POST   /api/v1/open/workflow/instance/{id}/signal|cancel 投递信号 / 撤回
  新增通知事件类型 workflow.task.remind（超时提醒）/ workflow.service.failed（作业进入死信）。

工单（ticket 域；迁移 0059 / 0061。流转完全交给流程引擎，本域只管服务目录、表单数据、评论与由流程同步来的状态）：
  GET    /api/v1/ticket/catalog                            可提单的服务目录：只含启用的模板
  GET    /api/v1/ticket/managed-catalog                    完整的服务目录（含已停用的模板；管理页用，持此权限者才能读已停用模板的详情）
  POST|PUT|DELETE /api/v1/ticket/category[/{id}]           分类维护（分类下仍有模板时删除返回 409）
  POST|PUT|DELETE|GET /api/v1/ticket/template[/{id}]       模板维护 / 详情（表单字段 + 绑定的流程标识 + 编号前缀）
  POST   /api/v1/ticket/order                              提单（可带附件 file_ids、发起部门、request_id 幂等键）
  GET    /api/v1/ticket/order/{id}                         详情（表单快照 + 数据 + 附件 + 人员 / 部门显示名）
  GET    /api/v1/ticket/my-order | /api/v1/ticket/order    我提交的 / 全部（管理视图）
  GET|POST /api/v1/ticket/order/{id}/comment               评论（只追加，单张工单至多 500 条；单人每分钟至多 30 条，超出返回 429）
  待办 / 已办、同意 / 拒绝 / 退回 / 转办 / 撤回直接用流程引擎的任务接口（列表带 business_type=ticket，business_id 即工单 ID）。
  表单字段类型 string / text / int / float / bool / enum / datetime / user / dept，校验复用 internal/pkg/formschema；
  流程变量 = 表单数据 + priority（条件表达式写 form.<字段码> / form.priority）。
  一致性：提单在一个事务内完成「校验表单 → 取编号 → 落工单 → 绑定附件 → 发起流程」，任一步失败整体回滚；
  工单状态由流程引擎在实例结束的同一事务里回写。编号 <前缀>-<yyyymmdd>-<4 位序号>，按前缀 + 日期行锁自增，回滚不留空号。
  工单保存提单时的表单定义快照，模板之后的修改不影响已有工单。
  可见性：提单人、流程参与者（处理人 / 抄送人）、持「全部工单」权限者；附件与流程进度的可见性跟随工单。
  SLA：模板按优先级配置响应 / 解决时限（可按工作时间计，用流程引擎的工作日历），提单时算出并固化；
  处理人第一次有实质动作即「已响应」（由流程引擎同事务回写）。后台每分钟巡检，超时的工单各通知一次
  当前处理人与模板配置的升级对象（事件类型 ticket.sla.breached；多实例不重复通知）。
  字段权限：流程节点的 formPermissions 决定处理人在该环节能改哪些字段（PUT /api/v1/ticket/order/{id}/form，
  改动同事务同步到流程变量）、哪些必须填了才能同意、哪些不给看（只是处理人 / 抄送人时不返回；提单人与管理视图看全部）。
  关联资源：模板可要求提单时关联 CMDB 资源（可选 / 必填）；只能关联提单人有权查看的资源，名称存快照。
  满意度：工单结束后提单人评价一次（POST /api/v1/ticket/order/{id}/rating）。
  平台数据字段（type = ref；迁移 0099）：表单字段的取值是平台里某个对象的标识（多选为列表，至多 20 个），提单人从候选项里选。
  数据来源 source：ci = CMDB 资源 / role = 平台角色 / k8s_cluster = 容器集群 / oncall_schedule = 值班表 / job_template = 作业模板
  （缺省只有持有「查看作业模板」接口权限的人能选）。来源由组合根用
  对应业务域的只读用例实现（internal/biz/ticket_refs.go），工单域不 import 那些域；新增来源 = 实现 bizticket.RefSource 并登记。
  可选范围 ref_scope：own = 只能选提单人有权查看的（资源：持有资源列表权限且在其数据范围内；集群：有授权的）；
  all = 可选全部，候选项只带名称与一行说明，用于「申请自己还没有的权限」。缺省：资源 own、集群 all；角色、值班表恒为 all。
  资源字段可用 ref_models 限定资源类型；可选全部资源时必须限定。候选项与校验都不返回属性值、凭据或配置内容。
  GET /api/v1/ticket/field-option   候选项（template_id 或 ticket_id 给其一 + field；keyword 搜索，至多 50 条）
  GET /api/v1/ticket/field-source   模板设计器用：可用的数据来源与可限定的资源类型
  校验：提单与处理人改表单时，所选对象都在事务之外重新校验（须存在、未停用 / 未退役、调用者按字段配置可选），事务内
  按当时的模板复核；改表单时原来就有的取值不重新校验（处理人未必有权查看提单人选的对象）。对象的名称在提单 / 改表单时
  存一份快照（ticket_order.ref_labels），详情的 labels 返回快照——对象之后改名、删除，工单上显示的仍是当时的名称。
  资源字段里选的资源一并登记为工单的关联资源（按资源查工单、故障的变更关联都能查到）。取值随表单数据进流程变量，
  可用于分支条件；值班表字段可配合处理人规则 formOncall 让当班人处理。自动提单的路径（告警 / 故障转工单、复盘改进项、
  容器平台代提）不会填这类字段，这些模板里不要把它设为必填。命名空间不是可选来源（要实时查询集群，且依赖提单人已有的集群权限）。
  处理部门（迁移 0100；模板的 handler_dept_id）：这类工单固定归哪个部门办理。提单时由系统写进流程变量 _handler_dept
  （键以下划线开头，不会与表单字段重名；信号、自动任务的返回不能改写它），流程里用处理人规则 handlerDeptLeader 找人。
  提单人看不到这项配置。启用的模板保存时校验：绑定的流程（当前发布的版本）用到处理部门的规则就必须配置处理部门，并且
  按用到的规则此刻找得到人——用 handlerDeptLeader 要求该部门（或它的上级）有负责人，用 handlerDeptMember 要求该部门有
  成员（规则含下级时把下级部门的成员也算上）；停用的模板可以先存着。之后负责人被撤掉：提单照常，走到那一步时被拦住（WORKFLOW_NO_ASSIGNEE），
  不会自动通过。告警 / 故障转工单、复盘改进项、容器平台代提这些不填表单的路径同样带着处理部门。
  流程通过后的自动动作（迁移 0100；模板的 complete_action，提单时存快照）：目前只有 bind_role——给表单里人员字段选的人
  （没有配置则是提单人）绑定表单里角色字段选的角色。流程以「已完成」结束的那个事务里只登记一条待执行的动作
  （ticket_action，每张工单至多一条）；后台循环 ticket-action（每 10 秒，SKIP LOCKED + 租约，多实例无需选主）领取后在事务
  之外执行，结果落回动作并以「【系统】」开头的评论写在工单上。暂时性的失败重试至多 5 次，不可能成功的（角色或用户已不存在）
  不重试；失败后动作状态为 3，工单详情（GetTicket 的 action）标出，需要人工处理——工单状态只反映审批结论。动作是幂等的
  （已绑定的角色不重复绑定）。滚动发布期间由旧版本实例走完的流程不会登记动作，需要手工绑定。
  统计：GET /api/v1/ticket/stats?days=30（数量与分布、每日趋势、平均处理时长、SLA 达成率、满意度）。

智能体（agent 域，迁移 0112 / 0113；对话助手本身在 backend/ai，这里只是它的管理面。全部接口 no_tool：模型不能改自己
  要用的技能与外部工具）：
  技能（Agent Skills 格式：名称 + 一句描述 + 正文 + 建议工具；渐进披露——系统提示里只放名称与描述，模型需要时经内置工具
  load_skill 取正文，正文作为工具结果进上下文，走与别的工具输出相同的审计 / 截断 / 脱敏；建议工具只收窄不放大权限）：
  GET    /api/v1/agent/skill                     分页（keyword / enabled）
  GET    /api/v1/agent/skill/{id}                详情（含正文）
  POST   /api/v1/agent/skill                     新建（name 小写字母开头 ≤64、唯一；body ≤64K 字符；tools 须在工具目录内；409 AGENT_SKILL_NAME_EXISTS）
  PUT    /api/v1/agent/skill/{id}                更新（只改传入字段；replace_tools 整组替换；正文或建议工具变化 version+1）
  PUT    /api/v1/agent/skill/{id}/enabled        启停（停用的不进索引、不能加载）
  DELETE /api/v1/agent/skill/{id}                软删
  远程 MCP 服务（Streamable HTTP；缺省停用；凭据只写不读、按 notify.master.key 加密，数据面用同一把主密钥解密后连接；
  地址过出站地址策略；工具清单由数据面发现后登记快照，每个工具要管理员批准并标注读写（缺省按写），描述 / 入参结构变化即
  撤销批准；模型侧工具名 mcp__<服务名>__<工具名>，输出一律按外部数据对待——包装为 untrusted、读过之后的写操作强制人工确认）：
  GET    /api/v1/agent/mcp                       分页（keyword / enabled；不含工具快照，带计数）
  GET    /api/v1/agent/mcp/{id}                  详情（含工具快照；凭据只报 has_credential）
  POST   /api/v1/agent/mcp                       登记（name ≤32；url http(s) 且不指向内网 / 本机；auth_type none / bearer / header；role_ids 空 = 人人可用）
  PUT    /api/v1/agent/mcp/{id}                  更新（credential 非空替换、clear_secret 清除；url / auth_type 变化撤销全部批准并停用）
  PUT    /api/v1/agent/mcp/{id}/enabled          启停（没有已批准工具不能启用 400 AGENT_MCP_SERVER_INVALID）
  DELETE /api/v1/agent/mcp/{id}                  软删
  POST   /api/v1/agent/mcp/{id}:sync             同步工具（经 AI 数据面 /internal/v1/ai/mcp/discover；连不上 502 AGENT_MCP_SYNC_FAILED 并记 sync_status=failed）
  PUT    /api/v1/agent/mcp/{id}/tool             批量复核（approved / read_only；撤销到一个不剩时服务自动停用）
  对话时 core 把用户可用的 MCP 服务名（启用 ∩ 角色范围）随运行规格（kit/aicontract.RunSpec）下发给数据面。
  自主运行（迁移 0114）：Agent 定义 = 机器账号（system_user，不能是超管）+ 工具 / 技能 / MCP 白名单（只收窄账号权限）+
  任务说明 + 写操作策略（propose 挂起等人 / deny 只读）+ 步数 / 时限 / 日令牌预算；触发器 manual（界面发起，prompt 为缺省提示）/
  schedule（五段 cron + 必填 IANA 时区，后台循环 agent-schedule 每 30 秒以行锁 + SKIP LOCKED 领取到期的，最小间隔 5 分钟；agent-purge 每小时清理结束超过 90 天的运行并软删其会话与子代理会话；到期超过 1 小时的定时触发只推进时间不补跑）/ incident（故障开启
  的事务里按等级 / 业务过滤、按冷却入队，prompt 是 text/template 模板，可用 .Number .Title .Severity .BusinessID .ID .URL）/
  alert、ticket（事件流触发，迁移 0124：后台循环 agent-feed 每 15 秒按各触发器自己的游标读新告警事件 / 新工单，一个事务里
  「锁触发器行 → 读游标后的事件 → 入队 → 推进游标」；首次启用从当前时刻开始不回放，游标落后超过 1 小时重新定位；冷却至少 60 秒、
  一个冷却期内至多入队一次；severities 对 alert 是告警级别 1 提示–4 致命、对 ticket 是优先级；模板可用 .ID .Title .Severity .Time
  与 index .Fields "名字"——告警有 rule_name / severity_label / datasource_name 及各事件标签，工单有 number / template_name /
  category_name。新接一种事件来源只要在组合根实现 bizagent.EventFeed 并登记到 NewAgentEventFeeds）。
  自动放行（迁移 0124，agent_definition.auto_tools）：自主运行里清单内的写操作不等人裁决、直接执行并在审计里记
  auto_approved。只能登记契约点名的追加性操作（kit/aicontract.AutoApprovable：认领 / 转交 / 备注告警与转工单、故障备注 / 关联告警 /
  标记变更 / 转工单 / 处置提议、建工单与评论、新建知识文档与关联、重放死信，共 14 个；关闭、批准、删除、批量、规则与配置、用户
  与角色、作业执行、容器平台变更永远等人），且必须在该 Agent 的显式工具白名单内、写操作策略为 propose；下发运行规格时再按
  账号当前授权过一遍；读过外部数据（MCP）的运行不适用；每次运行至多 10 次。列表接口带回 auto_tool_options 供表单选择。
  运行通知（迁移 0124）：agent_definition.notify_user_ids / notify_events（waiting 待裁决 / failed / succeeded，缺省前两个）；
  后台循环 agent-notify 每 15 秒按「状态变了且没通知过」领取（agent_run.notified_status，领取与写通知事件同一事务，失败退避、
  6 次放弃，只通知 24 小时内变更的），事件 agent.run.waiting / failed / succeeded，收件人 = 通知对象 + 手动发起人，内置路由与
  模板随迁移预置；裁决后再次挂起会重新通知。链接指向 /agent/run?id=…（前端据此直接打开运行详情）。
  结论核验：数据面在自主运行结论落地前对照工具数据核对事实性陈述，结果写 agent_run.verify_status（verified / unverified /
  skipped）与 verify_issues，运行详情与成功通知里展示。
  跟进事项（迁移 0126，agent_followup）：Agent 定义 max_followups > 0 时，自主运行结束前可以登记「过一段时间再看」（数据面
  内置工具写入）；后台循环 agent-followup 每分钟领取到点的，到点时再核一遍——Agent 已停用 / 删除、来源运行没有成功、序号超过此刻的
  max_followups、到点后拖了 24 小时以上、整条链从起点算起超过 14 天的都不触发（取消或过期），来源运行还在等人裁决的推后 10 分钟；
  其余入队一次 kind = followup 的运行，提示里带起点任务、上次结论与跟进事项（都在数据段里），沿用锚点、接力深度与污染标记。
  一条链同一时刻至多一条待触发的跟进（部分唯一索引）；停用 / 删除 Agent 同事务取消其待触发的跟进；人可以在运行页的
  「跟进事项」里取消。GET /api/v1/agent/followup、POST /api/v1/agent/followup/{id}:cancel。
  Agent 接力（迁移 0126，触发器 kind = agent）：上游 Agent 的运行成功、且结构化结论的顶层字段满足 match（等值比较，至多 8 项，
  不执行表达式）时触发下游，可要求上游结论核验通过（require_verified）。与告警 / 工单触发共用事件流骨架（agent-feed 循环、游标、
  冷却至少 60 秒）。防循环：运行记着接力深度 chain_depth，到 2 的不再触发下游；保存触发器时做成环检查（含自己触发自己），会成环的
  拒绝。上游结论进入下游提示时放在数据段里；上游读过外部数据的，下游运行 input_tainted = true，数据面开局即按已污染对待。
  结论写回关联对象（迁移 0126，agent_definition.post_result）：后台循环 agent-anchor 把成功运行的结论以平台身份写到它围绕的对象上
  （目前：故障时间线上的一条说明，带核验结果与运行链接；IncidentUsecase.AddSystemNote）。领取即标记（agent_run.anchor_posted），
  宁可漏写不重复写；不经模型、不需要给机器账号授写权限。新接一种对象在组合根实现 bizagent.AnchorSink 并登记到 NewAgentAnchorSinks。
  强档预算：agent_definition.strong_steps（0 = 取数据面配置，-1 = 不升级）随运行规格下发。
  洞察补充：按模型的完成率、平均步数与耗时、用户反馈、工具失败率、升级与备用切换次数、护栏拦截数、核验结果；「评测候选」列出
  被点了没帮助、写操作被拒绝、结论核验没过、运行失败的轮次（只有元数据，不读会话内容）。
  运行队列 agent_run 由 AI 数据面的 worker 领取执行（kit/dbx.LeaseQueue 语义，core 只写入 / 裁决 / 取消 / 查询；积压指标
  core_loop_backlog{loop="agent-run"}）；写操作挂起时 status=waiting，人经 DecideRun 裁决后回到 pending 续跑；同一 Agent 下未结束
  的同去重键运行只入队一次；删除 Agent 时触发器停用、未结束的运行取消。
  GET    /api/v1/agent/agent                     分页（keyword / enabled）
  GET    /api/v1/agent/agent/{id}                详情（含触发器）
  POST   /api/v1/agent/agent                     新建（缺省停用；user_id 须存在、可用且非超管；tools 须在目录内；mcp_servers 须已登记）
  PUT    /api/v1/agent/agent/{id}                更新（只改传入字段；replace_tools / replace_skills / replace_mcp_servers 整组替换）
  PUT    /api/v1/agent/agent/{id}/enabled        启停（启用时再核机器账号）
  DELETE /api/v1/agent/agent/{id}                软删
  POST   /api/v1/agent/agent/{agent_id}/trigger  新建触发器
  PUT    /api/v1/agent/trigger/{id}              更新触发器（类型不可改；cron 变化重算 next_time）
  DELETE /api/v1/agent/trigger/{id}              删除触发器
  GET    /api/v1/agent/run                       分页（agent_id / status；running 表示正被某实例处理）
  GET    /api/v1/agent/run/{id}                  详情（含挂起的写操作 pending_tool、结论核验 verify_status / verify_issues）
  GET    /api/v1/agent/run/{id}/message          运行会话的消息（core 以机器账号身份向数据面取）
  POST   /api/v1/agent/agent/{agent_id}/run      手动发起（prompt 省略取手动触发器的缺省提示；停用的 Agent 400）
  POST   /api/v1/agent/run/{id}:decide           裁决挂起的写操作（须 waiting 且 tool_call_id 与 pending_tool.id 一致，否则 409 AGENT_RUN_STATE）
  POST   /api/v1/agent/run/{id}:cancel           取消（pending / waiting）
  内部接口 POST /internal/v1/plane/agent-run-spec（仅数据面身份）：运行规格 = 机器账号委托令牌（有效期 = 时限 + 2 分钟）+
  账号授权 ∩ 目录 + 定义白名单 + 任务提示或待执行的裁决。
  洞察（`AgentInsightService`：工具失败与失败后重试、轮次用量与用户反馈。度量属于会话运行时，查询在 assistant 域
  `data/assistant` 的 `MetricsRepo`，智能体域经窄接口读取；评测候选里的 Agent 名与运行由智能体域按轮次的来源标识
  `assistant_turn.origin_id` 与会话自己关联，迁移 0158）；
  技能蒸馏（`AgentSkillService/DistillSkill`：从成功运行的轨迹经一次性补全生成停用的技能草稿，来源 distilled）；
  技能的 `output_schema` / `modules`、运行的 `result_json`、裁决的 `note`（迁移 0121）。
  内置技能库（迁移 0123，名字以 builtin_ 开头、固定 ID、启用、来源 manual；可以改 / 停用 / 删除，重复执行迁移不覆盖）：
  builtin_capacity_patrol 容量巡检、builtin_alert_triage 告警初判、builtin_pod_diagnosis Pod 异常诊断、builtin_credential_expiry
  凭据与令牌到期检查、builtin_shift_handover 值班交接摘要、builtin_incident_context 故障背景收集；全部只读（写操作只给建议），
  都带 output_schema 与 modules。定义的唯一事实源在 backend/ai/evals/gen/skills.py，同一份定义生成迁移与技能评测用例；改正文要写新迁移
  （样板：0127 只刷新仍是出厂版本 version = 1 的内置技能正文，用户改过的不动）。正文不用加粗，靠标题与编号分层。
  记忆（迁移 0117；写入在数据面：交互式由用户确认后生效，自主运行只能提待复核；同作用域同内容不重复写、单轮最多 5 条；这里只复核、删除、查询）：
  GET    /api/v1/agent/memory                    分页（scope / scope_key / status）
  POST   /api/v1/agent/memory/{id}:review        复核（须 pending，否则 409 AGENT_MEMORY_STATE）
  DELETE /api/v1/agent/memory/{id}               软删

插件包登记（plugin 域，迁移 0096；kit/plugin 的管理面。可执行文件不经接口上传：由运维放在各宿主实例本机的
  插件目录里，这里只登记文件名与 SHA-256（及可选的 ed25519 签名）。core 维护期望状态，宿主服务按分组
  （notify = 通知管道，cmdb = 资源管理数据面）比对并把实际状态写回。三个互相独立的变更计数：revision
  （规格变了 → 重新加载）、enabled（启停）、restart_seq（请求重启 → 换新进程））：
  POST   /api/v1/plugin/bundle                   登记（group / name 创建后不可改；items 1–64 个，插件名全局唯一；cmdb 插件须带 models）
  PUT    /api/v1/plugin/bundle/{id}              更新（只改传入的字段；items / limits 传则整组替换；版本 / 文件名 / 摘要 / 签名 /
                                                 插件名集合 / 限额实际变化才 revision +1，只改备注、展示名、models 不动）
  PUT    /api/v1/plugin/bundle/{id}/enabled      启停（不动 revision）
  POST   /api/v1/plugin/bundle/{id}:restart      请求重启（restart_seq +1；已停用 409 PLUGIN_BUNDLE_DISABLED）
  DELETE /api/v1/plugin/bundle/{id}              删除（硬删，插件与实例状态级联；插件仍被引用 409 PLUGIN_BUNDLE_IN_USE）
  GET    /api/v1/plugin/bundle/{id}              详情（包 + 插件清单 + 各宿主实例的状态，带 stale / in_sync）
  GET    /api/v1/plugin/bundle                   分页列表（group / keyword 过滤；带在线实例汇总 instance_total / instance_failed）
  插件名与分组内置实现重名 400 PLUGIN_BUNDLE_INVALID；包名 / 插件名冲突 409 PLUGIN_BUNDLE_NAME_EXISTS / PLUGIN_ITEM_NAME_EXISTS。
  「是否仍被引用 / 是否与内置重名」由引用插件名的业务域实现 biz/plugin.UsageChecker，在 internal/biz/biz.go 的
  NewPluginUsageCheckers 登记（plugin 域不 import 其他业务域）；其他域按名查插件用 BundleUsecase.FindItem。

内置流程与工单模板（迁移 0101；迁移 0094 加内置标记，迁移 0095 是更早一版预置数据、已移除、现为空操作）：
  口径：审批找负责人、办理找部门成员——发起部门的负责人（本级没有则向上找）审批，工单模板上配置的处理部门的成员办理；
  系统管理员不出现在任何环节，找不到人时流程停住、不会自动通过。审批 / 办理节点带工作日的超时提醒。
  流程 6 个（标识以 builtin_ 开头）：builtin_leader_approval（部门负责人审批）、builtin_two_level_approval（两级审批，
  没有上级时跳过第二级）、builtin_request_handle（审批后办理）、builtin_handler_approval（处理部门审批）、
  builtin_handler_handle（处理部门处理）、builtin_change（生产变更：高风险多一级上级审批 → 处理部门负责人审批 → 发起人实施
  → 处理部门验证）。流程图与随图保存的设计器结构由前端设计器的数据模型生成，打开即可可视化编辑。
  分类 5 个、模板 16 个：通用服务（通用审批申请、咨询 / 服务请求、账号开通申请）、权限与资源（平台角色申请、资源权限申请、
  资源变更 / 下线申请、资源开通申请、作业执行申请、集群权限申请）、变更管理（生产变更申请）、故障与值班（事件工单、
  任务 / 改进项、值班调整申请）、容器平台（K8s 变更审批、申请命名空间与配额、申请集群权限）。表单用平台数据字段选真实的
  资源 / 角色 / 集群 / 值班表 / 作业模板；「平台角色申请」「资源权限申请」通过后自动绑定角色；「事件工单」带默认 SLA。
  预置为启用的只有「通用审批申请」「值班调整申请」。其余预置为停用，启用前要配置：流程用到处理部门的要选处理部门（且该部门
  找得到负责人 / 成员）；自动绑定角色的要在角色字段里圈定可以申请哪些角色（ref_items）——没配置就启用会被拒绝。
  容器平台的三张模板启用后还要到集群设置 / 容器平台设置里选用；自动提单的路径不填表单，对应模板没有必填字段。
  内置的流程 / 分类 / 模板可以修改（流程、模板还可以停用），不能删除（WORKFLOW_DEFINITION_BUILTIN / TICKET_CATEGORY_BUILTIN /
  TICKET_TEMPLATE_BUILTIN，409）。预置按固定 ID 写入、可重复执行：流程标识、分类名、模板名已被占用（用户自建或旧版本预置的
  同名内容）的不建、不覆盖；模板绑定的内置流程不可用时不建；分类名被占用时内置模板挂到同名分类下。
  新装机默认值只对「库里只有预置的超管一个用户」的库生效，存量库不动、管理员已有的配置不覆盖：作业中心的审批流程指向
  builtin_leader_approval；默认角色获得「我的工单」「提交工单」（否则普通用户看不到提单入口）。
资源管理的内置模型（迁移 0098；迁移 0032 / 0040 / 0087 里旧的预置内容已移除）：
  5 个分组、27 个模型，连同字段、唯一规则、关系类型与详情页布局：计算（物理机、虚拟机）、网络（交换机、路由器、防火墙、
  负载均衡）、云资源（云账号、云主机、云数据库、云负载均衡、云硬盘、对象存储桶、专有网络、子网、弹性公网 IP、安全组、
  CDN 加速域名）、配件（CPU、内存、硬盘、GPU、网卡、RAID 卡、电源）、域名与证书（域名、解析记录、证书）。
  内置模型可以改、可以加字段，不能删除。
  与代码的约定：采集器固定写 cloud_host / physical_server / virtual_machine 与关系 host_runs_vm（kit/cmdbcontract），监控拓扑
  缺省配置引用 host_runs_vm / uplink（上联交换机），所以编码不带内置前缀；告警关联资源缺省只匹配名为 ip 的属性，只有设备类模型用这个字段编码。
  预置只增不改、可重复执行：同编码的分组 / 模型 / 关系类型已存在就不建；旧版本留下的同编码内置模型只补缺少的字段
  （非必填、不进列表），用户自建的同编码模型整个不动。不预置任何资源或采集源。
  作业审批的通过判定：流程「走完」不等于有人审批过——审批环节被自动跳过、又没有人（提交人以外）点过同意时
  不批准，作业不执行（与 K8s 变更审批同一口径；流程本来没有审批环节时维持原行为）。

角色：
  POST   /api/v1/system/role                     创建角色（可带 biz_scope：可管理的通知 biz 列表，空=不限）
  PUT    /api/v1/system/role/{id}                更新（name/status/biz_scope 整组替换；code 不可改）
  DELETE /api/v1/system/role/{id}                删除（软删，级联清绑定）
  GET    /api/v1/system/role/{id}                详情
  GET    /api/v1/system/role                     分页列表

登录日志（登录链路自动落库，此处仅审计检索）：
  GET    /api/v1/system/login-log                分页列表（username 模糊/result/时间范围过滤，page_size ≤ 100）

通知域接口按 biz 隔离：角色 biz_scope 为空（现有角色缺省）或超管 = 不限；受限用户的创建/改/删/查按目标 biz
  判定（403 NOTIFY_BIZ_FORBIDDEN），列表须带 biz_id（任务/明细/死信须带 channel_id；400 NOTIFY_BIZ_REQUIRED）。

通知渠道（notify 域；一行 = 一个可独立发送/限流/启停的端点实例，secret 只写不读）：
  POST   /api/v1/notify/channel                  创建（type 与 config 结构匹配；email/机器人必传 secret，webhook 可选；
                                               dingtalk/feishu 可带 sign_secret 启用加签/签名校验）
  PUT    /api/v1/notify/channel/{id}             部分更新（type 不可改；secret 不传=保留旧密文，传新值=轮换）
  DELETE /api/v1/notify/channel/{id}             删除（软删，名称可复用；仍被未删除路由引用返回 409 NOTIFY_CHANNEL_IN_USE）
  GET    /api/v1/notify/channel/{id}             详情（不含 secret）
  GET    /api/v1/notify/channel                  分页列表（keyword 模糊/type/enabled 过滤，page_size ≤ 100）
  GET    /api/v1/notify/channel-health           渠道健康（共享熔断状态只读视图：打开/探测中/60s 滑窗样本与失败数；迁移 0031 授 SELECT；受限用户须带 biz_id）
  （六类配置资源的 PUT 更新均返回更新后的实体，免二次 GET；路由/静默 spec 新增 name/description，keyword 同时匹配 name；
  webhook URL 拒绝本机/私网字面量（SSRF，管道连接时再校验解析地址）；rate_limit 新增 per_minute（qps=0 时生效，
  两者皆 0 按类型缺省：钉钉/企微 20/min、飞书 100/min）；模板可用函数 fmtTime/severity/json/trunc/upper/lower）
  POST   /api/v1/notify/channel/{id}:test        发送测试事件（须启用；直插 source=internal 事件，类型/标题/收件/载荷可覆盖，
                                                   同一渠道 10s 冷却，过频 429 NOTIFY_TEST_TOO_FREQUENT；
                                               缺省 notify.test；投递结果经事件/任务/明细查询异步跟踪，链路随管道 P1 生效）

通知模板（notify 域；biz × event_type × channel_type 三维覆盖，'*' 通配，渲染解析链精确 > 通配）：
  POST   /api/v1/notify/template                 创建（Go template 语法 + 变量白名单写入校验；组合唯一）
  PUT    /api/v1/notify/template/{id}            部分更新（恒 version+1；spec 可改，组合仍须唯一）
  DELETE /api/v1/notify/template/{id}            删除（软删，组合可复用）
  GET    /api/v1/notify/template/{id}            详情
  POST   /api/v1/notify/template:render          模板预览（只读：按管道口径渲染给定样例，白名单函数/顶层变量严格/载荷宽松/≤64KB；可带 format）
  模板 format（迁移 0037）：text（缺省）/ markdown / html / card；html 走 html/template 自动转义并发 multipart/alternative 邮件；
  渠道按能力降级：email 只认 html，群机器人 card→卡片（钉钉 actionCard / 企微 template_card / 飞书 interactive，需渠道 config.card_url；
  钉钉/企微缺 card_url 降级 markdown）、markdown/html→markdown、text→各平台既有格式；webhook 透传 body.format。
  GET    /api/v1/notify/template                 分页列表（keyword 模糊/eventType/channelType/enabled 过滤，page_size ≤ 100）

通知路由（notify 域；事件→通知任务的分发决策：模式+严重级+标签匹配，多路由重叠由 priority 决胜）：
  POST   /api/v1/notify/route                    创建（channel_ids 须为同 biz 未删除渠道；调优项缺省 1/5/0/500/30）
  PUT    /api/v1/notify/route/{id}               更新（spec 整组替换规则字段；enabled 独立启停，至少传其一）
  DELETE /api/v1/notify/route/{id}               删除（软删；在途 dispatch 照常完成）
  GET    /api/v1/notify/route/{id}               详情
  POST   /api/v1/notify/route:preview            路由试算（只读：静默 → 选路 → 渠道实例 + 模板解析 + 是否聚合，与管道同一匹配实现 kit/notifycontract）
  GET    /api/v1/notify/route                    分页列表（keyword 模糊匹配 event_pattern/enabled 过滤，page_size ≤ 100）

通知静默（notify 域；免打扰：命中即抑制为 suppressed，多条静默可重叠，任一命中即生效）：
  POST   /api/v1/notify/silence                  创建（模式与路由同式；severity_max 缺省 2，time_window 缺省全程静默）
  PUT    /api/v1/notify/silence/{id}             更新（spec 整组替换：不传 time_window 即清除窗口；enabled 独立启停）
  DELETE /api/v1/notify/silence/{id}             删除（软删）
  GET    /api/v1/notify/silence/{id}             详情
  GET    /api/v1/notify/silence                  分页列表（keyword 模糊匹配 event_pattern/enabled 过滤，page_size ≤ 100）

订阅中心（notify 域；用户自助 + admin 代管：user_id 缺省=操作者本人，指定他人须 is_admin；
  自然键 user×biz×event_pattern，同键保存=替换偏好与启停；偏好 key 限 email/dingtalk/wecom/feishu；
  角色 biz_scope 只约束**代管路径**：代管写/删目标 biz 须在范围内（403），代管列表受限用户须带 biz_id（400）；
  本人自助不受限）：
  POST   /api/v1/notify/subscription             保存订阅（Upsert；偏好值 subscribed 开关 / target 目标群恰其一）
  DELETE /api/v1/notify/subscription/{id}        删除（软删，同键可重建；仅本人或 admin）
  GET    /api/v1/notify/subscription             分页列表（user_id 缺省=本人；keyword 模糊匹配 event_pattern/enabled/biz_id 过滤）

生产者管理（notify 域；事件接入凭据：token 明文仅签发响应出现一次，库存 SHA-256；
  数据面 HMAC 鉴权属管道 ingress，spec 整组替换 + enabled 独立启停，Disable/Rotate ≤10s 生效）：
  POST   /api/v1/notify/producer                 创建并签发 token（本次响应唯一一次回显明文；spec 可带 qps_limit/daily_limit 配额，0=不限）
  PUT    /api/v1/notify/producer/{id}            更新（spec 整组替换：名称/白名单/过期时间；enabled 独立启停）
  POST   /api/v1/notify/producer/{id}/token:rotate  轮换令牌（旧 token 立即失效，新明文仅本次响应）
  DELETE /api/v1/notify/producer/{id}            删除（软删，token 作废；同 biz 名称可复用）
  GET    /api/v1/notify/producer/{id}            详情（不含 token 与哈希）
  GET    /api/v1/notify/producer                 分页列表（keyword 模糊匹配 name/enabled 过滤，page_size ≤ 100）

事件查询（notify 域；只读运行表 notify_event——管道写 / core 读，事件 append-only 无管理写路径；
  全量排障视图含 status/publish_state/publish_attempts；payload 原生 JSON 对象渲染）：
  GET    /api/v1/notify/event                     分页列表（biz/event_type 精确 + status + 落库时间区间过滤，
  GET    /api/v1/notify/event/{id}              事件下钻：事件 + 发送任务（≤100）+ 每任务最近一次投递明细
  POST   /api/v1/notify/event/{id}:replay       事件级重发（新事件 source=internal、新 id、不带 dedup_key；独立 RBAC 元素 notify.event.replay）
                                                  page_size ≤ 100，落库时间倒序）

发送任务查询（notify 域；只读运行表 notify_dispatch——管道 router 生成 / core 读；
  一行 = 事件 × 渠道 × 收件人的一个发送任务，含重试/死信状态与渲染快照排障视图）：
  GET    /api/v1/notify/dispatch                  分页列表（event_id 事件下钻/channel_id/status + 生成时间
  GET    /api/v1/notify/dispatch/{id}           发送任务详情（含渲染快照）
                                                  区间过滤，page_size ≤ 100，生成时间倒序）

投递明细查询（notify 域；只读运行表 notify_delivery_log——管道 sender 每次尝试后追加 /
  core 读；一行 = 发送任务的一次投递尝试：成功/失败、耗时、渠道侧消息标识与失败原因）：
  GET    /api/v1/notify/delivery-log              分页列表（dispatch_id 任务下钻/channel_id/ok 结果 +
                                                  落库时间区间过滤，page_size ≤ 100，落库时间倒序）

死信重放（notify 域；运行表 notify_dlq——sender 在 dispatch 重试超限后写入；重放是
  控制台唯一写动作：标记 replay_state none→pending，dlq worker（管道 P1）轮询后重新
  生成 dispatch 并置 replayed；仅 none 可标记，重复/终态标记返回 409）：
  GET    /api/v1/notify/dead-letter               分页列表（event_id/channel_id/replay_state + 转入
  GET    /api/v1/notify/dead-letter/{id}        死信详情
                                                  时间区间过滤，page_size ≤ 100，转入时间倒序）
  POST   /api/v1/notify/dead-letter/{id}:replay   标记待重放（返回更新后的行；独立 RBAC 元素）
```

事件的实际投递由管道服务 `../notify`（独立模块，`SERVER_ROLES` 角色化单二进制）完成：
router/sender/dlq worker/分区维护经 PostgreSQL 队列消费本域运行表，ingress 提供外部
生产者 HMAC 接入；见 `../notify/README.md`。

跨域业务事件直插（非 HTTP 接口，接口数不变）：`NotificationWriter` 窄接口
（`biz/notify`）供业务域在自身写事务内追加通知事件——业务提交 = 事件必然落库，
任一失败整体回滚（中性事务抽象 `kit/txrun`，data 层 TxManager 适配）。
system 域 `PUT /role/{id}/permission` 已接入（permission.change，operator 取
JWT claims）；其他业务域接入方式见设计文档 §11。

示例：

```bash
# 创建用户
curl -X POST localhost:8000/api/v1/system/user \
  -H 'Content-Type: application/json' \
  -d '{"username":"alice","password":"plain-secret","nickname":"Alice","gender":"female"}'

# 创建角色并绑定
curl -X POST localhost:8000/api/v1/system/role -H 'Content-Type: application/json' \
  -d '{"name":"管理员","code":"admin"}'
curl -X PUT localhost:8000/api/v1/system/user/<user-id>/role \
  -H 'Content-Type: application/json' -d '{"role_ids":["<role-id>"]}'
```

错误响应为 Kratos 结构化错误（`code` / `reason` / `message`），reason 与
`api/system/v1.ErrorReason` 枚举对齐（如 `USER_NOT_FOUND` → 404、`USER_EXISTS` → 409、
`ROLE_CODE_EXISTS` → 409）。

### OpenAPI（Swagger）规格

`make gen` 会用 `protoc-gen-openapiv2` 把全部 proto 合并生成**单一规格文件**
（proto 是唯一事实来源，规格只是构建产物，不手改）：

```
api/openapi.swagger.json   # 62 个接口（auth 4 + system 23 + notify 35），按 tag 分组
```

- 合并文件的全局元信息（title/version）在 `api/system/v1/error_reason.proto` 的
  `openapiv2_swagger` 文件级注解里（注解 vendored 于 `third_party/protoc-gen-openapiv2/`）。
- proto 字段注释会自动带入规格（作为字段说明）；protovalidate 校验规则**不进**规格，
  校验语义以 proto 为准。
- 导入 [Apifox](https://apifox.com) / Swagger UI：数据导入 → OpenAPI/Swagger → 选上述 JSON。
  插件配置见 `buf.gen.yaml`（`allow_merge` + 命名策略 `simple`，版本由 go.mod `tool` 锁定）。

## 接入新业务域

完整清单共 8 处改动（缺一则编译失败或 RBAC 拒绝访问）：

1. proto：`api/<domain>/v1/` 新建 `.proto`（service + 消息 + validate 注解 + 该域自己的 ErrorReason），`make gen`。每个 rpc 必须标 `option (system.v1.perm) = "<域>.<服务>.<动作>"`（稳定权限码，`internal/pkg/opcode` 启动即核对唯一；码一经发布不可改——改码等于新建权限，要配迁移；rpc 名字可以改）；免登录标 `anonymous`、需登录免授权标 `self_service`，不再在 Go 里维护白名单。
2. biz：`internal/biz/<domain>/` 领域模型 + Repo 接口（≤3 方法）+ 用例 + 域 ProviderSet；错误用带 code 的 Kratos 哨兵错误；在 `internal/biz/biz.go` 聚合处追加一行。
3. data：`internal/data/<domain>/` 实现 Repo（PO/DO 显式转换；驱动只允许在本层 import；引用共享 `*basedata.Data`，事务/ID 用 `kit/dbx.WithTx`/`kit/idgen.NewID`）+ 域 ProviderSet（含 wire.Bind）；**在 `cmd/server/wire.go` 的 wire.Build 显式追加**（data 顶层不聚合，防 import 环）。
4. service：`internal/service/<domain>/` 实现生成的 Server 接口（只做编排与转换）+ 域 ProviderSet；在 `internal/service/service.go` 聚合处追加一行。
5. RBAC 登记：在 `internal/service/system/operations.go` 的 `operationFiles` 追加新域 proto descriptor——不登记则 `validateOperations` 拒绝该域操作入库、任何角色都无权调用；前端页面权限同时登记 `internal/biz/system/catalog.go`（system 域是平台域，中心登记制）。
6. 路由注册：`internal/server/http.go` 加构造参数与一行 Register（Kratos 显式注册惯例）；中间件顺序固定 recovery → tracing → logging → validate → rate-limit → auth → authz，无需改动。
7. 豁免清单（仅匿名接口需要）：`internal/server/auth.go` 的 `authExempt`（免认证）与 `internal/service/system/operations.go` 的 `authzExemptOperations`（免授权）两处同步——守护测试 `TestAuthExemptWithinAuthzExempt` 强制前者 ⊆ 后者。
8. 收尾：`make gen` 重生成 wire → `make check`（format + lint + vuln + test）全绿后提交。

### 运行表（事件/任务/明细/死信）查询口径

- 列表缺省只回看 **7 天**（`create_time_start` 缺省 = 有效 `create_time_end` − 7d），跨度上限 **90 天**
  （400 `NOTIFY_TIME_RANGE_INVALID`）：运行表按月分区，无界 `count(*)` + 排序会扫全部分区。
- 索引（迁移 0030）：任务/明细/死信 `(channel_id, create_time DESC)`（受限用户必填 channel_id 的查询路径），
  事件 `(status, create_time DESC) WHERE status IN (3,4)`（无 biz 的失败/抑制排障）。

### 共享工具提取规则

- 第二个使用方出现时才提取，不预先抽象。两级落位：
  - core 内跨域：顶层 `internal/biz` 聚合包不能承载共享代码（域子包反向 import 顶层 biz 会与聚合成环，与 data 同理）；顶层 `internal/data` 可以（域子包本就 import basedata，`TxManager`/txrun 适配在此）；biz/service 层的跨域中性工具放 `internal/pkg/<name>`（如 `txrun`）。
  - core 与 notify 两模块共用：放同仓的 `backend/kit` 模块（`go.mod` 以 `replace ../kit` 引用，不发版本号；本地可建 `backend/go.work`，已 gitignore）。现有包：`httpx`（protojson 编解码 / 8MiB body / protovalidate / 日志掩码 / 服务器加固 / slog 装配，仅 server/cmd）、`dbx`（pgxpool / `WithTx` / `LikeContains` / `NilIfEmpty` / advisory lock，**仅 data**，depguard 禁 biz/service）、`secretbox`（AES-256-GCM，core 只 Seal）、`idgen`、`paging`（缺省 20 / 上限 100）、`notifycontract`（与管道共享的数据契约：jsonb 结构、状态常量、事件正则与匹配、`notify_event` INSERT 与 dedup 门闩 SQL）。
  - 契约变更（jsonb 字段、状态字面量、事件正则、共享 SQL）只改 `kit/notifycontract`，两模块同时发布；proto 里重复的正则字面量由 `internal/biz/notify/contract_guard_test.go` 与契约常量比对。
- 身份提取统一走 system 域 `service.UserIDFromContext`（平台域能力，禁止复制副本）；传输上下文提取（clientIP/userAgent 等）目前为 system 域私有，域 #2 需要时一并提取。
- 分层与分域 import 边界由 `.golangci.yml` 的 depguard 在构建期强制（biz 禁 transport/驱动/下层，service 禁 data/驱动，data 禁 service/server，api 禁 internal）。

## 事件总线（NATS JetStream）

跨服务的「发生了什么」走 `kit/eventbus`：发布方在业务事务里写自己的发件箱表（`system_event_outbox` /
`job_event_outbox`；监控引擎的 `monitor_engine_event` 兼作发件箱），relay 循环发到 JetStream 的 `REBORN_EVENTS`
流；消费方以 durable consumer 订阅，处理器在业务事务里先过消费门闩（`system_event_consumed`）再写业务。
设计与迁移清单见 `docs/ai-plane-and-event-bus-design.md` 第二部分。

- 配置：`bus.url` / `bus.replicas` 在共享基线（`REBORN_BUS_URL`），每个服务的 NATS 用户在自己的 config
  （core：`REBORN_BUS_USER_CORE` / `REBORN_BUS_PASSWORD_CORE`；monitor / job / ai 同理）。`bus.url` 为空 = 未接入：
  监控自监控事件、监控动作唤醒、作业结束通知退回表轮询（功能不变只是慢一点）；**但 AI 数据面的两条链路没有退路**——
  故障开启 / 升级 / 复盘后自动起诊断任务、数据面的自监控通知都只走总线，所以部署了 AI 数据面（`ai.addr` 非空）的环境
  必须接 NATS，core 启动时会以 ERROR 提醒，`/healthz` 第二行报 `bus: not configured`。发件箱里发不出去的事件 7 天后放弃。
- 开发：`docker run --rm -p 4222:4222 -v $PWD/../deploy/nats/nats.dev.conf:/nats.conf nats:2.11 -c /nats.conf`，
  然后 `export REBORN_BUS_URL=nats://127.0.0.1:4222 REBORN_BUS_USER_CORE=core REBORN_BUS_PASSWORD_CORE=core-dev`
  （monitor / job 用各自的用户）。接入与不接入要同时切：监控引擎接了总线而 core 没接时，引擎发布过的
  自监控事件由 core 的轮询循环连带领取（状态 4），不会丢。
- 运维：`go run ../kit/cmd/busctl -url … dlq [-consumer x]` 看死信，`replay -consumer x` 重放到原主题，
  `pending -consumer x` 看积压；指标 `core_bus_published_total{producer,topic,result}`、
  `core_bus_consumed_total{consumer,outcome}`；`/healthz` 在总线断开时在正文里多一行 `bus: unavailable`
  （不打成 503：总线断了管理台还能用）。
- 新加一条跨服务链路：在 `kit/eventbus/events` 里定主题与载荷结构 → 发布方在业务事务里 `PublishTx` →
  消费方在所属域的 `worker/<域>.go` 里登记订阅（随 `SERVER_LOOPS` 分组启停），处理器先过门闩。
