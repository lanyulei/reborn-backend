# cicd — 持续交付执行引擎 / 执行节点

与 `backend/job` 同构的一个数据面：一个二进制两种角色。

| 角色 | 做什么 | 需要什么 |
|---|---|---|
| `engine` | 面向执行节点的 HTTP 协议（`kit/cicdcontract`：heartbeat / claim / report / finish，依赖缓存的 cache/get / cache/put，制品的 artifact/get / artifact/put，8081）、领取时解密凭据与代码源令牌并下发、日志入库、步骤状态、租约清扫（失联 → 结果未知）、作业结束后的 DAG 结算（`cicdcontract.Settle`，与 core 同一份 SQL）、运行结束事件写发件箱（`cicd_event_outbox` → NATS）、依赖缓存与制品的存取 / 配额 / 保留期清理 | PostgreSQL（`cicd_engine_role`）、主密钥（与 core 相同）；启用依赖缓存 / 制品还需对象存储（本地共享卷或 S3） |
| `runner` | 心跳、长轮询领取作业、检出代码、按执行器顺序运行步骤容器（`docker`：共享工作区卷 + 作业私有网络 + 服务容器；`kubernetes`：每作业一个 Pod）、日志掩码后分块上报、结束时上报步骤终态 / 输出 / 报告 | docker 执行器：docker（或 podman）与 git；kubernetes 执行器：集群内 ServiceAccount；接入令牌；**不连库、不持主密钥** |

控制面（项目、应用、流水线、发布、权限）全部在 `core/internal/{biz,data,service}/cicd`；本模块只读 `cicd_*` 配置表、推进 `cicd_run_job` 与写 `cicd_step_log`。

## 本地运行

```sh
# 引擎（需 backend/.env 里的 REBORN_DATA_DATABASE_SOURCE / REBORN_NOTIFY_MASTER_KEY，与 core 一致）
SERVER_ROLES=engine go run ./cmd/cicd -conf configs
curl http://127.0.0.1:8080/healthz

# 执行节点（在管理面「交付管理 → 执行节点」登记后拿到令牌）
export REBORN_CICD_RUNNER_TOKEN='<节点 ID>.<密钥>'
export REBORN_CICD_RUNNER_ENGINE_URL=http://127.0.0.1:8081
export REBORN_CICD_RUNNER_WORK_DIR=/tmp/reborn-cicd
export REBORN_SERVER_HTTP_ADDR=0.0.0.0:8082     # 与引擎同一台机器时另配健康检查端口
SERVER_ROLES=runner go run ./cmd/cicd -conf configs
```

## 部署要点与排错（真机验证时踩过的）

- **站点地址**：core 的 `monitor.site_url`（环境变量 `REBORN_MONITOR_SITE_URL`）决定 webhook 投递地址、提交状态里的运行链接与徽章地址，必须是代码平台能访问到的地址。代码平台在容器里而 core 在宿主机时填 `http://host.docker.internal:<port>`，并在 GitLab 管理设置里允许向本地网络投递 webhook。
- **同机两个进程**：engine 与 runner 都会起健康检查监听（缺省 8080），runner 要用 `REBORN_SERVER_HTTP_ADDR` 另配端口，否则后起的进程启动失败。
- **用 `go run` 开发时重启**：`pkill -f "go run"` 只杀父进程，编译出的子进程会继续占着端口、用旧代码跑作业；按端口找子进程杀（`lsof -nP -iTCP:8082 -t`）。
- **镜像拉取**：节点每次都 `docker pull` 步骤镜像；仓库或代理不可用但本机已有该镜像时告警后沿用，完全离线的节点配 `runner.pull_policy: if-not-present`。检出以密闭的 git 环境进行（不读宿主机用户 / 系统级 git 配置），宿主机的代理、凭据助手不会影响节点。
- **本地镜像仓库**：docker 守护进程里的 `127.0.0.1:5000` 指守护进程所在 VM 的回环地址，Docker Desktop 下宿主机进程监听的仓库推不上去——仓库要以容器方式运行并发布端口。集群节点（kind / containerd）拉取 `127.0.0.1:5000/...` 需要在节点的 `/etc/containerd/certs.d/127.0.0.1:5000/hosts.toml` 里把它指到仓库容器（`server = "http://<registry-container>:5000"`），并把仓库容器接到集群网络。
- **Helm 发布**：Chart 须来自 k8s 域登记的 Helm 仓库（本地可用 `helm package` + `helm repo index` + 静态 HTTP 服务充当）；首次发布走 install，之后走 upgrade；回滚按目标发布的配置再做一次 upgrade。
- **端到端冒烟**：`backend/scripts/cicd-smoke.py`（凭据全部走环境变量）覆盖接入 → 触发 → 缓存 → 构建推送 → 版本 → 发布 → 回滚；执行节点进程由脚本提示你手动启动。


## 内置步骤

执行节点自带实现，不依赖额外镜像（`trivy` 例外，按引擎配置 `engine.builtin_images.trivy` 下发）：

- `builtin/checkout@1`：作业开始时隐式执行（浅克隆、合并请求取合并结果、令牌经一次性 `http.extraHeader` 传递）
- `builtin/build-image@1`：`docker build` + push，输出 `IMAGE` / `IMAGE_DIGEST`（`with: context / dockerfile / tags / build_args / push`）
- `builtin/junit-report@1`：解析 JUnit XML（`with.path` 通配，缺省 `**/junit*.xml`）→ 测试摘要
- `builtin/coverage-report@1`：lcov / cobertura / go cover / 百分比文本 → 覆盖率
- `builtin/trivy@1`：扫描镜像漏洞计数（`with.image` 缺省上游 `build-image` 的输出；`with.fail_on: critical|high`）
- `builtin/cache@1`：依赖缓存（`with: key / paths / restore_keys`）。`key` 可用 `${hash(<文件通配>)}` 取锁文件内容哈希（如 `go-${hash(go.sum)}`，由节点在工作区里求值），
  步骤开始时按键向引擎取归档解到 `paths`，作业结束时把 `paths` 打成 tar.gz 存回。`restore_keys`（可选，每行一个前缀、至多 5 个，同样可用 `${hash()}`）：
  主键未命中时引擎按顺序在本项目内取「键以该前缀开头、最近使用」的条目（请求头 `X-Reborn-Cache-Restore-Keys`，响应头 `X-Reborn-Cache-Key` 回报实际命中的键），
  作业成功后仍按主键保存，下次就能精确命中；前缀匹配走 `(project_id, key text_pattern_ops)` 索引（迁移 0132）。引擎侧按作业租约把键限定在所属项目内，
  归档本体进 `engine.cache` 配置的对象存储（`local` 共享卷 / `s3`，对象键 `cicd-cache/<project_id>/<sha256(key)>.tgz`），
  元数据在 `cicd_cache_entry`；单条至多 2 GiB（`engine.cache.max_entry_mib` 可调小）、项目配额 `cicd_project.cache_quota_mib`
  （缺省 10 GiB，0 = 禁用）超出按最近使用时间淘汰，14 天未用的条目每小时清理一次。`engine.cache.driver` 留空 = 缓存关闭
  （取恒未命中、存被拒，作业照常执行）。
- `builtin/upload-artifact@1`（`with: name / paths`）/ `builtin/download-artifact@1`（`with: name / path`）：**制品**，同一次运行的作业之间传文件
  （下游作业须 `needs` 上游）。上传在步骤时即打包（复用缓存的 tar.gz 打包 / 解包与越界、符号链接防护）上传到引擎，同名覆盖；下载解到 `path`
  （缺省工作区根，归档内相对路径不变），不存在即失败（制品是作业间契约，与缓存的软失败不同）。引擎按作业租约把制品限定在所属运行内，
  归档进 `engine.cache` 的对象存储（对象键按内容版本化 `cicd-artifact/<project_id>/<run_id>/<name>.<sha256>.tgz`，行里的 `sha256` 指向当前对象；
  同名覆盖先写新对象、再改行、最后删旧对象，上传失败不碰旧版本），元数据在 `cicd_artifact`；单个至多 1 GiB、每次运行至多 50 个（上传前预检、登记时锁内复查）、
  保留 7 天（`cicdcontract.ArtifactRetentionDays`），`cicd-artifact-sweep` 每小时先删对象再删行（对象删不掉的把 `expire_time` 推后 1 小时再试，不堵住后面的行）；
  运行被 core 清除时表行级联删除，对象由到期清理兜底。`engine.cache.driver` 留空时制品不可用（上传 503，步骤失败）。管理面 `GET /api/v1/cicd/run/{id}/artifact` 列出元数据。

## 依赖缓存存储

```yaml
engine:
  cache:
    driver: local                      # local | s3 | ""（关闭）
    local_dir: ${CICD_CACHE_DIR:/tmp/reborn-cicd-cache}   # 多实例须共享卷
    s3:                                # driver: s3 时生效；凭据经 REBORN_ENGINE_CACHE_S3_ACCESS_KEY / _SECRET_KEY 注入
      endpoint: https://s3.example.com
      region: us-east-1
      bucket: reborn-cicd
      path_style: true
      prefix: ""
    max_entry_mib: 0                   # 0 = 2048
```

S3 驱动（`kit/storage/blobstore`）以 Content-Length 流式上传、不签请求体（UNSIGNED-PAYLOAD）：完整性由引擎落库的
sha256 与节点取回后的校验端到端保证。端点的出站策略取 `netguard.Policy` 零值（本模块没有 outbound 配置），只拒绝
链路本地 / 云元数据地址。

## kubernetes 执行器

`runner.executor: kubernetes`：节点进程跑在集群内（Deployment），每个作业一个 Pod，心跳上报 `executor = 2`；作业 `runs_on.executor: kubernetes | docker`
可指定执行器（空 = 任意），引擎领取时按节点心跳列过滤，再叠加 `runs_on.labels` / `zone`。

Pod 形态：`emptyDir` 工作区挂在每个容器的 `/workspace`；init 容器（`runner.kubernetes.git_image`，缺省 `alpine/git:2.47.2`）以与 docker 执行器相同的密闭 git 环境检出
（令牌只在 `GIT_CONFIG_VALUE_0`，且以 `SecretKeyRef` 引用本作业的 env Secret `reborn-<job>-env`，不进 Pod 规格、不进命令行、不进日志；自签 CA 经 `GIT_SSL_CAINFO`）；
密文变量同样只以 `SecretKeyRef` 引用 env Secret（非密文变量内联，同名覆盖顺序与 docker 执行器一致）；服务容器为 sidecar（`hostAliases` 把服务名指到 `127.0.0.1`，服务名须是合法主机名）；
全部步骤容器一开始就在 Pod 里，各自以 `sh -c 'while [ ! -f /workspace/.reborn/start-N ]; do sleep 1; done; sh -e /workspace/.reborn/step-N.sh; echo $? > /workspace/.reborn/exit-N'`
等待放行；节点经 `exec` 进辅助容器（`runner.kubernetes.helper_image`，缺省 `busybox:1.37`）写 `step-N.sh` 与 `start-N`，`GetLogs(Follow)` 跟随该步骤容器的输出
（kubelet 日志轮转会提前断流：流结束后查容器状态，仍在运行就带 `SinceTime` 重开继续跟随，容器终止后才读结果），再 `cat exit-N` / `output-N` 取退出码与输出。资源规格 → 首个步骤容器的 requests + 全部步骤容器的 limits（其余容器 requests 取极小值，Pod 的 requests 不随步骤数翻倍）。
服务容器与步骤容器共享作业的 limits。取消 / 超时 = 删 Pod（宽限期 `cancel_grace`）；节点启动按 `reborn.cicd.runner=<节点 ID>` 标签删残留 Pod 与 Secret；
Pod 另带 `activeDeadlineSeconds = 作业超时 + cancel_grace + 300s`，节点进程死掉或换了节点 ID（启动清理只认本节点标签）留下的孤儿 Pod 由 kubelet 到期结束。
任务下发的镜像仓库凭据按作业生成 `dockerconfigjson` Secret `reborn-<job>-registry`（与 env Secret 一样带作业 / 节点标签，残留时覆盖更新，作业结束删除），
固定的拉取凭据写 `image_pull_secrets`。

安全：`allowPrivilegeEscalation=false`、丢弃全部能力（服务容器补回与 docker 执行器相同的降权能力）、不自动挂载 ServiceAccount 令牌、无 hostPath；不强制 `runAsNonRoot`（镜像各异）。

部署（示意）：

```yaml
# 节点自己的 ServiceAccount 需要的权限（作业 Pod 用另一个 SA：runner.kubernetes.service_account，可以什么权限都没有）
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: { name: reborn-cicd-runner, namespace: cicd-jobs }
rules:
  - apiGroups: [""]
    resources: [pods]
    verbs: [create, get, list, delete]
  - apiGroups: [""]
    resources: [pods/exec, pods/log]
    verbs: [create, get]
  - apiGroups: [""]
    resources: [secrets]
    verbs: [create, list, delete]
---
# configs/config.yaml（或环境变量）
runner:
  executor: kubernetes
  labels: [kubernetes]
  kubernetes:
    namespace: cicd-jobs          # 留空取节点 Pod 的 ServiceAccount 命名空间
    kubeconfig: ""                # 留空 = in-cluster
    service_account: cicd-jobs
    image_pull_secrets: [harbor-pull]
    node_selector: { pool: ci }
    git_image: alpine/git:2.47.2
    helper_image: busybox:1.37
```

节点进程只需 `work_dir`（放缓存打包暂存文件与进程锁）；不需要 docker。

限制：
- 内置步骤只支持 `checkout`；`build-image` / `cache` / `junit-report` / `coverage-report` / `trivy` / `upload-artifact` / `download-artifact` 在该执行器上以 config 类失败结束，
  提示改用容器步骤（如 kaniko / buildkit 容器构建）或把作业 `runs_on.executor: docker` 派给 docker 节点。
- 步骤超时只能删整个 Pod（Pod 里停不掉单个容器），其后步骤直接失败；`pull_policy: if-not-present` 映射为 `IfNotPresent`，没有「拉取失败沿用本机镜像」的兜底。
- 步骤镜像须带 `/bin/sh`；服务容器的健康检查不生效（Pod 内 sidecar 没有 healthcheck 语义），步骤自行等待服务就绪。
- 不支持 `network_mode`、`allow_privileged_build`（无意义，忽略）。

## 日志约定

节点写出的每行日志以 UTC 时间戳（`2006-01-02T15:04:05.000Z` + 空格）开头，界面可切换显示、下载保留；检出、拉取镜像、启动服务容器、恢复 / 保存缓存等冗长阶段包在 `::group::<标题>` … `::endgroup::` 之间，界面据此折叠（步骤自身的输出不折叠）。常量见 `kit/cicdcontract` 的 `LogTimestampLayout` / `LogGroupStart` / `LogGroupEnd`。

## 安全模型

- 步骤容器 `--cap-drop ALL --security-opt no-new-privileges`，只挂工作区，不挂 docker socket，作业私有网络；资源规格作容器限额（kubernetes 执行器见上节）
- 凭据明文只在内存与容器环境变量之间传递，输出进缓冲前按值掩码；子进程环境从零构造（不继承接入令牌）
- 引擎按令牌 ID 计认证失败窗口；协议端口须 TLS 或显式 `allow_plaintext`

## 可靠性

- 日志有界缓冲（背压不丢弃），从引擎确认序号续传；只有引擎答复租约失效（409）才丢弃作业
- 节点重启自清理残留容器 / 网络 / 工作区；工作目录独占锁
- 基础设施类失败（镜像拉不到、执行器故障）且没有步骤开始过时换节点重试一次（`MaxInfraRetries`）

`make gen` 重新生成配置 proto 与 wire；`make check` 格式化 + lint + 漏洞 + 测试。
