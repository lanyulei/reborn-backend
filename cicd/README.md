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

执行节点自带实现，不依赖额外镜像（`trivy` / `sbom` / `sign` 例外：工具镜像按引擎配置 `engine.builtin_images.trivy`、`engine.builtin_images.cosign` 下发）：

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

## 矩阵作业

`jobs.<name>.strategy.matrix` 把一个作业按取值组合展开成多条作业。展开在 core 编译期完成（`core/internal/biz/cicd/matrix.go`），
冻结进运行的是展开后的规格，引擎与执行节点不感知矩阵：

```yaml
jobs:
  test:
    strategy:
      matrix:
        go: ["1.22", "1.23"]        # 维度：标量列表（字符串 / 数字 / 布尔都按原文当字符串）
        os: [alpine, debian]
        exclude:                    # 可选：去掉匹配的组合（可只写部分维度）
          - {go: "1.22", os: debian}
        include:                    # 可选：命中已有组合则补充额外键，否则追加为新组合
          - {go: "1.23", os: alpine, experimental: "true"}
      fail_fast: true               # 缺省 true
      max_parallel: 2               # 缺省 0 = 不限
    image: golang:${{ matrix.go }}-${{ matrix.os }}
    steps:
      - run: go test ./...
```

- **展开**：笛卡尔积（维度按书写顺序，最后一维变化最快）→ `exclude` → `include`，与 GitHub Actions 同口径：`include` 项与某个原始组合在
  全部重叠的维度上取值一致时，把其余键并入该组合（不含任何维度键的项并入全部组合）；一个都没命中则追加为新组合。
  上限：维度 ≤ 5、单个作业的组合 ≤ 64、取值 ≤ 64 字节，键名 `^[A-Za-z_][A-Za-z0-9_]*$`（≤ 32 字符），且整条流水线展开后仍受 50 个作业的上限约束。
- **作业名**：`<原名> (<值1>, <值2>)`（值按键的顺序）；超过 64 字节时截断取值并附 `~<6 位哈希>` 保持唯一。运行详情、`?job=`、
  仅重跑失败作业都按展开后的名字；作业规格里另带 `matrix_of`（原名）与 `matrix`（本条取值）。
- **引用取值**：`${{ matrix.<键> }}` 可用于 `image`、`env` / `with` 的值、`runs_on.zone / labels`、服务容器的 `image / env`、步骤的 `name / run / image / with / env`；
  引用未定义的键编译报错（`include` 引入的额外键在没有它的组合里取空串）。每个取值另以环境变量 `MATRIX_<大写键>` 注入作业。
  `if` 里直接写 `matrix.os == 'alpine'`（或 `'${{ matrix.os }}' == 'alpine'`），取值一律按字符串比较。
  YAML 流式写法（`{…}` / `[…]`）里含 `${{ }}` 的值要加引号，如 `env: {TARGET: "${{ matrix.os }}"}`。
- **依赖**：别的作业 `needs: [test]`（或阶段模型里排在其后的阶段）依赖 `test` 的**全部**组合；矩阵作业自己的 `needs` 复制到每条组合。
  下游读上游输出的变量名是 `NEEDS_<作业名大写、非字母数字换成下划线>_<键>`，矩阵作业按展开后的名字（如 `NEEDS_TEST__1_22__ALPINE__IMAGE`）。
- **`fail_fast`**（缺省开启）：有组合失败（或结果未知）时，同一矩阵里**尚未开始**（等待前置 / 排队）的组合置为跳过，原因
  「矩阵中的其他组合已失败（fail_fast）」。与 GitHub Actions 的差异：**执行中的组合不打断**，让它跑完。判定在作业结算
  （`cicdcontract.Settle` 的 `SQLSkipMatrixSiblings`）里，只命中 `matrix_fail_fast` 的作业，普通作业的结算语义不变。
- **`max_parallel`**：把组合排成 N 条泳道，第 i 条组合依赖第 i-N 条（体现在展开后作业的 `needs` 里）。这是静态泳道而不是滑动窗口：
  某条泳道提前跑完不会去「偷」别的泳道的组合。因为 `run_on` 是作业级的，下列形态才支持，其余编译期报错：作业没有前置（首阶段 / 无 `needs`）；
  或 `if` 含 `always()`；或有前置但 `fail_fast` 开启且 `if` 不引用 `matrix.*`。`if` 含 `failure()` 时不支持。
- **制品与缓存**：制品名在一次运行内唯一、同名覆盖，矩阵作业上传制品时请把取值带进名字（`name: report-${{ matrix.os }}`）；
  缓存键同理（`key: go-${{ matrix.go }}-${hash(go.sum)}`，`${hash()}` 仍由节点求值）。
- **策略**：镜像白名单、质量门禁按展开后的每条作业判定；必含步骤落在矩阵作业上时注入它的全部组合。
- **功能开关** `matrix`（缺省开启）：关闭后含矩阵作业的流水线在创建运行时被拒绝（校验 / 编辑器预览照常展开，进行中的运行不受影响）。

- `builtin/sbom@1` / `builtin/sign@1`：**供应链**（SBOM、镜像签名、来源证明），见下节。

## 供应链：SBOM / 签名 / 来源证明

```yaml
jobs:
  image:
    steps:
      - uses: builtin/build-image@1          # 推送并输出 IMAGE / IMAGE_DIGEST
      - uses: builtin/sbom@1                 # 生成 SBOM，存为运行制品
      - uses: builtin/sign@1                 # 签名，并把 SBOM 与来源证明作为 attestation 附到镜像上
        with:
          key: COSIGN_KEY                    # 凭据名（密文凭据，内容是 cosign.key 全文）
          key_password: COSIGN_PASSWORD      # 凭据名，可选；不给 = 空口令
```

- `builtin/sbom@1`：用 trivy 镜像（`engine.builtin_images.trivy`）从镜像仓库远端读镜像，生成 CycloneDX JSON。
  `with.image`（缺省上游 `build-image` 的输出，有 `IMAGE_DIGEST` 时按 `仓库@sha256:…` 引用；可写 `${IMAGE}@${IMAGE_DIGEST}`，变量与本作业前面步骤的输出都能引用）、
  `with.artifact`（制品名，缺省 `sbom`）、`with.format`（只支持 `cyclonedx-json`）。SBOM 作为运行制品上传（归档内文件名 `sbom.cdx.json`，
  `download-artifact` 可取回；须启用 `engine.cache`，保留 7 天），至多 32 MiB。输出 `SBOM_ARTIFACT` / `SBOM_SHA256`（SBOM 文件的 sha256）/
  `SBOM_COMPONENTS`（组件数）/ `SBOM_FORMAT` / `SBOM_IMAGE_DIGEST`（SBOM 描述的镜像摘要；按标签引用时取 trivy 实际读到的摘要，取不到就不输出，这样的 SBOM 不记到版本上）。
- `builtin/sign@1`：用 cosign 镜像（`engine.builtin_images.cosign`，缺省 `ghcr.io/sigstore/cosign/cosign:v2.4.1`）为**镜像摘要**签名。
  `with.image`（同上；解析不到摘要即拒签——标签可以被改指向别的镜像）、`with.key`（必填：存 cosign 私钥 PEM 的密文凭据名）、
  `with.key_password`（可选：存私钥口令的凭据名）、`with.attest_sbom`（缺省：本作业里前面的 `sbom` 步骤为同一摘要生成过 SBOM 时为 `true`；显式 `true` 而没有 SBOM 即失败）、
  `with.attest_provenance`（缺省 `true`）、`with.tlog`（是否上传 Rekor 透明日志，缺省 `false`：自建环境通常没有 Rekor）。依次执行
  `cosign public-key`（取公钥算指纹）→ `cosign sign --yes --key … --tlog-upload=false <仓库@摘要>` →
  `cosign attest --type cyclonedx --predicate sbom.cdx.json` → `cosign attest --type slsaprovenance1 --predicate provenance.json`。
  输出 `SIGNED_DIGEST` / `SIGN_KEY_FINGERPRINT`（公钥 DER 的 sha256）/ `SIGN_CREDENTIAL` / `SIGN_PROVENANCE` / `SBOM_ATTESTED` / `SIGNED_AT`（RFC3339 UTC）。
- 来源证明是节点按任务里已有的事实生成的 SLSA Provenance v1（`kit/cicdcontract.BuildProvenance`）：subject = 镜像仓库 + 摘要，
  `buildType = https://reborn.dev/cicd/build/v1`，`externalParameters` = 仓库地址 / 引用 / 流水线 / 作业，`resolvedDependencies` = `git+<仓库>@<引用>` + `gitCommit`，
  `builder.id = <runner.engine_url>/runner/<节点 ID>`，`invocationId` = 运行 ID，起止时刻。不含任何变量与凭据（仓库地址里的用户信息会被去掉）。
- core 在登记版本时汇总运行里**成功作业**的这些输出，只认摘要与版本摘要一致的，记到 `cicd_version.attestation`（重跑只增不减）；
  策略 `require_signature` / `require_sbom` 据此在发布时拦截；`GET /api/v1/cicd/version/{id}/provenance` 给出完整的来源证明视图。
  这些输出键保留给内置步骤：脚本往 `$REBORN_OUTPUT` 写同名键会被节点丢弃。

密钥准备与核验：

```sh
cosign generate-key-pair                     # 得到 cosign.key（私钥，按提示设口令，可为空）与 cosign.pub
# 把 cosign.key 的全文存为一条密文凭据（如 COSIGN_KEY），口令另存一条（如 COSIGN_PASSWORD）；两条都勾「受保护」
openssl pkey -pubin -in cosign.pub -outform DER | sha256sum    # 公钥指纹，与 SIGN_KEY_FINGERPRINT / 策略 key_fingerprints 对应

cosign verify --key cosign.pub --insecure-ignore-tlog=true registry.example.com/team/app@sha256:…
cosign verify-attestation --key cosign.pub --insecure-ignore-tlog=true --type slsaprovenance1 registry.example.com/team/app@sha256:…
cosign verify-attestation --key cosign.pub --insecure-ignore-tlog=true --type cyclonedx registry.example.com/team/app@sha256:…
```

安全说明：

- 私钥写进工作区之外、本步骤独有的 0700 目录（`<work_dir>/.supplychain/<作业 ID>/sign-<步骤号>/`）里的 0600 文件，只读挂进签名容器；口令以
  `--env COSIGN_PASSWORD`（不带值）引用、值经 docker CLI 的环境传入。两者都不进命令行，日志照常掩码。目录在步骤结束时删除（失败亦然），作业清理与节点启动时各兜底一次。
- 签名容器与步骤容器同样加固（`--cap-drop ALL --security-opt no-new-privileges`、不挂 docker socket、不挂工作区），另加只读根文件系统，以节点进程的 uid 运行
  （读得了 0600 的密钥；rootless / userns-remap 的 docker 下若 uid 映射不一致，密钥会读不到）。仓库凭据由节点另写一份 `config.json` 放在同一目录，不复用作业的登录态。
- sign 附到镜像上的 SBOM 是 `sbom` 步骤留在工作区之外的那一份，中间的脚本步骤改不了它。
- **签名密钥要建成受保护的凭据**：受保护的凭据只下发给受保护引用（标签、应用缺省分支）上的运行，合并请求（含派生仓库的）拿不到，`sign` 步骤会以「凭据不可用」失败。
  注意任务里的密文凭据同样会作为环境变量注入同一作业的脚本步骤——能改流水线定义并在受保护分支上运行的人本来就能用这把钥匙；需要更强的隔离时把签名放进单独的作业 / 流水线。
- `key_fingerprints` 白名单（策略 `require_signature`）用来限定「哪把钥匙签的才算」，轮换密钥时先把新指纹加进去。
- kubernetes 执行器不支持这两个步骤（与 `trivy` 相同）：含它们的作业缺省派给 docker 节点。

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
- 内置步骤只支持 `checkout`；`build-image` / `cache` / `junit-report` / `coverage-report` / `trivy` / `sbom` / `sign` / `upload-artifact` / `download-artifact` 在该执行器上以 config 类失败结束，
  提示改用容器步骤（如 kaniko / buildkit 容器构建）或把作业 `runs_on.executor: docker` 派给 docker 节点。
- 步骤超时只能删整个 Pod（Pod 里停不掉单个容器），其后步骤直接失败；`pull_policy: if-not-present` 映射为 `IfNotPresent`，没有「拉取失败沿用本机镜像」的兜底。
- 步骤镜像须带 `/bin/sh`；服务容器的健康检查不生效（Pod 内 sidecar 没有 healthcheck 语义），步骤自行等待服务就绪。
- 不支持 `network_mode`、`allow_privileged_build`（无意义，忽略）。

## 发布后自动回滚

环境设置里的 `auto_rollback`（0 关闭 / 1 发布失败时 / 2 失败时 + 告警时）与 `auto_rollback_window_s`（观察窗，60–7200 秒，缺省 600）。

- **失败触发**：发布 / 应用配置落为失败，且部署作业已经写过至少一个目标（部署成功而就绪观察失败、多目标写到一半失败、Helm / 主机作业执行中失败）。
  还没碰过任何目标就失败的、审批未通过的、被人取消的都不回滚；只开了变更单而变更单没有执行成功的也不算写过目标。
- **告警触发**（方式 2）：发布成功后的观察窗内，监控里出现**发布结束之后新触发、仍在告警中、未屏蔽 / 未抑制、级别严重或致命**且能归属到该应用的告警。
  归属只能靠标签：告警的 `namespace` 是发布目标的命名空间，且 `deployment / statefulset / daemonset / rollout / workload / app / service / container / job_name`
  之一等于工作负载名（或 `pod` 以「工作负载名-」开头）；或告警带 `app=<应用名>`（它有 `namespace` 时须落在发布目标内，否则 `env` / `environment` 标签若有须等于环境名）。
  主机目标没有命名空间，只能靠 `app=<应用名>`，建议在告警规则的附加标签里写上。
- **怎么回滚**：以原发布人的身份、沿用原触发来源，走人工回滚的同一条路径回到此前最近一次成功的发布——发布档位、接口权限、策略（含「回滚是否免审批」）、
  环境锁照常生效；要审批就停在待审批。被拒绝（发布人已无权限、策略拦截、环境被锁、已有进行中的发布）不重试，原因记在原发布的 `auto_rollback_note` 上并通知。
- **不回滚的情况**：回滚发布本身、自动回滚产生的发布、发布单内的发布（发布单自己负责）、此前没有成功的发布、之后环境里已有更新的成功发布、
  环境已锁定、平台维护模式、功能开关 `auto_rollback` 关闭。每次发布至多处理一次。
- **时效**：失败后约 2 秒发起（收尾事务提交后）；进程重启等情况由选主的后台循环（15 秒一轮）兜底，只回看 10 分钟内失败的发布。
- **通知**：事件 `cicd.release.auto_rollback`，发给原发布人与应用负责人（已发起回滚 / 回滚被拒绝）。

## 合并请求评论命令

在合并请求下评论（命令写在**第一行**，不区分大小写）：

| 命令 | 作用 |
| --- | --- |
| `/retest` | 每条流水线取该合并请求最近的一次运行：有失败则只重跑失败的作业，全部成功则整次重跑 |
| `/cancel` | 取消该合并请求全部进行中的运行 |
| `/deploy <环境> [应用]` | 把当前头提交最近一次成功运行产出的版本发布到环境；**只允许开发 / 测试类环境**；仓库绑定多个应用时须写应用名 |
| `/help` | 回复命令说明 |

- **要先绑定账号**：评论人须在平台「个人设置」里手动绑定自己在该代码源的登录名。按邮箱 / 用户名自动匹配出来的映射只用于通知，不能用来执行命令
  （代码平台的登录名谁都可以起，公开仓库的合并请求谁都可以评论）。未绑定的人会收到一条提示；派生仓库合并请求里未绑定的评论人不回复。
- **权限**：以绑定的平台用户身份判定——重跑 / 取消须有「运行流水线」的接口权限 + 项目开发档；发布走正常的发布流程（档位、策略、审批、环境锁、晋级顺序都生效）。
- **派生仓库的合并请求**：不能 `/deploy`；`/retest` 只重跑当前头提交已放行过的运行。
- **幂等与限流**：同一条评论只处理一次（重复投递不会重复执行）；每个合并请求每分钟至多 5 条命令；不认识的 `/xxx` 当普通评论，不记录也不回复。
- **回复**：结果以一条新评论回在合并请求下（带运行 / 发布链接）；管理端「集成 → webhook 投递」可查全部命令记录（`ListCicdMrCommands`）。
- **webhook 事件**：新登记的 webhook 已自动勾选评论事件。**此前登记的 webhook 需要补勾**（或在应用页重新执行一次「创建 webhook」）：
  GitLab「Comments」（Note events）、GitHub「Issue comments」、Gitea「Issue Comment」与「Pull Request Comment」、Gitee「评论」（Note Hook）。
- **功能开关** `mr_command`（缺省开启）：关闭后评论事件照常应答但不处理。

## 调试终端

失败运行的触发者可在作业失败后 1 小时内进入该作业的工作区容器排查（契约 `kit/cicdcontract/debug.go`，表 `cicd_debug_session` /
`cicd_debug_record`，迁移 `core/migrations/0133`）。三段链路、引擎只做桥接与落账：

1. 节点侧（docker 执行器）：作业「真失败」（步骤失败而结束，或检出 / 拉镜像失败；取消、超时、停机、租约失效不算）时不删工作区，
   `FinishRequest.Retained = true`，引擎写 `cicd_run_job.debug_until = now() + 1h`；节点按 `runner.debug_retention`（缺省 1h，0 = 关闭）
   到期用 `removeDir` 清掉，进程重启照旧清掉全部残留目录。kubernetes 执行器不保留（工作区随 Pod 消失）。
2. core 签发会话（`cicd_debug_session` status 1）；节点每次心跳得到 `debug_sessions`，经 `GET /runner/v1/debug/attach?session=`（8081，Bearer
   接入令牌，升级为 WebSocket）接入，引擎置 status 2 并登记本实例的 `server.advertise_addr`。节点在作业镜像里
   `docker run --rm -it --pull never` 一个 pty 下的交互 shell（有 bash 用 bash）挂上保留的工作区，发 `ready`；工作区已不在则发 `closed{workspace_gone}`。
3. core 按 `engine_addr` 连 `GET /internal/v1/cicd/debug?session=`（8080，`kit/planeid` 签名身份头，`server.internal_key` 与 core 的
   `cicd.internal_key` 同一密钥；未配置则 503），引擎置 status 3 并泵帧：输出帧计 `bytes_out` 并按 64 KiB 块录制（上限 4 MiB，超出置
   `record_truncated`），输入帧计 `bytes_in`；空闲 15 分钟 / 总时长 1 小时 / 任一腿断开 / 停机 → 向另一腿发 `closed{reason}` 后关闭并落账。
   一条腿到达后另一条 60s 未到 → `detach_timeout`。`cicd-debug-sweep`（每 30s，选主）把超时未接入的会话与桥接实例失联的会话收口。

安全：调试容器与步骤容器同样加固（`--cap-drop ALL --security-opt no-new-privileges --pids-limit 1024`，只挂工作区，`bridge` / `host` 随
`runner.network_mode`），**不注入任何任务凭据与变量**（环境只有 `REBORN_DEBUG=1` 与 `TERM`），docker CLI 用节点级 `DOCKER_CONFIG`（没有作业的登录态）；
会话由 core 鉴权签发，引擎校验节点令牌与 core 身份头；输出录制可审计。

```yaml
server:
  advertise_addr: ${SERVER_ADVERTISE_ADDR:}     # core 访问本实例 8080 的地址；空 = http://<主机名>:<端口>
  internal_key: ${SERVER_INTERNAL_KEY:}         # 与 core 的 cicd.internal_key 相同，≥ 32 字节；空 = 调试终端停用
runner:
  debug_retention: 3600s                        # 失败作业的工作区保留时长；0 = 不保留
```

## 日志约定

节点写出的每行日志以 UTC 时间戳（`2006-01-02T15:04:05.000Z` + 空格）开头，界面可切换显示、下载保留；检出、拉取镜像、启动服务容器、恢复 / 保存缓存等冗长阶段包在 `::group::<标题>` … `::endgroup::` 之间，界面据此折叠（步骤自身的输出不折叠）。常量见 `kit/cicdcontract` 的 `LogTimestampLayout` / `LogGroupStart` / `LogGroupEnd`。

## 安全模型

- 步骤容器 `--cap-drop ALL --security-opt no-new-privileges`，只挂工作区，不挂 docker socket，作业私有网络；资源规格作容器限额（kubernetes 执行器见上节）
- 凭据明文只在内存与容器环境变量之间传递，输出进缓冲前按值掩码；子进程环境从零构造（不继承接入令牌）
- 引擎按令牌 ID 计认证失败窗口；协议端口须 TLS 或显式 `allow_plaintext`
- 调试终端：容器同样加固、不注入凭据与变量、工作区只保留 1 小时、输出录制（见「调试终端」）

## 可靠性

- 日志有界缓冲（背压不丢弃），从引擎确认序号续传；只有引擎答复租约失效（409）才丢弃作业
- 节点重启自清理残留容器 / 网络 / 工作区；工作目录独占锁
- 基础设施类失败（镜像拉不到、执行器故障）且没有步骤开始过时换节点重试一次（`MaxInfraRetries`）

`make gen` 重新生成配置 proto 与 wire；`make check` 格式化 + lint + 漏洞 + 测试。
