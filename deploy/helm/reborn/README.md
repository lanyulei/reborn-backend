# Reborn Helm Chart

把 Reborn 部署到 Kubernetes。部署形态与 `deploy/docker-compose.yml` 相同：

- 七个 Go 服务：core（8010）、notify（8020）、cmdb（8030）、monitor（8040）、job（8050，只跑 engine 角色）、k8s（8060）、ai（8070）
- 前端：nginx 提供页面，并把 `/api/` 转给 core、`/ingress/` 转给 notify、`/webhook/v1/cmdb/` 转给 cmdb；整个平台只有它需要对外
- 数据库迁移：升级前的 Job，加上 core 启动前的 initContainer
- 评估用的 PostgreSQL（pgvector）与 NATS JetStream，各一个单节点 StatefulSet，缺省开启，可以分别换成外部的

没有子 Chart 依赖，不需要 `helm dependency update`。全部可调项和说明在 `values.yaml` 里。

说明：这份 Chart 目前只做过离线校验（`helm lint`、`helm template`、渲染结果的类型与引用检查），还没有在真实集群上安装过。第一次使用请先在测试集群里走一遍。

## 准备镜像

Chart 不构建镜像。先按 `deploy/docker/Dockerfile.service`、`Dockerfile.frontend` 构建八个镜像（compose 的 `docker compose build` 产物即可），推到集群能拉取的仓库，名字保持 `<前缀>/<服务名>:<版本>`：

```
<前缀>/core  notify  cmdb  monitor  job  k8s  ai  frontend
```

安装时用 `image.prefix`、`image.tag` 指过去（私有仓库另配 `image.pullSecrets`）。

## 安装

```bash
helm install reborn deploy/helm/reborn \
  --namespace reborn --create-namespace \
  --set image.prefix=registry.example.com/reborn \
  --set image.tag=1.0.0
```

缺省会带上自带的 PostgreSQL 和 NATS，并随机生成全部密钥。看启动进度：

```bash
kubectl -n reborn get pods -w
```

启动顺序由 initContainer 保证：core 先执行迁移再启动；其余数据面等 core 就绪后启动（共享密钥的指纹由 core 首次登记）。所以刚装完时数据面会在 `Init` 状态停一会儿，属于正常现象。

访问：缺省的 Service 是 ClusterIP，临时访问用端口转发：

```bash
kubectl -n reborn port-forward svc/reborn-frontend 8080:80
```

登录账号 `admin`，初始口令 `Admin123!`。初始口令是公开的，首次登录后请立即修改；想强制先改密，安装时加 `--set security.forcePasswordChange=true`（缺省关闭）。

正式对外提供服务时打开 Ingress（缺省关闭）：

```yaml
ingress:
  enabled: true
  className: nginx
  annotations:
    nginx.ingress.kubernetes.io/proxy-read-timeout: "3600"
    nginx.ingress.kubernetes.io/proxy-send-timeout: "3600"
    nginx.ingress.kubernetes.io/proxy-body-size: "0"
  hosts:
    - host: ops.example.com
  tls:
    - secretName: ops-example-com-tls
      hosts: [ops.example.com]
```

助手对话是 SSE、容器终端是 WebSocket，所以 Ingress 控制器的读超时和请求体上限要放开（上面是 ingress-nginx 的写法）。

## 密钥

全部密钥在一个 Secret 里，键名与 `deploy/.env.production.example` 的变量名相同。

| 键 | 说明 |
|---|---|
| `POSTGRES_PASSWORD` | 数据库口令。自带 PostgreSQL 时只在数据卷首次初始化时生效 |
| `REBORN_NOTIFY_MASTER_KEY` | 凭据加密主密钥，全部服务一致。安装后不能更换，必须和数据库一起备份 |
| `REBORN_SECURITY_JWT_SECRET` | JWT 签名密钥，更换后全部用户重新登录 |
| `REBORN_K8S_INTERNAL_KEY` | core 与 k8s 之间的内部签名密钥 |
| `REBORN_AI_INTERNAL_KEY` | core 与 ai 之间的内部签名密钥 |
| `NATS_PASSWORD_CORE` / `_MONITOR` / `_JOB` | 各服务的 NATS 口令（字母开头、只含字母数字） |
| `NATS_PASSWORD_BUSCTL` | 运维工具 busctl 的 NATS 口令，只有自带 NATS 时需要 |
| `REBORN_LLM_API_KEY` 等可选键 | 清单见 `values.yaml` 的 `secret.values`；不提供 = 对应功能关闭 |

两种用法：

1. 由 Chart 生成（缺省）。没有在 `secret.values` 里给出的必填键，首次安装时随机生成，规则和 `install.sh` 一样；之后每次 `helm upgrade` 都沿用集群里已有的值。这个 Secret 带 `helm.sh/resource-policy: keep`，`helm uninstall` 不会删它。

   装完后请备份：

   ```bash
   kubectl -n reborn get secret reborn -o yaml > reborn-secret.backup.yaml
   ```

   「沿用已有的值」靠的是 Helm 的 `lookup`，只在连着集群安装 / 升级时有效。`helm template`、`--dry-run=client`，以及用 `helm template` 渲染清单的 GitOps 工具（例如 Argo CD）每次都会得到新的随机值，这些场景请用下面的方式。

2. 自己提供 Secret。先建好，再把名字填给 `existingSecret`，Chart 就不再建 Secret：

   ```bash
   kubectl -n reborn create secret generic reborn-secrets \
     --from-literal=POSTGRES_PASSWORD=$(openssl rand -hex 32) \
     --from-literal=REBORN_NOTIFY_MASTER_KEY=$(openssl rand -hex 32) \
     --from-literal=REBORN_SECURITY_JWT_SECRET=$(openssl rand -hex 32) \
     --from-literal=REBORN_K8S_INTERNAL_KEY=$(openssl rand -hex 32) \
     --from-literal=REBORN_AI_INTERNAL_KEY=$(openssl rand -hex 32) \
     --from-literal=NATS_PASSWORD_CORE=n$(openssl rand -hex 24) \
     --from-literal=NATS_PASSWORD_MONITOR=n$(openssl rand -hex 24) \
     --from-literal=NATS_PASSWORD_JOB=n$(openssl rand -hex 24) \
     --from-literal=NATS_PASSWORD_BUSCTL=n$(openssl rand -hex 24)

   helm install reborn deploy/helm/reborn -n reborn --set existingSecret=reborn-secrets
   ```

   可选键（如 `REBORN_LLM_API_KEY`）加进同一个 Secret 就会生效。Secret 的内容变了之后 Pod 不会自动重启，需要 `kubectl rollout restart`。

配置 AI 助手的例子（Chart 生成 Secret 时）：

```bash
helm upgrade reborn deploy/helm/reborn -n reborn --reuse-values \
  --set-string secret.values.REBORN_LLM_API_KEY=sk-xxxx
```

## 外部 PostgreSQL / NATS

自带的两个 StatefulSet 都是单节点，没有高可用也没有备份，只适合评估。生产环境换成外部的：

```yaml
postgresql:
  enabled: false
externalDatabase:
  host: pg.example.internal
  port: 5432
  user: reborn
  database: reborn
  sslmode: require

nats:
  enabled: false
externalNats:
  url: nats://nats.example.internal:4222
  auth:
    enabled: true      # NATS 不需要认证时设 false
  users:
    core: core
    monitor: monitor
    job: job
```

口令放进 Secret：`POSTGRES_PASSWORD`，以及 `NATS_PASSWORD_CORE` / `_MONITOR` / `_JOB`（用 `secret.values` 或 `existingSecret`）。

对外部数据库的要求：compose 用的是 PostgreSQL 16（其它版本没有验证过）；迁移会执行 `CREATE EXTENSION pg_trgm` 和 `btree_gist`，账号要有这个权限，或者由管理员事先装好；pgvector（≥ 0.7.0）可选，没有时向量检索自动停用。数据库口令不能含空格、单引号和反斜杠。连接数：notify 每个副本最多 32，其余服务每个副本最多 16。

对外部 NATS 的要求：开启 JetStream；各用户的发布 / 订阅权限照 `deploy/nats/nats.prod.conf` 配置。

要给各服务用各自的数据库账号（架构文档建议的生产做法），在对应服务的 `extraEnv` 里放一条 `REBORN_DATA_DATABASE_SOURCE`（建议 `valueFrom.secretKeyRef`），它会替换缺省的 DSN；迁移用的账号在 `migration.extraEnv` 里同样处理。

## 升级

```bash
helm upgrade reborn deploy/helm/reborn -n reborn --reuse-values --set image.tag=1.1.0
```

过程：先跑迁移 Job（pre-upgrade 钩子，用新版本的 core 镜像，此时旧服务仍在运行）；成功后才更新各个 Deployment，失败则升级中止、服务保持旧版本。失败的 Job 会留着，可以看日志：

```bash
kubectl -n reborn logs job/reborn-migrate
```

迁移停在 dirty 状态时，修复办法与 compose 部署相同（`/app/bin/migrate -conf /app/configs force <版本号>`），可以在 core 的 Pod 里执行。升级前建议先备份数据库。

和 `upgrade.sh` 的差别：`upgrade.sh` 按「core → 数据面 → 前端」逐个更新并等待健康；Helm 在迁移完成后同时更新全部 Deployment，各自滚动发布。迁移只增不改，新旧版本可以短暂并存。

上传目录用 ReadWriteOnce 的卷时（缺省），core 的发布策略是 Recreate，升级时 core 有短暂中断。

## 多副本

`values.yaml` 里每个服务的注释写了依据。概括：core、notify、cmdb、monitor、job、k8s、frontend 可以调 `replicaCount`；ai 固定 1 个副本（没有找到它的多实例说明）；自带的 PostgreSQL 和 NATS 固定 1 个副本。core 多副本时上传目录必须是共享卷（`core.uploads.accessModes: [ReadWriteMany]`）。

## 生产环境的配置

各服务读的是镜像里的 `configs/config.yaml`，也就是仓库里的开发配置：出站地址策略放行了私网和回环，job 的 8051、k8s 的 8061 允许明文。要收紧这些，或者改用 S3 存储上传文件，把改好的完整配置放进对应服务的 `configOverride`，它会整份替换镜像里的那一份。密钥仍然只走 Secret。

## 卸载

```bash
helm uninstall reborn -n reborn
```

下面这些会留下，确认不再需要后手工删除：

```bash
kubectl -n reborn delete secret reborn                      # Chart 生成的密钥（secret.keep=true）
kubectl -n reborn delete pvc reborn-core-uploads            # 上传的文件（core.uploads.keep=true）
kubectl -n reborn delete pvc -l app.kubernetes.io/instance=reborn   # PostgreSQL 与 NATS 的数据卷
```

只卸载、不删这些东西，再用同一个 release 名装回来，数据和密钥会接着用。如果删了密钥却留着 PostgreSQL 的数据卷，重新生成的口令和库里的对不上，服务会连不上数据库。

## 没有包含的部分

- 持续交付引擎 cicd（compose 里也还没有打包）
- 作业执行节点（job 的 runner 角色，需要 ansible）和容器平台 Agent：它们接入的端口（job 8051、k8s 8061）只在集群内的 Service 上，对外发布与 TLS 需要自行处理
- 自监控（compose 里可选的 Prometheus）：各服务的 `/metrics` 没有配 ServiceMonitor 或抓取注解
- PostgreSQL / NATS 的高可用与备份（compose 的 `backup.sh` / `restore.sh` 没有对应物）
- NetworkPolicy、PodDisruptionBudget、HPA
- notify / cmdb 的插件运行时（需要 cgroup 委派，缺省就是关闭的）

## 校验

`ci/` 下是几组校验用的取值：

```bash
helm lint deploy/helm/reborn
helm template reborn deploy/helm/reborn -n reborn
helm template reborn deploy/helm/reborn -n reborn -f deploy/helm/reborn/ci/external-values.yaml
helm template reborn deploy/helm/reborn -n reborn -f deploy/helm/reborn/ci/existing-secret-values.yaml
helm template reborn deploy/helm/reborn -n reborn -f deploy/helm/reborn/ci/external-existing-secret-values.yaml
helm template reborn deploy/helm/reborn -n reborn -f deploy/helm/reborn/ci/ingress-values.yaml
```
