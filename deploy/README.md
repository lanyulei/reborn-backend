# backend/deploy

这里只剩本地开发用的基础设施：

- `docker-compose.dev.yml`：PostgreSQL（pgvector）+ NATS JetStream，由 `make dev-up` / `make dev-down` 使用。
- `nats/nats.dev.conf`、`postgres/init-test-db.sql`：上面 compose 文件挂载的配置与测试库初始化脚本。

生产部署（docker compose、二进制 + systemd、Helm、执行节点 / Agent）的脚本、Dockerfile、Chart 与文档都在
前端仓库 [reborn-frontend](https://github.com/lanyulei/reborn-frontend) 的 `deploy/` 目录（入口 `deploy/install.sh`，文档 `deploy/docs/`）。
每个版本的镜像（`ghcr.io/lanyulei/reborn/<服务>`）、二进制安装包与 Helm Chart 由前端仓库的发布流水线构建，
构建时按同名的 `v<版本>` 标签检出本仓库；发布步骤见 `deploy/docs/release.md`。`k8s/Dockerfile.agent` 是其中容器平台 Agent 的镜像。
