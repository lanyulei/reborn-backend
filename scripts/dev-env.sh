#!/usr/bin/env bash
# dev-env.sh — 本地开发环境的胶水：读 backend/.env（缺省值兜底）→ 起基础设施 / 跑迁移 / 起服务 / 跑集成测试。
#   scripts/dev-env.sh up                起基础设施再迁移（make dev-up）：PG 端口已有 postgres 在听（自己的容器 /
#                                        远端库）时只起 NATS，否则连同 compose 的 PostgreSQL 一起起
#   scripts/dev-env.sh migrate            开发库与集成测试库都迁到最新
#   scripts/dev-env.sh run [svc ...]      前台起服务（缺省全部：core notify cmdb monitor job k8s ai telemetry provision），Ctrl-C 全部停
#   scripts/dev-env.sh integration        全仓集成测试（scripts/integration-test.sh）
# 基础设施由 deploy/docker-compose.dev.yml 提供。没有 backend/.env 时用 compose 的缺省口令与
# 一组固定的开发密钥（只适合本机）。
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"

# .env 是 make / docker 的 KEY=value 格式（值不加引号、可以含空格），不能直接 source；逐行读，已在环境里的变量不覆盖
#（显式 export 的优先，便于临时指向别的库）。
if [[ -f .env ]]; then
  while IFS= read -r line || [[ -n "$line" ]]; do
    [[ "$line" =~ ^[[:space:]]*# || -z "${line//[[:space:]]/}" ]] && continue
    key=${line%%=*}; value=${line#*=}
    [[ "$key" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || continue
    [[ -n "${!key:-}" ]] || export "$key=$value"
  done < .env
fi
PG_PASSWORD=${DEV_PG_PASSWORD:-postgres}
PG_PORT=${DEV_PG_PORT:-5432}
NATS_PORT=${DEV_NATS_PORT:-4222}
export REBORN_DATA_DATABASE_SOURCE=${REBORN_DATA_DATABASE_SOURCE:-"host=127.0.0.1 user=postgres password=$PG_PASSWORD dbname=reborn port=$PG_PORT sslmode=disable TimeZone=Asia/Shanghai"}
export TEST_DATABASE_SOURCE=${TEST_DATABASE_SOURCE:-$(sed -E 's/dbname=[^ ]+/dbname=reborn_test/' <<<"$REBORN_DATA_DATABASE_SOURCE")}
# 开发缺省密钥（32 字节以上）；生产绝不能用。
dev_key() { printf 'dev-%s-0123456789abcdef0123456789abcdef' "$1" | cut -c1-48; }
export REBORN_NOTIFY_MASTER_KEY=${REBORN_NOTIFY_MASTER_KEY:-$(dev_key master)}
export REBORN_SECURITY_JWT_SECRET=${REBORN_SECURITY_JWT_SECRET:-$(dev_key jwt)}
export REBORN_K8S_INTERNAL_KEY=${REBORN_K8S_INTERNAL_KEY:-$(dev_key k8s)}
export REBORN_AI_INTERNAL_KEY=${REBORN_AI_INTERNAL_KEY:-$(dev_key ai)}
export REBORN_TELEMETRY_INTERNAL_KEY=${REBORN_TELEMETRY_INTERNAL_KEY:-$(dev_key telemetry)}
export REBORN_BUS_URL=${REBORN_BUS_URL:-nats://127.0.0.1:$NATS_PORT}
export REBORN_AI_ADDR=${REBORN_AI_ADDR:-http://127.0.0.1:8070}
export REBORN_TELEMETRY_ADDR=${REBORN_TELEMETRY_ADDR:-http://127.0.0.1:8090}
# 各服务的 NATS 用户（deploy/nats/nats.dev.conf）。
for svc in CORE MONITOR JOB CICD AI; do
  lower=$(tr '[:upper:]' '[:lower:]' <<<"$svc")
  eval "export REBORN_BUS_USER_$svc=\${REBORN_BUS_USER_$svc:-$lower}"
  eval "export REBORN_BUS_PASSWORD_$svc=\${REBORN_BUS_PASSWORD_$svc:-$lower-dev}"
done

cmd=${1:-help}; shift || true
case "$cmd" in
  up)
    # 起基础设施再迁移。PG 端口上已有 postgres 在听（自己的容器 / .env 指向别处）时只补 NATS——
    # 不抢端口、不动已在用的库；端口空闲才连同 compose 的 PostgreSQL（--profile pg）一起起。
    COMPOSE="docker compose -f deploy/docker-compose.dev.yml"
    if (exec 3<>"/dev/tcp/127.0.0.1/$PG_PORT") 2>/dev/null; then
      echo "postgres 端口 $PG_PORT 已有服务在听：只起 NATS，数据库沿用现有的"
      $COMPOSE up -d --wait nats
    else
      echo "postgres 端口 $PG_PORT 空闲：连同 PostgreSQL 一起起（--profile pg）"
      $COMPOSE --profile pg up -d --wait
    fi
    exec "$0" migrate
    ;;
  migrate)
    (cd core && go run ./cmd/migrate -conf configs up)
    (cd core && REBORN_DATA_DATABASE_SOURCE="$TEST_DATABASE_SOURCE" go run ./cmd/migrate -conf configs up)
    ;;
  run)
    services=("$@"); (( ${#services[@]} )) || services=(core notify cmdb monitor job k8s cicd ai telemetry provision)
    # 服务名 → 模块目录 / 入口（macOS 自带 bash 3.2 没有关联数组，用 case）。
    entry() {
      case "$1" in
        core) echo core/cmd/server ;; notify) echo notify/cmd/notify ;; cmdb) echo cmdb/cmd/cmdb ;; monitor) echo monitor/cmd/monitor ;;
        job) echo job/cmd/job ;; k8s) echo k8s/cmd/k8s ;; cicd) echo cicd/cmd/cicd ;; ai) echo ai/cmd/ai ;; telemetry) echo telemetry/cmd/telemetry ;;
        provision) echo provision/cmd/provision ;;
        *) return 1 ;;
      esac
    }
    pids=()
    trap 'echo; echo "stopping..."; kill "${pids[@]}" 2>/dev/null; wait' INT TERM
    for s in "${services[@]}"; do
      path=$(entry "$s") || { echo "unknown service $s" >&2; exit 2; }
      mod=${path%%/*}
      # 个别服务要额外的启动环境：cicd / job 一个二进制两种角色，本地只起引擎——
      # runner 角色要在执行节点上凭登记的接入令牌另起（见各模块 configs/config.yaml 头部说明）。
      role_env=()
      if [[ "$s" == "cicd" || "$s" == "job" ]]; then role_env=(SERVER_ROLES=engine); fi
      (cd "$mod" && env ${role_env[@]+"${role_env[@]}"} go run "./${path#*/}" -conf configs 2>&1 | while IFS= read -r line; do printf '[%s] %s\n' "$s" "$line"; done) &
      pids+=($!)
    done
    wait
    ;;
  integration)
    exec scripts/integration-test.sh
    ;;
  *)
    sed -n '2,8p' "$0"
    ;;
esac
