#!/usr/bin/env bash
# lib.sh — install.sh / upgrade.sh / backup.sh / restore.sh 共用的函数（只被 source，不单独执行）。
#
# 可用环境变量（都可选）：
#   REBORN_PROJECT    compose 项目名，缺省 reborn（同机另起一套时换名字，数据卷随项目名隔离）
#   REBORN_ENV_FILE   env 文件路径，缺省 deploy/.env
#   REBORN_PULL=1     不在本机构建，改为从镜像仓库拉取（.env 里的 REBORN_IMAGE_PREFIX / REBORN_VERSION 指向仓库）
#   REBORN_WAIT       等待全部服务健康的秒数，缺省 300
# shellcheck shell=bash

DEPLOY_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
PROJECT=${REBORN_PROJECT:-reborn}
ENV_FILE=${REBORN_ENV_FILE:-$DEPLOY_DIR/.env}
PULL=${REBORN_PULL:-0}
WAIT_SECONDS=${REBORN_WAIT:-300}

# 长驻服务（都有健康检查），按依赖顺序排列；migrate 是一次性的，不在其中。
INFRA_SERVICES="postgres nats"
APP_SERVICES="core notify cmdb monitor job k8s ai frontend"
# 本机构建的镜像对应的服务（migrate 复用 core 的镜像）。
BUILD_SERVICES="core notify cmdb monitor job k8s ai frontend"

info() { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33m[警告]\033[0m %s\n' "$*" >&2; }
die() { printf '\033[1;31m[错误]\033[0m %s\n' "$*" >&2; exit 1; }

# version_ge A B：A >= B（按点分数字比较，忽略 v 前缀与后缀）。
version_ge() {
  local a b i x y
  a=$(printf '%s' "$1" | sed -E 's/^v//; s/[^0-9.].*$//')
  b=$(printf '%s' "$2" | sed -E 's/^v//; s/[^0-9.].*$//')
  for i in 1 2 3; do
    x=$(printf '%s' "$a" | cut -d. -f"$i"); y=$(printf '%s' "$b" | cut -d. -f"$i")
    x=${x:-0}; y=${y:-0}
    if (( 10#$x > 10#$y )); then return 0; fi
    if (( 10#$x < 10#$y )); then return 1; fi
  done
  return 0
}

# check_docker：docker 引擎 ≥ 23.0（BuildKit 为缺省构建器：缓存挂载、就近的 .dockerignore、具名上下文），
# compose 插件 ≥ 2.20（service_completed_successfully、additional_contexts）。
check_docker() {
  command -v docker >/dev/null 2>&1 || die "没有找到 docker，请先安装 Docker Engine（≥ 23.0）与 compose 插件（≥ 2.20）"
  local sv cv
  sv=$(docker version --format '{{.Server.Version}}' 2>/dev/null) || die "连不上 docker 守护进程（没启动，或当前用户没有权限）"
  version_ge "$sv" 23.0 || die "Docker Engine 版本 $sv 过低，需要 ≥ 23.0"
  cv=$(docker compose version --short 2>/dev/null) || die "没有找到 docker compose 插件（需要 ≥ 2.20；旧的 docker-compose v1 不支持）"
  version_ge "$cv" 2.20 || die "docker compose 版本 $cv 过低，需要 ≥ 2.20"
  info "docker ${sv}，compose $cv"
}

# env_get KEY：读 env 文件里的值（最后一次出现为准；没有则输出空）。
env_get() {
  [[ -f "$ENV_FILE" ]] || return 0
  sed -n -E "s/^$1=(.*)$/\1/p" "$ENV_FILE" | tail -n 1
}

# scrub_env：compose 插值时 shell 里的同名变量优先于 env 文件，「只有键名」的可选项也会从 shell 透传。
# 为了让部署只由 env 文件决定，把当前 shell 里这些前缀的变量清掉（脚本自己的开关已在上面读完）。
scrub_env() {
  local v
  for v in $(compgen -e | grep -E '^(REBORN_|KRATOS_|NATS_PASSWORD_|POSTGRES_|PROMETHEUS_|BUILD_|SERVER_ROLES$|SERVER_LOOPS$|FRONTEND_DIR$|GOPROXY$|NPM_REGISTRY$|ALPINE_MIRROR$|GO_IMAGE$|RUNTIME_IMAGE$|NODE_IMAGE$|NGINX_IMAGE$|NATS_IMAGE$|TZ$)' || true); do
    unset "$v"
  done
  # 前端镜像的 Dockerfile 在上下文（frontend/）之外，用绝对路径指过去。
  export REBORN_DEPLOY_DIR="$DEPLOY_DIR"
}

# dc ...：带上项目名、env 文件与 compose 文件的 docker compose。
dc() {
  docker compose -p "$PROJECT" --env-file "$ENV_FILE" -f "$DEPLOY_DIR/docker-compose.yml" "$@"
}

require_env_file() {
  [[ -f "$ENV_FILE" ]] || die "没有找到 ${ENV_FILE}（先运行 install.sh；恢复到新环境时先把备份里的 env.backup 放到这个位置）"
}

# frontend_dir：前端源码目录（env 文件里的 FRONTEND_DIR，相对路径按 deploy/ 解析；缺省 ../../frontend）。
frontend_dir() {
  local d
  d=$(env_get FRONTEND_DIR); d=${d:-../../frontend}
  case "$d" in /*) ;; *) d="$DEPLOY_DIR/$d" ;; esac
  printf '%s' "$d"
}

# build_or_pull：准备镜像。
build_or_pull() {
  if [[ "$PULL" == "1" ]]; then
    info "拉取镜像（REBORN_PULL=1）"
    dc pull
    return
  fi
  local fd
  fd=$(frontend_dir)
  [[ -f "$fd/package.json" ]] || die "没有找到前端源码目录 ${fd}（在 $ENV_FILE 里用 FRONTEND_DIR 指定；或用 REBORN_PULL=1 改为拉取镜像）"
  info "拉取基础设施镜像（postgres / nats）"
  # shellcheck disable=SC2086
  dc pull --quiet $INFRA_SERVICES || warn "拉取基础设施镜像失败，继续使用本机已有的镜像"
  info "构建镜像（首次需要下载依赖，可能要十几分钟）"
  # 一个一个地构建：compose 缺省把全部镜像并行构建，八路 Go / 前端编译同时跑会把小内存主机（以及 Docker Desktop
  # 的虚拟机）的内存吃光。模块缓存与编译缓存在各次构建之间共享，串行并不会重复下载。
  local svc
  for svc in $BUILD_SERVICES; do
    info "构建 ${svc}"
    dc build "$svc" || die "镜像 ${svc} 构建失败（网络问题可重跑本脚本，已完成的部分有缓存；国内网络见 .env 里的 GOPROXY / NPM_REGISTRY / ALPINE_MIRROR / BUILD_HTTPS_PROXY）"
  done
}

# service_state SVC：输出 healthy / unhealthy / starting / <容器状态> / missing。
service_state() {
  local cid
  cid=$(dc ps -q "$1" 2>/dev/null | head -n 1)
  [[ -n "$cid" ]] || { echo missing; return; }
  docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$cid" 2>/dev/null || echo missing
}

# wait_healthy SVC...：等到列出的服务全部 healthy；超时则打印各自的状态与最近日志并失败。
wait_healthy() {
  local deadline=$(( $(date +%s) + WAIT_SECONDS )) svc st pending
  while :; do
    pending=""
    for svc in "$@"; do
      st=$(service_state "$svc")
      [[ "$st" == "healthy" ]] || pending="$pending $svc($st)"
    done
    [[ -z "$pending" ]] && return 0
    if (( $(date +%s) >= deadline )); then
      warn "等待 ${WAIT_SECONDS}s 后仍未就绪：$pending"
      for svc in "$@"; do
        st=$(service_state "$svc")
        if [[ "$st" != "healthy" ]]; then
          printf -- '----- %s 最近的日志 -----\n' "$svc" >&2
          dc logs --no-color --tail 30 "$svc" >&2 || true
        fi
      done
      return 1
    fi
    sleep 3
  done
}

# run_migrate：先确保数据库就绪，再跑一次性的迁移容器（可重复执行；失败即中止）。
run_migrate() {
  info "启动 postgres / nats 并等待就绪"
  # shellcheck disable=SC2086
  dc up -d $INFRA_SERVICES
  # shellcheck disable=SC2086
  wait_healthy $INFRA_SERVICES || die "基础设施没有就绪"
  info "执行数据库迁移"
  dc run --rm --no-deps migrate || die "数据库迁移失败（见上面的输出）。修复后重新运行本脚本；dirty 状态的处理办法：dc run --rm --no-deps migrate -conf /app/configs force <版本号>"
}

# start_all：按依赖顺序起全部服务并等待健康。
start_all() {
  info "启动全部服务"
  dc up -d --remove-orphans
  # shellcheck disable=SC2086
  wait_healthy $INFRA_SERVICES $APP_SERVICES || die "有服务没有就绪。查看状态：docker compose -p $PROJECT --env-file $ENV_FILE -f $DEPLOY_DIR/docker-compose.yml ps"
}

# site_url：安装后的访问地址。
site_url() {
  local port bind host
  port=$(env_get REBORN_HTTP_PORT); port=${port:-80}
  bind=$(env_get REBORN_HTTP_BIND); bind=${bind:-0.0.0.0}
  host=$bind
  [[ "$host" == "0.0.0.0" ]] && host="<本机 IP 或域名>"
  if [[ "$port" == "80" ]]; then printf 'http://%s' "$host"; else printf 'http://%s:%s' "$host" "$port"; fi
}
