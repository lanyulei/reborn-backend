#!/usr/bin/env bash
# upgrade.sh — 升级到当前源码（或 .env 里 REBORN_VERSION 指向的镜像）。可重复执行。
#   deploy/upgrade.sh                 本机重新构建镜像
#   REBORN_PULL=1 deploy/upgrade.sh   从镜像仓库拉取
# 顺序：准备新镜像 → 数据库迁移（用新镜像，旧服务此时仍在运行）→ core → 数据面 → 前端，逐个等健康。
# 迁移只增不改，按「迁移 → core → 数据面」的发布顺序设计；升级前建议先跑 deploy/backup.sh。
set -euo pipefail
# shellcheck source=lib.sh
. "$(dirname "$0")/lib.sh"

check_docker
require_env_file
scrub_env

build_or_pull
run_migrate

info "更新 core"
dc up -d --no-deps core
wait_healthy core || die "core 没有就绪，已停止升级（数据面与前端仍是旧版本）"

for svc in notify cmdb monitor job k8s ai; do
  info "更新 $svc"
  dc up -d --no-deps "$svc"
  wait_healthy "$svc" || die "$svc 没有就绪，已停止升级"
done

info "更新 frontend"
dc up -d --no-deps frontend
wait_healthy frontend || die "frontend 没有就绪"

# 兜底：compose 文件里新增 / 改动的其它服务一并对齐。
start_all
info "升级完成：$(site_url)"
