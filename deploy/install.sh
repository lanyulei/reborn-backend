#!/usr/bin/env bash
# install.sh — 一条命令在一台干净的 Docker 主机上装好 Reborn（可重复执行）。
#   deploy/install.sh
# 做的事：检查 docker / compose 版本 → 首次运行时生成 deploy/.env（全部必填密钥用强随机值；已存在则原样保留）
# → 构建镜像（REBORN_PULL=1 改为拉取）→ 数据库迁移 → 启动全部服务 → 等待健康 → 打印访问地址与登录方式。
# 首次生成 .env 时，可以用环境变量预先指定几个非密钥项（之后改 .env 即可）：
#   REBORN_HTTP_PORT=8080 GOPROXY=https://goproxy.cn,direct NPM_REGISTRY=https://registry.npmmirror.com \
#   ALPINE_MIRROR=mirrors.aliyun.com deploy/install.sh
# 其它开关（REBORN_PROJECT / REBORN_ENV_FILE / REBORN_PULL / REBORN_WAIT）见 lib.sh。
set -euo pipefail
# shellcheck source=lib.sh
. "$(dirname "$0")/lib.sh"

# 必填且由本脚本生成的键（各服务之间需要一致的键只生成一次，由 compose 文件分发给对应的服务）。
HEX_KEYS="POSTGRES_PASSWORD REBORN_NOTIFY_MASTER_KEY REBORN_SECURITY_JWT_SECRET REBORN_K8S_INTERNAL_KEY REBORN_AI_INTERNAL_KEY"
NATS_KEYS="NATS_PASSWORD_CORE NATS_PASSWORD_MONITOR NATS_PASSWORD_JOB NATS_PASSWORD_BUSCTL"
# 首次生成时可以从环境变量带入的非密钥项。
PRESET_KEYS="REBORN_HTTP_PORT REBORN_HTTP_BIND REBORN_IMAGE_PREFIX REBORN_VERSION FRONTEND_DIR GOPROXY NPM_REGISTRY ALPINE_MIRROR BUILD_HTTP_PROXY BUILD_HTTPS_PROXY BUILD_NO_PROXY GO_IMAGE RUNTIME_IMAGE NODE_IMAGE NGINX_IMAGE POSTGRES_IMAGE NATS_IMAGE TZ"

# rand_hex N：N 字节的随机数，十六进制。
rand_hex() {
  if command -v openssl >/dev/null 2>&1; then
    openssl rand -hex "$1"
  else
    head -c "$1" /dev/urandom | od -An -tx1 | tr -d ' \n'
  fi
}

# set_key FILE KEY VALUE：把「KEY=...」或「#KEY=...」那一行改成 KEY=VALUE；模板里没有这个键就追加。
set_key() {
  local file=$1 key=$2 value=$3 tmp
  tmp=$(mktemp)
  awk -v k="$key" -v v="$value" '
    !done && ($0 ~ "^#?" k "=") { print k "=" v; done = 1; next }
    { print }
    END { if (!done) print k "=" v }
  ' "$file" > "$tmp"
  cat "$tmp" > "$file"
  rm -f "$tmp"
}

generate_env() {
  local template="$DEPLOY_DIR/.env.production.example" key value tmp
  [[ -f "$template" ]] || die "没有找到模板 $template"
  # 先在临时文件里写完再原子地落位：中途失败不会留下半份 .env。
  tmp=$(mktemp "$(dirname "$ENV_FILE")/.env.tmp.XXXXXX")
  chmod 600 "$tmp"
  cat "$template" > "$tmp"
  for key in $HEX_KEYS; do
    set_key "$tmp" "$key" "$(rand_hex 32)"
  done
  for key in $NATS_KEYS; do
    # 以字母开头：NATS 的配置解析器会把纯数字样子的值当成数字。
    set_key "$tmp" "$key" "n$(rand_hex 24)"
  done
  for key in $PRESET_KEYS; do
    value=${!key:-}
    [[ -n "$value" ]] && set_key "$tmp" "$key" "$value"
  done
  mv "$tmp" "$ENV_FILE"
  info "已生成 ${ENV_FILE}（权限 600，全部必填密钥为随机值）"
}

# check_env：已有的 .env 不改，只检查必填键是否齐全。
check_env() {
  local key missing=""
  for key in $HEX_KEYS $NATS_KEYS; do
    [[ -n "$(env_get "$key")" ]] || missing="$missing $key"
  done
  [[ -z "$missing" ]] || die "$ENV_FILE 缺少必填键：${missing}（按 .env.production.example 的说明补上；本脚本不会改已有的 .env）"
}

check_docker
if [[ -f "$ENV_FILE" ]]; then
  info "沿用已有的 ${ENV_FILE}（不覆盖）"
else
  generate_env
fi
check_env
scrub_env

build_or_pull
run_migrate
start_all

url=$(site_url)
cat <<EOF

────────────────────────────────────────────────────────────────────────
 Reborn 已就绪
   访问地址：  $url
   登录账号：  admin
   初始口令：  Admin123!

 [必须] 初始口令是公开的：首次登录后立即修改 admin 的口令。
        （.env 里 REBORN_SECURITY_FORCE_PASSWORD_CHANGE=true：服务端支持该开关时会强制先改密）

 [必须] 备份 $ENV_FILE ：
        其中的 REBORN_NOTIFY_MASTER_KEY 是凭据加密主密钥，丢失后库里加密保存的凭据全部无法解密。
        备份：deploy/backup.sh    恢复：deploy/restore.sh <备份目录>    升级：deploy/upgrade.sh

 查看状态：docker compose -p $PROJECT --env-file $ENV_FILE -f $DEPLOY_DIR/docker-compose.yml ps
 尚未打包：持续交付引擎（cicd）、作业执行节点、容器平台 Agent；AI 助手需要在 .env 里配置 REBORN_LLM_API_KEY。
────────────────────────────────────────────────────────────────────────
EOF
