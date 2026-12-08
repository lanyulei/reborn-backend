#!/usr/bin/env bash
# backup.sh — 备份到带时间戳的目录（缺省 deploy/backups/<项目名>-<YYYYmmdd-HHMMSS>/）。服务不用停。
#   deploy/backup.sh [输出根目录]
# 备份内容：
#   reborn.dump      pg_dump 自定义格式（数据库 reborn 的全部内容）
#   roles.sql        集群级角色定义（不含口令；迁移建的 NOLOGIN 组角色不在库级备份里）
#   uploads.tar.gz   core 本地上传目录（系统 logo / 头像 / 附件）
#   env.backup       当前的 .env（含凭据加密主密钥；BACKUP_INCLUDE_ENV=0 时不复制）
# 不备份：NATS JetStream 里在途的事件、Prometheus 的数据。
#
# !!! 主密钥必须和数据库一起备份 !!!
# 库里的通知渠道、云账号、集群令牌、作业凭据等都用 .env 里的 REBORN_NOTIFY_MASTER_KEY 加密。
# 只有数据库备份、没有这把密钥，这些凭据全部无法解密，恢复出来的系统也起不来（启动时按指纹核对密钥）。
# env.backup 里是明文密钥：备份目录要按密钥的等级保管（加密、限制访问、异地存放）。
set -euo pipefail
# shellcheck source=lib.sh
. "$(dirname "$0")/lib.sh"

check_docker
require_env_file
out_root=${1:-$DEPLOY_DIR/backups}
include_env=${BACKUP_INCLUDE_ENV:-1}
scrub_env

[[ "$(service_state postgres)" == "healthy" ]] || die "postgres 没有在运行（项目 ${PROJECT}）；先启动：deploy/install.sh"

dest="$out_root/$PROJECT-$(date +%Y%m%d-%H%M%S)"
umask 077
mkdir -p "$dest"

info "导出数据库 → $dest/reborn.dump"
dc exec -T postgres pg_dump -U postgres -d reborn -Fc > "$dest/reborn.dump"
[[ -s "$dest/reborn.dump" ]] || die "数据库导出是空的"
dc exec -T postgres pg_dumpall -U postgres --roles-only --no-role-passwords > "$dest/roles.sql"

info "打包上传目录 → $dest/uploads.tar.gz"
dc run --rm --no-deps -T --entrypoint tar core -C /app -czf - uploads > "$dest/uploads.tar.gz"

if [[ "$include_env" == "1" ]]; then
  cp "$ENV_FILE" "$dest/env.backup"
  chmod 600 "$dest/env.backup"
fi

# 校验：导出的归档能被 pg_restore 读出目录。
dc exec -T postgres pg_restore -l < "$dest/reborn.dump" > /dev/null || die "备份校验失败：pg_restore 读不出 $dest/reborn.dump"

info "备份完成：$dest"
ls -lh "$dest"
if [[ "$include_env" == "1" ]]; then
  cat <<EOF

 !!! $dest/env.backup 含凭据加密主密钥（REBORN_NOTIFY_MASTER_KEY）与全部口令 !!!
 它和 reborn.dump 必须一起保存：没有这把密钥，库里加密的凭据全部无法解密。按密钥的等级保管这个目录。
EOF
else
  cat <<EOF

 !!! 这次没有复制 .env（BACKUP_INCLUDE_ENV=0）!!!
 请确认 $ENV_FILE 已另行安全备份：没有其中的 REBORN_NOTIFY_MASTER_KEY，这份数据库备份里加密的凭据全部无法解密。
EOF
fi
