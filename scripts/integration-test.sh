#!/usr/bin/env bash
# integration-test.sh — 全仓集成测试并行跑（约 3 倍于 -p 1 串行）。
#
# 背景：各包的集成测试共用一个测试库且都会 TRUNCATE，所以此前只能 `-p 1` 串行跑全仓（约 7 分钟）。
# 这里不改任何测试：以一个**已迁移到最新**的测试库为模板（TEST_DATABASE_SOURCE），用 CREATE DATABASE … TEMPLATE
# 克隆出 N 个分片库（秒级），把有集成测试的包分到各分片——分片内串行（同一分片的包仍共用一个库），分片间并行；
# 只读的包（不清表）直接跑在模板库上、与分片并行；跑完删除分片库，模板库原样不动。
#
# 用法（在 backend/ 任意位置）：
#   export TEST_DATABASE_SOURCE="host=127.0.0.1 user=postgres password=… dbname=reborn_test port=5432 sslmode=disable"
#   scripts/integration-test.sh
# 环境变量：
#   INTEGRATION_SHARDS   分片数 = 并行度，默认 3（每个分片一个 go test 进程 + 一个库；别把本机 PG 打满）
#   INTEGRATION_GOFLAGS  追加给 go test 的参数（如 -race -v）
# 要求：psql 在 PATH 里；DSN 为 key=value 形式且含 dbname=（库名须含 "test"，与各包的护栏一致）；
#       克隆模板库时模板库上不能有别的连接（psql 开着 reborn_test 会失败，关掉再跑）。
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
SHARDS=${INTEGRATION_SHARDS:-3}
BASE_DSN=${TEST_DATABASE_SOURCE:?set TEST_DATABASE_SOURCE to an already-migrated test database (key=value DSN)}
GOFLAGS_EXTRA=${INTEGRATION_GOFLAGS:-}

# 模板库名；libpq 不认识 TimeZone= 这种 GUC 写法，psql 连接串里去掉。
BASE_DB=$(printf '%s\n' "$BASE_DSN" | tr ' ' '\n' | sed -n 's/^dbname=//p' | head -1)
[[ -n "$BASE_DB" ]] || { echo "TEST_DATABASE_SOURCE must contain dbname=… (key=value form)" >&2; exit 2; }
[[ "$BASE_DB" == *test* ]] || { echo "database name $BASE_DB must contain \"test\"" >&2; exit 2; }
command -v psql >/dev/null || { echo "psql not found in PATH" >&2; exit 2; }
# 替换 DSN 里的 dbname；给 psql 用的串去掉 TimeZone。
dsn_for() { printf '%s\n' "$BASE_DSN" | sed -E "s/(^| )dbname=[^ ]*/\1dbname=$1/"; }
psql_dsn() { dsn_for "$1" | sed -E 's/(^| )TimeZone=[^ ]*//'; }

# 有集成测试的包：格式「模块目录|go test 的包参数」。重的放前面，轮转分配后各分片更均衡。
# 各包之间没有顺序依赖：会清表的夹具都用 kit/dbx/dbtest.Keep 在用例结束时把迁移预置的数据放回去，
# 所以 core 的包与数据面模块可以任意交错；下面的顺序只按耗时排。
UNITS=(
  "monitor|./internal/data/..."
  "notify|./internal/data/..."
  "core|./internal/data/workflow"
  "core|./internal/data/ticket"
  "core|./internal/data/notify"
  "core|./internal/data/system"
  "core|./internal/data/monitor"
  "core|./internal/data/cmdb"
  "core|./internal/data/backlogs"
  "k8s|./internal/data/..."
  "cmdb|./internal/data/..."
  "kit|./keycheck/... ./pluginhost/... ./eventbus/pgoutbox/... ./dbx/..."
  "core|./internal/data/oncall"
  "core|./internal/data/job"
  "core|./internal/data/k8s"
  "core|./internal/data/incident"
  "core|./internal/data/knowledge"
  "core|./internal/data/plugin"
  "core|./internal/data/audit"
  "core|./internal/data/cicd"
  "core|./internal/data/file"
  "ai|./internal/data/..."
  "job|./internal/data/..."
  "provision|./internal/data/..."
  "core|./internal/data"
)

# 只读的包：不清表、不写业务表，直接跑在模板库上、彼此并行，不占分片。
READONLY_UNITS=(
  "core|./cmd/migrate"
  "core|./internal/data/backlogs"
  "core|./internal/data/statusfacts"
)

LOGDIR=$(mktemp -d -t reborn-integration)
echo "template db: $BASE_DB; shards: $SHARDS; logs: $LOGDIR"

run_shard() { # $1 = 分片序号
  local i=$1 db="${BASE_DB}_s$1" log="$LOGDIR/shard$1.log" rc=0
  psql -q -X "$(psql_dsn postgres)" -c "DROP DATABASE IF EXISTS \"$db\" WITH (FORCE)" -c "CREATE DATABASE \"$db\" TEMPLATE \"$BASE_DB\"" >>"$log" 2>&1 ||
    { echo "shard $i: cannot clone $BASE_DB (another session connected to it?)" | tee -a "$log"; return 2; }
  local dsn; dsn=$(dsn_for "$db")
  local n=0
  for unit in "${UNITS[@]}"; do
    if (( n % SHARDS == i )); then
      local dir=${unit%%|*} pkgs=${unit#*|}
      echo "### $dir: go test -tags integration $pkgs" >>"$log"
      # shellcheck disable=SC2086
      (cd "$ROOT/$dir" && TEST_DATABASE_SOURCE="$dsn" go test -tags integration -p 1 -count=1 $GOFLAGS_EXTRA $pkgs) >>"$log" 2>&1 || rc=1
    fi
    n=$((n + 1))
  done
  psql -q -X "$(psql_dsn postgres)" -c "DROP DATABASE IF EXISTS \"$db\" WITH (FORCE)" >>"$log" 2>&1 || true
  return $rc
}

run_readonly() { # $1 = 序号
  local unit=${READONLY_UNITS[$1]} dir pkgs log="$LOGDIR/readonly$1.log"
  dir=${unit%%|*}; pkgs=${unit#*|}
  echo "### $dir: go test -tags integration $pkgs (read-only, on the template db)" >>"$log"
  # shellcheck disable=SC2086
  (cd "$ROOT/$dir" && TEST_DATABASE_SOURCE="$BASE_DSN" go test -tags integration -count=1 $GOFLAGS_EXTRA $pkgs) >>"$log" 2>&1
}

start=$(date +%s)
pids=()
for ((i = 0; i < ${#READONLY_UNITS[@]}; i++)); do
  run_readonly "$i" &
  pids+=($!)
done
for ((i = 0; i < SHARDS; i++)); do
  run_shard "$i" &
  pids+=($!)
done
status=0
for pid in "${pids[@]}"; do
  wait "$pid" || status=1
done

for ((i = 0; i < ${#READONLY_UNITS[@]}; i++)); do
  echo "---- read-only $i"
  grep -E '^(ok|FAIL|---|panic:|###)' "$LOGDIR/readonly$i.log" || true
done
for ((i = 0; i < SHARDS; i++)); do
  echo "---- shard $i"
  grep -E '^(ok|FAIL|---|panic:|###)' "$LOGDIR/shard$i.log" || true
done
echo "elapsed: $(( $(date +%s) - start ))s; logs in $LOGDIR"
if (( status != 0 )); then
  echo "FAILED — see $LOGDIR/shard*.log"
fi
exit $status
