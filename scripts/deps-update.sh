#!/usr/bin/env bash
# deps-update.sh — 各模块的依赖升级（make deps-update）。
#   scripts/deps-update.sh [模块目录 ...]      缺省：kit core notify cmdb monitor job k8s ai telemetry（kit 先于其它模块）
#   DEPS_UPDATE_MODE=all scripts/deps-update.sh  先尝试 go get -u -t ./...（连间接依赖一起升），不行再退回缺省做法
#   DEPS_UPDATE_RETRIES=4                        网络抖动（代理连接重置 / 超时）的重试次数，间隔 5s 递增
#   DEPS_UPDATE_PARALLEL=3                       kit 之后的模块并行升级的路数（1 = 串行）。kit 必须先升完：其它模块经
#                                                replace ../kit 引用它，tidy 要看它的 go.mod；模块之间互不依赖，
#                                                各自 GOWORK=off 独立解析，模块缓存的并发写入由 go 自己加锁，可以并行
#
# 缺省做法：只把**直接依赖**升到最新（go get <直接依赖>@latest，不带 -u），间接依赖按直接依赖声明的版本由 MVS 选——
# 这是能保证构建列表自洽的升法。`go get -u all` / `go get -u ./...` 会把每个间接依赖各自推到最新，容易撞上两类问题：
#   - 某模块的新版本删掉了老版本里的包：报 "module X@upgrade found, but does not contain package ..."；
#   - 间接依赖之间版本错配：如 kube-openapi 推过了 apimachinery 要求的版本，编译时类型不一致。
# 每个模块：备份 go.mod / go.sum → 升级 → go mod tidy → go build ./...；任一步失败就还原备份并报告，别的模块继续。
# 报错是「新版本不含旧包」时自动把那些模块排除后重试一次。最后 go work sync。升完务必 make check-all。
# cap_for() 里登记的依赖不升 @latest 而升到封顶版本前缀：上游版本互相不兼容时的过渡钉子（原因写在函数里）。
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"
modules=("$@"); (( ${#modules[@]} )) || modules=(kit core notify cmdb monitor job k8s ai telemetry)
MODE=${DEPS_UPDATE_MODE:-direct}

# transient 报错是不是网络抖动（代理连接被重置 / 超时 / 握手失败）：这类错误重试几次就过，不算升级失败。
transient() { grep -qE 'connection reset by peer|i/o timeout|TLS handshake timeout|unexpected EOF|dial tcp .*: connect|read: connection|Client.Timeout|502 Bad Gateway|503 Service|504 Gateway' "$1"; }

# retry 跑一条 go 命令，输出到日志；网络抖动时最多重试 RETRIES 次（间隔递增）。
RETRIES=${DEPS_UPDATE_RETRIES:-4}
retry() { # $1 = 日志文件，其余 = 命令
  local log=$1 n=1; shift
  while :; do
    "$@" >"$log" 2>&1 && return 0
    transient "$log" && (( n <= RETRIES )) || return 1
    echo "    network hiccup (attempt $n/$RETRIES), retrying in $((n * 5))s: $(grep -m1 -oE '(connection reset by peer|i/o timeout|TLS handshake timeout|unexpected EOF)' "$log")"
    sleep $((n * 5)); n=$((n + 1))
  done
}

# offending_modules 从 go get 的输出里抽出「新版本不含旧包」的模块路径（去重）。
offending_modules() {
  sed -nE 's/^go: .*module ([^ ]+)@upgrade found \(.*\), but does not contain package .*/\1/p' "$1" | sort -u
}

# direct_requires 本模块的直接依赖（不含 replace 到本仓库的模块）。
direct_requires() {
  go list -m -mod=mod -f '{{if and (not .Indirect) (not .Main) (not .Replace)}}{{.Path}}{{end}}' all 2>/dev/null | grep -v '^$'
}

# cap_for <模块> <依赖>：该依赖在这个模块里的升级封顶（版本前缀，go get 按前缀取最高补丁版）；空 = 不封顶。
# 现在的封顶原因：helm 最新 v3.22.2 按 k8s.io v0.37.x 编译，而 client-go v0.38.0 给生成的 Secret/ConfigMap
# 接口新增了 DeleteWithResult，helm pkg/action 的 lazyclient 包装类型不再满足接口、编不过（2026-12 实测）。
# helm 发布跟进 k8s 0.38 libs 的版本（v3.23+）后删掉这个 case。
cap_for() { # $1 = 模块名，$2 = 依赖路径
  case "$1" in
    k8s)
      case "$2" in
        k8s.io/api | k8s.io/apimachinery | k8s.io/client-go) echo v0.37 ;;
      esac
      ;;
  esac
}

# try_direct 把直接依赖升到最新（封顶的升到封顶前缀）；碰到「新版本不含旧包」的模块就排除后再试一次。
try_direct() { # $1 = 模块名，$2 = 日志文件
  local m=$1 log=$2 skip mod cap targets=() args=() caps=() rest=() rest_args=()
  while IFS= read -r mod; do [[ -n "$mod" ]] && targets+=("$mod"); done < <(direct_requires) # macOS bash 3.2 没有 mapfile
  (( ${#targets[@]} )) || { echo "    no direct dependencies to upgrade"; return 0; }
  for mod in "${targets[@]}"; do
    cap=$(cap_for "$m" "$mod")
    args+=("$mod@${cap:-latest}")
    [[ -n "$cap" ]] && caps+=("$mod@$cap")
  done
  (( ${#caps[@]} )) && echo "    capped (see cap_for): ${caps[*]}"
  if retry "$log" go get "${args[@]}"; then
    echo "    go get <direct deps> ok (${#targets[@]} modules)"
    return 0
  fi
  skip=$(offending_modules "$log")
  [[ -n "$skip" ]] || return 1
  echo "    skipping modules whose newer version dropped packages still imported elsewhere:"
  sed 's/^/      /' <<<"$skip"
  for mod in "${targets[@]}"; do grep -qx "$mod" <<<"$skip" || rest+=("$mod"); done
  (( ${#rest[@]} )) || { echo "    nothing left to upgrade"; return 0; }
  for mod in "${rest[@]}"; do
    cap=$(cap_for "$m" "$mod")
    rest_args+=("$mod@${cap:-latest}")
  done
  retry "$log" go get "${rest_args[@]}" && echo "    go get <direct deps minus skipped> ok (${#rest[@]} modules)"
}

# finish tidy + build；失败返回非零（调用方还原备份）。
finish() { # $1 = 日志文件
  local log=$1
  retry "$log" go mod tidy || { echo "    go mod tidy failed:" >&2; cat "$log" >&2; return 1; }
  retry "$log" go build ./... || { echo "    go build ./... failed after the upgrade:" >&2; cat "$log" >&2; return 1; }
  echo "    tidy + build ok"
}

upgrade_module() { # $1 = 模块目录
  local m=$1 log bak
  log=$(mktemp -t deps-update); bak=$(mktemp -d -t deps-update-bak)
  echo "==> $m"
  (
    cd "$m" || exit 2
    # 逐模块操作关掉 workspace：go.work 把全部模块并成一个构建列表，go list -m all 会混入别的模块的依赖；
    # 各模块都有 replace ../kit，单独解析得开。
    export GOWORK=off
    cp go.mod "$bak/"; [[ -f go.sum ]] && cp go.sum "$bak/"
    restore() { cp "$bak/go.mod" go.mod; [[ -f "$bak/go.sum" ]] && cp "$bak/go.sum" go.sum; echo "    go.mod / go.sum restored"; }
    if [[ "$MODE" == all ]]; then
      if retry "$log" go get -u -t ./... && finish "$log"; then
        echo "    go get -u -t ./... ok (indirect dependencies upgraded too)"
        exit 0
      fi
      echo "    go get -u -t ./... did not produce a buildable module; falling back to direct dependencies only"
      restore
    fi
    if try_direct "$m" "$log" && finish "$log"; then
      exit 0
    fi
    [[ -s "$log" ]] && { echo "    last go output:" >&2; cat "$log" >&2; }
    restore
    exit 1
  )
  local rc=$?
  rm -rf "$log" "$bak"
  return $rc
}

PARALLEL=${DEPS_UPDATE_PARALLEL:-3}
status=0
rest=()
for m in "${modules[@]}"; do
  if [[ "$m" == kit ]]; then
    upgrade_module kit || { status=1; echo "    FAILED: kit (the other modules still get upgraded against the current kit)"; }
  else
    rest+=("$m")
  fi
done
if (( PARALLEL <= 1 )) || (( ${#rest[@]} <= 1 )); then
  for m in "${rest[@]}"; do
    upgrade_module "$m" || { status=1; echo "    FAILED: $m (continuing with the other modules)"; }
  done
else
  # 并行：按 PARALLEL 一批一批地起（macOS 自带 bash 3.2 没有 wait -n），每个模块的输出先写到自己的文件，
  # 全部结束后按原顺序打印，日志不交错。
  outdir=$(mktemp -d -t deps-update-out)
  i=0
  while (( i < ${#rest[@]} )); do
    for ((j = i; j < i + PARALLEL && j < ${#rest[@]}; j++)); do
      m=${rest[$j]}
      echo "... upgrading $m in the background"
      (upgrade_module "$m" >"$outdir/$m.log" 2>&1; echo $? >"$outdir/$m.rc") &
    done
    wait
    i=$((i + PARALLEL))
  done
  for m in "${rest[@]}"; do
    cat "$outdir/$m.log"
    if [[ "$(cat "$outdir/$m.rc" 2>/dev/null)" != 0 ]]; then status=1; echo "    FAILED: $m"; fi
  done
  rm -rf "$outdir"
fi
if [[ -f go.work ]]; then
  synclog=$(mktemp -t deps-update)
  if GOWORK="$ROOT/go.work" retry "$synclog" go work sync; then echo "==> go work sync ok"; else cat "$synclog" >&2; status=1; fi
  rm -f "$synclog"
fi
if (( status != 0 )); then
  echo "deps-update finished with failures; fix them, then run: make check-all" >&2
  exit 1
fi
echo "deps updated; now run: make check-all"
