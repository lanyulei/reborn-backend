-- 0145 内置脚本（7 个）：新装机后作业中心的脚本库不再是空的，快速执行时可以直接选用。
--
-- 设计口径：
--   * 全部只读：只查看主机状态（磁盘、进程、端口、服务、日志、连通性），不改文件、不启停服务、不装软件。
--     参数在脚本内校验（数字范围、字符白名单），不拼接进命令执行。
--   * 脚本库里的脚本本身不会运行：只有用户在「快速执行」里选它、选目标主机和凭据并提交后才执行，
--     提交时照常过高危命令规则与审批策略。内置脚本不命中任何内置高危规则（有测试核对）。
--   * 没有预置作业模板：模板必须绑定 Playbook 仓库与主机凭据（job_template.project_id / credential_id），
--     新装的库里两者都不存在，也不该由迁移伪造。
--   * 固定 ID、名字带 builtin_ 前缀、解释器 bash；可以修改（版本 +1）或删除，后续迁移不会覆盖改动。
--   * 重复执行安全，不覆盖已有数据：同名未删除的脚本已存在，或固定 ID 已存在（含已删除）时不建。

-- builtin_system_overview
INSERT INTO job_script (id, name, interpreter, content, description)
SELECT '018f3e1a-5b14-7000-8000-000000000001'::uuid, 'builtin_system_overview', 'bash',
$script$#!/bin/bash
# 系统概况（只读）：主机名、系统版本、内核、运行时长、CPU、内存、负载与登录用户。
# 没有参数。
set -u
echo "== 基本信息 =="
echo "主机名：$(hostname)"
if [ -r /etc/os-release ]; then
  echo "系统：$(. /etc/os-release && echo "${PRETTY_NAME:-unknown}")"
fi
echo "内核：$(uname -r)"
echo "架构：$(uname -m)"
echo "当前时间：$(date '+%Y-%m-%d %H:%M:%S %z')"
echo "运行时长与负载：$(uptime 2>/dev/null || cat /proc/loadavg)"

echo
echo "== CPU =="
echo "逻辑核数：$(getconf _NPROCESSORS_ONLN 2>/dev/null || grep -c '^processor' /proc/cpuinfo)"
grep -m 1 'model name' /proc/cpuinfo 2>/dev/null | sed 's/^[^:]*: */型号：/'

echo
echo "== 内存 =="
free -h 2>/dev/null || head -n 5 /proc/meminfo

echo
echo "== 登录用户 =="
who 2>/dev/null || echo "无法获取"
$script$,
    '系统概况：主机名、系统版本、内核、运行时长、CPU、内存、负载与登录用户。只读；没有参数。'
WHERE NOT EXISTS (SELECT 1 FROM job_script WHERE id = '018f3e1a-5b14-7000-8000-000000000001'::uuid)
  AND NOT EXISTS (SELECT 1 FROM job_script WHERE name = 'builtin_system_overview' AND delete_time IS NULL);

-- builtin_disk_usage
INSERT INTO job_script (id, name, interpreter, content, description)
SELECT '018f3e1a-5b14-7000-8000-000000000002'::uuid, 'builtin_disk_usage', 'bash',
$script$#!/bin/bash
# 磁盘使用情况（只读）：各挂载点的空间与 inode 使用率，并标出达到阈值的挂载点。
# 参数：$1 = 提醒阈值（百分比，缺省 80）。
set -u
threshold="${1:-80}"
case "$threshold" in
  ''|*[!0-9]*) echo "阈值必须是 0-100 的整数：$threshold" >&2; exit 2 ;;
esac

echo "== 空间使用率 =="
df -hP -x tmpfs -x devtmpfs -x overlay -x squashfs 2>/dev/null || df -hP

echo
echo "== inode 使用率 =="
df -iP -x tmpfs -x devtmpfs -x overlay -x squashfs 2>/dev/null || df -iP

echo
echo "== 达到阈值（${threshold}%）的挂载点 =="
hits="$( { df -P -x tmpfs -x devtmpfs -x overlay -x squashfs 2>/dev/null || df -P; } |
  awk -v t="$threshold" 'NR > 1 { u = $5; sub(/%/, "", u); if (u + 0 >= t + 0) printf "空间 %s%%  %s\n", u, $6 }'
  { df -iP -x tmpfs -x devtmpfs -x overlay -x squashfs 2>/dev/null || df -iP; } |
  awk -v t="$threshold" 'NR > 1 && $5 != "-" { u = $5; sub(/%/, "", u); if (u + 0 >= t + 0) printf "inode %s%%  %s\n", u, $6 }' )"
if [ -n "$hits" ]; then
  echo "$hits"
else
  echo "无"
fi
$script$,
    '磁盘使用情况：各挂载点的空间与 inode 使用率，并标出达到阈值的挂载点。只读；参数：阈值百分比（缺省 80）。'
WHERE NOT EXISTS (SELECT 1 FROM job_script WHERE id = '018f3e1a-5b14-7000-8000-000000000002'::uuid)
  AND NOT EXISTS (SELECT 1 FROM job_script WHERE name = 'builtin_disk_usage' AND delete_time IS NULL);

-- builtin_top_processes
INSERT INTO job_script (id, name, interpreter, content, description)
SELECT '018f3e1a-5b14-7000-8000-000000000003'::uuid, 'builtin_top_processes', 'bash',
$script$#!/bin/bash
# 资源占用最高的进程（只读）：系统负载、内存概况，以及按 CPU、按内存排序的前 N 个进程。
# 参数：$1 = 进程个数（缺省 10，最大 50）。
set -u
count="${1:-10}"
case "$count" in
  ''|*[!0-9]*) echo "进程个数必须是正整数：$count" >&2; exit 2 ;;
esac
if [ "$count" -lt 1 ] || [ "$count" -gt 50 ]; then
  echo "进程个数须在 1-50 之间：$count" >&2
  exit 2
fi

echo "== 负载 =="
uptime 2>/dev/null || cat /proc/loadavg

echo
echo "== 内存 =="
free -m 2>/dev/null || cat /proc/meminfo | head -n 5

if ! command -v ps >/dev/null 2>&1; then
  echo
  echo "本机没有 ps 命令，无法列出进程" >&2
  exit 3
fi

echo
echo "== CPU 占用前 ${count} =="
ps -eo pid,user,pcpu,pmem,rss,etime,args --sort=-pcpu | head -n "$((count + 1))" | cut -c1-200

echo
echo "== 内存占用前 ${count} =="
ps -eo pid,user,pcpu,pmem,rss,etime,args --sort=-pmem | head -n "$((count + 1))" | cut -c1-200
$script$,
    '资源占用最高的进程：负载、内存概况，以及按 CPU、按内存排序的前 N 个进程。只读；参数：进程个数（缺省 10）。'
WHERE NOT EXISTS (SELECT 1 FROM job_script WHERE id = '018f3e1a-5b14-7000-8000-000000000003'::uuid)
  AND NOT EXISTS (SELECT 1 FROM job_script WHERE name = 'builtin_top_processes' AND delete_time IS NULL);

-- builtin_listen_ports
INSERT INTO job_script (id, name, interpreter, content, description)
SELECT '018f3e1a-5b14-7000-8000-000000000004'::uuid, 'builtin_listen_ports', 'bash',
$script$#!/bin/bash
# 监听端口检查（只读）：列出本机正在监听的 TCP / UDP 端口及所属进程。
# 参数：$1 = 端口号（可选；给了就只看这个端口，没有进程监听时以非 0 退出）。
set -u
port="${1:-}"
if [ -n "$port" ]; then
  case "$port" in
    *[!0-9]*) echo "端口必须是 1-65535 的整数：$port" >&2; exit 2 ;;
  esac
  if [ "$port" -lt 1 ] || [ "$port" -gt 65535 ]; then
    echo "端口必须是 1-65535 的整数：$port" >&2
    exit 2
  fi
fi

if command -v ss >/dev/null 2>&1; then
  listing="$(ss -H -lntup 2>/dev/null)"
elif command -v netstat >/dev/null 2>&1; then
  listing="$(netstat -lntup 2>/dev/null | tail -n +3)"
else
  echo "本机没有 ss 或 netstat，无法列出监听端口" >&2
  exit 3
fi

if [ -z "$port" ]; then
  echo "== 监听端口 =="
  echo "$listing"
  exit 0
fi

echo "== 端口 ${port} =="
matched="$(echo "$listing" | awk -v p="$port" '{ for (i = 1; i <= NF; i++) if ($i ~ (":" p "$")) { print; break } }')"
if [ -n "$matched" ]; then
  echo "$matched"
else
  echo "没有进程监听端口 ${port}"
  exit 1
fi
$script$,
    '监听端口检查：列出本机监听的 TCP / UDP 端口及所属进程。只读；参数：端口号（可选，只看这个端口）。'
WHERE NOT EXISTS (SELECT 1 FROM job_script WHERE id = '018f3e1a-5b14-7000-8000-000000000004'::uuid)
  AND NOT EXISTS (SELECT 1 FROM job_script WHERE name = 'builtin_listen_ports' AND delete_time IS NULL);

-- builtin_service_status
INSERT INTO job_script (id, name, interpreter, content, description)
SELECT '018f3e1a-5b14-7000-8000-000000000005'::uuid, 'builtin_service_status', 'bash',
$script$#!/bin/bash
# 服务状态检查（只读）：查看 systemd 服务的运行状态与最近日志；不带参数时列出失败的服务。
# 参数：$1 = 服务名（可选，如 nginx 或 nginx.service）。只查看，不启动也不停止服务。
set -u
unit="${1:-}"
if ! command -v systemctl >/dev/null 2>&1; then
  echo "本机没有 systemctl（不是 systemd 系统），无法检查服务状态" >&2
  exit 3
fi

if [ -z "$unit" ]; then
  echo "== 失败的服务 =="
  systemctl --no-pager --no-legend --failed
  echo
  echo "== 正在运行的服务数 =="
  systemctl --no-pager --no-legend list-units --type=service --state=running | wc -l
  exit 0
fi

case "$unit" in
  *[!A-Za-z0-9_.@:-]*) echo "服务名含有不允许的字符：$unit" >&2; exit 2 ;;
esac

echo "== ${unit} =="
echo "运行状态：$(systemctl is-active "$unit" 2>&1)"
echo "开机自启：$(systemctl is-enabled "$unit" 2>&1)"
echo
systemctl --no-pager --lines=20 status "$unit"
code=$?
# systemctl status 的退出码：0 = 运行中，3 = 未运行，4 = 没有这个服务。
exit "$code"
$script$,
    '服务状态检查：查看 systemd 服务的运行状态与最近日志，不带参数时列出失败的服务。只读，不启停服务；参数：服务名（可选）。'
WHERE NOT EXISTS (SELECT 1 FROM job_script WHERE id = '018f3e1a-5b14-7000-8000-000000000005'::uuid)
  AND NOT EXISTS (SELECT 1 FROM job_script WHERE name = 'builtin_service_status' AND delete_time IS NULL);

-- builtin_log_grep
INSERT INTO job_script (id, name, interpreter, content, description)
SELECT '018f3e1a-5b14-7000-8000-000000000006'::uuid, 'builtin_log_grep', 'bash',
$script$#!/bin/bash
# 日志关键字查看（只读）：在日志文件的最后若干行里查找关键字，输出命中的行。
# 参数：$1 = 日志文件路径（必填），$2 = 关键字（必填，按原文匹配，不是正则），$3 = 查看最后多少行（缺省 2000，最大 100000）。
# 关键字里有空格时请加引号，例如：/var/log/messages "Out of memory" 5000
set -u
file="${1:-}"
keyword="${2:-}"
lines="${3:-2000}"
if [ -z "$file" ] || [ -z "$keyword" ]; then
  echo "用法：<日志文件路径> <关键字> [最后多少行，缺省 2000]" >&2
  exit 2
fi
case "$lines" in
  ''|*[!0-9]*) echo "行数必须是正整数：$lines" >&2; exit 2 ;;
esac
if [ "$lines" -lt 1 ] || [ "$lines" -gt 100000 ]; then
  echo "行数须在 1-100000 之间：$lines" >&2
  exit 2
fi
if [ ! -f "$file" ]; then
  echo "文件不存在或不是普通文件：$file" >&2
  exit 2
fi
if [ ! -r "$file" ]; then
  echo "当前账号没有读取权限：$file" >&2
  exit 2
fi

total="$(tail -n "$lines" -- "$file" | grep -a -c -F -- "$keyword")"
echo "== ${file} 最后 ${lines} 行里「${keyword}」命中 ${total} 行（最多显示最后 200 行）=="
tail -n "$lines" -- "$file" | grep -a -n -F -- "$keyword" | tail -n 200 | cut -c1-2000
exit 0
$script$,
    '日志关键字查看：在日志文件最后若干行里按原文查找关键字。只读；参数：日志文件路径 关键字 [行数，缺省 2000]。'
WHERE NOT EXISTS (SELECT 1 FROM job_script WHERE id = '018f3e1a-5b14-7000-8000-000000000006'::uuid)
  AND NOT EXISTS (SELECT 1 FROM job_script WHERE name = 'builtin_log_grep' AND delete_time IS NULL);

-- builtin_connectivity_check
INSERT INTO job_script (id, name, interpreter, content, description)
SELECT '018f3e1a-5b14-7000-8000-000000000007'::uuid, 'builtin_connectivity_check', 'bash',
$script$#!/bin/bash
# 连通性检查（只读）：从本机检查到目标地址的域名解析与 TCP 端口连通性。
# 参数：$1 = 目标主机名或 IP（必填），$2 = TCP 端口（必填），$3 = 超时秒数（缺省 5，最大 30）。
set -u
host="${1:-}"
port="${2:-}"
wait_s="${3:-5}"
if [ -z "$host" ] || [ -z "$port" ]; then
  echo "用法：<目标主机名或 IP> <TCP 端口> [超时秒数，缺省 5]" >&2
  exit 2
fi
case "$host" in
  *[!A-Za-z0-9_.:-]*) echo "目标地址含有不允许的字符：$host" >&2; exit 2 ;;
esac
case "$port" in
  *[!0-9]*) echo "端口必须是 1-65535 的整数：$port" >&2; exit 2 ;;
esac
if [ "$port" -lt 1 ] || [ "$port" -gt 65535 ]; then
  echo "端口必须是 1-65535 的整数：$port" >&2
  exit 2
fi
case "$wait_s" in
  ''|*[!0-9]*) echo "超时秒数必须是正整数：$wait_s" >&2; exit 2 ;;
esac
if [ "$wait_s" -lt 1 ] || [ "$wait_s" -gt 30 ]; then
  echo "超时秒数须在 1-30 之间：$wait_s" >&2
  exit 2
fi

echo "== 域名解析 =="
if command -v getent >/dev/null 2>&1; then
  getent hosts "$host" || echo "解析不到 ${host}（如果填的是 IP 可以忽略）"
else
  echo "本机没有 getent，跳过"
fi

echo
echo "== TCP ${host}:${port}（超时 ${wait_s} 秒）=="
if ! command -v timeout >/dev/null 2>&1; then
  echo "本机没有 timeout 命令，无法做带超时的连接检查" >&2
  exit 3
fi
start="$(date +%s)"
if timeout "$wait_s" bash -c 'exec 3<>"/dev/tcp/$0/$1"' "$host" "$port" 2>/dev/null; then
  echo "连通（约 $(( $(date +%s) - start )) 秒）"
  exit 0
fi
echo "不通：连接被拒绝、超时或地址不可达"
exit 1
$script$,
    '连通性检查：从目标主机检查到某个地址的域名解析与 TCP 端口连通性。只读；参数：目标主机名或 IP 端口 [超时秒数，缺省 5]。'
WHERE NOT EXISTS (SELECT 1 FROM job_script WHERE id = '018f3e1a-5b14-7000-8000-000000000007'::uuid)
  AND NOT EXISTS (SELECT 1 FROM job_script WHERE name = 'builtin_connectivity_check' AND delete_time IS NULL);
