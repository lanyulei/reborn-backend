-- 0181 内置脚本：上报主机事实到资源管理（builtin_cmdb_report_host）。
--
-- 与 0145 同一口径：固定 ID、名字带 builtin_ 前缀、解释器 bash；可以修改（版本 +1）或删除，后续迁移不覆盖改动；
-- 重复执行安全（固定 ID 已存在或同名未删除的脚本已存在时不建）。
-- 与 0145 的 7 条不同的是，它会向平台发一次 HTTP POST（把本机信息以增量快照推到推送型采集源，见迁移 0180 的
-- merge 模式）；除此之外只读本机信息，不写文件、不改配置、不启停服务。参数里的推送令牌会出现在执行记录里。

-- builtin_cmdb_report_host
INSERT INTO job_script (id, name, interpreter, content, description)
SELECT '018f3e1a-5b14-7000-8000-000000000008'::uuid, 'builtin_cmdb_report_host', 'bash',
$script$#!/bin/bash
# 上报主机事实到资源管理（只读）：读取本机的主机名、IP、序列号、厂商与型号、CPU、内存、磁盘与系统信息，
# 以增量快照（mode=merge）POST 到资源管理的一个推送型采集源。只读本机信息，不改动任何文件；
# 唯一的写动作是向平台发这一次 POST。
# 参数：$1 = 推送地址（平台地址 + 采集源「回调」弹窗里的推送路径）
#       $2 = 推送令牌（会出现在执行记录里）
#       $3 = 模型编码（缺省 physical_server；虚拟机填 virtual_machine）
set -u
url="${1:-}"
token="${2:-}"
model="${3:-physical_server}"
if [ -z "$url" ] || [ -z "$token" ]; then
  echo "用法：<推送地址> <推送令牌> [模型编码]" >&2
  exit 2
fi
case "$url" in
  https://*|http://*) ;;
  *) echo "推送地址必须以 http:// 或 https:// 开头：$url" >&2; exit 2 ;;
esac
case "$model" in
  ''|*[!a-z0-9_]*) echo "模型编码只能是小写字母、数字和下划线：$model" >&2; exit 2 ;;
esac
if ! command -v curl >/dev/null 2>&1; then
  echo "本机没有 curl，无法上报" >&2
  exit 2
fi

# 读一个只有一行的系统文件；读不到或没有权限时为空。
read_one() {
  if [ -r "$1" ]; then
    head -n 1 "$1" 2>/dev/null | tr -d '\000\r' | sed 's/^[[:space:]]*//; s/[[:space:]]*$//'
  fi
}
# JSON 字符串转义：去掉控制字符，转义反斜杠与双引号。
json_str() {
  printf '%s' "$1" | tr -d '\000-\037' | sed 's/\\/\\\\/g; s/"/\\"/g'
}
attrs=""
# 字符串属性：值非空才写。
add_str() {
  [ -n "$2" ] || return 0
  attrs="${attrs}${attrs:+,}\"$1\":\"$(json_str "$2")\""
}
# 整数属性：正整数才写。
add_int() {
  case "$2" in ''|*[!0-9]*) return 0 ;; esac
  [ "$2" -gt 0 ] || return 0
  attrs="${attrs}${attrs:+,}\"$1\":$2"
}

host_name="$(hostname -f 2>/dev/null || hostname)"
route="$(ip -4 route get 1.1.1.1 2>/dev/null | head -n 1)"
ip_addr="$(printf '%s\n' "$route" | awk '{for (i = 1; i < NF; i++) if ($i == "src") print $(i + 1)}')"
if [ -z "$ip_addr" ]; then
  ip_addr="$(hostname -I 2>/dev/null | awk '{print $1}')"
fi
dev="$(printf '%s\n' "$route" | awk '{for (i = 1; i < NF; i++) if ($i == "dev") print $(i + 1)}')"
mac=""
if [ -n "$dev" ]; then
  mac="$(read_one "/sys/class/net/$dev/address")"
fi
serial="$(read_one /sys/class/dmi/id/product_serial)"
case "$serial" in
  *"Not Specified"*|*"To Be Filled"*|*"System Serial Number"*|"0"|"None"|"Default string") serial="" ;;
esac
vendor="$(read_one /sys/class/dmi/id/sys_vendor)"
product="$(read_one /sys/class/dmi/id/product_name)"
hw_uuid="$(read_one /sys/class/dmi/id/product_uuid)"
machine_id="$(read_one /etc/machine-id)"
cpu_model="$(grep -m 1 'model name' /proc/cpuinfo 2>/dev/null | sed 's/^[^:]*: *//')"
cpu_cores="$(getconf _NPROCESSORS_ONLN 2>/dev/null || grep -c '^processor' /proc/cpuinfo)"
cpu_count="$(grep '^physical id' /proc/cpuinfo 2>/dev/null | sort -u | wc -l | tr -d ' ')"
mem_kb="$(awk '/^MemTotal:/ {print $2}' /proc/meminfo 2>/dev/null)"
memory_gb=""
case "$mem_kb" in
  ''|*[!0-9]*) ;;
  *) memory_gb=$(( (mem_kb + 524288) / 1048576 )); [ "$memory_gb" -gt 0 ] || memory_gb=1 ;;
esac
disk_gb="$(lsblk -b -d -n -o TYPE,SIZE 2>/dev/null | awk '$1 == "disk" {s += $2} END {printf "%d", s / 1073741824}')"
arch=""
case "$(uname -m)" in
  x86_64|amd64) arch="x86_64" ;;
  aarch64|arm64) arch="arm64" ;;
  '') ;;
  *) arch="other" ;;
esac
os_name=""
if [ -r /etc/os-release ]; then
  os_name="$(. /etc/os-release && printf '%s' "${PRETTY_NAME:-}")"
fi
kernel="$(uname -r)"
# 外部标识：machine-id 最稳定；没有时退回序列号、再退回主机名。
external_id="${machine_id:-${serial:-$host_name}}"

add_str hostname "$host_name"
add_str ip "$ip_addr"
add_str serial_number "$serial"
add_str vendor "$vendor"
add_str model "$product"
add_str uuid "$hw_uuid"
add_str cpu_model "$cpu_model"
add_int cpu_count "$cpu_count"
add_int cpu_cores "$cpu_cores"
add_int vcpu "$cpu_cores"
add_int memory_gb "$memory_gb"
add_int disk_gb "$disk_gb"
add_str arch "$arch"
add_str os "$os_name"
add_str kernel "$kernel"
add_str mac "$mac"
# 模型里没有的字段（如物理机的 vcpu）会被平台忽略。
body="{\"mode\":\"merge\",\"resources\":[{\"model_code\":\"$model\",\"external_id\":\"$(json_str "$external_id")\",\"name\":\"$(json_str "$host_name")\",\"attrs\":{$attrs}}]}"

response="$(curl -sS --max-time 30 -X POST "$url" -H "X-Cmdb-Webhook-Token: $token" -H 'Content-Type: application/json' --data-binary "$body" -w '\n%{http_code}' 2>&1)"
status="$(printf '%s\n' "$response" | tail -n 1)"
reply="$(printf '%s\n' "$response" | sed '$d')"
case "$status" in
  2[0-9][0-9])
    echo "已上报：$host_name（$model / $external_id）"
    echo "$reply"
    ;;
  *)
    echo "上报失败（HTTP $status）：$reply" >&2
    exit 1
    ;;
esac
$script$,
    '上报主机事实：读取本机的主机名、IP、序列号、厂商型号、CPU、内存、磁盘与系统信息，以增量快照推送到资源管理的推送型采集源。只读本机信息，只向平台发一次 POST；参数：推送地址 推送令牌 [模型编码，缺省 physical_server]。'
WHERE NOT EXISTS (SELECT 1 FROM job_script WHERE id = '018f3e1a-5b14-7000-8000-000000000008'::uuid)
  AND NOT EXISTS (SELECT 1 FROM job_script WHERE name = 'builtin_cmdb_report_host' AND delete_time IS NULL);
