package biz

import (
	"context"
	"regexp"
	"strings"
)

// 低利用率的云主机（类型 FindingLowUtilHost）：设置里选一个监控数据源，每轮扫描跑一次 PromQL 取各主机近 UtilDays 天的
// CPU 平均使用率（百分比），按序列标签 UtilLabel 的取值（主机地址，端口去掉）对上云主机的内网 / 公网 IP；运行中、
// 采集够新、使用率低于 UtilCPUPercent 的列出。缺省没有数据源：不识别。

const (
	// DefaultUtilExpr 内置的表达式（node_exporter 的 CPU 指标）；{days} 替换成观察天数。
	DefaultUtilExpr = `100 - avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[{days}d])) * 100`
	// DefaultUtilLabel 内置表达式里标明主机地址的标签。
	DefaultUtilLabel = "instance"
	// 阈值与天数、表达式与标签名的取值范围。
	minUtilPercent  = 1
	maxUtilPercent  = 100
	minUtilDays     = 1
	maxUtilDays     = 30
	maxUtilExprLen  = 1024
	maxUtilLabelLen = 64
)

var utilLabelPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// Metrics 监控数据源的指标查询（monitor 域；组合根绑定）。
type Metrics interface {
	// ByHost 跑一次即时查询，按 label 标签的取值（去掉端口）归到主机地址 → 数值；truncated 表示序列太多被截断。
	ByHost(ctx context.Context, datasourceID, expr, label string) (values map[string]float64, truncated bool, err error)
}

// utilEnabled 这份设置要不要识别低利用率：类型已启用且选了数据源。
func (s *AdvisorSetting) utilEnabled() bool {
	return s.UtilDatasourceID != "" && containsKind(s.Kinds, FindingLowUtilHost)
}

// utilExpr 实际使用的表达式（空用内置的），{days} 替换成观察天数。
func (s *AdvisorSetting) utilExpr() string {
	expr := strings.TrimSpace(s.UtilExpr)
	if expr == "" {
		expr = DefaultUtilExpr
	}
	return strings.ReplaceAll(expr, "{days}", itoa(int(s.UtilDays)))
}

// validateUtil 校验低利用率的几项设置；启用了类型却没选数据源也算错。
func validateUtil(in *AdvisorSetting) error {
	if in.UtilCPUPercent < minUtilPercent || in.UtilCPUPercent > maxUtilPercent {
		return Detail(ErrInvalidArgument, "util_cpu_percent must be between %d and %d", minUtilPercent, maxUtilPercent)
	}
	if in.UtilDays < minUtilDays || in.UtilDays > maxUtilDays {
		return Detail(ErrInvalidArgument, "util_days must be between %d and %d", minUtilDays, maxUtilDays)
	}
	in.UtilExpr = strings.TrimSpace(in.UtilExpr)
	if len(in.UtilExpr) > maxUtilExprLen {
		return Detail(ErrInvalidArgument, "util_expr is too long (at most %d characters)", maxUtilExprLen)
	}
	in.UtilLabel = strings.TrimSpace(in.UtilLabel)
	if in.UtilLabel == "" {
		in.UtilLabel = DefaultUtilLabel
	}
	if len(in.UtilLabel) > maxUtilLabelLen || !utilLabelPattern.MatchString(in.UtilLabel) {
		return Detail(ErrInvalidArgument, "util_label must be a label name")
	}
	if in.UtilDatasourceID == "" && containsKind(in.Kinds, FindingLowUtilHost) {
		return Detail(ErrInvalidArgument, "low utilization detection needs a monitoring datasource")
	}
	return nil
}

func containsKind(kinds []int32, k int32) bool {
	for _, x := range kinds {
		if x == k {
			return true
		}
	}
	return false
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [12]byte
	i, neg := len(b), n < 0
	if neg {
		n = -n
	}
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}

// hostUtil 一台云主机在指标里的使用率：运行中、采集够新、任一 IP 对得上序列才有结果；对上多个 IP 取最高的
// （一台机器的内网与公网序列通常只有一条，取高的那条是偏保守的做法）。
func hostUtil(a CloudAsset, values map[string]float64) (float64, bool) {
	if a.Model != advisorHostModel || !a.Synced || !hostRunning(a.State) || len(values) == 0 {
		return 0, false
	}
	best, ok := 0.0, false
	for _, ip := range a.IPs {
		if v, hit := values[ip]; hit && (!ok || v > best) {
			best, ok = v, true
		}
	}
	return best, ok
}
