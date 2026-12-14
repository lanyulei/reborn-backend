package biz

import (
	"context"
	"net"
	"strings"
	"time"

	bizcost "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
)

// costMetrics 把监控数据源的即时查询对接成成本域的 Metrics（低利用率识别用；后台处理，不做数据范围过滤）。
// 单向依赖 cost → monitor；cost 不读 monitor 的表。
type costMetrics struct{ ds *bizmonitor.DatasourceUsecase }

// NewCostMetrics 构造监控指标适配器。
func NewCostMetrics(ds *bizmonitor.DatasourceUsecase) bizcost.Metrics { return costMetrics{ds: ds} }

// ByHost implements bizcost.Metrics：跑一次即时查询，按 label 标签的取值（去掉端口）归到主机地址；同一主机有多条
// 序列时取最后一条。数据源不存在、已停用或不可达时返回错误，调用方决定这一轮怎么办。
func (m costMetrics) ByHost(ctx context.Context, datasourceID, expr, label string) (map[string]float64, bool, error) {
	res, err := m.ds.QueryBulk(ctx, datasourceID, expr, time.Now())
	if err != nil {
		return nil, false, err
	}
	out := make(map[string]float64, len(res.Series))
	for _, s := range res.Series {
		host := hostOf(s.Labels[label])
		if host == "" || len(s.Points) == 0 {
			continue
		}
		out[host] = s.Points[len(s.Points)-1].Value
	}
	return out, res.Truncated, nil
}

// hostOf 标签取值里的主机部分："10.0.0.5:9100" → "10.0.0.5"，"[fd00::1]:9100" → "fd00::1"，没有端口原样返回。
func hostOf(v string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(v); err == nil {
		return host
	}
	return strings.Trim(v, "[]")
}
