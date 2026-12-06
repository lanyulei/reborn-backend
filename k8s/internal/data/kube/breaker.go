package kube

import (
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/lanyulei/reborn/backend/kit/breaker"
)

// 按集群的熔断（kit/breaker，缺省参数：连续 5 次传输层失败打开 30s，半开放一个探测）。挂在每条集群连接的
// RoundTripper 上：只有传输层错误（连不上、握手失败、等响应头超时、隧道断开）计为失败——API Server 已经应答的
// 请求无论状态码都算「集群在回话」。打开期间对该集群的请求立即以 errClusterPaused 失败，不占着连接等超时；
// 到期放一个请求过去探测（通常是探活），成了即恢复。进程内状态，只是优化：归属转移到别的实例后从零开始。

// errClusterPaused 熔断打开期间的快速失败（经 url.Error 包裹回到调用方）。
var errClusterPaused = errors.New("kube: cluster is not responding, requests are paused")

// newClusterBreaker 构造集群熔断器；状态变化记日志。
func newClusterBreaker(m *Manager) *breaker.Breaker {
	cfg := breaker.Default()
	cfg.Observer = breaker.LogObserver(m.log)
	return breaker.New(cfg)
}

// breakerTransport 在传输层前面加一道熔断判定。
type breakerTransport struct {
	next http.RoundTripper
	b    *breaker.Breaker
	key  string
}

// RoundTrip implements http.RoundTripper.
func (t breakerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	// 带着 probe 标志走完全程：watch / exec / 日志这类长流在打开之前就放行了（probe=false），它们之后的取消或
	// 失败说明不了集群此刻的状态——取消时不得归还别人领走的探测名额，失败也不能被当成探测失败再开一轮。
	allowed, probe := t.b.AllowProbe(t.key)
	if !allowed {
		until := t.b.OpenUntil(t.key)
		if until.IsZero() {
			return nil, errClusterPaused
		}
		return nil, fmt.Errorf("%w until %s", errClusterPaused, until.UTC().Format(time.RFC3339))
	}
	resp, err := t.next.RoundTrip(req)
	switch {
	case err == nil:
		t.report(probe, true)
	case req.Context().Err() != nil:
		// 调用方放弃（取消或调用方自己的超时）：说明不了集群的状态；只有探测才归还名额。
		if probe {
			t.b.CancelProbe(t.key)
		}
	default:
		t.report(probe, false)
	}
	return resp, err
}

// report 按这次放行是不是探测记结果。
func (t breakerTransport) report(probe, ok bool) {
	if probe {
		t.b.ReportProbe(t.key, ok)
		return
	}
	t.b.Report(t.key, ok)
}
