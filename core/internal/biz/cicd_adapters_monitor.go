package biz

import (
	"context"
	"slices"
	"strings"
	"time"

	bizcicd "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
)

// cicd → monitor：发布 / 回滚作为变更标注进告警时间线（§9）。monitor 定义窄接口 ChangeMarks，这里用 cicd 的
// 变更事件源实现；monitor 不感知 cicd。

// cicdChangeMarks implements bizmonitor.ChangeMarks。
type cicdChangeMarks struct {
	feed *bizcicd.ChangeFeedUsecase
}

// List implements bizmonitor.ChangeMarks.
func (s cicdChangeMarks) List(ctx context.Context, from, to time.Time, limit int) ([]bizmonitor.ChangeMark, error) {
	items, err := s.feed.Window(ctx, from, to, limit)
	if err != nil {
		return nil, err
	}
	// 全部项目可见（运维视角），所以只放应用 / 环境 / 版本名与链接，不带镜像、配置等发布细节。
	out := make([]bizmonitor.ChangeMark, 0, len(items))
	for _, r := range items {
		kind, verb := "release", "发布"
		if r.Kind == cc.ReleaseRollback {
			kind, verb = "rollback", "回滚"
		}
		out = append(out, bizmonitor.ChangeMark{
			Time: r.CreateTime, Kind: kind, Source: "cicd", Summary: verb + "：" + r.AppName + " → " + r.EnvName + " " + r.VersionName,
			URL: "/cicd/release/" + r.ID, OperatorID: r.Actor, OperatorName: r.ActorName,
		})
	}
	return out, nil
}

// NewMonitorChangeMarks 装配监控告警时间线的变更标注来源（目前只有 cicd 的发布记录；别的域要进时间线在此追加）。
func NewMonitorChangeMarks(feed *bizcicd.ChangeFeedUsecase) []bizmonitor.ChangeMarks {
	return []bizmonitor.ChangeMarks{cicdChangeMarks{feed: feed}}
}

// ---------------------------------------------------------------------------
// monitor → cicd：发布后自动回滚的告警观察窗（只读）
// ---------------------------------------------------------------------------

const (
	// cicdAlertScan 每个线索每页读取的告警数；cicdAlertPages 每个线索至多翻几页（共享命名空间里别的应用的告警
	// 再多，本应用的那条也不会被截掉；上限只防极端情况下无界地读）；cicdAlertNamespaces 至多查几个命名空间
	// （环境的目标数上限）。
	cicdAlertScan       = 200
	cicdAlertPages      = 10
	cicdAlertNamespaces = 10
)

// cicdAlertSeverities 只有严重 / 致命的告警才触发自动回滚。
var cicdAlertSeverities = []int32{mc.SeverityCritical, mc.SeverityFatal}

// cicdWorkloadLabels 告警标签里可能带工作负载名的键（kube-state-metrics / 常见导出器的标签，以及规则自己附加的 app / service）。
var cicdWorkloadLabels = []string{"deployment", "statefulset", "daemonset", "rollout", "workload", "app", "service", "container", "job_name"}

// cicdAlertProbe implements bizcicd.AlertProbe。归属口径见 cicdAlertMatches（监控告警与应用之间没有外键，只能靠标签）。
//
// 只看「告警中、未屏蔽、未被抑制、级别严重及以上、首次触发不早于 since」的事件，并排除发布前就已存在的问题
// （AlertFilter.NewSince：同指纹的上一条事件在 since 之前触发、之后才被关闭 / 恢复——手动关闭、停用再启用规则
// 后引擎重建的事件，首次触发时间虽新，却不是这次发布带来的）。两类线索都走 labels 的 GIN 索引（@>），
// 按 (首次触发时间, ID) 游标翻页读完（有页数上限），归属判定在全部结果上做。
type cicdAlertProbe struct {
	alerts bizmonitor.AlertRepo
}

// NewCicdAlertProbe 装配自动回滚的告警查询（monitor 域的告警读仓储）。
func NewCicdAlertProbe(alerts bizmonitor.AlertRepo) bizcicd.AlertProbe {
	return cicdAlertProbe{alerts: alerts}
}

// FiringSince implements bizcicd.AlertProbe.
func (p cicdAlertProbe) FiringSince(ctx context.Context, ref bizcicd.AlertAppRef, since time.Time) (int, string, error) {
	unmuted, uninhibited := false, false
	matched := map[string]*bizmonitor.Alert{}
	scan := func(labels map[string]string) error {
		cursor := &bizmonitor.AlertCursor{FirstFireTime: since}
		for range cicdAlertPages {
			items, err := p.alerts.Scan(ctx, bizmonitor.AlertFilter{
				Groups: bizmonitor.GroupFilter{All: true}, Statuses: []int32{mc.AlertFiring}, Severities: cicdAlertSeverities,
				Muted: &unmuted, Inhibited: &uninhibited, Labels: labels, FireStart: &since, NewSince: &since, FireAfter: cursor,
			}, cicdAlertScan)
			if err != nil {
				return err
			}
			for _, a := range items {
				if cicdAlertMatches(a.Labels, ref) {
					matched[a.ID] = a
				}
			}
			if len(items) < cicdAlertScan {
				break
			}
			last := items[len(items)-1]
			cursor = &bizmonitor.AlertCursor{FirstFireTime: last.FirstFireTime, ID: last.ID}
		}
		return nil
	}
	var namespaces []string
	for _, t := range ref.Targets {
		if t.Namespace != "" && !slices.Contains(namespaces, t.Namespace) && len(namespaces) < cicdAlertNamespaces {
			namespaces = append(namespaces, t.Namespace)
		}
	}
	for _, ns := range namespaces {
		if err := scan(map[string]string{"namespace": ns}); err != nil {
			return 0, "", err
		}
	}
	if ref.App != "" {
		if err := scan(map[string]string{"app": ref.App}); err != nil {
			return 0, "", err
		}
	}
	var top *bizmonitor.Alert
	for _, a := range matched {
		if top == nil || a.Severity > top.Severity || (a.Severity == top.Severity && a.FirstFireTime.Before(top.FirstFireTime)) {
			top = a
		}
	}
	if top == nil {
		return 0, "", nil
	}
	return len(matched), top.RuleName, nil
}

// cicdAlertMatches 告警（按标签）是否归属这次发布：
//   - 带 namespace 标签：须是发布某个目标的命名空间，且某个工作负载类标签等于工作负载名（或 pod 标签以「工作负载名-」
//     开头），或 app 标签等于应用名；
//   - 不带 namespace：须同时带 app=<应用名> 与等于环境名的 env / environment 标签（只有 app 一个标签不算：别的
//     项目、别的环境里同名的应用太常见）。
//
// 两种情况下，告警带集群标签时都须与该目标的集群对上（见 cicdAlertOnCluster）：同名的命名空间 + 工作负载常同时
// 存在于预发与生产两个集群，不能互相触发。
func cicdAlertMatches(l map[string]string, ref bizcicd.AlertAppRef) bool {
	onTarget := func(ns string) bool {
		return slices.ContainsFunc(ref.Targets, func(t bizcicd.AlertTargetRef) bool {
			return (ns == "" || t.Namespace == ns) && cicdAlertOnCluster(l, t)
		})
	}
	app := ref.App != "" && l["app"] == ref.App
	if ns := l["namespace"]; ns != "" {
		return onTarget(ns) && (app || cicdAlertOnWorkload(l, ref.Workloads))
	}
	env := l["env"]
	if env == "" {
		env = l["environment"]
	}
	return app && env != "" && env == ref.Env && onTarget("")
}

// cicdAlertOnCluster 告警的集群标签与目标的集群是否相符。平台自己的口径是指标标签 cluster = 集群名
// （biz/k8s/metrics.go）；也认 cluster_name，以及取值为集群 ID 的 cluster / cluster_id。告警不带任何集群标签、
// 或目标没有集群信息时无从比较，视为相符。
func cicdAlertOnCluster(l map[string]string, t bizcicd.AlertTargetRef) bool {
	if t.ClusterID == "" && t.ClusterName == "" {
		return true
	}
	labelled := false
	for _, k := range []string{"cluster", "cluster_name", "cluster_id"} {
		v := l[k]
		if v == "" {
			continue
		}
		if v == t.ClusterID || v == t.ClusterName {
			return true
		}
		labelled = true
	}
	return !labelled
}

// cicdAlertOnWorkload 告警标签是否指向这些工作负载之一。
func cicdAlertOnWorkload(labels map[string]string, workloads []string) bool {
	for _, w := range workloads {
		for _, k := range cicdWorkloadLabels {
			if labels[k] == w {
				return true
			}
		}
		if strings.HasPrefix(labels["pod"], w+"-") {
			return true
		}
	}
	return false
}
