//go:build integration

package data

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// fakeMetrics 内存里的主机利用率；err 非空时查询失败。记下最近一次的表达式与标签。
type fakeMetrics struct {
	values    map[string]float64
	truncated bool
	err       error
	calls     int
	lastExpr  string
	lastLabel string
}

func (m *fakeMetrics) ByHost(_ context.Context, _, expr, label string) (map[string]float64, bool, error) {
	m.calls++
	m.lastExpr, m.lastLabel = expr, label
	if m.err != nil {
		return nil, false, m.err
	}
	out := make(map[string]float64, len(m.values))
	for k, v := range m.values {
		out[k] = v
	}
	return out, m.truncated, nil
}

// 低利用率的云主机：设置校验 → 扫描时按 IP 对上指标 → 列表带使用率 → 监控失败不误解决 → 利用率恢复后自动解决。
func TestIntegration_CostAdvisorUtilization(t *testing.T) {
	e := newCostEnv(t)
	ctx := context.Background()
	reset := func() {
		for _, stmt := range []string{
			"DELETE FROM cost_finding",
			`UPDATE cost_advisor_setting SET expire_days = '{30,7,1}', idle_days = 7, kinds = '{1,2,3,4}', notify = true,
			   notify_user_ids = '{}', util_datasource_id = NULL, util_cpu_percent = 10, util_days = 7, util_expr = '',
			   util_label = 'instance', last_digest_day = NULL, last_scan_time = NULL`,
		} {
			if _, err := e.d.Pool.Exec(ctx, stmt); err != nil {
				t.Fatalf("reset advisor tables: %v", err)
			}
		}
	}
	reset()
	t.Cleanup(reset)

	assets := &fakeAssets{}
	metrics := &fakeMetrics{values: map[string]float64{"10.0.0.6": 3.5, "10.0.0.7": 45}}
	uc, err := biz.NewAdvisorUsecase(biz.AdvisorDeps{
		Advisor: NewAdvisorRepo(e.d), Assets: assets, Metrics: metrics, Perms: fakePerms{admin: e.admin}, Depts: &e.depts,
		Notifier: e.notifier, Txs: basedata.NewTxManager(e.d), Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	ciQuiet, ciBusy, ciStopped := itID(t), itID(t), itID(t)
	assets.list = []biz.CloudAsset{
		{CIID: ciQuiet, Model: cmdbcontract.ModelCloudHost, Name: "quiet", ExternalID: "i-q", State: "Running", ChargeType: "postpaid", Synced: true, IPs: []string{"10.0.0.6", "203.0.113.6"}},
		{CIID: ciBusy, Model: cmdbcontract.ModelCloudHost, Name: "busy", ExternalID: "i-b", State: "RUNNING", ChargeType: "postpaid", Synced: true, IPs: []string{"10.0.0.7"}},
		// 已停机的主机不看利用率（它是「已停机」那一类）。
		{CIID: ciStopped, Model: cmdbcontract.ModelCloudHost, Name: "off", ExternalID: "i-s", State: "Stopped", ChargeType: "postpaid", Synced: true, IPs: []string{"10.0.0.6"}},
	}

	// 没选数据源：不识别；启用了类型却没选数据源保存不了。
	if n, err := uc.Scan(ctx); err != nil || n != 1 || metrics.calls != 0 {
		t.Fatalf("Scan() without a datasource = %d, %v (metric calls %d); want 1 (the stopped host) and no metric query", n, err, metrics.calls)
	}
	setting, err := uc.Setting(ctx)
	if err != nil {
		t.Fatal(err)
	}
	in := *setting
	in.Kinds, in.IdleDays = append(append([]int32(nil), setting.Kinds...), biz.FindingLowUtilHost), 0
	if _, err := uc.UpdateSetting(ctx, e.admin, &in); !errors.Is(err, biz.ErrInvalidArgument) {
		t.Fatalf("UpdateSetting(kind 5 without a datasource): error = %v, want ErrInvalidArgument", err)
	}
	in.UtilDatasourceID, in.UtilCPUPercent, in.UtilDays, in.UtilLabel = itID(t), 10, 3, ""
	updated, err := uc.UpdateSetting(ctx, e.admin, &in)
	if err != nil || updated.UtilDatasourceID != in.UtilDatasourceID || updated.UtilLabel != biz.DefaultUtilLabel || updated.UtilDays != 3 {
		t.Fatalf("UpdateSetting() = %+v, %v", updated, err)
	}

	// 扫描：quiet 的 CPU 3.5% 低于 10% → 低利用率；busy 45% 不算；停机的仍是「已停机」。
	if n, err := uc.Scan(ctx); err != nil || n != 2 {
		t.Fatalf("Scan() = %d, %v; want 2 findings", n, err)
	}
	if metrics.calls != 1 || !strings.Contains(metrics.lastExpr, "[3d]") || metrics.lastLabel != "instance" {
		t.Errorf("metric query: calls %d, expr %q, label %q", metrics.calls, metrics.lastExpr, metrics.lastLabel)
	}
	list, total, err := uc.List(ctx, e.admin, biz.CategoryIdle, biz.FindingLowUtilHost, 0, "", "", 1, 10)
	if err != nil || total != 1 || len(list) != 1 || list[0].CIID != ciQuiet || list[0].UtilPercent == nil || *list[0].UtilPercent != 3.5 {
		t.Fatalf("List(low utilization) = %d, %+v, %v", total, list, err)
	}
	sum, err := uc.Summary(ctx, e.admin)
	if err != nil || sum.Idle != 2 || sum.IdleKinds[biz.FindingLowUtilHost] != 1 || sum.IdleKinds[biz.FindingStoppedHost] != 1 {
		t.Errorf("Summary() = %+v, %v; want 2 idle (1 low-util + 1 stopped)", sum, err)
	}

	// 监控查询失败：这一轮不判断低利用率，已有的条目不被标成已解决；其它类型照常。
	metrics.err = errors.New("prometheus down")
	if _, err := uc.Scan(ctx); err != nil {
		t.Fatalf("Scan() with a failing datasource: %v", err)
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_finding WHERE kind = 5 AND status = 1 AND ci_id = $1", ciQuiet); n != 1 {
		t.Errorf("low-utilization finding after a failed metric query: open rows = %d, want 1 (kept)", n)
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_finding WHERE kind = 4 AND status = 1 AND ci_id = $1", ciStopped); n != 1 {
		t.Errorf("stopped-host finding after a failed metric query: open rows = %d, want 1", n)
	}

	// 利用率回升：下一轮解决；主机换成停机也不再算低利用率。
	metrics.err, metrics.values["10.0.0.6"] = nil, 60
	if _, err := uc.Scan(ctx); err != nil {
		t.Fatal(err)
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_finding WHERE kind = 5 AND status = 3 AND ci_id = $1", ciQuiet); n != 1 {
		t.Errorf("low-utilization finding after recovery: resolved rows = %d, want 1", n)
	}
	// 关掉类型：列表与汇总立即不再显示（条目仍在，等下一轮扫描解决）。
	metrics.values["10.0.0.6"] = 2
	if _, err := uc.Scan(ctx); err != nil {
		t.Fatal(err)
	}
	setting, _ = uc.Setting(ctx)
	off := *setting
	off.Kinds = []int32{biz.FindingExpiring, biz.FindingStoppedHost}
	if _, err := uc.UpdateSetting(ctx, e.admin, &off); err != nil {
		t.Fatal(err)
	}
	if _, total, err := uc.List(ctx, e.admin, biz.CategoryIdle, biz.FindingLowUtilHost, 0, "", "", 1, 10); err != nil || total != 0 {
		t.Errorf("List(low utilization, kind disabled) = %d, %v; want 0", total, err)
	}
}
