package biz

import (
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// 低利用率只看运行中、采集够新的云主机，按 IP 对上指标；对上多个 IP 取最高的。
func TestHostUtil(t *testing.T) {
	t.Parallel()
	values := map[string]float64{"10.0.0.6": 3.5, "203.0.113.9": 12, "10.0.0.7": 80}
	cases := []struct {
		name   string
		asset  CloudAsset
		want   float64
		wantOK bool
	}{
		{"running host by private ip", CloudAsset{Model: cmdbcontract.ModelCloudHost, State: "Running", Synced: true, IPs: []string{"10.0.0.6"}}, 3.5, true},
		{"highest of several ips", CloudAsset{Model: cmdbcontract.ModelCloudHost, State: "ACTIVE", Synced: true, IPs: []string{"10.0.0.6", "203.0.113.9"}}, 12, true},
		{"stopped host", CloudAsset{Model: cmdbcontract.ModelCloudHost, State: "Stopped", Synced: true, IPs: []string{"10.0.0.6"}}, 0, false},
		{"not synced", CloudAsset{Model: cmdbcontract.ModelCloudHost, State: "Running", Synced: false, IPs: []string{"10.0.0.6"}}, 0, false},
		{"not a host", CloudAsset{Model: cmdbcontract.ModelCloudDatabase, State: "Running", Synced: true, IPs: []string{"10.0.0.6"}}, 0, false},
		{"no series", CloudAsset{Model: cmdbcontract.ModelCloudHost, State: "Running", Synced: true, IPs: []string{"10.0.0.99"}}, 0, false},
		{"no ips", CloudAsset{Model: cmdbcontract.ModelCloudHost, State: "Running", Synced: true}, 0, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			got, ok := hostUtil(c.asset, values)
			if ok != c.wantOK || got != c.want {
				t.Errorf("hostUtil() = %v, %v; want %v, %v", got, ok, c.want, c.wantOK)
			}
		})
	}
}

// 设置校验：阈值与天数的范围、标签名的写法、启用了类型就得选数据源；表达式空用内置的并替换天数。
func TestValidateUtil(t *testing.T) {
	t.Parallel()
	good := AdvisorSetting{UtilCPUPercent: 10, UtilDays: 7, Kinds: []int32{FindingLowUtilHost}, UtilDatasourceID: "ds"}
	if err := validateUtil(&good); err != nil || good.UtilLabel != DefaultUtilLabel {
		t.Fatalf("validateUtil(good) = %v, label %q", err, good.UtilLabel)
	}
	if got := good.utilExpr(); !strings.Contains(got, "[7d]") || strings.Contains(got, "{days}") {
		t.Errorf("utilExpr() = %q, want the built-in expression with 7d", got)
	}
	custom := good
	custom.UtilExpr = "my_cpu_percent{window=\"{days}d\"}"
	if got := custom.utilExpr(); got != "my_cpu_percent{window=\"7d\"}" {
		t.Errorf("utilExpr(custom) = %q", got)
	}
	if !good.utilEnabled() {
		t.Error("utilEnabled() = false with kind 5 and a datasource")
	}
	off := good
	off.Kinds = []int32{FindingExpiring}
	if off.utilEnabled() {
		t.Error("utilEnabled() = true without kind 5")
	}
	for name, bad := range map[string]AdvisorSetting{
		"percent 0":      {UtilCPUPercent: 0, UtilDays: 7},
		"percent 101":    {UtilCPUPercent: 101, UtilDays: 7},
		"days 0":         {UtilCPUPercent: 10, UtilDays: 0},
		"days 31":        {UtilCPUPercent: 10, UtilDays: 31},
		"bad label":      {UtilCPUPercent: 10, UtilDays: 7, UtilLabel: "a-b"},
		"long expr":      {UtilCPUPercent: 10, UtilDays: 7, UtilExpr: strings.Repeat("x", maxUtilExprLen+1)},
		"kind 5 no ds":   {UtilCPUPercent: 10, UtilDays: 7, Kinds: []int32{FindingLowUtilHost}},
		"kind 5 no ds 2": {UtilCPUPercent: 10, UtilDays: 7, Kinds: []int32{FindingExpiring, FindingLowUtilHost}, UtilDatasourceID: ""},
	} {
		s := bad
		if err := validateUtil(&s); err == nil {
			t.Errorf("validateUtil(%s) = nil, want an error", name)
		}
	}
}
