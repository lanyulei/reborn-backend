package cmdbcontract

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// 要采集的资源类型：不配置等于只采云主机（沿用至今的行为，配置重新编码后逐字节不变）；只能选该提供方
// 能采集的类型，不得重复；VMware 没有这一项。
func TestResources(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		provider string
		raw      string
		want     []string // nil = 配置应被拒绝
	}{
		{"aliyun default", ProviderAliyun, `{"region_id":"cn-hangzhou","access_key_id":"k"}`, []string{ModelCloudHost}},
		{"aliyun empty list is default", ProviderAliyun, `{"region_id":"cn-hangzhou","resources":[],"access_key_id":"k"}`, []string{ModelCloudHost}},
		{"aliyun several, order kept", ProviderAliyun, `{"region_id":"cn-hangzhou","resources":["cloud_database","cloud_host"],"access_key_id":"k"}`, []string{ModelCloudDatabase, ModelCloudHost}},
		{"aliyun without hosts", ProviderAliyun, `{"regions":["cn-hangzhou","cn-beijing"],"resources":["cloud_vpc","cloud_subnet","cloud_disk"],"access_key_id":"k"}`, []string{ModelCloudVPC, ModelCloudSubnet, ModelCloudDisk}},
		{"tencent several", ProviderTencent, `{"region":"ap-guangzhou","resources":["cloud_host","cloud_disk"],"secret_id":"k"}`, []string{ModelCloudHost, ModelCloudDisk}},
		{"aws several", ProviderAWS, `{"region":"us-east-1","resources":["cloud_database"],"access_key_id":"k"}`, []string{ModelCloudDatabase}},
		{"unknown type", ProviderAliyun, `{"region_id":"cn-hangzhou","resources":["cloud_bucket"],"access_key_id":"k"}`, nil},
		{"type of another provider", ProviderAWS, `{"region":"us-east-1","resources":["virtual_machine"],"access_key_id":"k"}`, nil},
		{"duplicated", ProviderTencent, `{"region":"ap-guangzhou","resources":["cloud_host","cloud_host"],"secret_id":"k"}`, nil},
		{"blank entry", ProviderAliyun, `{"region_id":"cn-hangzhou","resources":[""],"access_key_id":"k"}`, nil},
		{"vmware has no resources", ProviderVMware, `{"url":"https://vc.example.com/sdk","username":"u","resources":["virtual_machine"]}`, nil},
	}
	for _, tc := range cases {
		_, err := DecodeConfig(tc.provider, []byte(tc.raw))
		if (err == nil) != (tc.want != nil) {
			t.Errorf("%s: DecodeConfig() error = %v, want ok = %v", tc.name, err, tc.want != nil)
			continue
		}
		if got := SourceModels(tc.provider, []byte(tc.raw)); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: SourceModels() = %v, want %v", tc.name, got, tc.want)
		}
	}
	if got := SourceModels(ProviderVMware, []byte(`{"url":"https://vc.example.com/sdk","username":"u"}`)); !reflect.DeepEqual(got, []string{ModelPhysicalServer, ModelVirtualMachine}) {
		t.Errorf("SourceModels(vmware) = %v", got)
	}
	if got := SourceModels("some-plugin", []byte(`{}`)); got != nil {
		t.Errorf("SourceModels(plugin) = %v, want nil", got)
	}
}

// 没有选资源类型的配置（存量采集源）解码再编码后内容不变：core 保存采集源时会重新编码配置。
func TestResources_LegacyConfigRoundTrips(t *testing.T) {
	t.Parallel()
	for provider, raw := range map[string]string{
		ProviderAliyun:  `{"region_id":"cn-hangzhou","access_key_id":"k","field_map":{"cpu_cores":"cpu"}}`,
		ProviderTencent: `{"regions":["ap-guangzhou","ap-beijing"],"secret_id":"k"}`,
		ProviderAWS:     `{"region":"us-east-1","access_key_id":"k","endpoint":"http://localstack:4566"}`,
	} {
		cfg, err := DecodeConfig(provider, []byte(raw))
		if err != nil {
			t.Fatalf("%s: %v", provider, err)
		}
		out, err := json.Marshal(cfg)
		if err != nil {
			t.Fatalf("%s: %v", provider, err)
		}
		if string(out) != raw {
			t.Errorf("%s: re-encoded config = %s, want %s", provider, out, raw)
		}
	}
}

// 字段映射的键可以带资源类型前缀：前缀必须是该提供方能采集的类型。
func TestFieldMapValidation(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		provider string
		raw      string
		ok       bool
	}{
		{"plain", ProviderAliyun, `{"region_id":"r","access_key_id":"k","field_map":{"cpu_cores":"cpu"}}`, true},
		{"scoped", ProviderAliyun, `{"region_id":"r","access_key_id":"k","field_map":{"cloud_database.instance_type":"spec","instance_type":"flavor"}}`, true},
		{"scoped to a type that is not selected", ProviderAliyun, `{"region_id":"r","access_key_id":"k","field_map":{"cloud_disk.size_gb":"capacity"}}`, true},
		{"scoped vmware", ProviderVMware, `{"url":"https://vc.example.com/sdk","username":"u","field_map":{"virtual_machine.vcpu":"cpu"}}`, true},
		{"unknown type prefix", ProviderAliyun, `{"region_id":"r","access_key_id":"k","field_map":{"cloud_databse.instance_type":"spec"}}`, false},
		{"type of another provider", ProviderAWS, `{"region":"r","access_key_id":"k","field_map":{"virtual_machine.vcpu":"cpu"}}`, false},
		{"two dots", ProviderAliyun, `{"region_id":"r","access_key_id":"k","field_map":{"cloud_host.a.b":"c"}}`, false},
		{"empty attr after prefix", ProviderAliyun, `{"region_id":"r","access_key_id":"k","field_map":{"cloud_host.":"c"}}`, false},
		{"dotted value", ProviderAliyun, `{"region_id":"r","access_key_id":"k","field_map":{"cpu_cores":"cloud_host.cpu"}}`, false},
		{"uppercase key", ProviderAliyun, `{"region_id":"r","access_key_id":"k","field_map":{"CPU":"cpu"}}`, false},
	}
	for _, tc := range cases {
		if _, err := DecodeConfig(tc.provider, []byte(tc.raw)); (err == nil) != tc.ok {
			t.Errorf("%s: DecodeConfig() error = %v, want ok = %v", tc.name, err, tc.ok)
		}
	}
}

// 按类型取字段映射：不带前缀的对所有类型生效；带前缀的只对该类型生效，并盖过同名的不带前缀的写法。
func TestFieldMapFor(t *testing.T) {
	t.Parallel()
	m := map[string]string{
		"instance_type":                "flavor",
		"zone":                         "az",
		"cloud_database.instance_type": "db_class",
		"cloud_disk.size_gb":           "capacity",
	}
	for model, want := range map[string]map[string]string{
		ModelCloudHost:     {"instance_type": "flavor", "zone": "az"},
		ModelCloudDatabase: {"instance_type": "db_class", "zone": "az"},
		ModelCloudDisk:     {"instance_type": "flavor", "zone": "az", "size_gb": "capacity"},
	} {
		if got := FieldMapFor(m, model); !reflect.DeepEqual(got, want) {
			t.Errorf("FieldMapFor(%s) = %v, want %v", model, got, want)
		}
	}
	if got := FieldMapFor(nil, ModelCloudHost); got != nil {
		t.Errorf("FieldMapFor(nil) = %v", got)
	}
}

// 通用云配置（华为云 / 百度智能云 / 金山云 / 天翼云 / 移动云 / 火山引擎）：六家共用一种结构。
func TestCloudConfig(t *testing.T) {
	t.Parallel()
	cloud := []string{ProviderHuawei, ProviderBaidu, ProviderKsyun, ProviderCtyun, ProviderEcloud, ProviderVolcengine}
	for _, p := range cloud {
		if !slices.Contains(Providers(), p) {
			t.Errorf("Providers() misses %s", p)
		}
		raw := []byte(`{"regions":["cn-north-4","CIDC-RP-25"],"resources":["cloud_disk","cloud_host"],"access_key_id":"ak","field_map":{"cloud_disk.size_gb":"capacity"}}`)
		cfg, err := DecodeConfig(p, raw)
		if err != nil {
			t.Fatalf("DecodeConfig(%s) error = %v", p, err)
		}
		c, ok := cfg.(*CloudConfig)
		if !ok {
			t.Fatalf("DecodeConfig(%s) = %T, want *CloudConfig", p, cfg)
		}
		if got := c.RegionList(); !slices.Equal(got, []string{"cn-north-4", "CIDC-RP-25"}) {
			t.Errorf("%s: RegionList() = %v", p, got)
		}
		if got := SourceModels(p, raw); !slices.Equal(got, []string{ModelCloudDisk, ModelCloudHost}) {
			t.Errorf("%s: SourceModels() = %v", p, got)
		}
		if got := FieldMapOf(p, raw); got["cloud_disk.size_gb"] != "capacity" {
			t.Errorf("%s: FieldMapOf() = %v", p, got)
		}
		// 不选资源类型时只采云主机。
		if got := SourceModels(p, []byte(`{"regions":["r1"],"access_key_id":"ak"}`)); !slices.Equal(got, []string{ModelCloudHost}) {
			t.Errorf("%s: default SourceModels() = %v", p, got)
		}
	}
	for name, raw := range map[string]string{
		"no regions":               `{"access_key_id":"ak"}`,
		"empty regions":            `{"regions":[],"access_key_id":"ak"}`,
		"legacy single key":        `{"region":"cn-north-4","access_key_id":"ak"}`,
		"bad region":               `{"regions":["cn north"],"access_key_id":"ak"}`,
		"region with a dot":        `{"regions":["a.b"],"access_key_id":"ak"}`,
		"duplicated region":        `{"regions":["bj","bj"],"access_key_id":"ak"}`,
		"no access key":            `{"regions":["bj"]}`,
		"bad endpoint":             `{"regions":["bj"],"access_key_id":"ak","endpoint":"ftp://x"}`,
		"endpoint with query":      `{"regions":["bj"],"access_key_id":"ak","endpoint":"https://x.example/api?a=1"}`,
		"endpoint with fragment":   `{"regions":["bj"],"access_key_id":"ak","endpoint":"https://x.example/#f"}`,
		"region differing in case": `{"regions":["bj","BJ"],"access_key_id":"ak"}`,
		"access key with a space":  `{"regions":["bj"],"access_key_id":"ak "}`,
		"unknown resource":         `{"regions":["bj"],"access_key_id":"ak","resources":["physical_server"]}`,
		"bad field map":            `{"regions":["bj"],"access_key_id":"ak","field_map":{"physical_server.a":"b"}}`,
		"unknown key":              `{"regions":["bj"],"access_key_id":"ak","project_id":"p"}`,
		"too many regions":         `{"regions":["` + strings.Join(manyRegions(MaxRegions+1), `","`) + `"],"access_key_id":"ak"}`,
	} {
		if _, err := DecodeConfig(ProviderHuawei, []byte(raw)); !errors.Is(err, ErrConfigInvalid) {
			t.Errorf("%s: DecodeConfig() error = %v, want ErrConfigInvalid", name, err)
		}
	}
	// 百度智能云：自定义接入地址只能配一个地域（接口不带地域参数）；其它厂商不受限。
	multi := []byte(`{"regions":["bj","gz"],"access_key_id":"ak","endpoint":"https://proxy.example"}`)
	if _, err := DecodeConfig(ProviderBaidu, multi); !errors.Is(err, ErrConfigInvalid) {
		t.Errorf("baidu endpoint with two regions: error = %v, want ErrConfigInvalid", err)
	}
	if _, err := DecodeConfig(ProviderBaidu, []byte(`{"regions":["bj"],"access_key_id":"ak","endpoint":"https://proxy.example"}`)); err != nil {
		t.Errorf("baidu endpoint with one region: error = %v", err)
	}
	if _, err := DecodeConfig(ProviderKsyun, multi); err != nil {
		t.Errorf("ksyun endpoint with two regions: error = %v", err)
	}
	// 既有三朵云的地域格式不因此放宽（仍然只有小写）。
	if _, err := DecodeConfig(ProviderAliyun, []byte(`{"regions":["CN-Hangzhou"],"access_key_id":"ak"}`)); !errors.Is(err, ErrConfigInvalid) {
		t.Errorf("aliyun uppercase region: error = %v, want ErrConfigInvalid", err)
	}
}

func manyRegions(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = "r" + strconv.Itoa(i)
	}
	return out
}
