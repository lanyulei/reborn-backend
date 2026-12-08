package cmdbcontract

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
)

func TestDecodeConfig(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		provider string
		raw      string
		ok       bool
	}{
		{"aliyun ok", ProviderAliyun, `{"region_id":"cn-hangzhou","access_key_id":"LTAI"}`, true},
		{"aliyun custom endpoint", ProviderAliyun, `{"region_id":"cn-hangzhou","access_key_id":"LTAI","endpoint":"https://ecs.example.com"}`, true},
		{"aliyun missing region", ProviderAliyun, `{"access_key_id":"LTAI"}`, false},
		{"aliyun secret in config", ProviderAliyun, `{"region_id":"r","access_key_id":"k","access_key_secret":"s"}`, false},
		{"aliyun bad endpoint", ProviderAliyun, `{"region_id":"r","access_key_id":"k","endpoint":"ftp://x"}`, false},
		{"aliyun regions", ProviderAliyun, `{"regions":["cn-hangzhou","cn-beijing"],"access_key_id":"LTAI"}`, true},
		{"aliyun empty regions fall back to region_id", ProviderAliyun, `{"region_id":"cn-hangzhou","regions":[],"access_key_id":"LTAI"}`, true},
		{"aliyun both region_id and regions", ProviderAliyun, `{"region_id":"cn-hangzhou","regions":["cn-beijing"],"access_key_id":"LTAI"}`, false},
		{"aliyun empty regions only", ProviderAliyun, `{"regions":[],"access_key_id":"LTAI"}`, false},
		{"aliyun duplicated region", ProviderAliyun, `{"regions":["cn-hangzhou","cn-hangzhou"],"access_key_id":"LTAI"}`, false},
		{"aliyun blank region in list", ProviderAliyun, `{"regions":["cn-hangzhou",""],"access_key_id":"LTAI"}`, false},
		{"aliyun region with host characters", ProviderAliyun, `{"regions":["evil.example.com/x"],"access_key_id":"LTAI"}`, false},
		{"aliyun uppercase region in list", ProviderAliyun, `{"regions":["CN-Hangzhou"],"access_key_id":"LTAI"}`, false},
		{"tencent ok", ProviderTencent, `{"region":"ap-guangzhou","secret_id":"AKID"}`, true},
		{"tencent regions", ProviderTencent, `{"regions":["ap-guangzhou","ap-shanghai"],"secret_id":"AKID"}`, true},
		{"tencent both", ProviderTencent, `{"region":"ap-guangzhou","regions":["ap-shanghai"],"secret_id":"AKID"}`, false},
		{"tencent missing region", ProviderTencent, `{"secret_id":"AKID"}`, false},
		{"aws ok", ProviderAWS, `{"region":"us-east-1","access_key_id":"AKIA"}`, true},
		{"aws regions", ProviderAWS, `{"regions":["us-east-1","cn-north-1"],"access_key_id":"AKIA"}`, true},
		{"aws both", ProviderAWS, `{"region":"us-east-1","regions":["us-west-2"],"access_key_id":"AKIA"}`, false},
		{"aws missing region", ProviderAWS, `{"access_key_id":"AKIA"}`, false},
		{"vmware ok", ProviderVMware, `{"url":"https://vc.example.com/sdk","username":"admin@vsphere.local","insecure":true}`, true},
		{"vmware embedded creds", ProviderVMware, `{"url":"https://u:p@vc.example.com/sdk","username":"a"}`, false},
		{"vmware missing user", ProviderVMware, `{"url":"https://vc.example.com/sdk"}`, false},
		{"unknown provider", "gcp", `{}`, false},
		{"empty", ProviderAliyun, ``, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := DecodeConfig(tc.provider, []byte(tc.raw))
			if tc.ok && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !tc.ok && !errors.Is(err, ErrConfigInvalid) {
				t.Fatalf("expected ErrConfigInvalid, got %v", err)
			}
		})
	}
}

// 地域列表：多地域优先，否则是单地域；超过上限拒绝；单地域的写法重新编码后与原来逐字节一致
// （core 存库前会重新编码，已有采集源不能因此变样）。
func TestRegionList(t *testing.T) {
	t.Parallel()
	single, err := DecodeConfig(ProviderAliyun, []byte(`{"region_id":"cn-hangzhou","access_key_id":"LTAI"}`))
	if err != nil {
		t.Fatal(err)
	}
	if got := single.(*AliyunConfig).RegionList(); len(got) != 1 || got[0] != "cn-hangzhou" {
		t.Fatalf("single region list = %v", got)
	}
	if raw, _ := json.Marshal(single); string(raw) != `{"region_id":"cn-hangzhou","access_key_id":"LTAI"}` {
		t.Fatalf("single-region config re-encodes to %s", raw)
	}
	multi, err := DecodeConfig(ProviderTencent, []byte(`{"regions":["ap-guangzhou","ap-shanghai"],"secret_id":"AKID"}`))
	if err != nil {
		t.Fatal(err)
	}
	if got := multi.(*TencentConfig).RegionList(); len(got) != 2 || got[0] != "ap-guangzhou" || got[1] != "ap-shanghai" {
		t.Fatalf("multi region list = %v", got)
	}
	if raw, _ := json.Marshal(multi); string(raw) != `{"regions":["ap-guangzhou","ap-shanghai"],"secret_id":"AKID"}` {
		t.Fatalf("multi-region config re-encodes to %s", raw)
	}
	many := make([]string, 0, MaxRegions+1)
	for i := 0; i <= MaxRegions; i++ {
		many = append(many, fmt.Sprintf("r-%d", i))
	}
	raw, _ := json.Marshal(AWSConfig{Regions: many, AccessKeyID: "AKIA"})
	if _, err := DecodeConfig(ProviderAWS, raw); !errors.Is(err, ErrConfigInvalid) {
		t.Fatalf("over the region limit: err = %v", err)
	}
	if _, err := DecodeConfig(ProviderAWS, mustJSON(t, AWSConfig{Regions: many[:MaxRegions], AccessKeyID: "AKIA"})); err != nil {
		t.Fatalf("at the region limit: %v", err)
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestSourceOf(t *testing.T) {
	t.Parallel()
	if s := SourceOf("abc"); s != "sync:abc" || !IsSyncSource(s) || IsSyncSource(SourceManual) {
		t.Fatalf("source helpers broken: %q", s)
	}
	if len(ProviderModels(ProviderVMware)) != 2 || ProviderModels("x") != nil {
		t.Fatal("ProviderModels mapping broken")
	}
}
