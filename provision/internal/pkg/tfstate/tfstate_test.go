package tfstate

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

// fullState 覆盖各种资源形态的一份状态：单实例、count、for_each、嵌套模块、数据源、敏感输出、被替下的旧对象。
const fullState = `{
  "version": 4,
  "terraform_version": "1.13.11",
  "serial": 7,
  "lineage": "5f0c2b1e-4c1f-0f5e-9a55-0f8a3b9f6a11",
  "outputs": {
    "vpc_id": {"value": "vpc-123", "type": "string"},
    "subnets": {"value": ["a", "b"], "type": ["list", "string"]},
    "password": {"value": "s3cret", "type": "string", "sensitive": true}
  },
  "resources": [
    {"mode": "managed", "type": "alicloud_vpc", "name": "main",
     "provider": "provider[\"registry.opentofu.org/aliyun/alicloud\"]",
     "instances": [{"schema_version": 0, "attributes": {"id": "vpc-123", "cidr": "10.0.0.0/8"}}]},
    {"mode": "managed", "type": "alicloud_vswitch", "name": "sw",
     "provider": "provider[\"registry.opentofu.org/aliyun/alicloud\"].west",
     "instances": [
       {"index_key": 0, "attributes": {"id": "vsw-0"},
        "dependencies": ["alicloud_vpc.main", "data.alicloud_zones.all", "alicloud_vpc.main", ""]},
       {"index_key": 1, "attributes": {"id": "vsw-1"}, "dependencies": ["module.net.alicloud_vpc.x", "alicloud_vpc.main"]}]},
    {"mode": "managed", "type": "alicloud_instance", "name": "web",
     "provider": "provider[\"registry.opentofu.org/aliyun/alicloud\"]",
     "instances": [
       {"index_key": "blue", "attributes": {"id": "i-blue"}},
       {"index_key": "a \"quoted\" ${key}", "attributes": {"id": 42}}]},
    {"module": "module.net.module.dns", "mode": "managed", "type": "alicloud_dns_record", "name": "www",
     "provider": "module.net.provider[\"registry.opentofu.org/aliyun/alicloud\"]",
     "instances": [{"attributes": {"id": "rec-1"}}]},
    {"module": "module.net", "mode": "data", "type": "alicloud_zones", "name": "all",
     "provider": "provider[\"registry.opentofu.org/aliyun/alicloud\"]",
     "instances": [{"attributes": {"id": "zones"}}]},
    {"mode": "managed", "type": "terraform_data", "name": "swap",
     "provider": "provider[\"terraform.io/builtin/terraform\"]",
     "instances": [
       {"deposed": "abcd1234", "attributes": {"id": "old"}},
       {"attributes": {"id": "new"}}]},
    {"mode": "managed", "type": "terraform_data", "name": "none",
     "provider": "provider[\"terraform.io/builtin/terraform\"]", "instances": []}
  ]
}`

func TestParseFullState(t *testing.T) {
	st, err := Parse([]byte(fullState))
	if err != nil {
		t.Fatal(err)
	}
	if st.Lineage != "5f0c2b1e-4c1f-0f5e-9a55-0f8a3b9f6a11" || st.Serial != 7 {
		t.Fatalf("lineage / serial = %q / %d", st.Lineage, st.Serial)
	}
	const ali = "registry.opentofu.org/aliyun/alicloud"
	want := []Instance{
		{Address: "alicloud_instance.web[\"a \\\"quoted\\\" $${key}\"]", Type: "alicloud_instance", Provider: ali},
		{Address: `alicloud_instance.web["blue"]`, Type: "alicloud_instance", Provider: ali, ExternalID: "i-blue"},
		{Address: "alicloud_vpc.main", Type: "alicloud_vpc", Provider: ali, ExternalID: "vpc-123"},
		{Address: "alicloud_vswitch.sw[0]", Type: "alicloud_vswitch", Provider: ali, ExternalID: "vsw-0", DependsOn: []string{"alicloud_vpc.main"}},
		{Address: "alicloud_vswitch.sw[1]", Type: "alicloud_vswitch", Provider: ali, ExternalID: "vsw-1", DependsOn: []string{"alicloud_vpc.main", "module.net.alicloud_vpc.x"}},
		{Address: "module.net.module.dns.alicloud_dns_record.www", Type: "alicloud_dns_record", Provider: ali, ExternalID: "rec-1"},
		{Address: "terraform_data.swap", Type: "terraform_data", Provider: "terraform.io/builtin/terraform", ExternalID: "new"},
	}
	if !reflect.DeepEqual(st.Instances, want) {
		t.Fatalf("instances:\n got %+v\nwant %+v", st.Instances, want)
	}
	if got := st.Addresses(); len(got) != len(want) || got[2] != "alicloud_vpc.main" {
		t.Fatalf("addresses = %v", got)
	}
	if len(st.Outputs) != 3 {
		t.Fatalf("outputs = %v", st.Outputs)
	}
	if o := st.Outputs["vpc_id"]; o.Sensitive || string(o.Value) != `"vpc-123"` {
		t.Fatalf("vpc_id = %+v", o)
	}
	if o := st.Outputs["subnets"]; string(o.Value) != `["a", "b"]` {
		t.Fatalf("subnets = %s", o.Value)
	}
	if o := st.Outputs["password"]; !o.Sensitive || o.Value != nil {
		t.Fatalf("sensitive output must carry no value: %+v", o)
	}
}

func TestParseDestroyedState(t *testing.T) {
	st, err := Parse([]byte(`{"version":4,"serial":12,"lineage":"abc","outputs":{},"resources":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Instances) != 0 || len(st.Addresses()) != 0 || st.Serial != 12 {
		t.Fatalf("destroyed state = %+v", st)
	}
}

func TestParseDeposedOnlyKeepsAddress(t *testing.T) {
	st, err := Parse([]byte(`{"version":4,"serial":1,"lineage":"l","resources":[
		{"mode":"managed","type":"t","name":"n","provider":"p","instances":[{"deposed":"x","attributes":{"id":"old"}}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Instances) != 1 || st.Instances[0].Address != "t.n" || st.Instances[0].ExternalID != "old" || st.Instances[0].Provider != "p" {
		t.Fatalf("instances = %+v", st.Instances)
	}
}

func TestParseRejects(t *testing.T) {
	long := strings.Repeat("x", 600)
	cases := map[string]string{
		"not json":         `not json`,
		"array":            `[]`,
		"trailing":         `{"version":4,"serial":1,"lineage":"l"} {}`,
		"no version":       `{"serial":1,"lineage":"l"}`,
		"version 3":        `{"version":3,"serial":1,"lineage":"l"}`,
		"no serial":        `{"version":4,"lineage":"l"}`,
		"negative serial":  `{"version":4,"serial":-1,"lineage":"l"}`,
		"float serial":     `{"version":4,"serial":1.5,"lineage":"l"}`,
		"no lineage":       `{"version":4,"serial":1}`,
		"long lineage":     `{"version":4,"serial":1,"lineage":"` + long + `"}`,
		"nul lineage":      `{"version":4,"serial":1,"lineage":"a\u0000b"}`,
		"no type":          `{"version":4,"serial":1,"lineage":"l","resources":[{"mode":"managed","name":"n","instances":[{}]}]}`,
		"bool index":       `{"version":4,"serial":1,"lineage":"l","resources":[{"mode":"managed","type":"t","name":"n","instances":[{"index_key":true}]}]}`,
		"float index":      `{"version":4,"serial":1,"lineage":"l","resources":[{"mode":"managed","type":"t","name":"n","instances":[{"index_key":1.5}]}]}`,
		"long address":     `{"version":4,"serial":1,"lineage":"l","resources":[{"mode":"managed","type":"t","name":"` + long + `","instances":[{}]}]}`,
		"nul in address":   `{"version":4,"serial":1,"lineage":"l","resources":[{"mode":"managed","type":"t","name":"n","instances":[{"index_key":"a\u0000"}]}]}`,
		"resources object": `{"version":4,"serial":1,"lineage":"l","resources":{}}`,
	}
	for name, raw := range cases {
		if _, err := Parse([]byte(raw)); !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: err = %v, want ErrMalformed", name, err)
		}
	}
}

func TestParseTruncatesDisplayColumns(t *testing.T) {
	long := strings.Repeat("é", 400) // 800 字节
	st, err := Parse([]byte(`{"version":4,"serial":1,"lineage":"l","resources":[
		{"mode":"managed","type":"t","name":"n","provider":"` + long + `","instances":[{"attributes":{"id":"a\u0000b` + long + `"}}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	in := st.Instances[0]
	if len(in.Provider) > 255 || len(in.ExternalID) > 512 || !strings.HasPrefix(in.ExternalID, "abé") {
		t.Fatalf("not truncated / cleaned: provider %d bytes, id %d bytes %q", len(in.Provider), len(in.ExternalID), in.ExternalID[:6])
	}
	for _, s := range []string{in.Provider, in.ExternalID} {
		if strings.ContainsRune(s, '�') {
			t.Fatalf("truncation split a rune: %q", s[len(s)-4:])
		}
	}
}

func TestQuoteKey(t *testing.T) {
	cases := map[string]string{
		"plain":    `"plain"`,
		`a"b\c`:    `"a\"b\\c"`,
		"x\ny\tz":  `"x\ny\tz"`,
		"${a}%{b}": `"$${a}%%{b}"`,
		"$5 100%":  `"$5 100%"`,
		"":         `""`,
	}
	for in, want := range cases {
		if got := quoteKey(in); got != want {
			t.Errorf("quoteKey(%q) = %s, want %s", in, got, want)
		}
	}
}

func TestProviderSource(t *testing.T) {
	cases := map[string]string{
		`provider["registry.opentofu.org/hashicorp/aws"]`:               "registry.opentofu.org/hashicorp/aws",
		`module.a.provider["registry.opentofu.org/hashicorp/aws"].west`: "registry.opentofu.org/hashicorp/aws",
		`provider.aws`: `provider.aws`,
		``:             ``,
	}
	for in, want := range cases {
		if got := providerSource(in); got != want {
			t.Errorf("providerSource(%q) = %q, want %q", in, got, want)
		}
	}
}
