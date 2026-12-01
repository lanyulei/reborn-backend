package cmdbcontract

import (
	"errors"
	"strings"
	"testing"
)

func TestIsBuiltinProvider(t *testing.T) {
	for _, p := range Providers() {
		if !IsBuiltinProvider(p) {
			t.Errorf("%s must be builtin", p)
		}
	}
	if IsBuiltinProvider("huawei_cloud") || IsBuiltinProvider("") {
		t.Error("non-builtin provider reported as builtin")
	}
}

func TestValidatePluginConfig(t *testing.T) {
	got, err := ValidatePluginConfig([]byte(" { \"region\" : \"cn-north-4\",\n \"nested\": {\"a\": [1, 2]} } "))
	if err != nil || string(got) != `{"region":"cn-north-4","nested":{"a":[1,2]}}` {
		t.Fatalf("compact = %q, %v", got, err)
	}
	if got, err := ValidatePluginConfig([]byte(`{}`)); err != nil || string(got) != `{}` {
		t.Fatalf("empty object = %q, %v", got, err)
	}
	for name, raw := range map[string]string{
		"empty": "", "null": "null", "array": "[1]", "string": `"x"`, "truncated": `{"a":`, "trailing": `{} {}`,
		"too large": `{"a":"` + strings.Repeat("x", PluginConfigMaxBytes) + `"}`,
	} {
		if _, err := ValidatePluginConfig([]byte(raw)); !errors.Is(err, ErrConfigInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestPluginResourceValidate(t *testing.T) {
	ok := PluginResource{
		ModelCode: ModelCloudHost, ExternalID: "i-001", Name: "web",
		Relations: []StagingRelation{{Type: "runs_on", Direction: DirectionOutgoing, PeerModel: ModelCloudHost, PeerExternalID: "i-002"}},
	}
	if err := ok.Validate(); err != nil {
		t.Fatal(err)
	}
	long := strings.Repeat("长", PluginExternalIDMaxLen) // 按字符数算，不是字节数
	if err := (&PluginResource{ExternalID: long, Name: long}).Validate(); err != nil {
		t.Fatalf("at the limit: %v", err)
	}
	attrs := make(map[string]any, PluginMaxAttrs+1)
	for i := range PluginMaxAttrs + 1 {
		attrs[strings.Repeat("k", i+1)] = i
	}
	for name, r := range map[string]PluginResource{
		"empty id":           {},
		"padded id":          {ExternalID: " i-1"},
		"long id":            {ExternalID: long + "x"},
		"long name":          {ExternalID: "a", Name: long + "x"},
		"too many attrs":     {ExternalID: "a", Attrs: attrs},
		"too many relations": {ExternalID: "a", Relations: make([]StagingRelation, PluginMaxRelations+1)},
		"relation no peer":   {ExternalID: "a", Relations: []StagingRelation{{Type: "t", Direction: DirectionOutgoing, PeerModel: "m"}}},
		"relation direction": {ExternalID: "a", Relations: []StagingRelation{{Type: "t", Direction: "sideways", PeerModel: "m", PeerExternalID: "b"}}},
	} {
		if err := r.Validate(); err == nil {
			t.Errorf("%s: must be invalid", name)
		} else if len(err.Error()) > 400 {
			t.Errorf("%s: error message carries %d bytes of plugin-supplied text", name, len(err.Error()))
		}
	}
}
