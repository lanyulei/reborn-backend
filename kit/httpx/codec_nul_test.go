package httpx

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// hasNULEscape 只认真正起转义作用的 \u0000：偶数个反斜杠后的才是转义，`"\\u0000"` 是字面文本。
func TestHasNULEscape(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		json string
		want bool
	}{
		{"plain", `{"a":"b"}`, false},
		{"escaped newline", `{"a":"x\ny"}`, false},
		{"other escape", `{"a":"\u0001"}`, false},
		{"nul escape", `{"a":"\u0000"}`, true},
		{"nul escape inside text", `{"a":"x\u0000y"}`, true},
		{"nul escape in key", `{"k\u0000":1}`, true},
		{"three backslashes (escaped backslash + nul escape)", `{"a":"\\\u0000"}`, true},
		{"two backslashes: literal text", `{"a":"\\u0000"}`, false},
		{"four backslashes: literal text", `{"a":"\\\\u0000"}`, false},
		{"literal text then a real escape", `{"a":"\\u0000 \u0000"}`, true},
		{"escaped backslash before an ordinary quote", `{"a":"\"}`, false},
	}
	for _, c := range cases {
		if got := hasNULEscape([]byte(c.json)); got != c.want {
			t.Errorf("%s (%s): hasNULEscape() = %v, want %v", c.name, c.json, got, c.want)
		}
	}
}

// NUL 字符在数据库里存不下（落库报 22021 → 500）：在请求解码处统一按 400 拒绝；字面文本 "\u0000" 不受影响。
func TestDecodeRequest_RejectsNUL(t *testing.T) {
	t.Parallel()
	decode := func(body string) error {
		r := httptest.NewRequest(http.MethodPost, "/x", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		return DecodeRequest(r, &structpb.Struct{})
	}
	if err := decode(`{"name":"a` + `\u0000` + `b"}`); errorCode(err) != 400 {
		t.Fatalf("DecodeRequest(nul) error = %v, want 400", err)
	}
	if err := decode(`{"cmd":"printf '\\u0000'"}`); err != nil {
		t.Fatalf("DecodeRequest(literal backslash-u0000 text) error = %v, want nil", err)
	}
	if err := decode(`{"ok":true}`); err != nil {
		t.Fatalf("DecodeRequest(plain) error = %v, want nil", err)
	}
}

// JSON 之外的入口（form 请求体、查询串、路径变量）同样拒绝 NUL：它们不经过 hasNULEscape。
func TestDecodeRequest_RejectsNULOutsideJSON(t *testing.T) {
	t.Parallel()
	form := func(body string) error {
		r := httptest.NewRequest(http.MethodPost, "/x", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		return DecodeRequest(r, &wrapperspb.StringValue{})
	}
	if err := form("value=a%00b"); errorCode(err) != 400 {
		t.Errorf("form body with NUL: error = %v, want 400", err)
	}
	if err := form("value=ab"); err != nil {
		t.Errorf("plain form body: error = %v, want nil", err)
	}
	q := httptest.NewRequest(http.MethodGet, "/x?value=a%00b", nil)
	if err := DecodeRequestQuery(q, &wrapperspb.StringValue{}); errorCode(err) != 400 {
		t.Errorf("query with NUL: error = %v, want 400", err)
	}
	q = httptest.NewRequest(http.MethodGet, "/x?value=a%2500", nil)
	msg := &wrapperspb.StringValue{}
	if err := DecodeRequestQuery(q, msg); err != nil || msg.GetValue() != "a%00" {
		t.Errorf("query with literal %%00 text: value = %q, error = %v", msg.GetValue(), err)
	}
	p := httptest.NewRequest(http.MethodGet, "/x/a%00b", nil)
	if err := DecodeRequestVars(p, &wrapperspb.StringValue{}); errorCode(err) != 400 {
		t.Errorf("path with NUL: error = %v, want 400", err)
	}
	nested, _ := structpb.NewStruct(map[string]any{"a": []any{map[string]any{"b": "x\x00"}}})
	if !messageHasNUL(nested.ProtoReflect()) {
		t.Error("messageHasNUL(nested struct) = false, want true")
	}
}
