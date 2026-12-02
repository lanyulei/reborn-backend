package httpx

import (
	"fmt"
	"log/slog"
	"strings"
	"testing"
)

// 脱敏正则此前要求关键字前是单词边界：old_password / become_secret / client_secret 这类带前缀的字段名
// 整段漏打码，修改密码的旧密码与新密码、作业提权密码、采集凭据都曾明文进入访问日志。
func TestMaskSensitiveAttr_PrefixedAndCredentialFields(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			"change password", `user_id:"018f" old_password:"Old-123!" new_password:"New-456!"`,
			`user_id:"018f" old_password:"***" new_password:"***"`,
		}, {
			"job credential", `spec:{name:"prod-ssh"  type:2  secret:"ssh-password-1"  become_method:"sudo"  become_secret:"Sudo-Pass-9"}`,
			`spec:{name:"prod-ssh"  type:2  secret:"***"  become_method:"sudo"  become_secret:"***"}`,
		}, {
			"cmdb source credential", `name:"aliyun-prod"  config:{}  credential:"LTAI5tAccessKeySecretXYZ"`,
			`name:"aliyun-prod"  config:{}  credential:"***"`,
		}, {
			"k8s cluster credential", `credential:{token:"tok-1" client_cert:"CERT" client_key:"-----BEGIN PRIVATE KEY-----\nMIGH\n"}`,
			`credential:{token:"***" client_cert:"CERT" client_key:"***"}`,
		}, {
			"credential-like header names beyond the old blacklist", `webhook:{url:"https://hooks.example.com/x" headers:{key:"X-Token" value:"REAL-SECRET-TOKEN"} headers:{key:"X-Auth-Token" value:"t2"} headers:{key:"Private-Token" value:"glpat-x"} headers:{key:"X-Trace" value:"t"} method:"POST"}`,
			`webhook:{url:"https://hooks.example.com/x" headers:{key:"X-Token" value:"***"} headers:{key:"X-Auth-Token" value:"***"} headers:{key:"Private-Token" value:"***"} headers:{key:"X-Trace" value:"t"} method:"POST"}`,
		}, {
			"map entry with a sensitive key", `attrs:{key:"db_password" value:"hunter2hunter"} attrs:{key:"ip" value:"10.0.0.1"}`,
			`attrs:{key:"db_password" value:"***"} attrs:{key:"ip" value:"10.0.0.1"}`,
		}, {
			"uppercase names", `Password:"Abc12345!" Authorization:"Bearer t0ken123"`,
			`Password:"***" Authorization:"***"`,
		}, {
			"escaped quotes inside the value", `password:"ab\"cd\\\"ef" nickname:"n"`,
			`password:"***" nickname:"n"`,
		}, {
			"non-sensitive fields are kept", `keyword:"password" has_secret:false user_id:"018f" name:"password-reset-job" become_method:"sudo" token_count:3`,
			`keyword:"password" has_secret:false user_id:"018f" name:"password-reset-job" become_method:"sudo" token_count:3`,
		},
	}
	for _, c := range cases {
		if got := MaskSensitiveAttr(nil, slog.String("args", c.in)).Value.String(); got != c.want {
			t.Errorf("%s:\n got  %s\n want %s", c.name, got, c.want)
		}
	}
}

// 掩码仍受 4096 字节截断约束：上传类请求不会产生超长日志。
func TestMaskSensitiveAttr_StillTruncates(t *testing.T) {
	in := `data:"` + strings.Repeat("A", 10<<10) + `"`
	got := MaskSensitiveAttr(nil, slog.String("args", in)).Value.String()
	if len(got) > 4200 || !strings.Contains(got, "truncated") {
		t.Fatalf("masked args length = %d, want a truncated line", len(got))
	}
}

// 超长请求体只对开头一段打码（不再对整份内容跑正则），窗口内的凭据照常打码；窗口末尾被拦腰截断的
// 凭据值整段抹掉，不会带着半截明文进日志。
func TestMaskSensitiveAttr_BoundedScan(t *testing.T) {
	huge := `password:"hunter2" data:"` + strings.Repeat("A", 4<<20) + `" token:"late"`
	got := MaskSensitiveAttr(nil, slog.String("args", huge)).Value.String()
	if !strings.HasPrefix(got, `password:"***" data:"AAAA`) || !strings.Contains(got, fmt.Sprintf("truncated, %d bytes total", len(huge))) || len(got) > 4200 {
		t.Fatalf("masked huge args = %.80s… (len %d)", got, len(got))
	}
	// 凭据值跨过扫描窗口的边界：前面全是很长的凭据（打码后变短），截断的那一段会落进保留的头部。
	in := strings.Repeat(`secret:"`+strings.Repeat("x", 2000)+`" `, 32) + `password:"` + strings.Repeat("p", 4<<10) + `"`
	if len(in) <= maskScanWindow {
		t.Fatalf("test input (%d bytes) does not exceed the scan window", len(in))
	}
	got = MaskSensitiveAttr(nil, slog.String("args", in)).Value.String()
	if strings.Contains(got, "xxxx") || strings.Contains(got, "pppp") {
		t.Fatalf("a credential cut at the scan window leaked: %.200s", got)
	}
	entry := strings.Repeat("a", maskScanWindow-40) + ` {key:"X-Token" value:"` + strings.Repeat("s", 4<<10) + `"}`
	if got := MaskSensitiveAttr(nil, slog.String("args", entry)).Value.String(); strings.Contains(got, "ssss") {
		t.Fatalf("a map entry value cut at the scan window leaked")
	}
}

// 打码的开销以扫描窗口为界，不随请求体增长。
func BenchmarkMaskSensitiveAttr_Huge(b *testing.B) {
	attr := slog.String("args", `data:"`+strings.Repeat("A", 5<<20)+`"`)
	for b.Loop() {
		MaskSensitiveAttr(nil, attr)
	}
}

// 自由结构里的凭据：google.protobuf.Struct 的条目（插件渠道的配置、测试事件的载荷），以及以 JSON 文本
// 提交、内嵌在字符串字段里的载荷。键名不敏感的取值保留。
func TestMaskSensitiveAttr_StructAndEmbeddedJSON(t *testing.T) {
	mask := func(s string) string { return MaskSensitiveAttr(nil, slog.String("args", s)).Value.String() }
	for _, c := range []struct{ in, want string }{
		{
			`config:{fields:{key:"api_token" value:{string_value:"s3cr3t"}} fields:{key:"endpoint" value:{string_value:"https://x"}}}`,
			`config:{fields:{key:"api_token" value:{string_value:"***"}} fields:{key:"endpoint" value:{string_value:"https://x"}}}`,
		},
		{
			`payload:{fields:{key:"auth" value:{struct_value:{fields:{key:"client_secret" value:{string_value:"a\"b"}}}}}}`,
			`payload:{fields:{key:"auth" value:{struct_value:{fields:{key:"client_secret" value:{string_value:"***"}}}}}}`,
		},
		{
			`payload:"{\"title\":\"disk full\",\"webhook_token\":\"abc123\",\"n\":1}"`,
			`payload:"{\"title\":\"disk full\",\"webhook_token\":\"***\",\"n\":1}"`,
		},
		{ // 值里带转义的引号与反斜杠：整段打码，不在中途截断
			`payload:"{\"password\": \"a\\\"b\\\\c\\nd\",\"ok\":\"y\"}"`,
			`payload:"{\"password\": \"***\",\"ok\":\"y\"}"`,
		},
		{`headers:{key:"X-Token" value:"abc"}`, `headers:{key:"X-Token" value:"***"}`},
	} {
		if got := mask(c.in); got != c.want {
			t.Errorf("mask(%s)\n got  %s\n want %s", c.in, got, c.want)
		}
	}
	// 截断在内嵌 JSON 的凭据值中间：不留半截明文。
	cutJSON := strings.Repeat("a", maskScanWindow-30) + `{\"api_key\":\"` + strings.Repeat("k", 4<<10) + `\"}`
	if got := mask(cutJSON); strings.Contains(got, "kkkk") {
		t.Fatal("an embedded JSON credential cut at the scan window leaked")
	}
	cutStruct := strings.Repeat("a", maskScanWindow-60) + ` {key:"sign_secret" value:{string_value:"` + strings.Repeat("z", 4<<10) + `"}}`
	if got := mask(cutStruct); strings.Contains(got, "zzzz") {
		t.Fatal("a struct credential cut at the scan window leaked")
	}
}
