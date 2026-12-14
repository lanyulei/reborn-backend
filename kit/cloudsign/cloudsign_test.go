package cloudsign

import (
	"net/http"
	"testing"
	"time"
)

// 阿里云官方文档的 RPC 签名示例（短信 SendSms）。
func TestAliyunRPC_OfficialVector(t *testing.T) {
	t.Parallel()
	params := map[string]string{
		"AccessKeyId": "testId", "Timestamp": "2017-07-12T02:42:19Z", "SignatureNonce": "45e25e9b-0a6f-4070-8c85-2956eda1b466",
		"PhoneNumbers": "15300000001", "SignName": "阿里云短信测试专用", "TemplateParam": `{"customer":"test"}`,
		"TemplateCode": "SMS_71390007", "OutId": "123", "RegionId": "cn-hangzhou", "Action": "SendSms", "Version": "2017-05-25",
		"Format": "XML", "SignatureMethod": "HMAC-SHA1", "SignatureVersion": "1.0",
	}
	const want = "zJDF+Lrzhj/ThnlvIToysFRq6t4="
	if got := AliyunRPC(http.MethodGet, params, "testSecret"); got != want {
		t.Fatalf("AliyunRPC = %q", got)
	}
	// Signature 自身不参与签名，且不改调用方的 map。
	params["Signature"] = "whatever"
	if got := AliyunRPC(http.MethodGet, params, "testSecret"); got != want || params["Signature"] != "whatever" {
		t.Fatalf("AliyunRPC (with Signature present) = %q", got)
	}
	if AliyunRPC(http.MethodPost, params, "testSecret") == want || AliyunRPC(http.MethodGet, params, "other") == want {
		t.Fatal("method and secret must take part in the signature")
	}
}

func TestAliyunEscapeAndQuery(t *testing.T) {
	t.Parallel()
	if got := AliyunEscape("a b*c~d/e+f"); got != "a%20b%2Ac~d%2Fe%2Bf" {
		t.Fatalf("AliyunEscape = %q", got)
	}
	if got := AliyunQuery(map[string]string{"b": "2 3", "a": "1", "c~": "*"}); got != "a=1&b=2%203&c~=%2A" {
		t.Fatalf("AliyunQuery = %q", got)
	}
}

// 两个固定值取自合并前 cmdb 采集器与 notify 渠道各自实现的输出：合并不得改变任何一方的签名。
func TestTC3_MatchesFormerImplementations(t *testing.T) {
	t.Parallel()
	now := time.Unix(1551113065, 0)
	payload := []byte(`{"a":1}`)
	const ct = "application/json; charset=utf-8"
	minimal := TC3{SecretID: "AKIDexample", SecretKey: "secret-example", Service: "sms", Host: "sms.tencentcloudapi.com", ContentType: ct}
	if got := minimal.Authorization(payload, now); got != "TC3-HMAC-SHA256 Credential=AKIDexample/2019-02-25/sms/tc3_request, SignedHeaders=content-type;host, Signature=f3d528e4623d951517ee64cd05a0b1742cfe8d7634892d24e30e851feec403fa" {
		t.Fatalf("TC3 (content-type;host) = %q", got)
	}
	withAction := TC3{SecretID: "AKIDexample", SecretKey: "secret-example", Service: "cvm", Host: "cvm.tencentcloudapi.com", ContentType: ct, Action: "DescribeInstances"}
	if got := withAction.Authorization(payload, now); got != "TC3-HMAC-SHA256 Credential=AKIDexample/2019-02-25/cvm/tc3_request, SignedHeaders=content-type;host;x-tc-action, Signature=6ade2a8ffa29a4c8c69576f26be396c44b7165f0c674663a942ccc9f6f7440a2" {
		t.Fatalf("TC3 (with x-tc-action) = %q", got)
	}
}
