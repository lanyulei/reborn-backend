package data

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/cloudsign"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
)

// 假密钥：不是任何云上的真实密钥。
const (
	stsTestKeyID  = "test-key-id"
	stsTestSecret = "test-secret"
)

func stsRequest(kind string) biz.CredentialRequest {
	cfg := provisioncontract.WriteSTS{Kind: kind, RoleARN: "acs:ram::1234567890123456:role/reborn", MaxDurationSeconds: 7200}
	if kind == provisioncontract.STSTencent {
		cfg.RoleARN, cfg.Region = "qcs::cam::uin/100000000001:roleName/reborn", "ap-guangzhou"
	}
	return biz.CredentialRequest{Config: cfg, KeyID: stsTestKeyID, Secret: stsTestSecret, DurationSeconds: 3900, SessionName: "reborn-run-1"}
}

// stsServer 起一个假的 STS，返回指向它的签发器。
func stsServer(t *testing.T, h http.HandlerFunc) *CredentialIssuer {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	i := NewCredentialIssuer()
	i.aliyunURL, i.tencentURL = srv.URL+"/", srv.URL+"/"
	i.now = func() time.Time { return time.Unix(1700000000, 0) }
	return i
}

func TestIssueAliyun(t *testing.T) {
	i := stsServer(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		form, err := url.ParseQuery(string(body))
		if err != nil || r.Method != http.MethodPost || r.URL.RawQuery != "" {
			t.Errorf("request: %s %s %v", r.Method, r.URL, err)
		}
		params := map[string]string{}
		for k := range form {
			params[k] = form.Get(k)
		}
		if params["Signature"] != cloudsign.AliyunRPC(http.MethodPost, params, stsTestSecret) {
			t.Error("signature mismatch")
		}
		for k, want := range map[string]string{
			"Action": "AssumeRole", "Version": "2015-04-01", "AccessKeyId": stsTestKeyID, "DurationSeconds": "3900",
			"RoleArn": "acs:ram::1234567890123456:role/reborn", "RoleSessionName": "reborn-run-1", "Timestamp": "2023-11-14T22:13:20Z",
		} {
			if params[k] != want {
				t.Errorf("%s = %q, want %q", k, params[k], want)
			}
		}
		if strings.Contains(string(body), stsTestSecret) || len(params["SignatureNonce"]) != 32 {
			t.Error("secret in body or bad nonce")
		}
		_, _ = w.Write([]byte(`{"Credentials":{"AccessKeyId":"STS.x","AccessKeySecret":"y","SecurityToken":"z","Expiration":"2023-11-14T23:18:20Z"}}`))
	})
	got, err := i.Issue(context.Background(), stsRequest(provisioncontract.STSAliyun))
	if err != nil || got != (biz.TempCredential{KeyID: "STS.x", Secret: "y", Token: "z"}) {
		t.Fatalf("issue = %+v, %v", got, err)
	}
}

func TestIssueTencent(t *testing.T) {
	i := stsServer(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		sign := cloudsign.TC3{
			SecretID: stsTestKeyID, SecretKey: stsTestSecret, Service: "sts", Host: "sts.tencentcloudapi.com",
			ContentType: "application/json; charset=utf-8", Action: "AssumeRole",
		}
		if r.Header.Get("Authorization") != sign.Authorization(body, time.Unix(1700000000, 0)) {
			t.Error("authorization mismatch")
		}
		if r.Header.Get("X-TC-Action") != "AssumeRole" || r.Header.Get("X-TC-Version") != "2018-08-13" ||
			r.Header.Get("X-TC-Region") != "ap-guangzhou" || r.Header.Get("X-TC-Timestamp") != "1700000000" {
			t.Errorf("headers = %v", r.Header)
		}
		var in struct {
			RoleArn, RoleSessionName string
			DurationSeconds          int
		}
		if json.Unmarshal(body, &in) != nil || in.RoleArn != "qcs::cam::uin/100000000001:roleName/reborn" ||
			in.RoleSessionName != "reborn-run-1" || in.DurationSeconds != 3900 {
			t.Errorf("body = %s", body)
		}
		_, _ = w.Write([]byte(`{"Response":{"Credentials":{"Token":"z","TmpSecretId":"x","TmpSecretKey":"y"},"ExpiredTime":1700003900,"RequestId":"r"}}`))
	})
	got, err := i.Issue(context.Background(), stsRequest(provisioncontract.STSTencent))
	if err != nil || got != (biz.TempCredential{KeyID: "x", Secret: "y", Token: "z"}) {
		t.Fatalf("issue = %+v, %v", got, err)
	}
}

// 云明确拒绝的包装 ErrCredentialRejected（不重试）；5xx / 429 / 限流码 / 读不懂的网关页是暂时性的。
func TestIssueFailures(t *testing.T) {
	cases := []struct {
		name     string
		kind     string
		status   int
		body     string
		rejected bool
		contains string
	}{
		{"aliyun no permission", provisioncontract.STSAliyun, 403, `{"Code":"NoPermission","Message":"You are not authorized\nto do this"}`, true, "NoPermission: You are not authorized to do this"},
		{"aliyun throttled", provisioncontract.STSAliyun, 400, `{"Code":"Throttling.User","Message":"slow down"}`, false, "Throttling.User"},
		{"aliyun 500", provisioncontract.STSAliyun, 500, `{"Code":"InternalError","Message":"x"}`, false, "HTTP 500"},
		{"aliyun gateway page", provisioncontract.STSAliyun, 502, `<html>bad gateway</html>`, false, "HTTP 502"},
		{"aliyun garbage 200", provisioncontract.STSAliyun, 200, `not json`, true, "unexpected response"},
		{"aliyun no credentials", provisioncontract.STSAliyun, 200, `{}`, true, "unexpected response"},
		{"tencent auth failure", provisioncontract.STSTencent, 200, `{"Response":{"Error":{"Code":"AuthFailure.SecretIdNotFound","Message":"no such key"}}}`, true, "AuthFailure.SecretIdNotFound"},
		{"tencent limit", provisioncontract.STSTencent, 200, `{"Response":{"Error":{"Code":"RequestLimitExceeded","Message":"x"}}}`, false, "RequestLimitExceeded"},
		{"tencent 429", provisioncontract.STSTencent, 429, `{"Response":{}}`, false, "HTTP 429"},
		{"tencent no response", provisioncontract.STSTencent, 200, `{}`, true, "unexpected response"},
		{"tencent no credentials", provisioncontract.STSTencent, 200, `{"Response":{}}`, true, "unexpected response"},
		{"redirect is not followed", provisioncontract.STSAliyun, 302, ``, true, "HTTP 302"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			i := stsServer(t, func(w http.ResponseWriter, _ *http.Request) {
				if c.status == http.StatusFound {
					w.Header().Set("Location", "http://127.0.0.1:1/elsewhere")
				}
				w.WriteHeader(c.status)
				_, _ = w.Write([]byte(c.body))
			})
			_, err := i.Issue(context.Background(), stsRequest(c.kind))
			if err == nil || errors.Is(err, biz.ErrCredentialRejected) != c.rejected || !strings.Contains(err.Error(), c.contains) {
				t.Fatalf("err = %v (rejected want %v)", err, c.rejected)
			}
			if strings.Contains(err.Error(), stsTestSecret) || strings.Contains(err.Error(), stsTestKeyID) {
				t.Fatalf("error leaks the key: %v", err)
			}
		})
	}
}

func TestIssueTransportErrors(t *testing.T) {
	// 应答过大。
	i := stsServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat("x", stsMaxBody+10)))
	})
	if _, err := i.Issue(context.Background(), stsRequest(provisioncontract.STSAliyun)); err == nil || errors.Is(err, biz.ErrCredentialRejected) {
		t.Fatalf("oversized: %v", err)
	}
	// 连接不上：暂时性错误，说明里不带请求地址。
	i = NewCredentialIssuer()
	i.aliyunURL = "http://127.0.0.1:1/"
	_, err := i.Issue(context.Background(), stsRequest(provisioncontract.STSAliyun))
	if err == nil || errors.Is(err, biz.ErrCredentialRejected) || strings.Contains(err.Error(), "127.0.0.1:1/") {
		t.Fatalf("dial: %v", err)
	}
	// ctx 已取消。
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := i.Issue(ctx, stsRequest(provisioncontract.STSAliyun)); err == nil {
		t.Fatal("cancelled ctx must fail")
	}
	// 未知的签发方式。
	req := stsRequest(provisioncontract.STSAliyun)
	req.Config.Kind = "aws"
	if _, err := i.Issue(context.Background(), req); !errors.Is(err, biz.ErrCredentialRejected) {
		t.Fatalf("unknown kind: %v", err)
	}
}

func TestSTSText(t *testing.T) {
	if got := stsText("a\r\nb\x7f"); got != "a  b " {
		t.Fatalf("%q", got)
	}
	if got := []rune(stsText(strings.Repeat("长", 400))); len(got) != stsMaxDetail+1 {
		t.Fatalf("len = %d", len(got))
	}
}
