package data

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/cloudsign"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
)

func identityQuery(kind string) biz.IdentityQuery {
	return biz.IdentityQuery{Kind: kind, Region: "ap-guangzhou", KeyID: stsTestKeyID, Secret: stsTestSecret, Token: "session-token"}
}

func TestCallerIdentityAliyun(t *testing.T) {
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
		if params["Action"] != "GetCallerIdentity" || params["Version"] != "2015-04-01" || params["AccessKeyId"] != stsTestKeyID ||
			params["SecurityToken"] != "session-token" || params["RoleArn"] != "" {
			t.Errorf("params = %v", params)
		}
		if strings.Contains(string(body), stsTestSecret) {
			t.Error("secret in body")
		}
		_, _ = w.Write([]byte(`{"AccountId":"1234567890123456","Arn":"acs:ram::1234567890123456:user/reader","IdentityType":"RAMUser","RequestId":"r"}`))
	})
	got, err := i.CallerIdentity(context.Background(), identityQuery(provisioncontract.STSAliyun))
	if err != nil || got != (biz.CallerIdentity{AccountID: "1234567890123456", Principal: "acs:ram::1234567890123456:user/reader"}) {
		t.Fatalf("identity = %+v, %v", got, err)
	}
}

func TestCallerIdentityTencent(t *testing.T) {
	i := stsServer(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		sign := cloudsign.TC3{
			SecretID: stsTestKeyID, SecretKey: stsTestSecret, Service: "sts", Host: "sts.tencentcloudapi.com",
			ContentType: "application/json; charset=utf-8", Action: "GetCallerIdentity",
		}
		if r.Header.Get("Authorization") != sign.Authorization(body, time.Unix(1700000000, 0)) {
			t.Error("authorization mismatch")
		}
		if r.Header.Get("X-TC-Action") != "GetCallerIdentity" || r.Header.Get("X-TC-Version") != "2018-08-13" ||
			r.Header.Get("X-TC-Region") != "ap-guangzhou" || r.Header.Get("X-TC-Token") != "session-token" || string(body) != "{}" {
			t.Errorf("headers = %v body = %s", r.Header, body)
		}
		_, _ = w.Write([]byte(`{"Response":{"Arn":"qcs::cam::uin/100000000001:uin/100000000002","AccountId":"100000000001","Type":"CAMUser","RequestId":"r"}}`))
	})
	got, err := i.CallerIdentity(context.Background(), identityQuery(provisioncontract.STSTencent))
	if err != nil || got != (biz.CallerIdentity{AccountID: "100000000001", Principal: "qcs::cam::uin/100000000001:uin/100000000002"}) {
		t.Fatalf("identity = %+v, %v", got, err)
	}
}

// 云明确拒绝的包装 ErrCredentialRejected；5xx、读不懂的应答、未知厂商各有归类；错误里没有密钥。
func TestCallerIdentityFailures(t *testing.T) {
	cases := []struct {
		name     string
		kind     string
		status   int
		body     string
		rejected bool
	}{
		{"aliyun bad key", provisioncontract.STSAliyun, 404, `{"Code":"InvalidAccessKeyId.NotFound","Message":"Specified access key is not found."}`, true},
		{"aliyun throttled", provisioncontract.STSAliyun, 400, `{"Code":"Throttling.User","Message":"slow down"}`, false},
		{"aliyun gateway page", provisioncontract.STSAliyun, 502, `<html>bad gateway</html>`, false},
		{"aliyun empty identity", provisioncontract.STSAliyun, 200, `{"RequestId":"r"}`, true},
		{"tencent bad key", provisioncontract.STSTencent, 200, `{"Response":{"Error":{"Code":"AuthFailure.SecretIdNotFound","Message":"not found"}}}`, true},
		{"tencent internal", provisioncontract.STSTencent, 200, `{"Response":{"Error":{"Code":"InternalError","Message":"oops"}}}`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			i := stsServer(t, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			})
			_, err := i.CallerIdentity(context.Background(), identityQuery(tc.kind))
			if err == nil || errors.Is(err, biz.ErrCredentialRejected) != tc.rejected {
				t.Fatalf("err = %v, want rejected = %v", err, tc.rejected)
			}
			if strings.Contains(err.Error(), stsTestSecret) || strings.Contains(err.Error(), stsTestKeyID) {
				t.Errorf("error leaks the credential: %v", err)
			}
		})
	}
	i := NewCredentialIssuer()
	if _, err := i.CallerIdentity(context.Background(), identityQuery("aws")); !errors.Is(err, biz.ErrCredentialRejected) {
		t.Errorf("unknown vendor: %v", err)
	}
}
