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

// auditServer 起一个假的审计查询接口，返回指向它的客户端。
func auditServer(t *testing.T, h http.HandlerFunc) *AuditClient {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	c := NewAuditClient()
	c.aliyunURL = func(string) string { return srv.URL + "/" }
	c.tencentURL = srv.URL + "/"
	c.now = func() time.Time { return time.Unix(1700000000, 0) }
	return c
}

func auditQuery(kind string) biz.AuditQuery {
	return biz.AuditQuery{
		Kind: kind, Region: "cn-hangzhou", KeyID: stsTestKeyID, Secret: stsTestSecret,
		From: time.Unix(1699990000, 0), To: time.Unix(1699993600, 0),
	}
}

func TestAuditEndpointsAreRegional(t *testing.T) {
	c := NewAuditClient()
	if got := c.aliyunURL("cn-hangzhou"); got != "https://actiontrail.cn-hangzhou.aliyuncs.com/" {
		t.Fatalf("aliyun endpoint = %s", got)
	}
	if c.tencentURL != "https://cloudaudit.tencentcloudapi.com/" {
		t.Fatalf("tencent endpoint = %s", c.tencentURL)
	}
}

func TestLookupAliyun(t *testing.T) {
	c := auditServer(t, func(w http.ResponseWriter, r *http.Request) {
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
			"Action": "LookupEvents", "Version": "2020-07-06", "AccessKeyId": stsTestKeyID, "EventRW": "Write",
			"MaxResults": "50", "StartTime": "2023-11-14T19:26:40Z", "EndTime": "2023-11-14T20:26:40Z",
			"SecurityToken": "tok", "NextToken": "page-2",
		} {
			if params[k] != want {
				t.Errorf("%s = %q, want %q", k, params[k], want)
			}
		}
		_, _ = w.Write([]byte(`{"RequestId":"r","NextToken":"page-3","Events":[
			{"eventId":"e1","eventName":"ModifyInstanceAttribute","eventTime":"2023-11-14T19:30:00Z","eventRW":"Write",
			 "serviceName":"Ecs","acsRegion":"cn-hangzhou","sourceIpAddress":"203.0.113.7","userAgent":"console","requestId":"q1",
			 "referencedResources":{"ACS::ECS::Instance":["i-1","i-2"]},
			 "requestParameters":{"Password":"must-not-be-kept"},
			 "userIdentity":{"type":"ram-user","principalId":"200000000000000001","accessKeyId":"AKTEST","userName":"alice"}},
			{"eventId":"e2","eventName":"RunInstances","eventTime":"2023-11-14T19:31:00Z","resourceName":"i-3, i-4","resourceType":"ACS::ECS::Instance",
			 "userIdentity":{"type":"assumed-role","principalId":"390000000000000001:reborn-018f0000-0000-7000-8000-00000000b001","accessKeyId":"STS.X"}},
			{"eventId":"e3","eventName":"RenewInstance","eventTime":"2023-11-14T19:32:00Z","eventType":"AliyunServiceEvent","resourceName":"i-1",
			 "userIdentity":{"type":"system"}},
			{"eventId":"read","eventName":"DescribeInstances","eventTime":"2023-11-14T19:33:00Z","eventRW":"Read","resourceName":"i-1"},
			{"eventId":"failed","eventName":"DeleteInstance","eventTime":"2023-11-14T19:34:00Z","errorCode":"Forbidden","resourceName":"i-1"},
			{"eventId":"notime","eventName":"DeleteInstance","eventTime":"yesterday","resourceName":"i-1"},
			"not an object"
		]}`))
	})
	q := auditQuery(provisioncontract.STSAliyun)
	q.Token, q.NextToken = "tok", "page-2"
	events, next, err := c.Lookup(context.Background(), q)
	if err != nil || next != "page-3" || len(events) != 3 {
		t.Fatalf("lookup: %d events, next %q, %v", len(events), next, err)
	}
	e1, e2, e3 := events[0], events[1], events[2]
	if e1.ID != "e1" || e1.Name != "ModifyInstanceAttribute" || e1.Service != "Ecs" || e1.ActorName != "alice" || e1.AccessKeyID != "AKTEST" ||
		e1.ActorID != "200000000000000001" || e1.SourceIP != "203.0.113.7" || e1.ServiceActor || !e1.Time.Equal(time.Date(2023, 11, 14, 19, 30, 0, 0, time.UTC)) {
		t.Errorf("e1: %+v", e1)
	}
	if len(e1.Resources) != 2 || e1.Resources[0] != (biz.CloudResource{Type: "ACS::ECS::Instance", ID: "i-1"}) {
		t.Errorf("e1 resources: %+v", e1.Resources)
	}
	if e2.Session != "reborn-018f0000-0000-7000-8000-00000000b001" || len(e2.Resources) != 2 || e2.Resources[1].ID != "i-4" {
		t.Errorf("e2: %+v", e2)
	}
	if !e3.ServiceActor {
		t.Errorf("e3 must be a cloud service event: %+v", e3)
	}
	raw, _ := json.Marshal(events)
	if strings.Contains(string(raw), "must-not-be-kept") {
		t.Fatal("request parameters must not be carried over")
	}
}

func TestLookupTencent(t *testing.T) {
	c := auditServer(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req struct {
			StartTime, EndTime, MaxResults int64
			NextToken                      uint64
			LookupAttributes               []struct{ AttributeKey, AttributeValue string }
		}
		if err := json.Unmarshal(body, &req); err != nil {
			t.Errorf("body: %v", err)
		}
		if req.StartTime != 1699990000 || req.EndTime != 1699993600 || req.MaxResults != 50 || req.NextToken != 7 ||
			len(req.LookupAttributes) != 1 || req.LookupAttributes[0].AttributeKey != "ActionType" || req.LookupAttributes[0].AttributeValue != "Write" {
			t.Errorf("request: %+v", req)
		}
		sign := cloudsign.TC3{
			SecretID: stsTestKeyID, SecretKey: stsTestSecret, Service: "cloudaudit", Host: tencentAuditHost,
			ContentType: tencentContentType, Action: "DescribeEvents",
		}
		if r.Header.Get("Authorization") != sign.Authorization(body, time.Unix(1700000000, 0)) {
			t.Error("signature mismatch")
		}
		if r.Header.Get("X-TC-Action") != "DescribeEvents" || r.Header.Get("X-TC-Version") != "2019-03-19" ||
			r.Header.Get("X-TC-Region") != "cn-hangzhou" || r.Header.Get("X-TC-Token") != "tok" {
			t.Errorf("headers: %v", r.Header)
		}
		_, _ = w.Write([]byte(`{"Response":{"RequestId":"r","ListOver":false,"NextToken":8,"Events":[
			{"EventId":"t1","EventName":"ModifyInstancesAttribute","EventTime":"1699991000","EventSource":"cvm.tencentcloudapi.com",
			 "EventRegion":"cn-hangzhou","Username":"alice","SecretId":"AKIDTEST","SourceIPAddress":"203.0.113.9","RequestID":"q1","ErrorCode":0,
			 "Resources":{"ResourceType":"cvm","ResourceName":"ins-1,ins-2"}},
			{"EventId":"t2","EventName":"RunInstances","EventTime":1699991001,"ErrorCode":"0","Resources":{"ResourceType":"cvm","ResourceName":"ins-3"}},
			{"EventId":"other-region","EventName":"RunInstances","EventTime":"1699991002","EventRegion":"ap-guangzhou","Resources":{"ResourceType":"cvm","ResourceName":"ins-4"}},
			{"EventId":"failed","EventName":"TerminateInstances","EventTime":"1699991003","ErrorCode":4102,"Resources":{"ResourceType":"cvm","ResourceName":"ins-1"}},
			{"EventId":"notime","EventName":"TerminateInstances","EventTime":"","Resources":{"ResourceType":"cvm","ResourceName":"ins-1"}}
		]}}`))
	})
	q := auditQuery(provisioncontract.STSTencent)
	q.Token, q.NextToken = "tok", "7"
	events, next, err := c.Lookup(context.Background(), q)
	if err != nil || next != "8" || len(events) != 2 {
		t.Fatalf("lookup: %d events, next %q, %v", len(events), next, err)
	}
	if e := events[0]; e.ID != "t1" || e.ActorName != "alice" || e.AccessKeyID != "AKIDTEST" || len(e.Resources) != 2 || e.Resources[1].ID != "ins-2" ||
		!e.Time.Equal(time.Unix(1699991000, 0)) || e.SourceIP != "203.0.113.9" {
		t.Errorf("t1: %+v", e)
	}
	if e := events[1]; e.ID != "t2" || !e.Time.Equal(time.Unix(1699991001, 0)) {
		t.Errorf("t2: %+v", e)
	}
}

// 最后一页：ListOver 为真，或翻页标记为 0。
func TestLookupTencentLastPage(t *testing.T) {
	for _, body := range []string{
		`{"Response":{"ListOver":true,"NextToken":9,"Events":[]}}`,
		`{"Response":{"NextToken":0,"Events":[]}}`,
		`{"Response":{"Events":[]}}`,
	} {
		c := auditServer(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(body)) })
		if _, next, err := c.Lookup(context.Background(), auditQuery(provisioncontract.STSTencent)); err != nil || next != "" {
			t.Errorf("%s: next %q, %v", body, next, err)
		}
	}
}

func TestLookupFailures(t *testing.T) {
	cases := map[string]struct {
		kind   string
		status int
		body   string
		denied bool
		want   string
	}{
		"aliyun denied":     {provisioncontract.STSAliyun, 403, `{"Code":"NoPermission","Message":"not authorized"}`, true, "NoPermission"},
		"aliyun throttled":  {provisioncontract.STSAliyun, 400, `{"Code":"Throttling.User","Message":"slow down"}`, false, "Throttling.User"},
		"aliyun 5xx":        {provisioncontract.STSAliyun, 503, `<html>bad gateway</html>`, false, "HTTP 503"},
		"aliyun garbage":    {provisioncontract.STSAliyun, 200, `not json`, true, "unexpected response"},
		"tencent denied":    {provisioncontract.STSTencent, 200, `{"Response":{"Error":{"Code":"AuthFailure.SecretIdNotFound","Message":"no such key"}}}`, true, "AuthFailure"},
		"tencent bad param": {provisioncontract.STSTencent, 200, `{"Response":{"Error":{"Code":"InvalidParameterValue.AttributeKey","Message":"bad key"}}}`, true, "InvalidParameterValue"},
		"tencent throttled": {provisioncontract.STSTencent, 200, `{"Response":{"Error":{"Code":"RequestLimitExceeded","Message":"slow down"}}}`, false, "RequestLimitExceeded"},
		"tencent empty":     {provisioncontract.STSTencent, 200, `{}`, true, "unexpected response"},
	}
	for name, tc := range cases {
		c := auditServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.status)
			_, _ = w.Write([]byte(tc.body))
		})
		_, _, err := c.Lookup(context.Background(), auditQuery(tc.kind))
		if err == nil || errors.Is(err, biz.ErrAuditDenied) != tc.denied || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v (denied want %v)", name, err, tc.denied)
		}
		if err != nil && (strings.Contains(err.Error(), stsTestSecret) || strings.Contains(err.Error(), stsTestKeyID)) {
			t.Errorf("%s: error leaks a credential: %v", name, err)
		}
	}
	// 未知的云、不合法的翻页标记。
	c := NewAuditClient()
	if _, _, err := c.Lookup(context.Background(), auditQuery("aws")); !errors.Is(err, biz.ErrAuditDenied) {
		t.Errorf("unknown kind: %v", err)
	}
	q := auditQuery(provisioncontract.STSTencent)
	q.NextToken = "abc"
	if _, _, err := c.Lookup(context.Background(), q); !errors.Is(err, biz.ErrAuditDenied) {
		t.Errorf("bad token: %v", err)
	}
}

// 应答过大、网络不通：报错，且错误里没有地址之外的请求内容。
func TestLookupTransportFailures(t *testing.T) {
	big := auditServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"Events":["` + strings.Repeat("x", auditMaxBody) + `"]}`))
	})
	if _, _, err := big.Lookup(context.Background(), auditQuery(provisioncontract.STSAliyun)); err == nil || !strings.Contains(err.Error(), "too large") {
		t.Errorf("oversized response: %v", err)
	}
	srv := httptest.NewServer(http.NotFoundHandler())
	gone := NewAuditClient()
	gone.aliyunURL = func(string) string { return srv.URL + "/" }
	srv.Close()
	if _, _, err := gone.Lookup(context.Background(), auditQuery(provisioncontract.STSAliyun)); err == nil || errors.Is(err, biz.ErrAuditDenied) ||
		strings.Contains(err.Error(), stsTestSecret) {
		t.Errorf("unreachable endpoint: %v", err)
	}
}
