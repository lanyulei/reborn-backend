package service

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/planeid"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

var testKeys = planeid.KeyringOf([]byte(strings.Repeat("k", planeid.MinInternalKeyBytes)))

type fakeQueries struct{ ops []string }

func (f *fakeQueries) Do(_ context.Context, op string, env *tc.Envelope) (any, error) {
	f.ops = append(f.ops, op)
	if env.DatasourceID == "busy" {
		return nil, kerrors.New(http.StatusTooManyRequests, tc.ReasonBusy, "busy")
	}
	return &tc.SearchLogsResult{Rows: []tc.LogRow{{ID: env.DatasourceID}}}, nil
}

func (*fakeQueries) Status() tc.PlaneStatus {
	return tc.PlaneStatus{Kinds: map[string]tc.Capabilities{tc.KindLoki: tc.CapabilitiesOf(tc.KindLoki)}}
}

func signed(t *testing.T, method, url string, id *planeid.Identity, body []byte) *http.Request {
	t.Helper()
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if id != nil {
		id.IssuedAt = time.Now().Unix()
		if err := planeid.NewSigner(testKeys).SignRequest(req, *id, body); err != nil {
			t.Fatal(err)
		}
	}
	return req
}

func do(t *testing.T, req *http.Request) (int, tc.ErrorBody) {
	t.Helper()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var body tc.ErrorBody
	_ = json.NewDecoder(resp.Body).Decode(&body)
	return resp.StatusCode, body
}

func TestInternal_IdentityAndDispatch(t *testing.T) {
	t.Parallel()
	q := &fakeQueries{}
	s := NewInternalService(InternalKey{Keys: testKeys}, q, slog.New(slog.DiscardHandler))
	mux := http.NewServeMux()
	s.Register(func(prefix string, h http.Handler) { mux.Handle(prefix, h) })
	ts := httptest.NewServer(mux)
	defer ts.Close()

	core := func() *planeid.Identity { return &planeid.Identity{Service: tc.ServiceCore, UserID: "u1"} }
	search := ts.URL + tc.OpPath(tc.OpLogSearch)
	env := func(ds string) []byte { raw, _ := json.Marshal(tc.Envelope{DatasourceID: ds}); return raw }

	// 没有身份头、别的服务签的、未知操作（未带身份）一律 401，且不触达用例层。
	for name, req := range map[string]*http.Request{
		"unsigned":             signed(t, http.MethodPost, search, nil, env("a")),
		"not core":             signed(t, http.MethodPost, search, &planeid.Identity{Service: "ai", UserID: "u1"}, env("a")),
		"unknown op, unsigned": signed(t, http.MethodPost, ts.URL+tc.InternalPrefix+"nope", nil, env("a")),
	} {
		if code, body := do(t, req); code != http.StatusUnauthorized || body.Reason != tc.ReasonIdentityInvalid {
			t.Errorf("%s = %d %s", name, code, body.Reason)
		}
	}
	if len(q.ops) != 0 {
		t.Fatalf("rejected requests reached the usecase: %v", q.ops)
	}

	// 签名绑定请求体：改了体即 401；原样重放也是 401。
	req := signed(t, http.MethodPost, search, core(), env("a"))
	tampered := req.Clone(context.Background())
	tampered.Body, tampered.ContentLength = http.NoBody, 0
	if code, _ := do(t, tampered); code != http.StatusUnauthorized {
		t.Fatalf("tampered body = %d", code)
	}
	if code, _ := do(t, req); code != http.StatusOK || len(q.ops) != 1 || q.ops[0] != tc.OpLogSearch {
		t.Fatalf("signed request = %d, ops %v", code, q.ops)
	}
	again, _ := http.NewRequest(http.MethodPost, search, bytes.NewReader(env("a")))
	again.Header = req.Header.Clone()
	if code, _ := do(t, again); code != http.StatusUnauthorized {
		t.Fatalf("replay = %d", code)
	}

	// 用例层的错误原样写成 ErrorBody；未知操作 404；状态接口只认 GET。
	if code, body := do(t, signed(t, http.MethodPost, search, core(), env("busy"))); code != http.StatusTooManyRequests || body.Reason != tc.ReasonBusy || body.Code != code {
		t.Fatalf("usecase error = %d %+v", code, body)
	}
	if code, _ := do(t, signed(t, http.MethodPost, ts.URL+tc.InternalPrefix+"nope", core(), env("a"))); code != http.StatusNotFound {
		t.Fatalf("unknown op = %d", code)
	}
	if code, _ := do(t, signed(t, http.MethodGet, search, core(), nil)); code != http.StatusMethodNotAllowed {
		t.Fatalf("GET on an op = %d", code)
	}
	resp, err := http.DefaultClient.Do(signed(t, http.MethodGet, ts.URL+tc.OpPath(tc.OpStatus), core(), nil))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var st tc.PlaneStatus
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil || resp.StatusCode != http.StatusOK || !st.Kinds[tc.KindLoki].Histogram {
		t.Fatalf("status = %d %+v %v", resp.StatusCode, st, err)
	}
}
