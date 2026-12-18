package service_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/mux"

	"github.com/lanyulei/reborn/backend/kit/planeid"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
	"github.com/lanyulei/reborn/backend/provision/internal/biztest"
	"github.com/lanyulei/reborn/backend/provision/internal/conf"
	"github.com/lanyulei/reborn/backend/provision/internal/service"
)

// internalKey 测试用的内部密钥（不是任何环境的真实密钥）。
var internalKey = strings.Repeat("k", 32)

// stateIO biz.StateIORepo 的测试替身：一个空栈；记下迁入与导出的调用。
type stateIO struct {
	mu      sync.Mutex
	foreign map[string]string
	imports []biz.StateImport
	exports int
}

func (r *stateIO) ExportInfo(context.Context, string) (*biz.ExportInfo, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.exports++
	return &biz.ExportInfo{StackID: stackID, Region: "cn-hangzhou"}, nil
}

func (r *stateIO) ExportMaterial(context.Context, string) (*biz.ExportMaterial, error) {
	return nil, biz.ErrNotFound
}

func (r *stateIO) ForeignOwners(context.Context, string, []string) (map[string]string, error) {
	return map[string]string{}, nil // 不加锁的预检什么都没看到：归属冲突只在迁入的事务里才发现
}

func (r *stateIO) ImportState(_ context.Context, in biz.StateImport) (map[string]string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.foreign) > 0 {
		return r.foreign, nil
	}
	r.imports = append(r.imports, in)
	return nil, nil
}

// verifyAccountID 连通性检查测试用的云账号标识（runner_test.go 的 accountID 在内部测试包，这里另取一个）。
const verifyAccountID = "018f0000-0000-7000-8000-0000000000e1"

// verifyIO biz.VerifyRepo 的测试替身：只认 verifyAccountID，记下被查询的账号标识。
type verifyIO struct {
	mu    sync.Mutex
	asked []string
}

func (r *verifyIO) Credentials(_ context.Context, accountID string) (biz.AccountCredentials, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.asked = append(r.asked, accountID)
	if accountID != verifyAccountID {
		return biz.AccountCredentials{}, biz.ErrNotFound
	}
	cipher := biztest.NewCipher()
	read, err := cipher.Seal(`{"ALICLOUD_ACCESS_KEY":"LTAI4read","ALICLOUD_SECRET_KEY":"read-secret"}`)
	if err != nil {
		return biz.AccountCredentials{}, err
	}
	write, err := cipher.Seal(`{"ALICLOUD_ACCESS_KEY":"LTAI4write","ALICLOUD_SECRET_KEY":"write-secret"}`)
	if err != nil {
		return biz.AccountCredentials{}, err
	}
	return biz.AccountCredentials{Provider: "alicloud", ReadEnv: read, WriteEnv: write}, nil
}

// cloudIdentity biz.CloudIdentity 的测试替身：恒認凭据，返回固定身份。
type cloudIdentity struct{}

func (cloudIdentity) CallerIdentity(context.Context, biz.IdentityQuery) (biz.CallerIdentity, error) {
	return biz.CallerIdentity{AccountID: "5112345678901234", Principal: "acs:ram::1234:user/ops"}, nil
}

type internalEnv struct {
	t      *testing.T
	srv    *httptest.Server
	repo   *stateIO
	vrepo  *verifyIO
	signer *planeid.Signer
}

func newInternalEnv(t *testing.T) *internalEnv {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	repo := &stateIO{}
	vrepo := &verifyIO{}
	states := biz.NewStateIOUsecase(biztest.NewStore(), repo, biztest.NewCipher(), biztest.NewObserver(), logger)
	verify := biz.NewVerifyUsecase(vrepo, biztest.NewCipher(), cloudIdentity{}, logger)
	svc, err := service.NewInternalService(&conf.Server{InternalKey: internalKey}, nil, states, verify, logger)
	if err != nil {
		t.Fatal(err)
	}
	if !svc.Enabled() {
		t.Fatal("internal service with a key must be enabled")
	}
	// 与生产同一机制挂路由（kit/httpx.NewPlaneServer → Kratos http.Server 的底层路由器是 gorilla/mux）：
	// 用标准库 http.ServeMux 会改走 req.PathValue，掩盖「路径参数取法与生产不一致」的缺陷。
	router := mux.NewRouter()
	for path, h := range svc.Routes() {
		router.HandleFunc(path, h)
	}
	keys, err := planeid.ParseKeyring(internalKey)
	if err != nil {
		t.Fatal(err)
	}
	e := &internalEnv{t: t, srv: httptest.NewServer(router), repo: repo, vrepo: vrepo, signer: planeid.NewSigner(keys)}
	t.Cleanup(e.srv.Close)
	return e
}

// call 以 core 的身份发一个带签名的请求（与 core/internal/pkg/provisionplane 的客户端同一做法），{id} 取栈标识。
func (e *internalEnv) call(method, path string, body []byte) (int, string) {
	e.t.Helper()
	return e.callAs(method, path, stackID, body)
}

// callAs 同 call，但 {id} 用给定的标识（连通性检查的 {id} 是云账号）。
func (e *internalEnv) callAs(method, path, pathID string, body []byte) (int, string) {
	e.t.Helper()
	req, err := http.NewRequest(method, e.srv.URL+strings.ReplaceAll(path, "{id}", pathID), bytes.NewReader(body))
	if err != nil {
		e.t.Fatal(err)
	}
	id := planeid.Identity{UserID: runnerID, Service: provisioncontract.InternalService, IssuedAt: time.Now().Unix()}
	if err := e.signer.SignRequest(req, id, body); err != nil {
		e.t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	out, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return resp.StatusCode, string(out)
}

// 状态接口严格按方法分发：GET 是导出（不得带请求体），POST 是迁入（必须带请求体）；别的方法 405。
// 丢了请求体的迁入不会被当成导出。
func TestInternalStateDispatchesByMethod(t *testing.T) {
	e := newInternalEnv(t)
	if code, body := e.call(http.MethodPost, provisioncontract.InternalStatePath, nil); code != http.StatusBadRequest {
		t.Fatalf("import without a body = %d %s, want 400", code, body)
	}
	if e.repo.exports != 0 {
		t.Fatal("an import without a body must not be served as an export")
	}
	if code, body := e.call(http.MethodGet, provisioncontract.InternalStatePath, stateJSON(1, "a")); code != http.StatusBadRequest {
		t.Fatalf("export with a body = %d %s, want 400", code, body)
	}
	if len(e.repo.imports) != 0 {
		t.Fatal("an export with a body must not be served as an import")
	}
	// 导出：栈没有状态 → 422（走到了导出的用例）。
	if code, body := e.call(http.MethodGet, provisioncontract.InternalStatePath, nil); code != http.StatusUnprocessableEntity || !strings.Contains(body, "no state to export") {
		t.Fatalf("export of an empty stack = %d %s", code, body)
	}
	for _, c := range []struct{ method, path string }{
		{http.MethodPut, provisioncontract.InternalStatePath},
		{http.MethodDelete, provisioncontract.InternalStatePath},
		{http.MethodGet, provisioncontract.InternalStateInspectPath},
		{http.MethodGet, provisioncontract.InternalOptionsPath},
	} {
		if code, body := e.call(c.method, c.path, nil); code != http.StatusMethodNotAllowed {
			t.Fatalf("%s %s = %d %s, want 405", c.method, c.path, code, body)
		}
	}
	// 迁入成功：来源记为上传迁入，归属复查用的标识随迁入一起交给仓储。
	if code, body := e.call(http.MethodPost, provisioncontract.InternalStatePath, stateJSON(3, "a", "b")); code != http.StatusOK {
		t.Fatalf("import = %d %s", code, body)
	}
	if len(e.repo.imports) != 1 || e.repo.imports[0].Version.Origin != biz.VersionOriginImport || e.repo.imports[0].StackID != stackID {
		t.Fatalf("imports = %+v", e.repo.imports)
	}
}

// 迁入的事务里复查出资源已属于别的栈（与另一次迁入并发，预检时还看不到）：整份拒绝，不写入。
func TestInternalStateImportRejectedInTransaction(t *testing.T) {
	e := newInternalEnv(t)
	e.repo.foreign = map[string]string{"vpc-1": "018f0000-0000-7000-8000-0000000000d2"}
	code, body := e.call(http.MethodPost, provisioncontract.InternalStatePath, stateJSON(3, "a"))
	if code != http.StatusUnprocessableEntity || !strings.Contains(body, "already belong to another stack") || !strings.Contains(body, "vpc-1") {
		t.Fatalf("import = %d %s, want 422 naming the resource", code, body)
	}
	if len(e.repo.imports) != 0 {
		t.Fatal("nothing may be written")
	}
}

// 超过 8 MiB（验签器的缺省上限）的状态文件也验得过签：之前这类请求一律 401。内容不是状态文件 → 422。
func TestInternalStateAcceptsLargeBodies(t *testing.T) {
	e := newInternalEnv(t)
	big := bytes.Repeat([]byte("x"), planeid.DefaultMaxBody+(1<<20))
	for _, path := range []string{provisioncontract.InternalStatePath, provisioncontract.InternalStateInspectPath} {
		if code, body := e.call(http.MethodPost, path, big); code != http.StatusUnprocessableEntity {
			t.Fatalf("%s with a %d-byte body = %d %s, want 422 (signature accepted, content refused)", path, len(big), code, body)
		}
	}
	// 超过状态接口的上限：拒绝（验签读不完请求体 → 401，或限体 → 413），不会被接受。
	huge := bytes.Repeat([]byte("x"), service.InternalStateBodyLimit+1)
	if code, _ := e.call(http.MethodPost, provisioncontract.InternalStatePath, huge); code != http.StatusUnauthorized && code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body = %d, want 401 or 413", code)
	}
}

// 云账号连通性检查：路径里的云账号标识要经路由传进仓储。曾经的写法 req.PathValue 只有标准库
// http.ServeMux 才会填，在 Kratos 的 gorilla/mux 路由下恒为空——真实引擎对任何账号（哪怕存在）都回
// 404 not_found，core 把它译成「对象不存在或已被删除」；测试夹具曾经用标准库 ServeMux 挂路由，恰好
// 掩盖了这一点（现在夹具与生产同为 gorilla/mux）。查无此账号与不是 UUID 也都按 404 not_found 回。
func TestInternalAccountVerify(t *testing.T) {
	e := newInternalEnv(t)
	code, body := e.callAs(http.MethodPost, provisioncontract.InternalAccountVerifyPath, verifyAccountID, nil)
	if code != http.StatusOK || !strings.Contains(body, `"status":"ok"`) || !strings.Contains(body, "acs:ram::1234:user/ops") {
		t.Fatalf("verify = %d %s, want 200 with both credentials ok", code, body)
	}
	if len(e.vrepo.asked) != 1 || e.vrepo.asked[0] != verifyAccountID {
		t.Fatalf("repo asked = %v, want the account id taken from the path", e.vrepo.asked)
	}
	if code, body := e.callAs(http.MethodPost, provisioncontract.InternalAccountVerifyPath, "not-a-uuid", nil); code != http.StatusNotFound || !strings.Contains(body, `"not_found"`) {
		t.Fatalf("verify of a non-uuid id = %d %s, want 404 not_found", code, body)
	}
	if code, body := e.callAs(http.MethodPost, provisioncontract.InternalAccountVerifyPath, "018f0000-0000-7000-8000-0000000000e2", nil); code != http.StatusNotFound || !strings.Contains(body, `"not_found"`) {
		t.Fatalf("verify of an unknown account = %d %s, want 404 not_found", code, body)
	}
}
