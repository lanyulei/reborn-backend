package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
)

// opLogMem 内存版操作日志仓储（写 + 读），供 e2e 断言审计行。
type opLogMem struct {
	mu   sync.Mutex
	logs []*biz.OperationLog
}

func (m *opLogMem) WriteOperationLogs(_ context.Context, logs []*biz.OperationLog) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.logs = append(m.logs, logs...)
	return nil
}

func (m *opLogMem) ListOperationLogs(_ context.Context, filter biz.OperationLogFilter, page, pageSize int64) ([]*biz.OperationLog, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*biz.OperationLog
	for _, l := range m.logs {
		if filter.ID != "" && l.ID != filter.ID {
			continue
		}
		if filter.Operation != "" && !strings.HasPrefix(l.Operation, filter.Operation) {
			continue
		}
		if filter.Failed != nil && (*filter.Failed != (l.Status != 0)) {
			continue
		}
		out = append(out, l)
	}
	total := int64(len(out))
	start := min(int((page-1)*pageSize), len(out))
	end := min(start+int(pageSize), len(out))
	return out[start:end], total, nil
}

func (m *opLogMem) snapshot() []*biz.OperationLog {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]*biz.OperationLog(nil), m.logs...)
}

// 写操作审计：POST / PUT / DELETE（含被授权拒绝的）各记一行，凭据字段打码、对象标识来自 id；GET 不记。
func TestOperationAudit(t *testing.T) {
	t.Parallel()
	svc := newTestServices(t)
	recorder := biz.NewOperationLogRecorder(svc.opLogs, testLogger())
	srv := NewHTTPServer(&conf.Server{Http: &kitconf.HTTP{}}, testLogger(), svc.services(), svc.signer, svc.authz, AllRoles(), nil, nil, recorder, nil)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	admin := testBearer(t, svc.signer, e2eActorID)

	user := createUser(t, ts, admin, "audited")
	if code, _ := doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/system/user?page=1&page_size=10", admin, ""); code != http.StatusOK {
		t.Fatalf("list users = %d", code)
	}
	userBearer := testBearer(t, svc.signer, user.Id)
	if code, _ := doRequestWithToken(t, http.MethodDelete, ts.URL+"/api/v1/system/user/"+e2eActorID, userBearer, ""); code != http.StatusForbidden {
		t.Fatalf("unauthorized delete = %d, want 403", code)
	}
	if code, _ := doRequest(t, http.MethodPost, ts.URL+"/api/v1/login", `{"username":"nobody","password":"wrong-password"}`); code == http.StatusOK {
		t.Fatal("login must fail")
	}
	if err := recorder.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	logs := svc.opLogs.snapshot()
	byOp := map[string][]*biz.OperationLog{}
	for _, l := range logs {
		byOp[l.Operation] = append(byOp[l.Operation], l)
		if strings.HasPrefix(l.Operation, "/system.v1.UserService/ListUsers") {
			t.Fatalf("GET must not be audited: %+v", l)
		}
	}
	created := byOp["/system.v1.UserService/CreateUser"]
	if len(created) != 1 || created[0].Status != 0 || created[0].UserID != e2eActorID || created[0].Username != "e2e-actor" || created[0].Code != "system.user.create_user" {
		t.Fatalf("create user audit = %+v", created)
	}
	if strings.Contains(created[0].Request, "Passw0rd") || !strings.Contains(created[0].Request, `"password":"***"`) || !strings.Contains(created[0].Request, `"username":"audited"`) {
		t.Fatalf("request not masked: %s", created[0].Request)
	}
	denied := byOp["/system.v1.UserService/DeleteUser"]
	if len(denied) != 1 || denied[0].Status != http.StatusForbidden || denied[0].UserID != user.Id || denied[0].Target != e2eActorID {
		t.Fatalf("denied delete audit = %+v", denied)
	}
	// 登录 / 刷新令牌标了 no_audit（已有登录日志；匿名撞库不能把审计队列刷满）。
	if login := byOp["/system.v1.AuthService/Login"]; len(login) != 0 {
		t.Fatalf("login must not be audited (no_audit): %+v", login)
	}
	if denied[0].Latency < 0 || denied[0].CreateTime.After(time.Now()) {
		t.Fatalf("bad timing: %+v", denied[0])
	}
	// 按日志 ID（= 那次请求的服务端请求 ID）点查；不是 UUID 的值被参数校验拒绝。
	code, body := doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/system/operation-log?page=1&page_size=10&id="+created[0].ID, admin, "")
	if code != http.StatusOK || !strings.Contains(body, `"total":"1"`) && !strings.Contains(body, `"total":1`) || !strings.Contains(body, "CreateUser") {
		t.Fatalf("list operation logs by id = %d %s", code, body)
	}
	if code, _ := doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/system/operation-log?page=1&page_size=10&id=not-a-uuid", admin, ""); code != http.StatusBadRequest {
		t.Fatalf("non-uuid id = %d, want 400", code)
	}
	// 检索接口：按前缀与结果过滤。
	code, body = doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/system/operation-log?page=1&page_size=10&operation=/system.v1.UserService&failed=true", admin, "")
	if code != http.StatusOK || !strings.Contains(body, `"total":"1"`) && !strings.Contains(body, `"total":1`) || !strings.Contains(body, "DeleteUser") {
		t.Fatalf("list operation logs = %d %s", code, body)
	}
}

// 操作日志与各域变更留痕的关联：审计中间件给写请求生成的请求 ID（= 那一行操作日志的 ID）被资源变更历史记下，
// 两边可以互相找到——从操作日志按请求 ID 查出那次调用产生的变更，从变更的 requestId 查回操作日志。
func TestOperationAudit_LinksDomainHistory(t *testing.T) {
	t.Parallel()
	svc := newTestServices(t)
	recorder := biz.NewOperationLogRecorder(svc.opLogs, testLogger())
	srv := NewHTTPServer(&conf.Server{Http: &kitconf.HTTP{}}, testLogger(), svc.services(), svc.signer, svc.authz, AllRoles(), nil, nil, recorder, nil)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	admin := testBearer(t, svc.signer, e2eActorID)
	cmdbSetup(t, ts, admin)
	ci := createCI(t, ts, admin, `{"modelCode":"host","name":"linked-host","attrs":{"ip":"10.0.9.1","cores":4}}`)
	if err := recorder.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	var logID string
	for _, l := range svc.opLogs.snapshot() {
		if l.Operation == "/cmdb.v1.CmdbCIService/CreateCI" && l.Status == 0 {
			logID = l.ID
		}
	}
	if logID == "" {
		t.Fatal("create ci must be audited")
	}
	window := "&from=" + time.Now().Add(-time.Minute).UTC().Format(time.RFC3339) + "&to=" + time.Now().Add(time.Minute).UTC().Format(time.RFC3339)
	// 操作日志 → 变更明细：按请求 ID 查出这次调用写的那条历史。
	code, body := doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/cmdb/history?page=1&pageSize=10&requestId="+logID+window, admin, "")
	if code != http.StatusOK || !strings.Contains(body, ci.ID) || !strings.Contains(body, `"requestId":"`+logID+`"`) {
		t.Fatalf("history by request id = %d %s", code, body)
	}
	// 别的请求 ID 查不到。
	code, body = doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/cmdb/history?page=1&pageSize=10&requestId=no-such-request"+window, admin, "")
	if code != http.StatusOK || strings.Contains(body, ci.ID) {
		t.Fatalf("unknown request id = %d %s", code, body)
	}
	// 历史表没有 request_id 索引：不带时间窗口按请求 ID 查被拒绝（否则是对全部分区的扫描）。
	if code, body = doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/cmdb/history?page=1&pageSize=10&requestId="+logID, admin, ""); code != http.StatusBadRequest {
		t.Fatalf("request id without a time window = %d %s, want 400", code, body)
	}
	// 客户端自带请求 ID 时照旧用客户端的（既有行为不变）。
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, ts.URL+"/api/v1/cmdb/ci", strings.NewReader(`{"modelCode":"host","name":"client-rid-host","attrs":{"ip":"10.0.9.2","cores":4}}`))
	req.Header.Set("Authorization", "Bearer "+admin)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Request-Id", "client-req-1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("create with client request id = %d", resp.StatusCode)
	}
	if code, body = doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/cmdb/history?page=1&pageSize=10&requestId=client-req-1"+window, admin, ""); code != http.StatusOK || !strings.Contains(body, "client-rid-host") {
		t.Fatalf("history by client request id = %d %s", code, body)
	}
}
