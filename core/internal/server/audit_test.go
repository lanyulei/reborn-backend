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
	login := byOp["/system.v1.AuthService/Login"]
	if len(login) != 1 || login[0].UserID != "" || login[0].Status == 0 || !strings.Contains(login[0].Request, `"password":"***"`) {
		t.Fatalf("anonymous login audit = %+v", login)
	}
	if login[0].Latency < 0 || login[0].CreateTime.After(time.Now()) {
		t.Fatalf("bad timing: %+v", login[0])
	}
	// 检索接口：按前缀与结果过滤。
	code, body := doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/system/operation-log?page=1&page_size=10&operation=/system.v1.UserService&failed=true", admin, "")
	if code != http.StatusOK || !strings.Contains(body, `"total":"1"`) && !strings.Contains(body, `"total":1`) || !strings.Contains(body, "DeleteUser") {
		t.Fatalf("list operation logs = %d %s", code, body)
	}
}
