package biz

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	kc "github.com/lanyulei/reborn/backend/kit/k8scontract"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// execFakes 终端复核用的替身：角色、账号、名称、集群、授权、票据、数据面都在这一个结构上。
type execFakes struct {
	admin    bool
	roles    []string
	active   bool
	grants   map[string][]*RoleScope // 角色 ID → 授权
	grantErr error
	ticket   *ExecTicket
	dialed   []kc.ExecParams
}

func (f *execFakes) EnabledRoleIDs(context.Context, string) (bool, []string, error) {
	return f.admin, f.roles, nil
}
func (f *execFakes) Active(context.Context, string) (bool, error) { return f.active, nil }
func (f *execFakes) UserNames(context.Context, []string) (map[string]string, error) {
	return map[string]string{}, nil
}

func (f *execFakes) List(context.Context, ClusterFilter, int64, int64) ([]*Cluster, int64, error) {
	return nil, 0, nil
}

func (f *execFakes) Get(_ context.Context, id string) (*Cluster, error) {
	return &Cluster{ID: id, Enabled: true}, nil
}

func (f *execFakes) Options(context.Context, bool, []string) ([]*ClusterOption, error) {
	return nil, nil
}

func (f *execFakes) Grants(_ context.Context, roleIDs []string) ([]*RoleScope, error) {
	if f.grantErr != nil {
		return nil, f.grantErr
	}
	var out []*RoleScope
	for _, id := range roleIDs {
		out = append(out, f.grants[id]...)
	}
	return out, nil
}
func (f *execFakes) Create(context.Context, []byte, ExecTicket, time.Duration) error { return nil }
func (f *execFakes) Redeem(context.Context, []byte) (*ExecTicket, error) {
	if f.ticket == nil {
		return nil, ErrTicketInvalid
	}
	t := *f.ticket
	f.ticket = nil
	return &t, nil
}

func (f *execFakes) Call(context.Context, kc.Identity, string, string, any) ([]byte, error) {
	return nil, nil
}

func (f *execFakes) Stream(context.Context, kc.Identity, string, string, any) (io.ReadCloser, error) {
	return nil, nil
}

func (f *execFakes) DialExec(_ context.Context, _ kc.Identity, _ string, p kc.ExecParams) (ExecConn, error) {
	f.dialed = append(f.dialed, p)
	return nil, nil
}

func newExecPlanes(f *execFakes) *PlaneUsecase {
	planes := NewPlaneUsecase(f, f, f, f, f, f)
	NewAccessResolver(f, f, planes)
	return planes
}

const (
	execCluster = "018f3e1a-3333-7000-8000-000000000001"
	execOther   = "018f3e1a-3333-7000-8000-000000000002"
)

// 周期复核按终端所在的命名空间判定：该命名空间的授权被收回即 4xx（断开），哪怕同一集群别的命名空间还有授权；
// 没带命名空间的按旧口径。
func TestRevalidateExecByNamespace(t *testing.T) {
	t.Parallel()
	scope := func(cluster, ns string) *RoleScope {
		return &RoleScope{ClusterID: cluster, Namespace: ns, Level: kc.LevelEdit}
	}
	cases := []struct {
		name      string
		admin     bool
		grants    []*RoleScope
		namespace string
		ok        bool
	}{
		{"grant on the namespace", false, []*RoleScope{scope(execCluster, "team-a")}, "team-a", true},
		{"all-namespaces grant", false, []*RoleScope{scope(execCluster, kc.AllNamespaces)}, "team-a", true},
		{"read-only grant on the namespace still counts", false, []*RoleScope{{ClusterID: execCluster, Namespace: "team-a", Level: kc.LevelView}}, "team-a", true},
		{"platform admin", true, nil, "team-a", true},
		{"namespace grant revoked, another namespace remains", false, []*RoleScope{scope(execCluster, "team-b")}, "team-a", false},
		{"same namespace on another cluster only", false, []*RoleScope{scope(execOther, "team-a"), scope(execCluster, "team-b")}, "team-a", false},
		{"no grant at all", false, nil, "team-a", false},
		// 旧口径：授权里没带命名空间时，集群上有任意授权即可。
		{"legacy grant without namespace", false, []*RoleScope{scope(execCluster, "team-b")}, "", true},
		{"legacy grant without namespace, no grant", false, nil, "", false},
	}
	for _, c := range cases {
		f := &execFakes{admin: c.admin, active: true, roles: []string{"r1"}, grants: map[string][]*RoleScope{"r1": c.grants}}
		if c.admin {
			f.roles = nil
		}
		err := newExecPlanes(f).RevalidateExec(context.Background(), ExecGrant{UserID: "u1", ClusterID: execCluster, Namespace: c.namespace})
		if (err == nil) != c.ok {
			t.Errorf("%s: err = %v, want ok = %v", c.name, err, c.ok)
		}
		if err != nil {
			if code := kerrors.FromError(err).Code; code < 400 || code >= 500 {
				t.Errorf("%s: code = %d, want 4xx so that the connection is dropped", c.name, code)
			}
		}
	}

	// 授权暂时读不出来：5xx（调用方保留连接、下轮再查），不是断开。
	f := &execFakes{active: true, roles: []string{"r1"}, grantErr: errors.New("db down")}
	err := newExecPlanes(f).RevalidateExec(context.Background(), ExecGrant{UserID: "u1", ClusterID: execCluster, Namespace: "team-a"})
	if err == nil || kerrors.FromError(err).Code != 500 {
		t.Errorf("grants unreadable: err = %v, want 5xx", err)
	}
	// 账号停用：照旧 4xx。
	f = &execFakes{active: false, roles: []string{"r1"}, grants: map[string][]*RoleScope{"r1": {scope(execCluster, "team-a")}}}
	if err := newExecPlanes(f).RevalidateExec(context.Background(), ExecGrant{UserID: "u1", ClusterID: execCluster, Namespace: "team-a"}); !kerrors.Is(err, ErrTicketInvalid) {
		t.Errorf("inactive account: err = %v", err)
	}
}

// 建连：授权里带上票据的命名空间；接回已有会话时按该命名空间确认授权仍在，新建会话照旧交给集群判定。
func TestConnectExecGrantNamespace(t *testing.T) {
	t.Parallel()
	ticket := "0123456789abcdef0123456789abcdef0123456789abcdef"
	onlyB := map[string][]*RoleScope{"r1": {{ClusterID: execCluster, Namespace: "team-b", Level: kc.LevelEdit}}}

	// 新建会话：集群上有授权即可转给数据面（能否进入由集群判定，与原先一致）；授权带出命名空间。
	f := &execFakes{
		active: true, roles: []string{"r1"}, grants: onlyB,
		ticket: &ExecTicket{UserID: "u1", ClusterID: execCluster, Params: kc.ExecParams{Namespace: "team-a", Pod: "p"}},
	}
	_, grant, err := newExecPlanes(f).ConnectExec(context.Background(), ticket, "10.0.0.9")
	if err != nil || len(f.dialed) != 1 || grant != (ExecGrant{UserID: "u1", ClusterID: execCluster, Namespace: "team-a"}) {
		t.Fatalf("new session: grant = %+v, dialed = %d, err = %v", grant, len(f.dialed), err)
	}

	// 接回会话：该命名空间的授权已被收回 → 拒绝，不到数据面。
	f = &execFakes{
		active: true, roles: []string{"r1"}, grants: onlyB,
		ticket: &ExecTicket{UserID: "u1", ClusterID: execCluster, Params: kc.ExecParams{Namespace: "team-a", Pod: "p", SessionID: "s1"}},
	}
	if _, _, err := newExecPlanes(f).ConnectExec(context.Background(), ticket, ""); !kerrors.Is(err, ErrExecRevoked) || len(f.dialed) != 0 {
		t.Fatalf("resume after revocation: err = %v, dialed = %d; want revoked and no dial", err, len(f.dialed))
	}
	// 接回会话：授权仍在 → 照常。
	f = &execFakes{
		active: true, roles: []string{"r1"}, grants: onlyB,
		ticket: &ExecTicket{UserID: "u1", ClusterID: execCluster, Params: kc.ExecParams{Namespace: "team-b", Pod: "p", SessionID: "s1"}},
	}
	if _, _, err := newExecPlanes(f).ConnectExec(context.Background(), ticket, ""); err != nil || len(f.dialed) != 1 {
		t.Fatalf("resume with the grant in place: err = %v, dialed = %d", err, len(f.dialed))
	}
}
