package biz

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

const (
	sqOwner = "0198a2b0-0000-7000-8000-00000000c001"
	sqOther = "0198a2b0-0000-7000-8000-00000000c002"
	sqAdmin = "0198a2b0-0000-7000-8000-00000000c003"
)

// memSavedQueries 内存里的保存查询仓储。
type memSavedQueries struct {
	SavedQueryRepo
	rows map[string]*SavedQuery
}

func (m *memSavedQueries) CountPersonal(_ context.Context, owner string) (int64, error) {
	n := int64(0)
	for _, q := range m.rows {
		if q.OwnerID == owner && !q.Shared {
			n++
		}
	}
	return n, nil
}

func (m *memSavedQueries) Get(_ context.Context, id string) (*SavedQuery, error) {
	q, ok := m.rows[id]
	if !ok {
		return nil, ErrNotFound
	}
	cp := *q
	return &cp, nil
}

func (m *memSavedQueries) Create(_ context.Context, q *SavedQuery) error {
	if m.rows == nil {
		m.rows = map[string]*SavedQuery{}
	}
	cp := *q
	m.rows[q.ID] = &cp
	return nil
}

func (m *memSavedQueries) Update(_ context.Context, q *SavedQuery) error {
	if _, ok := m.rows[q.ID]; !ok {
		return ErrNotFound
	}
	cp := *q
	m.rows[q.ID] = &cp
	return nil
}

func (m *memSavedQueries) Delete(_ context.Context, id string) error {
	if _, ok := m.rows[id]; !ok {
		return ErrNotFound
	}
	delete(m.rows, id)
	return nil
}

// sqRoles 按用户分配角色：sqAdmin 是管理员，其余持有 r1。
type sqRoles struct{}

func (sqRoles) EnabledRoleIDs(_ context.Context, userID string) (bool, []string, error) {
	return userID == sqAdmin, []string{"r1"}, nil
}

func TestNormalizeSavedQuery(t *testing.T) {
	t.Parallel()
	ok := &SavedQuery{Name: " errors ", Signal: tc.SignalLog, Query: json.RawMessage("  {\"keyword\":\"timeout\"} \n")}
	if err := normalizeSavedQuery(ok); err != nil || ok.Name != "errors" || string(ok.Query) != `{"keyword":"timeout"}` {
		t.Fatalf("valid query: err=%v %+v", err, ok)
	}
	bad := []*SavedQuery{
		{Name: "", Signal: tc.SignalLog, Query: json.RawMessage(`{}`)},
		{Name: strings.Repeat("n", maxSavedQueryNameRunes+1), Signal: tc.SignalLog, Query: json.RawMessage(`{}`)},
		{Name: "a", Signal: tc.SignalLink, Query: json.RawMessage(`{}`)},
		{Name: "a", Signal: 0, Query: json.RawMessage(`{}`)},
		{Name: "a", Signal: tc.SignalLog, Query: nil},
		{Name: "a", Signal: tc.SignalLog, Query: json.RawMessage(`[]`)},
		{Name: "a", Signal: tc.SignalLog, Query: json.RawMessage(`null`)},
		{Name: "a", Signal: tc.SignalLog, Query: json.RawMessage(`{"a":`)},
		{Name: "a", Signal: tc.SignalTrace, Query: json.RawMessage(`{"pad":"` + strings.Repeat("x", MaxSavedQueryBytes) + `"}`)},
	}
	for i, q := range bad {
		if err := normalizeSavedQuery(q); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("case %d: err = %v, want ErrInvalidArgument", i, err)
		}
	}
}

func TestSavedQueryEditable(t *testing.T) {
	t.Parallel()
	personal := &SavedQuery{OwnerID: sqOwner}
	shared := &SavedQuery{OwnerID: sqOwner, Shared: true}
	cases := []struct {
		q       *SavedQuery
		user    string
		isAdmin bool
		want    bool
	}{
		{personal, sqOwner, false, true},
		{personal, sqOther, false, false},
		{personal, sqAdmin, true, false}, // 管理员也改不了别人的个人查询
		{shared, sqOwner, false, false},  // 公共查询的创建者不是管理员也改不了
		{shared, sqAdmin, true, true},
	}
	for i, c := range cases {
		if got := savedQueryEditable(c.q, c.user, c.isAdmin); got != c.want {
			t.Errorf("case %d: editable = %v, want %v", i, got, c.want)
		}
	}
}

func newSavedQueryUsecase(rules []*ScopeRule) (*SavedQueryUsecase, *memSavedQueries) {
	repo := &memSavedQueries{}
	scopes := NewScopeCalculator(ScopeDeps{Roles: sqRoles{}, Rules: &fakeRules{rules: rules}, K8s: &fakeK8s{}})
	return NewSavedQueryUsecase(repo, sqRoles{}, ruleTestDir{}, ruleTestDatasources{ds: ruleTestDatasource()}, scopes, nil), repo
}

func sq(name string, shared bool) *SavedQuery {
	return &SavedQuery{Name: name, Shared: shared, Signal: tc.SignalLog, Query: json.RawMessage(`{"keyword":"x"}`)}
}

// 个人查询只有本人可见可改可删（别人的按不存在处理）；公共查询人人可见，只有系统管理员能新建、修改、删除；
// 个人查询改成公共同样要管理员；信号保存后不可改。
func TestSavedQueryPermissions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	owner, other, admin := Caller{UserID: sqOwner}, Caller{UserID: sqOther}, Caller{UserID: sqAdmin}
	uc, repo := newSavedQueryUsecase(nil)

	if _, err := uc.Create(ctx, owner, sq("shared", true)); !errors.Is(err, ErrForbidden) {
		t.Fatalf("non-admin creating shared: err = %v, want ErrForbidden", err)
	}
	mine, err := uc.Create(ctx, owner, sq("mine", false))
	if err != nil || mine.OwnerID != sqOwner || !mine.Editable {
		t.Fatalf("create personal: %+v %v", mine, err)
	}
	pub, err := uc.Create(ctx, admin, sq("pub", true))
	if err != nil || !pub.Shared || !pub.Editable {
		t.Fatalf("admin create shared: %+v %v", pub, err)
	}

	// 别人的个人查询：按不存在处理。
	edit := sq("renamed", false)
	edit.ID = mine.ID
	if _, err := uc.Update(ctx, other, edit); !errors.Is(err, ErrNotFound) {
		t.Fatalf("other editing personal: err = %v, want ErrNotFound", err)
	}
	if err := uc.Delete(ctx, other, mine.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("other deleting personal: err = %v, want ErrNotFound", err)
	}
	if _, err := uc.Update(ctx, admin, edit); !errors.Is(err, ErrNotFound) {
		t.Fatalf("admin editing someone's personal: err = %v, want ErrNotFound", err)
	}
	// 本人：可改；改成公共要管理员；信号不可改。
	promote := sq("mine", true)
	promote.ID = mine.ID
	if _, err := uc.Update(ctx, owner, promote); !errors.Is(err, ErrForbidden) {
		t.Fatalf("owner promoting to shared: err = %v, want ErrForbidden", err)
	}
	signal := sq("mine", false)
	signal.ID, signal.Signal = mine.ID, tc.SignalTrace
	if _, err := uc.Update(ctx, owner, signal); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("changing signal: err = %v, want ErrInvalidArgument", err)
	}
	renamed, err := uc.Update(ctx, owner, edit)
	if err != nil || renamed.Name != "renamed" || renamed.OwnerID != sqOwner {
		t.Fatalf("owner editing: %+v %v", renamed, err)
	}
	// 公共查询：非管理员是 403，管理员可改可删。
	pubEdit := sq("pub-2", true)
	pubEdit.ID = pub.ID
	if _, err := uc.Update(ctx, owner, pubEdit); !errors.Is(err, ErrForbidden) {
		t.Fatalf("non-admin editing shared: err = %v, want ErrForbidden", err)
	}
	if err := uc.Delete(ctx, owner, pub.ID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("non-admin deleting shared: err = %v, want ErrForbidden", err)
	}
	if _, err := uc.Update(ctx, admin, pubEdit); err != nil {
		t.Fatalf("admin editing shared: %v", err)
	}
	if err := uc.Delete(ctx, admin, pub.ID); err != nil {
		t.Fatalf("admin deleting shared: %v", err)
	}
	if err := uc.Delete(ctx, owner, mine.ID); err != nil || len(repo.rows) != 0 {
		t.Fatalf("owner deleting personal: %v rows=%d", err, len(repo.rows))
	}

	// 个人查询的上限。
	for i := range MaxPersonalSavedQueries {
		repo.rows[string(rune(i))] = &SavedQuery{ID: string(rune(i)), OwnerID: sqOwner}
	}
	if _, err := uc.Create(ctx, owner, sq("over", false)); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("over personal cap: err = %v, want ErrInvalidArgument", err)
	}
}

// 绑定的数据源：须存在、信号一致、且调用者在它上面有数据范围——三种不满足都是同一句 400，不借报错探数据源。
// 编辑时数据源没换就不再查（数据源后来被删也能改名）。
func TestSavedQueryDatasourceScope(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	owner := Caller{UserID: sqOwner}
	bound := func(id string, signal int32) *SavedQuery {
		q := sq("q", false)
		q.DatasourceID, q.Signal = id, signal
		return q
	}

	// 没有任何范围规则：数据源存在但无权 → 400。
	denied, _ := newSavedQueryUsecase(nil)
	if _, err := denied.Create(ctx, owner, bound(ruleTestDS, tc.SignalLog)); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("no scope: err = %v, want ErrInvalidArgument", err)
	}
	uc, repo := newSavedQueryUsecase([]*ScopeRule{rule("", cond(tc.StdNamespace, "a"))})
	if _, err := uc.Create(ctx, owner, bound("0198a2b0-0000-7000-8000-00000000d999", tc.SignalLog)); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("missing datasource: err = %v, want ErrInvalidArgument", err)
	}
	if _, err := uc.Create(ctx, owner, bound("nope", tc.SignalLog)); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("malformed datasource id: err = %v, want ErrInvalidArgument", err)
	}
	if _, err := uc.Create(ctx, owner, bound(ruleTestDS, tc.SignalTrace)); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("signal mismatch: err = %v, want ErrInvalidArgument", err)
	}
	created, err := uc.Create(ctx, owner, bound(ruleTestDS, tc.SignalLog))
	if err != nil || created.DatasourceName != "prod-es" {
		t.Fatalf("in scope: %+v %v", created, err)
	}
	// 管理员看得到；有范围的人看得到名字；范围被收回后名字不再回填（但查询仍在）。
	none, _ := newSavedQueryUsecase(nil)
	none.repo = repo
	got, err := none.reload(ctx, created.ID, sqOwner, false)
	if err != nil || got.DatasourceName != "" {
		t.Fatalf("name must not leak without scope: %+v %v", got, err)
	}
	// 数据源没换：改名不再查数据源（这里把数据源换成不存在的仓储也能改）。
	none.datasources = ruleTestDatasources{}
	edit := bound(ruleTestDS, tc.SignalLog)
	edit.ID, edit.Name = created.ID, "renamed"
	if _, err := none.Update(ctx, owner, edit); err != nil {
		t.Fatalf("rename with unchanged datasource: %v", err)
	}
	// 换成别的数据源：重新查。
	edit.DatasourceID = "0198a2b0-0000-7000-8000-00000000d999"
	if _, err := none.Update(ctx, owner, edit); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("rebind to missing datasource: err = %v, want ErrInvalidArgument", err)
	}
}
