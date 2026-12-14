package biz

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// SavedQueryUsecase 保存的查询（管理面）。个人查询只有本人可见、可改、可删；公共查询所有人可见，只有系统管理员
// 可以新建、修改与删除（ErrForbidden）。
type SavedQueryUsecase struct {
	repo        SavedQueryRepo
	roles       RoleSource
	dir         Directory
	datasources DatasourceRepo
	scopes      *ScopeCalculator
	changes     *ChangeLog
}

// NewSavedQueryUsecase new a SavedQueryUsecase.
func NewSavedQueryUsecase(repo SavedQueryRepo, roles RoleSource, dir Directory, datasources DatasourceRepo, scopes *ScopeCalculator, changes *ChangeLog) *SavedQueryUsecase {
	return &SavedQueryUsecase{repo: repo, roles: roles, dir: dir, datasources: datasources, scopes: scopes, changes: changes}
}

const maxSavedQueryNameRunes = 64

// savedQueryEditable 能否修改 / 删除：公共查询须是系统管理员，个人查询须是本人。
func savedQueryEditable(q *SavedQuery, userID string, isAdmin bool) bool {
	if q.Shared {
		return isAdmin
	}
	return q.OwnerID == userID
}

// normalizeSavedQuery 校验并规整保存的查询的内容（纯函数）：名称、信号、检索条件是至多 MaxSavedQueryBytes 的
// JSON 对象（内容由前端定义，后端只管形态与大小）。
func normalizeSavedQuery(q *SavedQuery) error {
	if err := checkText("name", &q.Name, 1, maxSavedQueryNameRunes); err != nil {
		return err
	}
	if q.Signal != tc.SignalLog && q.Signal != tc.SignalTrace {
		return invalid("signal must be 1 (log) or 2 (trace)")
	}
	raw := bytes.TrimSpace(q.Query)
	if len(raw) == 0 || len(raw) > MaxSavedQueryBytes {
		return invalid("query is required and must be at most %d bytes", MaxSavedQueryBytes)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return invalid("query must be a JSON object")
	}
	q.Query = raw
	return nil
}

func (uc *SavedQueryUsecase) isAdmin(ctx context.Context, userID string) (bool, error) {
	admin, _, err := uc.roles.EnabledRoleIDs(ctx, userID)
	return admin, err
}

// checkDatasource 绑定的数据源须存在、与查询的信号一致（外链型没有可保存的查询），且调用者在它上面有数据范围。
// 三种不满足都是同一句话：不借报错让人试出某个数据源是否存在、是什么类型。
func (uc *SavedQueryUsecase) checkDatasource(ctx context.Context, userID string, q *SavedQuery) error {
	if q.DatasourceID == "" {
		return nil
	}
	ds, err := referencedDatasource(ctx, uc.datasources, q.DatasourceID)
	if err != nil {
		return err
	}
	scope, err := uc.scopes.For(ctx, userID, ds)
	if err != nil && !errors.Is(err, ErrScopeTooComplex) { // 范围过于复杂也算有授权（与 Visible 同口径）
		return err
	}
	if ds.Signal != q.Signal || (err == nil && scope.Denied()) {
		return invalid("the datasource does not exist")
	}
	return nil
}

// visibleNames 这些数据源里调用者看得到的（有数据范围的）那些的名称。公共查询绑定的数据源别人未必有范围：
// 看不到的不回填名称，不借公共查询把数据源的名字散出去。
func (uc *SavedQueryUsecase) visibleNames(ctx context.Context, userID string, ids []string) (map[string]string, error) {
	list := make([]*Datasource, 0, len(ids))
	for _, id := range ids {
		ds, err := uc.datasources.Get(ctx, id)
		if errors.Is(err, ErrDatasourceNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		list = append(list, ds)
	}
	visible, err := uc.scopes.Visible(ctx, userID, list)
	if err != nil {
		return nil, err
	}
	names := make(map[string]string, len(visible))
	for _, ds := range visible {
		names[ds.ID] = ds.Name
	}
	return names, nil
}

func (uc *SavedQueryUsecase) fill(ctx context.Context, items []*SavedQuery, userID string, isAdmin bool) error {
	var owners, dsIDs []string
	for _, q := range items {
		owners, dsIDs = append(owners, q.OwnerID), append(dsIDs, q.DatasourceID)
	}
	names, err := userNames(ctx, uc.dir, owners)
	if err != nil {
		return err
	}
	sources := map[string]string{}
	if dsIDs = distinctNonEmpty(dsIDs); len(dsIDs) > 0 {
		if sources, err = uc.visibleNames(ctx, userID, dsIDs); err != nil {
			return err
		}
	}
	for _, q := range items {
		q.OwnerName, q.DatasourceName = names[q.OwnerID], sources[q.DatasourceID]
		q.Editable = savedQueryEditable(q, userID, isAdmin)
	}
	return nil
}

// List 调用者的个人查询与全部公共查询（公共在前，其余按名称）；signal 为 0 不过滤。回填所有者显示名、数据源名
// 与 Editable。
func (uc *SavedQueryUsecase) List(ctx context.Context, caller Caller, signal int32) ([]*SavedQuery, error) {
	admin, err := uc.isAdmin(ctx, caller.UserID)
	if err != nil {
		return nil, err
	}
	items, err := uc.repo.List(ctx, caller.UserID, signal)
	if err != nil {
		return nil, err
	}
	return items, uc.fill(ctx, items, caller.UserID, admin)
}

func (uc *SavedQueryUsecase) reload(ctx context.Context, id, userID string, admin bool) (*SavedQuery, error) {
	q, err := uc.repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return q, uc.fill(ctx, []*SavedQuery{q}, userID, admin)
}

// Create 保存一个查询（所有者 = 调用者）。校验：内容至多 MaxSavedQueryBytes、个人查询至多 MaxPersonalSavedQueries、
// Shared=true 要求系统管理员（ErrForbidden）。同一范围内名称重复返回 ErrNameExists。
func (uc *SavedQueryUsecase) Create(ctx context.Context, caller Caller, q *SavedQuery) (*SavedQuery, error) {
	admin, err := uc.isAdmin(ctx, caller.UserID)
	if err != nil {
		return nil, err
	}
	if q.Shared && !admin {
		return nil, Detail(ErrForbidden, "only system administrators can maintain shared queries")
	}
	if err := normalizeSavedQuery(q); err != nil {
		return nil, err
	}
	if err := uc.checkDatasource(ctx, caller.UserID, q); err != nil {
		return nil, err
	}
	if !q.Shared {
		n, err := uc.repo.CountPersonal(ctx, caller.UserID)
		if err != nil {
			return nil, err
		}
		if n >= MaxPersonalSavedQueries {
			return nil, invalid("at most %d personal saved queries per user", MaxPersonalSavedQueries)
		}
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	q.ID, q.OwnerID = id, caller.UserID
	if err := uc.repo.Create(ctx, q); err != nil {
		return nil, err
	}
	uc.changes.record(ctx, auditObjectSavedQuery, id, q.Name, auditCreate, nil, savedQuerySnapshot(q))
	return uc.reload(ctx, id, caller.UserID, admin)
}

// editable 读取查询并要求调用者能修改它。别人的个人查询按不存在处理（ErrNotFound，不泄露它存在）；
// 公共查询人人可见，非管理员改它返回 ErrForbidden。
func (uc *SavedQueryUsecase) editable(ctx context.Context, userID, id string) (*SavedQuery, bool, error) {
	admin, err := uc.isAdmin(ctx, userID)
	if err != nil {
		return nil, false, err
	}
	cur, err := uc.repo.Get(ctx, id)
	if err != nil {
		return nil, false, err
	}
	if !savedQueryEditable(cur, userID, admin) {
		if cur.Shared {
			return nil, false, Detail(ErrForbidden, "only system administrators can maintain shared queries")
		}
		return nil, false, ErrNotFound
	}
	return cur, admin, nil
}

// Update 整体替换（q.ID 必填；signal 与所有者不变）。个人查询只有本人可改（别人的按不存在处理，ErrNotFound）；
// 公共查询、或把个人查询改成公共，要求系统管理员。
func (uc *SavedQueryUsecase) Update(ctx context.Context, caller Caller, q *SavedQuery) (*SavedQuery, error) {
	cur, admin, err := uc.editable(ctx, caller.UserID, q.ID)
	if err != nil {
		return nil, err
	}
	if q.Shared && !admin {
		return nil, Detail(ErrForbidden, "only system administrators can maintain shared queries")
	}
	if q.Signal != cur.Signal {
		return nil, invalid("signal cannot be changed after the query is saved")
	}
	q.OwnerID = cur.OwnerID
	if err := normalizeSavedQuery(q); err != nil {
		return nil, err
	}
	// 数据源没换就不再查：绑定的数据源后来被删了，不该让人连名字都改不了。
	if q.DatasourceID != cur.DatasourceID {
		if err := uc.checkDatasource(ctx, caller.UserID, q); err != nil {
			return nil, err
		}
	}
	if err := uc.repo.Update(ctx, q); err != nil {
		return nil, err
	}
	uc.changes.record(ctx, auditObjectSavedQuery, q.ID, q.Name, auditUpdate, savedQuerySnapshot(cur), savedQuerySnapshot(q))
	return uc.reload(ctx, q.ID, caller.UserID, admin)
}

// Delete 删除保存的查询；权限口径同 Update。
func (uc *SavedQueryUsecase) Delete(ctx context.Context, caller Caller, id string) error {
	cur, _, err := uc.editable(ctx, caller.UserID, id)
	if err != nil {
		return err
	}
	if err := uc.repo.Delete(ctx, id); err != nil {
		return err
	}
	uc.changes.record(ctx, auditObjectSavedQuery, id, cur.Name, auditDelete, savedQuerySnapshot(cur), nil)
	return nil
}
