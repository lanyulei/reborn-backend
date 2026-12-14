package data

import (
	"context"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/oncall"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.GroupRepo     = (*groupRepo)(nil)
	_ biz.UserDirectory = (*groupRepo)(nil)
)

// groupSelectColumns 分组查询列序；$1 为查询者用户 ID（空串 = 匿名，身份恒为 0）。
const groupSelectColumns = `g.id::text, g.name, g.description,
	(SELECT count(*) FROM oncall_group_member m WHERE m.group_id = g.id),
	(SELECT count(*) FROM oncall_schedule s WHERE s.group_id = g.id AND s.delete_time IS NULL),
	COALESCE((SELECT m.role FROM oncall_group_member m WHERE m.group_id = g.id AND m.user_id = NULLIF($1, '')::uuid), 0),
	g.create_time, g.update_time`

func scanGroup(scan func(dest ...any) error) (*biz.Group, error) {
	var g biz.Group
	if err := scan(&g.ID, &g.Name, &g.Description, &g.MemberCount, &g.ScheduleCount, &g.MyRole, &g.CreateTime, &g.UpdateTime); err != nil {
		return nil, err
	}
	return &g, nil
}

type groupRepo struct {
	data *basedata.Data
}

// NewGroupRepo new a groupRepo.
func NewGroupRepo(data *basedata.Data) *groupRepo { return &groupRepo{data: data} }

// List implements biz.GroupRepo（dbx.Page）。$1 是查询者用户 ID：选择列（groupSelectColumns）靠它算「我的身份」，
// 计数语句不选列、但实参表仍带着它，故条件里显式引用一次（`$1::text IS NOT NULL`）——否则 PG 推断不出 $1 的类型。
func (r *groupRepo) List(ctx context.Context, filter biz.GroupFilter, page, pageSize int64) ([]*biz.Group, int64, error) {
	cond := dbx.WhereArgs(filter.ViewerID).Raw("$1::text IS NOT NULL").Alive("g").Keyword([]string{"g.name"}, filter.Keyword)
	if filter.Mine {
		cond.Raw("EXISTS (SELECT 1 FROM oncall_group_member m WHERE m.group_id = g.id AND m.user_id = NULLIF($1, '')::uuid)")
	}
	items := make([]*biz.Group, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "oncall groups", Select: groupSelectColumns, From: "oncall_group g", Where: cond,
		Sort: dbx.Sort{"": "g.create_time DESC, g.id"}, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			g, err := scanGroup(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, g)
			return nil
		},
	})
	if err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// Get implements biz.GroupRepo.
func (r *groupRepo) Get(ctx context.Context, id, viewerID string) (*biz.Group, error) {
	g, err := scanGroup(r.data.Pool.QueryRow(ctx,
		"SELECT "+groupSelectColumns+" FROM oncall_group g WHERE g.id = $2 AND g.delete_time IS NULL", viewerID, id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrGroupNotFound, "get oncall group")
	}
	return g, nil
}

// ListMembers implements biz.GroupRepo.
func (r *groupRepo) ListMembers(ctx context.Context, groupID string) ([]*biz.Member, error) {
	return listMembers(ctx, r.data.Pool, groupID)
}

// listMembers 分组全部成员：管理员在前，其次按加入时间。
func listMembers(ctx context.Context, q querier, groupID string) ([]*biz.Member, error) {
	rows, err := q.Query(ctx,
		`SELECT m.user_id::text, COALESCE(u.username, ''), COALESCE(u.nickname, ''), m.role, `+userAvailableExpr+`,
		        EXISTS (SELECT 1 FROM oncall_schedule_member sm
		                JOIN oncall_schedule s ON s.id = sm.schedule_id AND s.delete_time IS NULL
		                WHERE s.group_id = m.group_id AND sm.user_id = m.user_id),
		        m.create_time
		 FROM oncall_group_member m LEFT JOIN "system_user" u ON u.id = m.user_id
		 WHERE m.group_id = $1 ORDER BY m.role, m.create_time, m.id`, groupID)
	if err != nil {
		return nil, fmt.Errorf("list oncall group members: %w", err)
	}
	defer rows.Close()
	items := make([]*biz.Member, 0, 16)
	for rows.Next() {
		var m biz.Member
		if err := rows.Scan(&m.UserID, &m.Username, &m.Nickname, &m.Role, &m.Available, &m.InRotation, &m.CreateTime); err != nil {
			return nil, fmt.Errorf("scan oncall group member: %w", err)
		}
		items = append(items, &m)
	}
	return items, rows.Err()
}

// ListUserRoles implements biz.GroupRepo.
func (r *groupRepo) ListUserRoles(ctx context.Context, userID string) (map[string]int32, error) {
	rows, err := r.data.Pool.Query(ctx, "SELECT group_id::text, role FROM oncall_group_member WHERE user_id = $1", userID)
	if err != nil {
		return nil, fmt.Errorf("list oncall user roles: %w", err)
	}
	defer rows.Close()
	roles := make(map[string]int32, 4)
	for rows.Next() {
		var id string
		var role int32
		if err := rows.Scan(&id, &role); err != nil {
			return nil, fmt.Errorf("scan oncall user role: %w", err)
		}
		roles[id] = role
	}
	return roles, rows.Err()
}

// ListAdminIDs implements biz.GroupRepo.
func (r *groupRepo) ListAdminIDs(ctx context.Context, groupID string) ([]string, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT m.user_id::text FROM oncall_group_member m JOIN "system_user" u ON u.id = m.user_id
		 WHERE m.group_id = $1 AND m.role = $2 AND u.delete_time IS NULL AND u.status = 1 ORDER BY m.create_time`,
		groupID, biz.MemberRoleAdmin)
	if err != nil {
		return nil, fmt.Errorf("list oncall group admins: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("scan oncall group admins: %w", err)
	}
	return ids, nil
}

// ListChangeLogs implements biz.GroupRepo：读 audit_event 里本模块、该值班组（scope）的记录（dbx.Page：计数只扫
// 主表，页数据再 JOIN 用户表取操作者展示名，用户查不到时退回记录里的登录名快照）。
func (r *groupRepo) ListChangeLogs(ctx context.Context, groupID, scheduleID string, page, pageSize int64) ([]*biz.ChangeLog, int64, error) {
	cond := dbx.Where().And("l.module = ?", biz.AuditModule().Code()).And("l.scope = ?", groupID)
	if scheduleID != "" {
		cond.And("l.object_type = ?", biz.AuditObjectSchedule).And("l.object_id = ?", scheduleID)
	}
	items := make([]*biz.ChangeLog, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "oncall change logs",
		Select: `l.id::text, l.scope, CASE WHEN l.object_type = 'schedule' THEN l.object_id ELSE '' END, l.action, l.summary, l.detail,
		        COALESCE(l.operator_id::text, ''), COALESCE(NULLIF(u.nickname, ''), u.username, l.operator_name), l.create_time`,
		From:      auditevent.Table + ` l LEFT JOIN "system_user" u ON u.id = l.operator_id`,
		CountFrom: auditevent.Table + " l",
		Where:     cond, Sort: dbx.Sort{"": "l.create_time DESC, l.id DESC"}, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			var l biz.ChangeLog
			var detail dbx.JSON[map[string]any]
			if err := rows.Scan(&l.ID, &l.GroupID, &l.ScheduleID, &l.Action, &l.Summary, &detail, &l.OperatorID, &l.OperatorName, &l.CreateTime); err != nil {
				return err
			}
			l.Detail = detail.V
			items = append(items, &l)
			return nil
		},
	})
	if err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// Candidates implements biz.UserDirectory（只取 ID、登录名、昵称；关键字为空即全部可用用户）。
func (r *groupRepo) Candidates(ctx context.Context, keyword string, limit int) ([]*biz.User, error) {
	cond := dbx.Where().Alive().Raw("status = 1").Keyword([]string{"username", "nickname"}, keyword)
	lim := cond.Add(limit) // 先登记 LIMIT 实参、再 Build：Build 返回的实参表是当时的快照
	where, args := cond.Build()
	rows, err := r.data.Pool.Query(ctx,
		`SELECT id::text, username, nickname FROM "system_user" WHERE `+where+" ORDER BY username, id LIMIT "+lim, args...)
	if err != nil {
		return nil, fmt.Errorf("list oncall user candidates: %w", err)
	}
	defer rows.Close()
	items := make([]*biz.User, 0, limit)
	for rows.Next() {
		u := biz.User{Available: true}
		if err := rows.Scan(&u.ID, &u.Username, &u.Nickname); err != nil {
			return nil, fmt.Errorf("scan oncall user candidate: %w", err)
		}
		items = append(items, &u)
	}
	return items, rows.Err()
}

// Lookup implements biz.UserDirectory.
func (r *groupRepo) Lookup(ctx context.Context, ids []string) (map[string]*biz.User, error) {
	return lookupUsers(ctx, r.data.Pool, ids)
}

// lookupUsers 按 ID 批量查询用户（含不可用用户；已删除的不返回）。
func lookupUsers(ctx context.Context, q querier, ids []string) (map[string]*biz.User, error) {
	out := make(map[string]*biz.User, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := q.Query(ctx,
		`SELECT u.id::text, u.username, u.nickname, COALESCE(u.phone, ''), u.status = 1
		 FROM "system_user" u WHERE u.id = ANY($1::uuid[]) AND u.delete_time IS NULL`, ids)
	if err != nil {
		return nil, fmt.Errorf("lookup oncall users: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var u biz.User
		if err := rows.Scan(&u.ID, &u.Username, &u.Nickname, &u.Phone, &u.Available); err != nil {
			return nil, fmt.Errorf("scan oncall user: %w", err)
		}
		out[u.ID] = &u
	}
	return out, rows.Err()
}
