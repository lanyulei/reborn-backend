// Package data 是审计域（audit）的数据层：统一变更记录表 audit_event 的只读查询。写入不经过这里——各模块
// 经 kit/auditevent 在各自的事务里写；保留期清理在 data/system（与操作日志、登录日志的清理在一起）。
package data

import (
	"context"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/audit"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

var _ biz.EventReader = (*eventRepo)(nil)

// eventRepo audit_event 的 PostgreSQL 只读实现。
type eventRepo struct {
	data *basedata.Data
}

// NewEventRepo new an eventRepo.
func NewEventRepo(data *basedata.Data) *eventRepo { return &eventRepo{data: data} }

const eventSelectColumns = "id::text, module, object_type, object_id, object_name, scope, action, summary, detail::text, " +
	"coalesce(operator_id::text, ''), operator_name, client_ip, request_id, create_time"

// ListEvents implements biz.EventReader（dbx.Page，时间倒序）。
func (r *eventRepo) ListEvents(ctx context.Context, filter biz.EventFilter, page, pageSize int64) ([]*biz.Event, int64, error) {
	cond := dbx.Where()
	if filter.Module != "" {
		cond.And("module = ?", filter.Module)
	}
	if filter.ObjectType != "" {
		cond.And("object_type = ?", filter.ObjectType)
	}
	if filter.ObjectID != "" {
		cond.And("object_id = ?", filter.ObjectID)
	}
	if filter.Scope != "" {
		cond.And("scope = ?", filter.Scope)
	}
	if filter.Action != "" {
		cond.And("action = ?", filter.Action)
	}
	if filter.OperatorID != "" {
		cond.And("operator_id = ?::uuid", filter.OperatorID)
	}
	if filter.RequestID != "" {
		cond.And("request_id = ?", filter.RequestID)
	}
	if filter.StartTime != nil {
		cond.And("create_time >= ?", *filter.StartTime)
	}
	if filter.EndTime != nil {
		cond.And("create_time <= ?", *filter.EndTime)
	}
	cond.Keyword([]string{"operator_name"}, filter.Operator)
	cond.Keyword([]string{"object_id", "object_name", "summary"}, filter.Keyword)
	out := make([]*biz.Event, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "audit events", Select: eventSelectColumns, From: auditevent.Table, Where: cond,
		Sort: dbx.NewestFirst, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			var e biz.Event
			if err := rows.Scan(&e.ID, &e.Module, &e.ObjectType, &e.ObjectID, &e.ObjectName, &e.Scope, &e.Action, &e.Summary,
				&e.Detail, &e.OperatorID, &e.OperatorName, &e.ClientIP, &e.RequestID, &e.CreateTime); err != nil {
				return err
			}
			out = append(out, &e)
			return nil
		},
	})
	if err != nil {
		return nil, 0, err
	}
	return out, total, nil
}
