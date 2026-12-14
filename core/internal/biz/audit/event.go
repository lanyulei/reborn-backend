// Package biz 是审计域（audit）的业务层：统一变更记录（audit_event）的检索，以及接入模块的清单。
// 记录由各模块在改数据的同时经 kit/auditevent 写入；本域只读，不 import 任何其他业务域——模块清单由组合根
// （internal/biz/audit_modules.go）汇总后注入。
package biz

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

// Event 一条变更记录（只读）。
type Event struct {
	ID         string
	Module     string
	ObjectType string
	ObjectID   string
	ObjectName string
	// Scope 对象所属的上一级（值班组 ID、模型编码、插件分组……）。
	Scope   string
	Action  string
	Summary string
	// Detail 变更明细的 JSON 对象文本。
	Detail string
	// OperatorID 操作人用户 ID；后台任务产生的记录为空。
	OperatorID   string
	OperatorName string
	ClientIP     string
	// RequestID 请求 ID（= 操作日志的日志 ID）。
	RequestID  string
	CreateTime time.Time
}

// EventFilter 变更记录的筛选条件；零值字段表示不过滤。
type EventFilter struct {
	Module     string
	ObjectType string
	ObjectID   string
	Scope      string
	Action     string
	// Operator 操作人登录名子串。
	Operator   string
	OperatorID string
	// Keyword 对象标识 / 对象名称 / 描述的子串。
	Keyword   string
	StartTime *time.Time
	EndTime   *time.Time
	RequestID string
}

// EventReader 变更记录只读仓储（data 实现）。
type EventReader interface {
	// ListEvents 时间倒序分页。
	ListEvents(ctx context.Context, filter EventFilter, page, pageSize int64) ([]*Event, int64, error)
}

// Modules 接入变更记录的全部模块，由组合根汇总。
type Modules []auditevent.Module

// EventUsecase 变更记录查询用例。
type EventUsecase struct {
	reader  EventReader
	modules []auditevent.Module
}

// NewEventUsecase new an EventUsecase：核对模块码不重复（两个模块用同一个码，记录就分不清是谁的），
// 清单按模块码排序后固定下来。
func NewEventUsecase(reader EventReader, modules Modules) (*EventUsecase, error) {
	sorted := slices.Clone(modules)
	slices.SortFunc(sorted, func(a, b auditevent.Module) int { return cmp.Compare(a.Code(), b.Code()) })
	for i, m := range sorted {
		if m.Code() == "" {
			return nil, fmt.Errorf("audit: module #%d is a zero auditevent.Module", i)
		}
		if i > 0 && sorted[i-1].Code() == m.Code() {
			return nil, fmt.Errorf("audit: duplicate module code %q", m.Code())
		}
	}
	return &EventUsecase{reader: reader, modules: sorted}, nil
}

// List 分页查询变更记录。
func (uc *EventUsecase) List(ctx context.Context, filter EventFilter, page, pageSize int64) ([]*Event, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	return uc.reader.ListEvents(ctx, filter, page, pageSize)
}

// Modules 接入的模块清单，按模块码升序（副本）。
func (uc *EventUsecase) Modules() []auditevent.Module { return slices.Clone(uc.modules) }
