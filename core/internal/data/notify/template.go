package data

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

// 编译期断言锁住 biz 契约。
var _ biz.TemplateRepo = (*templateRepo)(nil)

// templateRepo 模板仓储 PostgreSQL 实现；每次写操作同事务 bump
// notify_cfg_version('notify_template')（管道 10s 轮询刷新配置缓存），
// 更新恒 version+1（dispatch 记录 (template_id, version) 可复现历史通知）。
type templateRepo struct {
	data *basedata.Data
}

// NewTemplateRepo new a templateRepo.
func NewTemplateRepo(data *basedata.Data) *templateRepo {
	return &templateRepo{data: data}
}

// templateUniqueErrors 唯一约束名 → 业务哨兵（dbx.MapUniqueViolation）。
var templateUniqueErrors = map[string]error{
	"uk_notify_template_spec": biz.ErrTemplateSpecExists,
}

// templateSelectColumns 是模板查询列序，与 scanTemplate 对应。
const templateSelectColumns = "id, biz_id, event_type, channel_type, subject, body, version, enabled, create_time, update_time, format"

// scanTemplate 按列序扫描一行模板数据并解码为 DO。
func scanTemplate(scan func(dest ...any) error) (*biz.Template, error) {
	var (
		id, bizID, eventType, channelType string
		subject, body                     string
		version                           int32
		enabled                           bool
		createTime, updateTime            time.Time
		format                            string
	)
	if err := scan(&id, &bizID, &eventType, &channelType, &subject, &body,
		&version, &enabled, &createTime, &updateTime, &format); err != nil {
		return nil, err
	}
	return &biz.Template{
		ID:          id,
		BizID:       bizID,
		EventType:   eventType,
		ChannelType: channelType,
		Subject:     subject,
		Body:        body,
		Format:      format,
		Version:     version,
		Enabled:     enabled,
		CreateTime:  createTime,
		UpdateTime:  updateTime,
	}, nil
}

// CreateTemplate implements biz.TemplateRepo：落库并同事务 bump 版本。
func (r *templateRepo) CreateTemplate(ctx context.Context, tpl *biz.Template) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx,
			`INSERT INTO notify_template
			     (id, biz_id, event_type, channel_type, subject, body, version, enabled, create_time, update_time, create_user, update_user, format)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $11, COALESCE(NULLIF($12, ''), 'text'))`,
			tpl.ID, tpl.BizID, tpl.EventType, tpl.ChannelType, tpl.Subject, tpl.Body,
			tpl.Version, tpl.Enabled, tpl.CreateTime, tpl.UpdateTime, operatorArg(ctx), tpl.Format); err != nil {
			return dbx.MapUniqueViolation(err, templateUniqueErrors)
		}
		return bumpCfgVersion(ctx, tx, "notify_template")
	})
}

// UpdateTemplate implements biz.TemplateRepo：动态 SET 只允许静态列名白名单，
// 任何更新恒 version = version + 1（模板版本化，历史通知可复现）。
func (r *templateRepo) UpdateTemplate(ctx context.Context, id string, upd biz.TemplateUpdate) error {
	sets := make([]string, 0, 5)
	args := make([]any, 0, 6)
	add := func(column string, value any) {
		args = append(args, value)
		sets = append(sets, column+" = $"+strconv.Itoa(len(args)))
	}
	if upd.EventType != nil {
		add("event_type", *upd.EventType)
	}
	if upd.ChannelType != nil {
		add("channel_type", *upd.ChannelType)
	}
	if upd.Subject != nil {
		add("subject", *upd.Subject)
	}
	if upd.Body != nil {
		add("body", *upd.Body)
	}
	if upd.Format != nil {
		add("format", *upd.Format)
	}
	if upd.Enabled != nil {
		add("enabled", *upd.Enabled)
	}
	if len(sets) == 0 {
		return nil
	}
	add("update_user", operatorArg(ctx))
	sets = append(sets, "version = version + 1")

	args = append(args, id)
	query := "UPDATE notify_template SET " + strings.Join(sets, ", ") +
		", update_time = now() WHERE id = $" + strconv.Itoa(len(args)) + " AND delete_time IS NULL"
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, query, args...)
		if err != nil {
			return dbx.MapUniqueViolation(err, templateUniqueErrors)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrTemplateNotFound
		}
		return bumpCfgVersion(ctx, tx, "notify_template")
	})
}

// DeleteTemplate implements biz.TemplateRepo：软删并同事务 bump 版本。
func (r *templateRepo) DeleteTemplate(ctx context.Context, id string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			"UPDATE notify_template SET delete_time = now(), update_time = now(), delete_user = $2"+
				" WHERE id = $1 AND delete_time IS NULL", id, operatorArg(ctx))
		if err != nil {
			return fmt.Errorf("soft delete template: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrTemplateNotFound
		}
		return bumpCfgVersion(ctx, tx, "notify_template")
	})
}

// GetTemplate implements biz.TemplateRepo。
func (r *templateRepo) GetTemplate(ctx context.Context, id string) (*biz.Template, error) {
	row := r.data.Pool.QueryRow(ctx,
		"SELECT "+templateSelectColumns+" FROM notify_template WHERE id = $1 AND delete_time IS NULL", id)
	tpl, err := scanTemplate(row.Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrTemplateNotFound, "get template")
	}
	return tpl, nil
}

// ListTemplates implements biz.TemplateRepo：条件过滤 + 分页（dbx.Page）。
func (r *templateRepo) ListTemplates(ctx context.Context, filter biz.TemplateFilter, page, pageSize int64) ([]*biz.Template, int64, error) {
	cond := dbx.Where().Alive()
	if filter.BizID != "" {
		cond.And("biz_id = ?", filter.BizID)
	}
	cond.Keyword([]string{"event_type", "channel_type", "subject"}, filter.Keyword)
	if filter.EventType != nil {
		cond.And("event_type = ?", *filter.EventType)
	}
	if filter.ChannelType != nil {
		cond.And("channel_type = ?", *filter.ChannelType)
	}
	if filter.Enabled != nil {
		cond.And("enabled = ?", *filter.Enabled)
	}
	templates := make([]*biz.Template, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "templates", Select: templateSelectColumns, From: "notify_template", Where: cond,
		Sort: dbx.NewestFirst, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			item, err := scanTemplate(rows.Scan)
			if err != nil {
				return err
			}
			templates = append(templates, item)
			return nil
		},
	})
	if err != nil || total == 0 {
		return nil, 0, err
	}
	return templates, total, nil
}

// ListTemplatesByBiz implements biz 仓储接口：biz 内全部未删除行（不分页，配置表规模；路由试算用）。
func (r *templateRepo) ListTemplatesByBiz(ctx context.Context, bizID string) ([]*biz.Template, error) {
	rows, err := r.data.Pool.Query(ctx,
		"SELECT "+templateSelectColumns+" FROM notify_template WHERE biz_id = $1 AND delete_time IS NULL ORDER BY create_time", bizID)
	if err != nil {
		return nil, fmt.Errorf("list templates by biz: %w", err)
	}
	defer rows.Close()
	var out []*biz.Template
	for rows.Next() {
		item, err := scanTemplate(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan template: %w", err)
		}
		out = append(out, item)
	}
	return out, rows.Err()
}
