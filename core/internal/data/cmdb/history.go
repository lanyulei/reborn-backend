package data

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	"github.com/lanyulei/reborn/backend/kit/idgen"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"

	"github.com/jackc/pgx/v5"
)

var _ biz.HistoryRepo = (*historyRepo)(nil)

// stmtInsertHistory 单条历史。
const stmtInsertHistory = `INSERT INTO cmdb_ci_history (id, ci_id, action, diff, operator, source, request_id, create_time)
	 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`

// insertHistories 在事务内追加历史（资源/关系写操作同事务调用），并同事务往发件箱写 reborn.core.cmdb.ci.changed
// 事件（每个资源一条，关联变化按两端各一条）：历史落库 = 事件必然发出，任一失败整体回滚。
// 多条时走 pgx.Batch 一次往返（批量关联 / 级联退役一次上百条）：语句与参数同单条路径逐字一致，
// 只是不再逐行等应答；任一条失败即返回，由调用方的事务整体回滚。只有一条时保持原来的单次 Exec。
func insertHistories(ctx context.Context, d *basedata.Data, tx pgx.Tx, items []*biz.History) error {
	if err := insertHistoryRows(ctx, tx, items); err != nil {
		return err
	}
	return publishCIChanged(ctx, d, tx, items)
}

// publishCIChanged 按历史项往发件箱写变更事件：同一资源在一批里只发一条（取第一条的动作）。
func publishCIChanged(ctx context.Context, d *basedata.Data, tx pgx.Tx, items []*biz.History) error {
	if d == nil {
		return nil
	}
	seen := make(map[string]struct{}, len(items))
	for _, h := range items {
		if h == nil || h.CIID == "" {
			continue
		}
		if _, dup := seen[h.CIID]; dup {
			continue
		}
		seen[h.CIID] = struct{}{}
		id, err := idgen.NewID()
		if err != nil {
			return fmt.Errorf("generate event id: %w", err)
		}
		raw, err := json.Marshal(events.CmdbCIChanged{CIID: h.CIID, Action: h.Action})
		if err != nil {
			return fmt.Errorf("marshal ci changed event: %w", err)
		}
		ev := &eventbus.Event{ID: id, Topic: events.TopicCmdbCIChanged, Key: h.CIID, Time: time.Now().UTC(), Payload: raw}
		if err := d.PublishTx(ctx, basedata.TxOf(tx), ev); err != nil {
			return fmt.Errorf("publish ci changed event: %w", err)
		}
	}
	return nil
}

// insertHistoryRows 只写 cmdb_ci_history 的行。
func insertHistoryRows(ctx context.Context, tx pgx.Tx, items []*biz.History) error {
	batch := &pgx.Batch{}
	for _, h := range items {
		if h == nil {
			continue
		}
		diff, err := json.Marshal(h.Diff)
		if err != nil {
			return fmt.Errorf("marshal history diff: %w", err)
		}
		batch.Queue(stmtInsertHistory, h.ID, h.CIID, h.Action, diff, h.Operator, h.Source, h.RequestID, h.CreateTime)
	}
	switch batch.Len() {
	case 0:
		return nil
	case 1:
		q := batch.QueuedQueries[0]
		if _, err := tx.Exec(ctx, q.SQL, q.Arguments...); err != nil {
			return fmt.Errorf("insert cmdb history: %w", err)
		}
		return nil
	}
	results := tx.SendBatch(ctx, batch)
	for range batch.Len() {
		if _, err := results.Exec(); err != nil {
			_ = results.Close() // 首个错误已拿到；事务随调用方回滚
			return fmt.Errorf("insert cmdb history: %w", err)
		}
	}
	if err := results.Close(); err != nil {
		return fmt.Errorf("insert cmdb history: %w", err)
	}
	return nil
}

type historyRepo struct {
	data *basedata.Data
}

// NewHistoryRepo new a historyRepo.
func NewHistoryRepo(data *basedata.Data) *historyRepo { return &historyRepo{data: data} }

// ListByCI implements biz.HistoryRepo（时间倒序）。
func (r *historyRepo) ListByCI(ctx context.Context, ciID string, page, pageSize int64) ([]*biz.History, int64, error) {
	var total int64
	if err := r.data.Pool.QueryRow(ctx, "SELECT count(*) FROM cmdb_ci_history WHERE ci_id = $1", ciID).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count cmdb history: %w", err)
	}
	if total == 0 {
		return nil, 0, nil
	}
	rows, err := r.data.Pool.Query(ctx,
		`SELECT id, ci_id, action, diff, operator, source, request_id, create_time FROM cmdb_ci_history
		 WHERE ci_id = $1 ORDER BY create_time DESC, id DESC LIMIT $2 OFFSET $3`, ciID, pageSize, (page-1)*pageSize)
	if err != nil {
		return nil, 0, fmt.Errorf("list cmdb history: %w", err)
	}
	defer rows.Close()
	items := make([]*biz.History, 0, pageSize)
	for rows.Next() {
		var h biz.History
		var diff []byte
		if err := rows.Scan(&h.ID, &h.CIID, &h.Action, &diff, &h.Operator, &h.Source, &h.RequestID, &h.CreateTime); err != nil {
			return nil, 0, fmt.Errorf("scan cmdb history: %w", err)
		}
		if len(diff) > 0 {
			if err := json.Unmarshal(diff, &h.Diff); err != nil {
				return nil, 0, fmt.Errorf("decode cmdb history diff: %w", err)
			}
		}
		items = append(items, &h)
	}
	return items, total, rows.Err()
}

// historyCountCap 全局审计总数的计数上限（超过按 historyCountCap+1 返回：前端据此显示「10000+」）。
const historyCountCap = 10000

// List implements biz.HistoryRepo：全局审计，join 资源取名称/类型/环境（已删除资源仍可见）。
func (r *historyRepo) List(ctx context.Context, filter biz.HistoryFilter, page, pageSize int64) ([]*biz.History, int64, error) {
	where := []string{"true"}
	args := make([]any, 0, 8)
	add := func(cond string, value any) {
		args = append(args, value)
		where = append(where, strings.ReplaceAll(cond, "?", "$"+strconv.Itoa(len(args))))
	}
	if len(filter.CIIDs) > 0 {
		add("h.ci_id = ANY(?::uuid[])", dbx.TextArray(filter.CIIDs))
	}
	if len(filter.ModelCodes) > 0 {
		add("c.model_code = ANY(?)", dbx.TextArray(filter.ModelCodes))
	}
	if len(filter.Envs) > 0 {
		add("c.env = ANY(?)", dbx.TextArray(filter.Envs))
	}
	if len(filter.Grants) > 0 {
		add(grantsPredicate("c", "?"), grantsArg(filter.Grants))
	}
	if filter.ModelCode != "" {
		add("c.model_code = ?", filter.ModelCode)
	}
	if filter.Action != "" {
		add("h.action = ?", filter.Action)
	}
	if filter.Operator != "" {
		add("h.operator = ?", filter.Operator)
	}
	if filter.Keyword != "" {
		add("c.name ILIKE ?", dbx.LikeContains(filter.Keyword))
	}
	if filter.From != nil {
		add("h.create_time >= ?", *filter.From)
	}
	if filter.To != nil {
		add("h.create_time <= ?", *filter.To)
	}
	if filter.RequestID != "" {
		add("h.request_id = ?", filter.RequestID)
	}
	// 资源被彻底删除后资源行不在了：只有那条 purge 留痕仍出现在全局审计里（名称 / 类型取自它的 diff，其中
	// 不含属性值）；它此前的历史不再展示——那些 diff 带属性快照，资源与字段定义都没了就无从脱敏。
	// 上面按资源列（类型 / 环境 / 名称 / 数据范围）的条件对已不存在的资源恒不成立：带这些条件的查询与受限
	// 调用者看不到 purge 记录，行为与改动前的内连接一致。
	where = append(where, "(c.id IS NOT NULL OR h.action = '"+biz.ActionPurge+"')")
	from := " FROM cmdb_ci_history h LEFT JOIN cmdb_ci c ON c.id = h.ci_id WHERE " + strings.Join(where, " AND ")
	// 总数只数到上限：全局审计不带时间条件时是对整张历史表的计数，每翻一页数一次、越积越慢；超过上限的
	// 分页显示「historyCountCap+」即可，翻到那之后的页没有意义。
	var total int64
	if err := r.data.Pool.QueryRow(ctx, "SELECT count(*) FROM (SELECT 1"+from+" LIMIT "+strconv.Itoa(historyCountCap+1)+") capped", args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count cmdb history: %w", err)
	}
	if total == 0 {
		return nil, 0, nil
	}
	args = append(args, pageSize, (page-1)*pageSize)
	rows, err := r.data.Pool.Query(ctx,
		"SELECT h.id, h.ci_id, COALESCE(c.name, h.diff -> 'before' ->> 'name', ''), COALESCE(c.model_code, h.diff ->> 'modelCode', ''),"+
			" h.action, h.diff, h.operator, h.source, h.request_id, h.create_time"+from+
			" ORDER BY h.create_time DESC, h.id DESC LIMIT $"+strconv.Itoa(len(args)-1)+" OFFSET $"+strconv.Itoa(len(args)), args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list cmdb history: %w", err)
	}
	defer rows.Close()
	items := make([]*biz.History, 0, pageSize)
	for rows.Next() {
		var h biz.History
		var diff []byte
		if err := rows.Scan(&h.ID, &h.CIID, &h.CIName, &h.ModelCode, &h.Action, &diff, &h.Operator, &h.Source, &h.RequestID, &h.CreateTime); err != nil {
			return nil, 0, fmt.Errorf("scan cmdb history: %w", err)
		}
		if len(diff) > 0 {
			if err := json.Unmarshal(diff, &h.Diff); err != nil {
				return nil, 0, fmt.Errorf("decode history diff: %w", err)
			}
		}
		items = append(items, &h)
	}
	return items, total, rows.Err()
}

// ListAfter implements biz.HistoryRepo（按 ci_id + 时间走历史表索引）。
func (r *historyRepo) ListAfter(ctx context.Context, ciID string, after time.Time, limit int) ([]*biz.History, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT id, ci_id, action, diff, operator, source, request_id, create_time FROM cmdb_ci_history
		 WHERE ci_id = $1 AND create_time > $2 ORDER BY create_time DESC, id DESC LIMIT $3`, ciID, after, limit)
	if err != nil {
		return nil, fmt.Errorf("list cmdb history after: %w", err)
	}
	defer rows.Close()
	items := make([]*biz.History, 0, 16)
	for rows.Next() {
		var h biz.History
		var diff []byte
		if err := rows.Scan(&h.ID, &h.CIID, &h.Action, &diff, &h.Operator, &h.Source, &h.RequestID, &h.CreateTime); err != nil {
			return nil, fmt.Errorf("scan cmdb history: %w", err)
		}
		if len(diff) > 0 {
			if err := json.Unmarshal(diff, &h.Diff); err != nil {
				return nil, fmt.Errorf("decode cmdb history diff: %w", err)
			}
		}
		items = append(items, &h)
	}
	return items, rows.Err()
}
