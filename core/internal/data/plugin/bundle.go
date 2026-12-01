// Package data 是插件域（plugin）的仓储实现：插件包登记表（plugin_bundle / plugin_item）
// 的读写、操作记录（plugin_audit）的写入与查询，以及各宿主服务写入的事实表
// （plugin_instance / plugin_host / plugin_discovery）的只读查询。
package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/plugin"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/plugin"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// 编译期断言锁住 biz 契约。
var _ biz.BundleRepo = (*bundleRepo)(nil)

// liveWindow 宿主上报的行（实例状态 / 心跳 / 发现结果）多久没有更新即视为已下线
// （宿主每轮比对都会上报）；以 SQL interval 字面量拼进语句，判定一律用数据库时钟。
const liveWindow = "2 minutes"

// liveCondition 「该行在线」的 SQL 条件；column 为上报时间列。
func liveCondition(column string) string {
	return column + " > now() - interval '" + liveWindow + "'"
}

// staleCondition 「该行已下线」的 SQL 条件（liveCondition 的反面）。
func staleCondition(column string) string {
	return column + " <= now() - interval '" + liveWindow + "'"
}

// bundleRepo 插件包仓储 PostgreSQL 实现。limits / meta 为 jsonb（结构见 kit/pluginhost），
// 以文本传参并显式 ::jsonb；改动类操作先 FOR UPDATE 锁行，再在同一事务内落库。
type bundleRepo struct {
	data *basedata.Data
}

// NewBundleRepo new a bundleRepo.
func NewBundleRepo(data *basedata.Data) *bundleRepo {
	return &bundleRepo{data: data}
}

// querier 是连接池与事务共有的查询面。
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// mapBundleUniqueViolation 将唯一约束冲突（23505）按约束名映射为业务哨兵错误。
func mapBundleUniqueViolation(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == pgerrcode.UniqueViolation {
		switch pgErr.ConstraintName {
		case "uk_plugin_bundle_name":
			return biz.ErrBundleNameExists
		case "uk_plugin_bundle_sha256":
			return biz.ErrBundleDigestExists
		case "plugin_item_pkey":
			return biz.ErrItemNameExists
		}
	}
	return err
}

// bundleSelectColumns 是插件包查询列序，与 scanBundle 对应（id 转文本，sha256 为 char(64) 无填充）。
const bundleSelectColumns = "id::text, group_code, name, version, file_name, sha256::text, signature, limits, enabled, revision, restart_seq, remark, create_time, update_time"

// scanBundle 按列序扫描一行插件包并解码为 DO（不含插件清单与实例汇总）。
func scanBundle(scan func(dest ...any) error) (*biz.Bundle, error) {
	var (
		b      biz.Bundle
		limits []byte
	)
	if err := scan(&b.ID, &b.Group, &b.Name, &b.Version, &b.FileName, &b.SHA256, &b.Signature, &limits,
		&b.Enabled, &b.Revision, &b.RestartSeq, &b.Remark, &b.CreateTime, &b.UpdateTime); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(limits, &b.Limits); err != nil {
		return nil, fmt.Errorf("decode limits of bundle %s: %w", b.Name, err)
	}
	return &b, nil
}

// scanItem 扫描一行插件（列序：name, bundle_id, group_code, title, meta）。
func scanItem(scan func(dest ...any) error) (*biz.Item, error) {
	var (
		item biz.Item
		meta []byte
	)
	if err := scan(&item.Name, &item.BundleID, &item.Group, &item.Title, &meta); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(meta, &item.Meta); err != nil {
		return nil, fmt.Errorf("decode meta of plugin %s: %w", item.Name, err)
	}
	return &item, nil
}

// attachItems 一条查询取回这些插件包的全部插件并挂到各自的包上（按插件名升序）。
func attachItems(ctx context.Context, q querier, bundles []*biz.Bundle) error {
	if len(bundles) == 0 {
		return nil
	}
	byID := make(map[string]*biz.Bundle, len(bundles))
	ids := make([]string, 0, len(bundles))
	for _, b := range bundles {
		byID[b.ID] = b
		ids = append(ids, b.ID)
	}
	rows, err := q.Query(ctx,
		"SELECT name, bundle_id::text, group_code, title, meta FROM plugin_item WHERE bundle_id = ANY($1::uuid[]) ORDER BY name", ids)
	if err != nil {
		return fmt.Errorf("list plugin items: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		item, err := scanItem(rows.Scan)
		if err != nil {
			return fmt.Errorf("scan plugin item: %w", err)
		}
		if b := byID[item.BundleID]; b != nil {
			b.Items = append(b.Items, *item)
		}
	}
	return rows.Err()
}

// attachInstanceSummary 一条聚合查询补上这些插件包的在线实例汇总：最近
// instanceLiveWindow 内上报过的实例数，以及其中异常的个数（加载失败、被隔离或规格版本落后）。
// 状态为 disabled 的实例规格版本落后不算异常（停用的包宿主不加载），口径同 biz.Instance.Failed。
func attachInstanceSummary(ctx context.Context, q querier, bundles []*biz.Bundle) error {
	if len(bundles) == 0 {
		return nil
	}
	byID := make(map[string]*biz.Bundle, len(bundles))
	ids := make([]string, 0, len(bundles))
	for _, b := range bundles {
		byID[b.ID] = b
		ids = append(ids, b.ID)
	}
	rows, err := q.Query(ctx,
		`SELECT i.bundle_id::text, count(*),
		        count(*) FILTER (WHERE i.state IN ($2, $3) OR (i.state <> $4 AND i.revision <> b.revision))
		 FROM plugin_instance i
		 JOIN plugin_bundle b ON b.id = i.bundle_id
		 WHERE i.bundle_id = ANY($1::uuid[]) AND `+liveCondition("i.report_time")+`
		 GROUP BY i.bundle_id`,
		ids, pluginhost.StateFailed, plugin.StateQuarantined, plugin.StateDisabled)
	if err != nil {
		return fmt.Errorf("summarize plugin instances: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			id            string
			total, failed int64
		)
		if err := rows.Scan(&id, &total, &failed); err != nil {
			return fmt.Errorf("scan plugin instance summary: %w", err)
		}
		if b := byID[id]; b != nil {
			b.InstanceTotal, b.InstanceFailed = total, failed
		}
	}
	return rows.Err()
}

// insertItems 写入一个插件包的插件清单；插件名被别的包占用 → ErrItemNameExists。
func insertItems(ctx context.Context, tx pgx.Tx, bundleID, group string, items []biz.Item) error {
	for i := range items {
		meta, err := json.Marshal(items[i].Meta)
		if err != nil {
			return fmt.Errorf("encode meta of plugin %s: %w", items[i].Name, err)
		}
		if _, err := tx.Exec(ctx,
			"INSERT INTO plugin_item (name, bundle_id, group_code, title, meta) VALUES ($1, $2, $3, $4, $5::jsonb)",
			items[i].Name, bundleID, group, items[i].Title, string(meta)); err != nil {
			return mapBundleUniqueViolation(fmt.Errorf("insert plugin item: %w", err))
		}
	}
	return nil
}

// writeAudit 在变更所在的事务里写一条操作记录；entry 为 nil 不写。
func writeAudit(ctx context.Context, tx pgx.Tx, bundle *biz.Bundle, entry *biz.AuditEntry) error {
	if entry == nil {
		return nil
	}
	id, err := idgen.NewID()
	if err != nil {
		return err
	}
	detail, err := json.Marshal(entry.Detail)
	if err != nil {
		return fmt.Errorf("encode plugin audit detail: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO plugin_audit (id, bundle_id, group_code, bundle_name, action, detail, operator)
		 VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7)`,
		id, bundle.ID, bundle.Group, bundle.Name, entry.Action, string(detail), basedata.OperatorArg(ctx)); err != nil {
		return fmt.Errorf("insert plugin audit: %w", err)
	}
	return nil
}

// lockBundle 锁住目标行及其插件行（FOR UPDATE）并读出当前插件包（含插件清单）。
// 插件行的锁在用例层的引用检查之前拿到：新建引用某插件的业务数据时会对该插件行加共享锁
// （如采集源的创建），两边因此互斥——要么这边等对方提交后在引用检查里看到新引用，
// 要么对方等这边提交后发现插件已不在。
func lockBundle(ctx context.Context, tx pgx.Tx, id string) (*biz.Bundle, error) {
	current, err := scanBundle(tx.QueryRow(ctx,
		"SELECT "+bundleSelectColumns+" FROM plugin_bundle WHERE id = $1 FOR UPDATE", id).Scan)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, biz.ErrBundleNotFound
		}
		return nil, fmt.Errorf("lock plugin bundle: %w", err)
	}
	rows, err := tx.Query(ctx,
		"SELECT name, bundle_id::text, group_code, title, meta FROM plugin_item WHERE bundle_id = $1 ORDER BY name FOR UPDATE", id)
	if err != nil {
		return nil, fmt.Errorf("lock plugin items: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		item, err := scanItem(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan plugin item: %w", err)
		}
		current.Items = append(current.Items, *item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("lock plugin items: %w", err)
	}
	return current, nil
}

// CreateBundle implements biz.BundleWriter：包、插件清单与操作记录同一事务落库；revision 取列缺省 1。
func (r *bundleRepo) CreateBundle(ctx context.Context, bundle *biz.Bundle, audit *biz.AuditEntry) error {
	limits, err := json.Marshal(bundle.Limits)
	if err != nil {
		return fmt.Errorf("encode plugin limits: %w", err)
	}
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx,
			`INSERT INTO plugin_bundle
			     (id, group_code, name, version, file_name, sha256, signature, limits, enabled, remark, create_user, update_user)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9, $10, $11, $11)`,
			bundle.ID, bundle.Group, bundle.Name, bundle.Version, bundle.FileName, bundle.SHA256,
			dbx.NilIfEmptyBytes(bundle.Signature), string(limits), bundle.Enabled, bundle.Remark,
			basedata.OperatorArg(ctx)); err != nil {
			return mapBundleUniqueViolation(fmt.Errorf("insert plugin bundle: %w", err))
		}
		if err := insertItems(ctx, tx, bundle.ID, bundle.Group, bundle.Items); err != nil {
			return err
		}
		return writeAudit(ctx, tx, bundle, audit)
	})
}

// MutateBundle implements biz.BundleWriter：锁行 → 用例层算改动 → 改动与操作记录同一事务落库。
// revision / restart_seq 只按改动里的标记各自 +1，update_time / update_user 恒刷新；
// 改动标了 Skip 则什么都不写。
func (r *bundleRepo) MutateBundle(ctx context.Context, id string, mutate func(ctx context.Context, current *biz.Bundle) (*biz.BundleMutation, error)) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		current, err := lockBundle(ctx, tx, id)
		if err != nil {
			return err
		}
		m, err := mutate(ctx, current)
		if err != nil {
			return err
		}
		if m.Skip {
			return nil
		}
		limits, err := json.Marshal(m.Next.Limits)
		if err != nil {
			return fmt.Errorf("encode plugin limits: %w", err)
		}
		if _, err := tx.Exec(ctx,
			`UPDATE plugin_bundle
			 SET version = $2, file_name = $3, sha256 = $4, signature = $5, limits = $6::jsonb, enabled = $7, remark = $8,
			     revision = revision + CASE WHEN $9::boolean THEN 1 ELSE 0 END,
			     restart_seq = restart_seq + CASE WHEN $10::boolean THEN 1 ELSE 0 END,
			     update_time = now(), update_user = $11
			 WHERE id = $1`,
			id, m.Next.Version, m.Next.FileName, m.Next.SHA256, dbx.NilIfEmptyBytes(m.Next.Signature), string(limits),
			m.Next.Enabled, m.Next.Remark, m.BumpRevision, m.BumpRestart, basedata.OperatorArg(ctx)); err != nil {
			return mapBundleUniqueViolation(fmt.Errorf("update plugin bundle: %w", err))
		}
		if m.ReplaceItems {
			if _, err := tx.Exec(ctx, "DELETE FROM plugin_item WHERE bundle_id = $1", id); err != nil {
				return fmt.Errorf("clear plugin items: %w", err)
			}
			if err := insertItems(ctx, tx, id, current.Group, m.Next.Items); err != nil {
				return err
			}
		}
		return writeAudit(ctx, tx, current, m.Audit)
	})
}

// DeleteBundle implements biz.BundleWriter：锁行 → guard 放行 → 硬删（外键级联清插件与实例状态）
// → 写操作记录（无外键，包删除后保留）。
func (r *bundleRepo) DeleteBundle(ctx context.Context, id string, guard func(ctx context.Context, current *biz.Bundle) (*biz.AuditEntry, error)) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		current, err := lockBundle(ctx, tx, id)
		if err != nil {
			return err
		}
		audit, err := guard(ctx, current)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "DELETE FROM plugin_bundle WHERE id = $1", id); err != nil {
			return fmt.Errorf("delete plugin bundle: %w", err)
		}
		return writeAudit(ctx, tx, current, audit)
	})
}

// GetBundle implements biz.BundleReader。
func (r *bundleRepo) GetBundle(ctx context.Context, id string) (*biz.Bundle, error) {
	bundle, err := scanBundle(r.data.Pool.QueryRow(ctx,
		"SELECT "+bundleSelectColumns+" FROM plugin_bundle WHERE id = $1", id).Scan)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, biz.ErrBundleNotFound
		}
		return nil, fmt.Errorf("get plugin bundle: %w", err)
	}
	if err := attachItems(ctx, r.data.Pool, []*biz.Bundle{bundle}); err != nil {
		return nil, err
	}
	return bundle, nil
}

// ListBundles implements biz.BundleReader：条件过滤 + 分页；插件清单与实例汇总各用
// 一条按本页 ID 的查询补齐（无 N+1）。
func (r *bundleRepo) ListBundles(ctx context.Context, filter biz.BundleFilter, page, pageSize int64) ([]*biz.Bundle, int64, error) {
	where := []string{"true"}
	args := make([]any, 0, 4)
	if filter.Group != "" {
		args = append(args, filter.Group)
		where = append(where, "group_code = $"+strconv.Itoa(len(args)))
	}
	if filter.Keyword != "" {
		args = append(args, dbx.LikeContains(filter.Keyword))
		n := strconv.Itoa(len(args))
		where = append(where, "(name ILIKE $"+n+" OR remark ILIKE $"+n+")")
	}
	whereClause := strings.Join(where, " AND ")

	var total int64
	if err := r.data.Pool.QueryRow(ctx,
		"SELECT count(*) FROM plugin_bundle WHERE "+whereClause, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count plugin bundles: %w", err)
	}
	if total == 0 {
		return nil, 0, nil
	}

	args = append(args, pageSize, (page-1)*pageSize)
	query := "SELECT " + bundleSelectColumns + " FROM plugin_bundle WHERE " + whereClause +
		" ORDER BY create_time DESC, id DESC LIMIT $" + strconv.Itoa(len(args)-1) +
		" OFFSET $" + strconv.Itoa(len(args))
	bundles, err := r.queryBundles(ctx, query, args...)
	if err != nil {
		return nil, 0, err
	}
	if err := attachItems(ctx, r.data.Pool, bundles); err != nil {
		return nil, 0, err
	}
	if err := attachInstanceSummary(ctx, r.data.Pool, bundles); err != nil {
		return nil, 0, err
	}
	return bundles, total, nil
}

// queryBundles 执行插件包列表查询并扫描全部行。
func (r *bundleRepo) queryBundles(ctx context.Context, query string, args ...any) ([]*biz.Bundle, error) {
	rows, err := r.data.Pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list plugin bundles: %w", err)
	}
	defer rows.Close()
	var bundles []*biz.Bundle
	for rows.Next() {
		bundle, err := scanBundle(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan plugin bundle: %w", err)
		}
		bundles = append(bundles, bundle)
	}
	return bundles, rows.Err()
}

// FindItem implements biz.BundleReader：不存在返回 (nil, nil)。
func (r *bundleRepo) FindItem(ctx context.Context, group, name string) (*biz.Item, error) {
	item, err := scanItem(r.data.Pool.QueryRow(ctx,
		"SELECT name, bundle_id::text, group_code, title, meta FROM plugin_item WHERE group_code = $1 AND name = $2",
		group, name).Scan)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("find plugin item: %w", err)
	}
	return item, nil
}

// ListItems implements biz.BundleReader：一条查询（plugin_item 连 plugin_bundle），按插件名升序。
func (r *bundleRepo) ListItems(ctx context.Context, group string) ([]*biz.ItemInfo, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT i.name, i.bundle_id::text, i.group_code, i.title, i.meta, b.enabled
		 FROM plugin_item i
		 JOIN plugin_bundle b ON b.id = i.bundle_id
		 WHERE i.group_code = $1
		 ORDER BY i.name`, group)
	if err != nil {
		return nil, fmt.Errorf("list plugin items of group %s: %w", group, err)
	}
	defer rows.Close()
	var items []*biz.ItemInfo
	for rows.Next() {
		var enabled bool
		item, err := scanItem(func(dest ...any) error { return rows.Scan(append(dest, &enabled)...) })
		if err != nil {
			return nil, fmt.Errorf("scan plugin item: %w", err)
		}
		items = append(items, &biz.ItemInfo{Item: *item, BundleEnabled: enabled})
	}
	return items, rows.Err()
}

// ListInstances implements biz.InstanceReader：stale 按数据库时钟、in_sync 按当前 revision 在 SQL 里算好。
func (r *bundleRepo) ListInstances(ctx context.Context, bundleID string) ([]*biz.Instance, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT i.instance_id, i.revision, i.version, i.state, i.isolation, i.pid, i.starts, i.memory_bytes, i.last_error,
		        i.report_time, `+staleCondition("i.report_time")+`, i.revision = b.revision
		 FROM plugin_instance i
		 JOIN plugin_bundle b ON b.id = i.bundle_id
		 WHERE i.bundle_id = $1
		 ORDER BY i.instance_id`, bundleID)
	if err != nil {
		return nil, fmt.Errorf("list plugin instances: %w", err)
	}
	defer rows.Close()
	var instances []*biz.Instance
	for rows.Next() {
		var (
			inst       biz.Instance
			reportTime time.Time
		)
		if err := rows.Scan(&inst.InstanceID, &inst.Revision, &inst.Version, &inst.State, &inst.Isolation, &inst.PID,
			&inst.Starts, &inst.MemoryBytes, &inst.LastError, &reportTime, &inst.Stale, &inst.InSync); err != nil {
			return nil, fmt.Errorf("scan plugin instance: %w", err)
		}
		inst.ReportTime = reportTime
		instances = append(instances, &inst)
	}
	return instances, rows.Err()
}
