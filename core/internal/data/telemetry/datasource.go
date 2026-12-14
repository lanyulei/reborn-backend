package data

import (
	"context"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"

	"github.com/jackc/pgx/v5"
)

// datasourceColumns 数据源查询列序。凭据两列不读出，只取密码 / 令牌是否已设置；健康状态来自数据面写的
// telemetry_datasource_health（没有行 = 从未探活）。
const (
	datasourceColumns = `d.id::text, d.name, d.kind, d.signal, d.spec, d.secret IS NOT NULL, d.enabled, d.description, d.version,
	d.create_time, d.update_time, COALESCE(d.update_user::text, ''),
	COALESCE(h.status, 0), COALESCE(h.error, ''), COALESCE(h.latency_ms, 0), h.check_time`
	datasourceFrom = `telemetry_datasource d LEFT JOIN telemetry_datasource_health h ON h.datasource_id = d.id`
	// maxEnabledDatasources 一次读出的启用数据源上限（选项、可用状态、关联解析用）。
	maxEnabledDatasources = 1000
	// inUseListed 删除被拒时列出的关联规则名个数。
	inUseListed = 5
)

// datasourceSort 列表排序：按名称。
var datasourceSort = dbx.Sort{"": "d.name, d.id"}

func scanDatasource(scan func(dest ...any) error) (*biz.Datasource, error) {
	var d biz.Datasource
	var spec dbx.JSON[tc.DatasourceSpec]
	if err := scan(&d.ID, &d.Name, &d.Kind, &d.Signal, &spec, &d.HasSecret, &d.Enabled, &d.Description, &d.Version,
		&d.CreateTime, &d.UpdateTime, &d.UpdateUser,
		&d.HealthStatus, &d.HealthError, &d.HealthLatencyMs, &d.HealthTime); err != nil {
		return nil, err
	}
	d.Spec = spec.V
	return &d, nil
}

// datasourceRepo implements biz.DatasourceRepo（表 telemetry_datasource / telemetry_datasource_health）。
type datasourceRepo struct {
	data *basedata.Data
}

// NewDatasourceRepo new a datasourceRepo.
func NewDatasourceRepo(data *basedata.Data) *datasourceRepo { return &datasourceRepo{data: data} }

// List implements biz.DatasourceRepo.
func (r *datasourceRepo) List(ctx context.Context, filter biz.DatasourceFilter, page, pageSize int64) ([]*biz.Datasource, int64, error) {
	c := dbx.Where().Alive("d")
	if filter.Keyword != nil {
		c.Keyword([]string{"d.name", "d.spec->'connection'->>'url'", "d.description"}, *filter.Keyword)
	}
	if filter.Signal != nil {
		c.And("d.signal = ?", *filter.Signal)
	}
	if filter.Kind != nil {
		c.And("d.kind = ?", *filter.Kind)
	}
	if filter.Enabled != nil {
		c.And("d.enabled = ?", *filter.Enabled)
	}
	items := make([]*biz.Datasource, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "telemetry datasources", Select: datasourceColumns, From: datasourceFrom, CountFrom: "telemetry_datasource d",
		Where: c, Sort: datasourceSort, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			d, err := scanDatasource(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, d)
			return nil
		},
	})
	if err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// ListEnabled implements biz.DatasourceRepo.
func (r *datasourceRepo) ListEnabled(ctx context.Context, signal int32) ([]*biz.Datasource, error) {
	rows, err := r.data.Pool.Query(ctx, "SELECT "+datasourceColumns+" FROM "+datasourceFrom+
		` WHERE d.delete_time IS NULL AND d.enabled AND ($1::int = 0 OR d.signal = $1::int) ORDER BY d.name, d.id LIMIT $2`,
		signal, maxEnabledDatasources)
	if err != nil {
		return nil, fmt.Errorf("list enabled telemetry datasources: %w", err)
	}
	defer rows.Close()
	items := make([]*biz.Datasource, 0, 16)
	for rows.Next() {
		d, err := scanDatasource(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan telemetry datasource: %w", err)
		}
		items = append(items, d)
	}
	return items, rows.Err()
}

// Get implements biz.DatasourceRepo.
func (r *datasourceRepo) Get(ctx context.Context, id string) (*biz.Datasource, error) {
	d, err := scanDatasource(r.data.Pool.QueryRow(ctx,
		"SELECT "+datasourceColumns+" FROM "+datasourceFrom+" WHERE d.id = $1 AND d.delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrDatasourceNotFound, "get telemetry datasource")
	}
	return d, nil
}

// Names implements biz.DatasourceRepo.
func (r *datasourceRepo) Names(ctx context.Context, ids []string) (map[string]string, error) {
	out := make(map[string]string, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := r.data.Pool.Query(ctx,
		"SELECT id::text, name FROM telemetry_datasource WHERE id = ANY($1::uuid[]) AND delete_time IS NULL", ids)
	if err != nil {
		return nil, fmt.Errorf("list telemetry datasource names: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, name string
		if err := rows.Scan(&id, &name); err != nil {
			return nil, fmt.Errorf("scan telemetry datasource name: %w", err)
		}
		out[id] = name
	}
	return out, rows.Err()
}

// ListNames implements biz.DatasourceRepo.
func (r *datasourceRepo) ListNames(ctx context.Context, signal int32) ([]*biz.DatasourceName, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT id::text, name, signal, kind, enabled FROM telemetry_datasource
		 WHERE delete_time IS NULL AND ($1::int = 0 OR signal = $1::int) ORDER BY name, id LIMIT $2`,
		signal, maxEnabledDatasources)
	if err != nil {
		return nil, fmt.Errorf("list telemetry datasource names: %w", err)
	}
	defer rows.Close()
	items := make([]*biz.DatasourceName, 0, 16)
	for rows.Next() {
		var d biz.DatasourceName
		if err := rows.Scan(&d.ID, &d.Name, &d.Signal, &d.Kind, &d.Enabled); err != nil {
			return nil, fmt.Errorf("scan telemetry datasource name: %w", err)
		}
		items = append(items, &d)
	}
	return items, rows.Err()
}

// Secrets implements biz.DatasourceRepo：唯一选出凭据两列的查询。
func (r *datasourceRepo) Secrets(ctx context.Context, id string) (*biz.DatasourceSecrets, error) {
	var s biz.DatasourceSecrets
	err := r.data.Pool.QueryRow(ctx,
		"SELECT secret, headers_secret FROM telemetry_datasource WHERE id = $1 AND delete_time IS NULL", id).Scan(&s.Secret, &s.HeadersSecret)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrDatasourceNotFound, "get telemetry datasource secrets")
	}
	return &s, nil
}

func datasourceWriteErr(err error, what string) error {
	if dbx.IsUniqueViolation(err, "uk_telemetry_datasource_name") {
		return biz.ErrDatasourceNameExists
	}
	return fmt.Errorf("%s telemetry datasource: %w", what, err)
}

// Create implements biz.DatasourceRepo.
func (r *datasourceRepo) Create(ctx context.Context, ds *biz.Datasource, secrets biz.DatasourceSecrets, userID string) error {
	_, err := r.data.Pool.Exec(ctx,
		`INSERT INTO telemetry_datasource (id, name, kind, signal, spec, secret, headers_secret, enabled, description, create_user, update_user)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $10)`,
		ds.ID, ds.Name, ds.Kind, ds.Signal, dbx.JSON[tc.DatasourceSpec]{V: ds.Spec},
		dbx.NilIfEmptyBytes(secrets.Secret), dbx.NilIfEmptyBytes(secrets.HeadersSecret), ds.Enabled, ds.Description, dbx.NilIfEmpty(userID))
	if err != nil {
		return datasourceWriteErr(err, "insert")
	}
	return nil
}

// Update implements biz.DatasourceRepo。kind / signal 不可改；健康状态归数据面，不在此写。
func (r *datasourceRepo) Update(ctx context.Context, ds *biz.Datasource, secrets *biz.DatasourceSecrets, userID string) error {
	var secret, headers any
	if secrets != nil {
		secret, headers = dbx.NilIfEmptyBytes(secrets.Secret), dbx.NilIfEmptyBytes(secrets.HeadersSecret)
	}
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE telemetry_datasource SET name = $3, spec = $4, enabled = $5, description = $6,
		   secret = CASE WHEN $7::boolean THEN $8::bytea ELSE secret END,
		   headers_secret = CASE WHEN $7::boolean THEN $9::bytea ELSE headers_secret END,
		   version = version + 1, update_time = now(), update_user = $10
		 WHERE id = $1 AND version = $2 AND delete_time IS NULL`,
		ds.ID, ds.Version, ds.Name, dbx.JSON[tc.DatasourceSpec]{V: ds.Spec}, ds.Enabled, ds.Description,
		secrets != nil, secret, headers, dbx.NilIfEmpty(userID))
	if err != nil {
		return datasourceWriteErr(err, "update")
	}
	if tag.RowsAffected() == 0 {
		return dbx.MissingOrConflict(ctx, r.data.Pool, "telemetry_datasource", ds.ID, biz.ErrDatasourceNotFound, biz.ErrVersionConflict)
	}
	return nil
}

// refsQuerier 引用统计用的读面（连接池与事务都行）。
type refsQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// datasourceRefs 统计仍引用该数据源的范围规则、关联规则（附前几个名字）、公共的保存查询。个人的保存查询不算：
// 它们只有本人可见可删，管理员既看不到也清不掉，算进来会让数据源永远删不掉；删除数据源时把它们解除绑定。
func datasourceRefs(ctx context.Context, q refsQuerier, id string) (biz.DatasourceRefs, error) {
	var refs biz.DatasourceRefs
	err := q.QueryRow(ctx,
		`SELECT (SELECT count(*) FROM telemetry_scope_rule WHERE datasource_id = $1 AND delete_time IS NULL),
		        (SELECT count(*) FROM telemetry_link_rule WHERE datasource_id = $1 AND delete_time IS NULL),
		        (SELECT count(*) FROM telemetry_saved_query WHERE datasource_id = $1 AND shared)`, id).
		Scan(&refs.ScopeRules, &refs.LinkRules, &refs.SavedQueries)
	if err != nil {
		return refs, fmt.Errorf("count references to telemetry datasource: %w", err)
	}
	if refs.LinkRules == 0 {
		return refs, nil
	}
	rows, err := q.Query(ctx,
		"SELECT name FROM telemetry_link_rule WHERE datasource_id = $1 AND delete_time IS NULL ORDER BY name LIMIT $2", id, inUseListed)
	if err != nil {
		return refs, fmt.Errorf("list link rules referencing telemetry datasource: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return refs, fmt.Errorf("scan link rule referencing telemetry datasource: %w", err)
		}
		refs.LinkRuleNames = append(refs.LinkRuleNames, name)
	}
	return refs, rows.Err()
}

// Delete implements biz.DatasourceRepo。先行锁数据源行，再在同一个事务里查引用：有引用返回 biz.DatasourceInUse
// （说明被谁引用）。软删同时清掉凭据密文——已删除的数据源不该再留着可解密的凭据——与它的健康状态行。
// 规则 / 保存的查询新建时不锁数据源行：与删除并发时可能留下一条指向已删数据源的引用，它们按「数据源已删除」
// 展示且不再生效，无害。
func (r *datasourceRepo) Delete(ctx context.Context, id, userID string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		var locked string
		err := tx.QueryRow(ctx, "SELECT id::text FROM telemetry_datasource WHERE id = $1 AND delete_time IS NULL FOR UPDATE", id).Scan(&locked)
		if err != nil {
			return dbx.OrNotFoundf(err, biz.ErrDatasourceNotFound, "lock telemetry datasource")
		}
		refs, err := datasourceRefs(ctx, tx, id)
		if err != nil {
			return err
		}
		if refs.Any() {
			return biz.DatasourceInUse(refs)
		}
		if _, err := tx.Exec(ctx,
			`UPDATE telemetry_datasource SET delete_time = now(), delete_user = $2, secret = NULL, headers_secret = NULL, version = version + 1
			 WHERE id = $1`, id, dbx.NilIfEmpty(userID)); err != nil {
			return fmt.Errorf("delete telemetry datasource: %w", err)
		}
		if _, err := tx.Exec(ctx, "DELETE FROM telemetry_datasource_health WHERE datasource_id = $1", id); err != nil {
			return fmt.Errorf("delete telemetry datasource health: %w", err)
		}
		// 个人的保存查询解除绑定（打开时改用当前选中的数据源），不阻塞删除。
		if _, err := tx.Exec(ctx, "UPDATE telemetry_saved_query SET datasource_id = NULL, update_time = now() WHERE datasource_id = $1 AND NOT shared", id); err != nil {
			return fmt.Errorf("unbind personal saved queries of telemetry datasource: %w", err)
		}
		// 脱敏规则的作用数据源里去掉它：留着一个已删除的 ID 既没有意义，也让「作用数据源」的清单对不上。只剩它一个
		// 的规则会变成作用于全部数据源——这是去掉一个限定条件的自然结果，与先手工把它从规则里去掉再删数据源一样。
		// 版本号一并递增：正在编辑这条规则的人保存时会得到冲突，刷新后看到数据源已不在。
		if _, err := tx.Exec(ctx,
			`UPDATE telemetry_mask_rule SET datasource_ids = array_remove(datasource_ids, $1::uuid), version = version + 1, update_time = now()
			 WHERE $1::uuid = ANY(datasource_ids)`, id); err != nil {
			return fmt.Errorf("detach telemetry datasource from mask rules: %w", err)
		}
		return nil
	})
}

// InUse implements biz.DatasourceRepo.
func (r *datasourceRepo) InUse(ctx context.Context, id string) (bool, error) {
	refs, err := datasourceRefs(ctx, r.data.Pool, id)
	return refs.Any(), err
}
