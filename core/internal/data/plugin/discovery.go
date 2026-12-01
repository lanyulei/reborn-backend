package data

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/plugin"
)

// discoveryAggregateSelect 按（分组、文件名、摘要）聚合发现行的列（与 scanDiscovery 对应）。
// 清单的一致性按 jsonb 语义比较（count(DISTINCT manifest)：键序、空白不影响），签名按字节比较；
// 「第一条」一律按实例标识升序取，结果稳定。
const discoveryAggregateSelect = `SELECT group_code, file_name, sha256::text, max(size_bytes),
       count(*), count(manifest), count(DISTINCT manifest),
       (array_agg(manifest::text ORDER BY instance_id) FILTER (WHERE manifest IS NOT NULL))[1],
       coalesce((array_agg(manifest_error ORDER BY instance_id) FILTER (WHERE manifest_error <> ''))[1], ''),
       count(signature), count(DISTINCT signature),
       (array_agg(signature ORDER BY instance_id) FILTER (WHERE signature IS NOT NULL))[1],
       bool_and(signature_ok),
       array_agg(instance_id ORDER BY instance_id)
FROM plugin_discovery`

// discoveryGroupBy 聚合键与输出顺序。
const discoveryGroupBy = " GROUP BY group_code, file_name, sha256 ORDER BY group_code, file_name, sha256"

// scanDiscovery 扫描一行聚合结果并折算成事实：清单只在每行都有且全部相同时给出，
// 签名只在每行都有且逐字节相同时给出。
func scanDiscovery(scan func(dest ...any) error) (*biz.DiscoveryRecord, error) {
	var (
		rec                                biz.DiscoveryRecord
		rows, manifests, distinctManifests int64
		signatures, distinctSignatures     int64
		manifest                           *string
		signature                          []byte
	)
	if err := scan(&rec.Group, &rec.FileName, &rec.SHA256, &rec.SizeBytes,
		&rows, &manifests, &distinctManifests, &manifest, &rec.ManifestError,
		&signatures, &distinctSignatures, &signature, &rec.SignatureVerified, &rec.InstanceIDs); err != nil {
		return nil, err
	}
	switch {
	case manifests == rows && distinctManifests == 1 && manifest != nil:
		rec.Manifest = []byte(*manifest)
	case distinctManifests > 1 || (manifests > 0 && manifests < rows):
		rec.ManifestDiffers = true
	}
	if signatures == rows && distinctSignatures == 1 {
		rec.Signed, rec.Signature = true, signature
	}
	return &rec, nil
}

// ListDiscoveries implements biz.DiscoveryReader：一条聚合查询，只算在线的发现行。
func (r *bundleRepo) ListDiscoveries(ctx context.Context, group string) ([]*biz.DiscoveryRecord, error) {
	query := discoveryAggregateSelect + " WHERE " + liveCondition("report_time")
	args := make([]any, 0, 1)
	if group != "" {
		args = append(args, group)
		query += " AND group_code = $1"
	}
	query += discoveryGroupBy + " LIMIT " + strconv.Itoa(biz.MaxListRows)
	rows, err := r.data.Pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list plugin discoveries: %w", err)
	}
	defer rows.Close()
	var out []*biz.DiscoveryRecord
	for rows.Next() {
		rec, err := scanDiscovery(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan plugin discovery: %w", err)
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

// GetDiscovery implements biz.DiscoveryReader：没有在线实例上报过这份文件返回 (nil, nil)。
func (r *bundleRepo) GetDiscovery(ctx context.Context, group, fileName, sha256 string) (*biz.DiscoveryRecord, error) {
	rows, err := r.data.Pool.Query(ctx,
		discoveryAggregateSelect+" WHERE "+liveCondition("report_time")+
			" AND group_code = $1 AND file_name = $2 AND sha256 = $3"+discoveryGroupBy,
		group, fileName, sha256)
	if err != nil {
		return nil, fmt.Errorf("get plugin discovery: %w", err)
	}
	defer rows.Close()
	if !rows.Next() {
		return nil, rows.Err()
	}
	rec, err := scanDiscovery(rows.Scan)
	if err != nil {
		return nil, fmt.Errorf("scan plugin discovery: %w", err)
	}
	return rec, nil
}

// LiveHostTotals implements biz.DiscoveryReader：各分组在线的宿主实例数。
func (r *bundleRepo) LiveHostTotals(ctx context.Context) (map[string]int64, error) {
	rows, err := r.data.Pool.Query(ctx,
		"SELECT group_code, count(*) FROM plugin_host WHERE "+liveCondition("report_time")+" GROUP BY group_code")
	if err != nil {
		return nil, fmt.Errorf("count live plugin hosts: %w", err)
	}
	defer rows.Close()
	totals := make(map[string]int64)
	for rows.Next() {
		var (
			group string
			total int64
		)
		if err := rows.Scan(&group, &total); err != nil {
			return nil, fmt.Errorf("scan live plugin hosts: %w", err)
		}
		totals[group] = total
	}
	return totals, rows.Err()
}

// FindBundles implements biz.DiscoveryReader：一条查询按摘要 / 包名取候选插件包（不含插件清单）。
func (r *bundleRepo) FindBundles(ctx context.Context, sha256s, names []string) ([]*biz.Bundle, error) {
	if len(sha256s) == 0 && len(names) == 0 {
		return nil, nil
	}
	// 空切片而非 NULL：ANY(NULL) 的结果是 NULL，虽不影响 OR 的另一半，显式更清楚。
	if sha256s == nil {
		sha256s = []string{}
	}
	if names == nil {
		names = []string{}
	}
	return r.queryBundles(ctx,
		"SELECT "+bundleSelectColumns+" FROM plugin_bundle WHERE sha256::text = ANY($1::text[]) OR name = ANY($2::text[]) ORDER BY name",
		sha256s, names)
}

// PreviousDigests implements biz.DiscoveryReader：升级记录里的 from_sha256。
func (r *bundleRepo) PreviousDigests(ctx context.Context, bundleIDs []string) (map[string][]string, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT DISTINCT a.bundle_id::text, a.detail->>'from_sha256'
		 FROM plugin_audit a
		 WHERE a.action = 'upgrade' AND a.bundle_id::text = ANY($1) AND a.detail->>'from_sha256' IS NOT NULL`, bundleIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string][]string)
	for rows.Next() {
		var id, sha string
		if err := rows.Scan(&id, &sha); err != nil {
			return nil, err
		}
		out[id] = append(out[id], sha)
	}
	return out, rows.Err()
}

// ListHosts implements biz.HostReader：stale 按数据库时钟在 SQL 里算好。
func (r *bundleRepo) ListHosts(ctx context.Context, group string) ([]*biz.Host, error) {
	query := "SELECT instance_id, group_code, isolation, signature_required, conflict, start_time, report_time, " +
		staleCondition("report_time") + " FROM plugin_host"
	args := make([]any, 0, 1)
	if group != "" {
		args = append(args, group)
		query += " WHERE group_code = $1"
	}
	query += " ORDER BY group_code, instance_id LIMIT " + strconv.Itoa(biz.MaxListRows)
	rows, err := r.data.Pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list plugin hosts: %w", err)
	}
	defer rows.Close()
	var out []*biz.Host
	for rows.Next() {
		var h biz.Host
		if err := rows.Scan(&h.InstanceID, &h.Group, &h.Isolation, &h.SignatureRequired, &h.Conflict,
			&h.StartTime, &h.ReportTime, &h.Stale); err != nil {
			return nil, fmt.Errorf("scan plugin host: %w", err)
		}
		out = append(out, &h)
	}
	return out, rows.Err()
}

// ListAudits implements biz.AuditReader：按发生时间倒序分页；操作者显示名取用户的昵称
// （未设置则登录名），用户查不到为空。
func (r *bundleRepo) ListAudits(ctx context.Context, filter biz.AuditFilter, page, pageSize int64) ([]*biz.Audit, int64, error) {
	where := "true"
	args := make([]any, 0, 3)
	if filter.BundleID != "" {
		args = append(args, filter.BundleID)
		where = "a.bundle_id = $1"
	}
	var total int64
	if err := r.data.Pool.QueryRow(ctx,
		"SELECT count(*) FROM plugin_audit a WHERE "+where, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count plugin audits: %w", err)
	}
	if total == 0 {
		return nil, 0, nil
	}
	args = append(args, pageSize, (page-1)*pageSize)
	rows, err := r.data.Pool.Query(ctx,
		`SELECT a.id::text, a.bundle_id::text, a.group_code, a.bundle_name, a.action, a.detail,
		        coalesce(a.operator::text, ''), coalesce(nullif(u.nickname, ''), u.username, ''), a.create_time
		 FROM plugin_audit a
		 LEFT JOIN "system_user" u ON u.id = a.operator
		 WHERE `+where+`
		 ORDER BY a.create_time DESC, a.id DESC
		 LIMIT $`+strconv.Itoa(len(args)-1)+` OFFSET $`+strconv.Itoa(len(args)), args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list plugin audits: %w", err)
	}
	defer rows.Close()
	var out []*biz.Audit
	for rows.Next() {
		var (
			a      biz.Audit
			detail []byte
		)
		if err := rows.Scan(&a.ID, &a.BundleID, &a.Group, &a.BundleName, &a.Action, &detail,
			&a.OperatorID, &a.OperatorName, &a.CreateTime); err != nil {
			return nil, 0, fmt.Errorf("scan plugin audit: %w", err)
		}
		if err := json.Unmarshal(detail, &a.Detail); err != nil {
			return nil, 0, fmt.Errorf("decode detail of plugin audit %s: %w", a.ID, err)
		}
		out = append(out, &a)
	}
	return out, total, rows.Err()
}
