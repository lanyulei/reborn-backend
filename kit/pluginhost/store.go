package pluginhost

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/plugin/host"
)

// maxLastError plugin_instance.last_error 的截断长度（字节）。
const maxLastError = 2000

// staleInstanceRetention 同分组里多久没有上报的状态行会被顺手清掉（实例已下线）。
const staleInstanceRetention = "1 day"

// PGStore 以登记表（迁移 0096）实现 Store。
type PGStore struct {
	pool *pgxpool.Pool
}

// NewPGStore new a PGStore.
func NewPGStore(pool *pgxpool.Pool) *PGStore { return &PGStore{pool: pool} }

var _ Store = (*PGStore)(nil)

const desiredSQL = `
SELECT b.id::text, b.name, b.version, b.file_name, b.sha256, b.signature, b.limits, b.enabled, b.revision, b.restart_seq,
       COALESCE((SELECT jsonb_agg(jsonb_build_object('name', i.name, 'title', i.title, 'models', COALESCE(i.meta->'models', '[]'::jsonb)) ORDER BY i.name)
                 FROM plugin_item i WHERE i.bundle_id = b.id), '[]'::jsonb)
FROM plugin_bundle b
WHERE b.group_code = $1
ORDER BY b.name`

// Desired implements Store.
func (s *PGStore) Desired(ctx context.Context, group string) ([]Bundle, error) {
	rows, err := s.pool.Query(ctx, desiredSQL, group)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Bundle
	for rows.Next() {
		var (
			b             Bundle
			limits, items []byte
		)
		if err := rows.Scan(&b.ID, &b.Name, &b.Version, &b.FileName, &b.SHA256, &b.Signature, &limits, &b.Enabled, &b.Revision, &b.RestartSeq, &items); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(limits, &b.Limits); err != nil {
			return nil, fmt.Errorf("pluginhost: decode limits of %s: %w", b.Name, err)
		}
		if err := json.Unmarshal(items, &b.Items); err != nil {
			return nil, fmt.Errorf("pluginhost: decode items of %s: %w", b.Name, err)
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// upsertStateSQL 包已被删除时不插入（外键会让整个事务失败）：下一轮它就不在期望状态里了。
const upsertStateSQL = `
INSERT INTO plugin_instance (instance_id, bundle_id, group_code, revision, version, state, isolation, pid, starts, memory_bytes, last_error, report_time)
SELECT $1, b.id, $3, $4, $5, $6, $7, $8, $9, $10, $11, now()
FROM plugin_bundle b WHERE b.id = $2::uuid
ON CONFLICT (instance_id, bundle_id) DO UPDATE SET
    group_code = EXCLUDED.group_code, revision = EXCLUDED.revision, version = EXCLUDED.version, state = EXCLUDED.state,
    isolation = EXCLUDED.isolation, pid = EXCLUDED.pid, starts = EXCLUDED.starts, memory_bytes = EXCLUDED.memory_bytes,
    last_error = EXCLUDED.last_error, report_time = EXCLUDED.report_time`

// Report implements Store：一个事务里覆盖本实例的状态行，并清掉同分组里早已下线的实例留下的行。
func (s *PGStore) Report(ctx context.Context, instanceID, group string, isolation host.Isolation, states []InstanceState) error {
	return dbx.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		ids := make([]string, 0, len(states))
		batch := &pgx.Batch{}
		for _, st := range states {
			ids = append(ids, st.BundleID)
			lastErr := st.LastError
			if len(lastErr) > maxLastError {
				// 按字节截断可能切在一个字符中间：去掉残缺的尾巴，否则写不进 text 列。
				lastErr = strings.ToValidUTF8(lastErr[:maxLastError], "")
			}
			batch.Queue(upsertStateSQL, instanceID, st.BundleID, group, st.Revision, st.Version, st.State, string(isolation),
				st.PID, st.Starts, st.MemoryBytes, lastErr)
		}
		batch.Queue(`DELETE FROM plugin_instance WHERE instance_id = $1 AND group_code = $2 AND NOT (bundle_id::text = ANY($3))`, instanceID, group, ids)
		batch.Queue(`DELETE FROM plugin_instance WHERE group_code = $1 AND report_time < now() - interval '`+staleInstanceRetention+`'`, group)
		return tx.SendBatch(ctx, batch).Close()
	})
}

// heartbeatSQL 覆盖本实例的心跳行。冲突检测：调用方此前已经成功写过（$6）而这一行现在的 boot_id 不是它的，
// 说明两次心跳之间有另一个进程改写过这一行——同一个标识下有两个在线进程。
// 换了 boot_id（进程重启）时 start_time 重置。
const heartbeatSQL = `
INSERT INTO plugin_host AS h (instance_id, group_code, boot_id, isolation, signature_required, conflict, start_time, report_time)
VALUES ($1, $2, $3, $4, $5, false, now(), now())
ON CONFLICT (instance_id) DO UPDATE SET
    group_code = EXCLUDED.group_code, isolation = EXCLUDED.isolation, signature_required = EXCLUDED.signature_required,
    conflict = ($6 AND h.boot_id <> EXCLUDED.boot_id),
    start_time = CASE WHEN h.boot_id = EXCLUDED.boot_id THEN h.start_time ELSE now() END,
    boot_id = EXCLUDED.boot_id, report_time = now()
RETURNING conflict`

// Heartbeat implements Store：顺手清掉同分组里早已下线的实例留下的心跳行。
func (s *PGStore) Heartbeat(ctx context.Context, info HostInfo) (bool, error) {
	var conflict bool
	err := dbx.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, heartbeatSQL, info.InstanceID, info.Group, info.BootID, string(info.Isolation), info.SignatureRequired, info.Seen).Scan(&conflict); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM plugin_host WHERE group_code = $1 AND report_time < now() - interval '`+staleInstanceRetention+`'`, info.Group)
		return err
	})
	return conflict, err
}

const upsertDiscoverySQL = `
INSERT INTO plugin_discovery (instance_id, file_name, group_code, sha256, size_bytes, manifest, manifest_error, signature, signature_ok, report_time)
VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, $8, $9, now())
ON CONFLICT (instance_id, file_name) DO UPDATE SET
    group_code = EXCLUDED.group_code, sha256 = EXCLUDED.sha256, size_bytes = EXCLUDED.size_bytes, manifest = EXCLUDED.manifest,
    manifest_error = EXCLUDED.manifest_error, signature = EXCLUDED.signature, signature_ok = EXCLUDED.signature_ok, report_time = EXCLUDED.report_time`

// ReportDiscoveries implements Store：一个事务里覆盖本实例发现的文件，并清掉同分组里早已下线的实例留下的行。
func (s *PGStore) ReportDiscoveries(ctx context.Context, instanceID, group string, found []Discovery) error {
	return dbx.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		names := make([]string, 0, len(found))
		batch := &pgx.Batch{}
		for _, d := range found {
			names = append(names, d.FileName)
			var manifest any // NULL = 没有可用的清单
			if d.Manifest != nil {
				manifest = string(d.Manifest)
			}
			msg := d.ManifestError
			if len(msg) > maxLastError {
				msg = strings.ToValidUTF8(msg[:maxLastError], "")
			}
			batch.Queue(upsertDiscoverySQL, instanceID, d.FileName, group, d.SHA256, d.Size, manifest, msg, d.Signature, d.SignatureOK)
		}
		batch.Queue(`DELETE FROM plugin_discovery WHERE instance_id = $1 AND NOT (file_name = ANY($2))`, instanceID, names)
		batch.Queue(`DELETE FROM plugin_discovery WHERE group_code = $1 AND report_time < now() - interval '`+staleInstanceRetention+`'`, group)
		return tx.SendBatch(ctx, batch).Close()
	})
}
