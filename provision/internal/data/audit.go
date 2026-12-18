package data

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.AuditCursorRepo = (*auditRepo)(nil)
	_ biz.AuditFactRepo   = (*auditRepo)(nil)
)

// auditRepo 云操作审计日志的游标、入库与判定要用的平台事实。引擎对 provision_audit_event 只有
// SELECT / INSERT / DELETE，结论列由 core 写。
type auditRepo struct {
	data *Data
}

// NewAuditRepo new an auditRepo.
func NewAuditRepo(data *Data) *auditRepo { return &auditRepo{data: data} }

// auditBackoffCap 连续失败的退避上限（分钟）：失败 n 次后隔 min(n, 上限) 分钟再试。
const auditBackoffCap = 30

// auditNoteKeep 「有事件因超量被越过」的说明在游标上至少保留多久（之后的第一次无说明落账把它清掉）。
const auditNoteKeep = 24 * time.Hour

// Targets implements biz.AuditCursorRepo。地域取自账号名下未删除的栈（已销毁的栈的地域仍然在列：销毁之后留在云上的
// 资源同样要看得到）。一个账号的地域数等于它的栈用到的地域数，不会多。
func (r *auditRepo) Targets(ctx context.Context, limit int) ([]biz.AuditTarget, error) {
	rows, err := r.data.Pool.Query(ctx, `
		SELECT a.id::text, a.provider, t.region, a.read_env, a.write_env, a.audit_identities, c.cursor_time, now()
		FROM provision_account a
		JOIN LATERAL (SELECT DISTINCT s.region FROM provision_stack s
		              WHERE s.account_id = a.id AND s.delete_time IS NULL AND s.region <> '') t ON true
		LEFT JOIN provision_audit_cursor c ON c.account_id = a.id AND c.region = t.region
		WHERE a.audit_enabled AND a.delete_time IS NULL
		  AND (c.last_pull_time IS NULL OR c.fail_count = 0
		       OR c.last_pull_time < now() - LEAST(c.fail_count, $2) * interval '1 minute')
		ORDER BY c.last_pull_time NULLS FIRST, a.id, t.region
		LIMIT $1`, limit, auditBackoffCap)
	if err != nil {
		return nil, fmt.Errorf("list audit targets: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (biz.AuditTarget, error) {
		var (
			t      biz.AuditTarget
			cursor *time.Time
		)
		if err := row.Scan(&t.AccountID, &t.Provider, &t.Region, &t.ReadEnv, &t.WriteEnv, &t.Identities, &cursor, &t.Now); err != nil {
			return t, fmt.Errorf("scan audit target: %w", err)
		}
		if cursor != nil {
			t.Cursor = *cursor
		}
		return t, nil
	})
}

// auditRowJSON 入库行的 jsonb_to_recordset 形状。
type auditRowJSON struct {
	ID           string    `json:"id"`
	Region       string    `json:"region"`
	EventID      string    `json:"event_id"`
	EventTime    time.Time `json:"event_time"`
	EventName    string    `json:"event_name"`
	Service      string    `json:"service"`
	ResourceType string    `json:"resource_type"`
	ResourceID   string    `json:"resource_id"`
	ActorKind    string    `json:"actor_kind"`
	ActorID      string    `json:"actor_id"`
	ActorName    string    `json:"actor_name"`
	// KeyID 访问密钥的 ID（身份标识，不是密钥本身），对应列 access_key。
	KeyID    string          `json:"key_id"`
	SourceIP string          `json:"source_ip"`
	Detail   json.RawMessage `json:"detail"`
	StackID  *string         `json:"stack_id"`
	RunID    *string         `json:"run_id"`
}

// Save implements biz.AuditCursorRepo。一个事务里入库 + 推进水位线：两步要么都成，要么都不成，水位线只在事件
// 落账之后推进。run_id 只认这个账号的运行（云上的会话名不可信，biz 已核对过一次，这里再由 JOIN 把关）。
func (r *auditRepo) Save(ctx context.Context, t biz.AuditTarget, rows []biz.AuditRow, cursor time.Time, note string) (int, error) {
	payload := make([]auditRowJSON, 0, len(rows))
	for _, row := range rows {
		id, err := idgen.NewID()
		if err != nil {
			return 0, fmt.Errorf("generate audit event id: %w", err)
		}
		j := auditRowJSON{
			ID: id, Region: row.Region, EventID: row.EventID, EventTime: row.EventTime.UTC(), EventName: row.EventName,
			Service: row.Service, ResourceType: row.ResourceType, ResourceID: row.ResourceID, ActorKind: row.ActorKind,
			ActorID: row.ActorID, ActorName: row.ActorName, KeyID: row.AccessKey, SourceIP: row.SourceIP, Detail: row.Detail,
		}
		if len(j.Detail) == 0 {
			j.Detail = json.RawMessage(`{}`)
		}
		if row.StackID != "" {
			j.StackID = &row.StackID
		}
		if row.RunID != "" {
			j.RunID = &row.RunID
		}
		payload = append(payload, j)
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return 0, fmt.Errorf("encode audit events: %w", err)
	}
	var stored int
	err = dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if len(payload) > 0 {
			tag, err := tx.Exec(ctx, `
				INSERT INTO provision_audit_event (id, account_id, region, event_id, event_time, event_name, service,
					resource_type, resource_id, actor_kind, actor_id, actor_name, access_key, source_ip, detail, stack_id, run_id)
				SELECT x.id, $1, x.region, x.event_id, x.event_time, x.event_name, x.service, x.resource_type, x.resource_id,
				       x.actor_kind, x.actor_id, x.actor_name, x.key_id, x.source_ip, x.detail,
				       (SELECT s.id FROM provision_stack s WHERE s.id = x.stack_id AND s.account_id = $1),
				       (SELECT u.id FROM provision_run u WHERE u.id = x.run_id AND u.account_id = $1)
				FROM jsonb_to_recordset($2::jsonb) AS x(id uuid, region text, event_id text, event_time timestamptz,
					event_name text, service text, resource_type text, resource_id text, actor_kind text, actor_id text,
					actor_name text, key_id text, source_ip text, detail jsonb, stack_id uuid, run_id uuid)
				ON CONFLICT (account_id, event_id, resource_id) DO NOTHING`, t.AccountID, string(raw))
			if err != nil {
				return fmt.Errorf("insert audit events: %w", err)
			}
			stored = int(tag.RowsAffected())
		}
		// last_error 身兼两用：失败原因（fail_count > 0 时）与「有事件因超量被越过」的说明（fail_count = 0 时）。
		// 这次有说明就写入；没有说明时，失败原因立即清空，而上一条说明留 auditNoteKeep 再清——否则紧接着的
		// 一次正常拉取（通常就在一分钟后）会把它抹掉，没人看得到。说明何时写下的记在 update_time 上：保留说明
		// 的那些次落账不动 update_time（这张表没有别的列可用，也没有别处读 update_time；最近一次拉取的时间
		// 另有 last_pull_time）。时间一律取数据库时钟。SET 右侧引用的都是更新前的行值，两处判定互相一致。
		if _, err := tx.Exec(ctx, `
			INSERT INTO provision_audit_cursor AS c (account_id, region, cursor_time, last_pull_time, last_error, fail_count, lag_events)
			VALUES ($1, $2, $3, now(), $4, 0, $5)
			ON CONFLICT (account_id, region) DO UPDATE
			SET cursor_time = GREATEST(c.cursor_time, EXCLUDED.cursor_time),
			    last_pull_time = now(), fail_count = 0,
			    last_error = CASE
			        WHEN EXCLUDED.last_error <> '' THEN EXCLUDED.last_error
			        WHEN c.fail_count = 0 AND c.last_error <> '' AND c.update_time > now() - $6 * interval '1 second' THEN c.last_error
			        ELSE '' END,
			    update_time = CASE
			        WHEN EXCLUDED.last_error = '' AND c.fail_count = 0 AND c.last_error <> ''
			             AND c.update_time > now() - $6 * interval '1 second' THEN c.update_time
			        ELSE now() END,
			    lag_events = c.lag_events + EXCLUDED.lag_events`,
			t.AccountID, t.Region, cursor, note, stored, seconds(auditNoteKeep)); err != nil {
			return fmt.Errorf("advance audit cursor: %w", err)
		}
		return nil
	})
	return stored, err
}

// Fail implements biz.AuditCursorRepo。还没有游标的目标建一行：水位线取首次回看的起点之前（现在），下次从头再试。
func (r *auditRepo) Fail(ctx context.Context, t biz.AuditTarget, reason string) error {
	cursor := t.Cursor
	if cursor.IsZero() {
		cursor = t.Now
	}
	if _, err := r.data.Pool.Exec(ctx, `
		INSERT INTO provision_audit_cursor (account_id, region, cursor_time, last_pull_time, last_error, fail_count)
		VALUES ($1, $2, $3, now(), $4, 1)
		ON CONFLICT (account_id, region) DO UPDATE
		SET last_pull_time = now(), last_error = EXCLUDED.last_error,
		    fail_count = provision_audit_cursor.fail_count + 1, update_time = now()`,
		t.AccountID, t.Region, cursor, reason); err != nil {
		return fmt.Errorf("record audit pull failure: %w", err)
	}
	return nil
}

// Managed implements biz.AuditFactRepo。走 idx_provision_stack_resource_external。
func (r *auditRepo) Managed(ctx context.Context, accountID string, externalIDs []string) (map[string]string, error) {
	out := make(map[string]string, len(externalIDs))
	if len(externalIDs) == 0 {
		return out, nil
	}
	rows, err := r.data.Pool.Query(ctx, `
		SELECT sr.external_id, s.id::text
		FROM provision_stack_resource sr JOIN provision_stack s ON s.id = sr.stack_id
		WHERE sr.external_id = ANY($2::text[]) AND s.account_id = $1 AND s.delete_time IS NULL`,
		accountID, dbx.TextArray(externalIDs))
	if err != nil {
		return nil, fmt.Errorf("look up managed resources: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var ext, stack string
		if err := rows.Scan(&ext, &stack); err != nil {
			return nil, fmt.Errorf("scan managed resource: %w", err)
		}
		out[ext] = stack
	}
	return out, rows.Err()
}

// auditSpanPad 找运行时间段时两端各放宽的量（与 biz 判定时的时钟容差同量级，这里只是预筛）。
const auditSpanPad = 5 * time.Minute

// RunSpans implements biz.AuditFactRepo。
func (r *auditRepo) RunSpans(ctx context.Context, accountID string, from, to time.Time) ([]biz.RunSpan, error) {
	rows, err := r.data.Pool.Query(ctx, `
		SELECT id::text, start_time, finish_time FROM provision_run
		WHERE account_id = $1 AND kind = $2 AND start_time IS NOT NULL
		  AND start_time <= $4 AND (finish_time IS NULL OR finish_time >= $3)
		ORDER BY start_time LIMIT 200`,
		accountID, provisioncontract.RunApply, from.Add(-auditSpanPad), to.Add(auditSpanPad))
	if err != nil {
		return nil, fmt.Errorf("list run spans: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (biz.RunSpan, error) {
		var (
			s   biz.RunSpan
			end *time.Time
		)
		if err := row.Scan(&s.ID, &s.Start, &end); err != nil {
			return s, fmt.Errorf("scan run span: %w", err)
		}
		if end != nil {
			s.End = *end
		}
		return s, nil
	})
}

// PurgeAuditEvents implements biz.AuditFactRepo。只删已有结论的：待处理的留给 core。走 idx_provision_audit_event_time。
func (r *auditRepo) PurgeAuditEvents(ctx context.Context, retention time.Duration, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx, `
		DELETE FROM provision_audit_event WHERE id IN (
			SELECT id FROM provision_audit_event
			WHERE create_time < now() - $1 * interval '1 second' AND verdict <> $3
			ORDER BY create_time LIMIT $2)`,
		retention.Seconds(), limit, provisioncontract.AuditPending)
	if err != nil {
		return 0, fmt.Errorf("purge audit events: %w", err)
	}
	return int(tag.RowsAffected()), nil
}
