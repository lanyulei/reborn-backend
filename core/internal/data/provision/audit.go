package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/jackc/pgx/v5"
)

var _ biz.AuditEventRepo = (*auditEventRepo)(nil)

// auditEventColumns 审计事件的列序（e = 事件）。
const auditEventColumns = `e.id::text, e.account_id::text, e.region, e.event_id, e.event_time, e.event_name, e.service,
	e.resource_type, e.resource_id, e.actor_kind, e.actor_id, e.actor_name, e.access_key, e.source_ip, e.detail,
	COALESCE(e.stack_id::text, ''), COALESCE(e.run_id::text, ''), e.verdict, e.create_time`

// auditReady 一条待处理的审计事件现在给得出结论的条件（$1 = 宽限期秒数）：受管资源上的写操作随时可处理；平台身份的
// 创建事件要等入库超过宽限期，且所属运行（对得上的话）已经落账——在那之前状态还可能写进来。
// 积压指标 provision-audit 用同一个条件（backlogs.go）：还在宽限期里的不算积压。
const auditReady = `e.verdict = 'pending' AND (e.stack_id IS NOT NULL OR (
	e.create_time < now() - make_interval(secs => $1::float8)
	AND NOT EXISTS (SELECT 1 FROM provision_run r WHERE r.id = e.run_id AND r.settle_time IS NULL)))`

type auditEventRepo struct {
	data *basedata.Data
}

// NewAuditEventRepo new an auditEventRepo.
func NewAuditEventRepo(data *basedata.Data) *auditEventRepo { return &auditEventRepo{data: data} }

// ClaimPending implements biz.AuditEventRepo。走部分索引 idx_provision_audit_event_pending（event_time）。
func (r *auditEventRepo) ClaimPending(ctx context.Context, tx txrun.Tx, grace time.Duration, exclude []string) (*biz.AuditEvent, error) {
	var (
		ev     biz.AuditEvent
		detail []byte
	)
	err := tx.QueryRow(ctx,
		"SELECT "+auditEventColumns+" FROM provision_audit_event e WHERE "+auditReady+
			` AND e.id <> ALL($2::uuid[]) ORDER BY e.event_time, e.id LIMIT 1 FOR UPDATE OF e SKIP LOCKED`,
		grace.Seconds(), uuids(exclude)).Scan(&ev.ID, &ev.AccountID, &ev.Region, &ev.EventID, &ev.EventTime, &ev.EventName,
		&ev.Service, &ev.ResourceType, &ev.ResourceID, &ev.ActorKind, &ev.ActorID, &ev.ActorName, &ev.AccessKey, &ev.Source,
		&detail, &ev.StackID, &ev.RunID, &ev.Verdict, &ev.CreateTime)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim pending provision audit event: %w", err)
	}
	ev.Detail = json.RawMessage(detail)
	return &ev, nil
}

// SetVerdict implements biz.AuditEventRepo.
func (r *auditEventRepo) SetVerdict(ctx context.Context, tx txrun.Tx, id, verdict, stackID string) (bool, error) {
	n, err := tx.Exec(ctx,
		`UPDATE provision_audit_event SET verdict = $2, process_time = now(), stack_id = COALESCE($3::uuid, stack_id)
		  WHERE id = $1 AND verdict = $4`, id, verdict, dbx.NilIfEmpty(stackID), pc.AuditPending)
	if err != nil {
		return false, fmt.Errorf("set provision audit event verdict: %w", err)
	}
	return n == 1, nil
}

// StackOf implements biz.AuditEventRepo。走 idx_provision_stack_resource_external；同一个云上标识出现在同一账号的多个栈里
// （不该发生）时取任意一个。
func (r *auditEventRepo) StackOf(ctx context.Context, accountID, externalID string) (string, error) {
	if externalID == "" {
		return "", nil
	}
	var id string
	err := queryer(ctx, r.data).QueryRow(ctx,
		`SELECT s.id::text FROM provision_stack_resource sr JOIN provision_stack s ON s.id = sr.stack_id
		  WHERE sr.external_id = $2 AND s.account_id = $1 AND s.delete_time IS NULL LIMIT 1`, accountID, externalID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("find provision stack of resource: %w", err)
	}
	return id, nil
}

// AppliedSince implements biz.AuditEventRepo.
func (r *auditEventRepo) AppliedSince(ctx context.Context, stackID string, since time.Time) (bool, error) {
	var ok bool
	if err := queryer(ctx, r.data).QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM provision_run WHERE stack_id = $1 AND kind = $2 AND status = $3 AND finish_time > $4)`,
		stackID, pc.RunApply, pc.RunSucceeded, since).Scan(&ok); err != nil {
		return false, fmt.Errorf("query later provision apply runs: %w", err)
	}
	return ok, nil
}

// Cursors implements biz.AuditEventRepo。行数 = 这个云账号的栈用到的地域数。
func (r *auditEventRepo) Cursors(ctx context.Context, accountID string) ([]biz.AuditCursor, error) {
	rows, err := queryer(ctx, r.data).Query(ctx,
		`SELECT region, cursor_time, last_pull_time, last_error, fail_count, lag_events
		   FROM provision_audit_cursor WHERE account_id = $1 ORDER BY region`, accountID)
	if err != nil {
		return nil, fmt.Errorf("query provision audit cursors: %w", err)
	}
	defer rows.Close()
	out := []biz.AuditCursor{}
	for rows.Next() {
		var c biz.AuditCursor
		if err := rows.Scan(&c.Region, &c.CursorTime, &c.LastPullTime, &c.LastError, &c.FailCount, &c.Events); err != nil {
			return nil, fmt.Errorf("scan provision audit cursor: %w", err)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// SkippedStacks implements biz.AuditEventRepo。「有事件被越过」的说明是引擎写在游标上的：fail_count = 0 而 last_error
// 非空（fail_count > 0 时 last_error 是拉取失败的原因），update_time 是说明写下的时间（见 backend/provision 的
// auditRepo.Advance）。栈上一次核对 / 上一次尝试（checkDueAt）早于它、且没有待处理的核对请求才列出：请求过、
// 核对过的不再出现，所以每条说明对每个栈只触发一次。游标的地域为空（不分地域的审计日志）时算作该账号的全部地域。
// 游标表每个云账号每个地域一行，从它出发连栈走 idx_provision_stack_check_due 的谓词列。
func (r *auditEventRepo) SkippedStacks(ctx context.Context, limit int) ([]string, error) {
	rows, err := queryer(ctx, r.data).Query(ctx,
		`SELECT DISTINCT s.id::text
		   FROM provision_audit_cursor c
		   JOIN provision_stack s ON s.account_id = c.account_id AND (c.region = '' OR s.region = c.region)
		  WHERE c.fail_count = 0 AND c.last_error <> ''
		    AND s.delete_time IS NULL AND s.status IN `+checkDueStatuses+`
		    AND s.check_request_time IS NULL AND `+checkDueAt+` < c.update_time
		  ORDER BY 1 LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("list provision stacks behind a skipped audit window: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("scan provision stack behind a skipped audit window: %w", err)
	}
	return out, nil
}
