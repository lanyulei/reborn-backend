package data

import (
	"context"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

// debugRepo 调试会话（cicd_debug_session）：core 签发与查询，状态由引擎推进。
type debugRepo struct {
	data *basedata.Data
}

// NewDebugRepo new a debugRepo.
func NewDebugRepo(data *basedata.Data) *debugRepo { return &debugRepo{data: data} }

const debugColumns = `s.id::text, s.project_id::text, s.run_id::text, s.job_id::text, COALESCE(j.name, ''), s.runner_id::text, s.user_id::text, s.username, s.client_ip,
	s.status, s.engine_addr, s.create_time, s.start_time, s.end_time, s.end_reason, s.bytes_in, s.bytes_out, s.recorded, s.record_truncated`

func scanDebug(row pgx.Row) (*biz.DebugSession, error) {
	var s biz.DebugSession
	err := row.Scan(&s.ID, &s.ProjectID, &s.RunID, &s.JobID, &s.JobName, &s.RunnerID, &s.UserID, &s.Username, &s.ClientIP,
		&s.Status, &s.EngineAddr, &s.CreateTime, &s.StartTime, &s.EndTime, &s.EndReason, &s.BytesIn, &s.BytesOut, &s.Recorded, &s.RecordTruncated)
	return &s, err
}

// Create implements biz.DebugRepo.
func (r *debugRepo) Create(ctx context.Context, in *biz.NewDebugSession) error {
	_, err := r.data.Pool.Exec(ctx,
		`INSERT INTO cicd_debug_session (id, project_id, run_id, job_id, runner_id, user_id, username, client_ip, status, ticket_hash, ticket_expire_time)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, now() + make_interval(secs => $11))`,
		in.ID, in.ProjectID, in.RunID, in.JobID, in.RunnerID, in.UserID, in.Username, in.ClientIP, cc.DebugPending, in.TicketHash, in.TicketTTL.Seconds())
	if err != nil {
		return fmt.Errorf("insert cicd debug session: %w", err)
	}
	return nil
}

// Redeem implements biz.DebugRepo：单语句核销，票据只能用一次。
func (r *debugRepo) Redeem(ctx context.Context, ticketHash []byte) (*biz.DebugSession, error) {
	s, err := scanDebug(r.data.Pool.QueryRow(ctx,
		`WITH t AS (
		   UPDATE cicd_debug_session SET ticket_hash = NULL, ticket_expire_time = NULL
		   WHERE ticket_hash = $1 AND ticket_expire_time > now() AND status < `+fmt.Sprint(cc.DebugClosed)+`
		   RETURNING *
		 )
		 SELECT `+debugColumns+` FROM t s LEFT JOIN cicd_run_job j ON j.id = s.job_id`, ticketHash))
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrDebugTicketInvalid, "redeem cicd debug ticket")
	}
	return s, nil
}

// Get implements biz.DebugRepo.
func (r *debugRepo) Get(ctx context.Context, id string) (*biz.DebugSession, error) {
	s, err := scanDebug(r.data.Pool.QueryRow(ctx,
		`SELECT `+debugColumns+` FROM cicd_debug_session s LEFT JOIN cicd_run_job j ON j.id = s.job_id WHERE s.id = $1`, id))
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrDebugUnavailable, "get cicd debug session")
	}
	return s, nil
}

// ListByRun implements biz.DebugRepo.
func (r *debugRepo) ListByRun(ctx context.Context, runID string) ([]*biz.DebugSession, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT `+debugColumns+` FROM cicd_debug_session s LEFT JOIN cicd_run_job j ON j.id = s.job_id WHERE s.run_id = $1 ORDER BY s.create_time DESC LIMIT 200`, runID)
	if err != nil {
		return nil, fmt.Errorf("list cicd debug sessions: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*biz.DebugSession, error) { return scanDebug(row) })
	if err != nil {
		return nil, fmt.Errorf("list cicd debug sessions: %w", err)
	}
	return out, nil
}

// Close implements biz.DebugRepo.
func (r *debugRepo) Close(ctx context.Context, id, reason string) error {
	_, err := r.data.Pool.Exec(ctx,
		`UPDATE cicd_debug_session SET status = $2, end_time = now(), end_reason = $3, ticket_hash = NULL, ticket_expire_time = NULL WHERE id = $1 AND status < $2`,
		id, cc.DebugClosed, reason)
	if err != nil {
		return fmt.Errorf("close cicd debug session: %w", err)
	}
	return nil
}
