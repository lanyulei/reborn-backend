package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"time"

	"github.com/lanyulei/reborn/backend/cicd/internal/biz"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.QueueRepo     = (*jobRepo)(nil)
	_ biz.MaterialRepo  = (*jobRepo)(nil)
	_ biz.ProgressRepo  = (*jobRepo)(nil)
	_ biz.HousekeepRepo = (*jobRepo)(nil)
)

// jobRepo 作业队列、上报与结束落账，以及组装任务的只读数据。
type jobRepo struct {
	data    *Data
	publish bool
	log     *slog.Logger
}

// NewJobRepo new a jobRepo.
func NewJobRepo(data *Data, publishing Publishing, logger *slog.Logger) *jobRepo {
	return &jobRepo{data: data, publish: bool(publishing), log: logger}
}

// 状态字面量拼进语句，取值只来自 kit/cicdcontract。
var (
	sqlQueued    = strconv.Itoa(int(cc.JobQueued))
	sqlRunning   = strconv.Itoa(int(cc.JobRunning))
	sqlSucceeded = strconv.Itoa(int(cc.JobSucceeded))
	sqlFailed    = strconv.Itoa(int(cc.JobFailed))
	sqlUnknown   = strconv.Itoa(int(cc.JobUnknown))
	sqlKindRun   = strconv.Itoa(int(cc.JobKindRunner))
)

// pgxExecer 把 pgx.Tx 适配成 cicdcontract.Execer。
type pgxExecer struct{ tx pgx.Tx }

func (e pgxExecer) Exec(ctx context.Context, sql string, args ...any) (int64, error) {
	tag, err := e.tx.Exec(ctx, sql, args...)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// settleRun 结算运行；运行到达终态且接入了总线时写结束事件。
func (r *jobRepo) settleRun(ctx context.Context, tx pgx.Tx, runID string) error {
	finished, err := cc.Settle(ctx, pgxExecer{tx}, runID)
	if err != nil {
		return err
	}
	if !finished || !r.publish {
		return nil
	}
	var status int32
	var releaseID *string
	if err := tx.QueryRow(ctx, "SELECT status, release_id::text FROM cicd_run WHERE id = $1", runID).Scan(&status, &releaseID); err != nil {
		return fmt.Errorf("read settled cicd run: %w", err)
	}
	rel := ""
	if releaseID != nil {
		rel = *releaseID
	}
	return publishRunFinished(ctx, tx, runID, status, rel)
}

// ---------------------------------------------------------------------------
// 队列
// ---------------------------------------------------------------------------

// ClaimNext implements biz.QueueRepo：单语句领取（CTE 以 FOR UPDATE SKIP LOCKED 选最早一条），再把运行置为执行中。
// 作业 spec.runs_on.executor 非空时只派给执行器一致的节点（节点执行器来自心跳列 cicd_runner.executor；列缺省为 docker，
// 未知值也按 docker 处理，节点不会因此领不到限定执行器的作业）。
func (r *jobRepo) ClaimNext(ctx context.Context, rn *biz.Runner, leaseToken string, lease time.Duration) (*biz.Claimed, error) {
	labels := rn.Labels
	if labels == nil {
		labels = []string{}
	}
	executor := cc.ExecutorName(rn.Executor)
	if executor == "" {
		executor = cc.ExecutorNameDocker
	}
	var project any
	if rn.ProjectID != "" {
		project = rn.ProjectID
	}
	var c biz.Claimed
	var appID *string
	err := pgx.BeginFunc(ctx, r.data.Pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx,
			`WITH picked AS MATERIALIZED (
			   SELECT j.id FROM cicd_run_job j JOIN cicd_run r ON r.id = j.run_id
			   WHERE j.kind = `+sqlKindRun+` AND j.status = `+sqlQueued+` AND NOT r.held AND NOT r.cancel_requested AND j.next_time <= now()
			     AND (j.zone = '' OR j.zone = $1) AND j.labels <@ $2::text[]
			     AND ($3::uuid IS NULL OR j.project_id = $3::uuid)
			     AND COALESCE(j.spec->'runs_on'->>'executor', '') IN ('', $7::text)
			   ORDER BY r.create_time, j.position FOR UPDATE OF j SKIP LOCKED LIMIT 1
			 )
			 UPDATE cicd_run_job j SET status = `+sqlRunning+`, runner_id = $4, lease_token = $5, lease_until = now() + make_interval(secs => $6::float8),
			   start_time = COALESCE(start_time, now()), error = ''
			 FROM picked WHERE j.id = picked.id
			 RETURNING j.id::text, j.run_id::text, j.project_id::text, j.attempt, j.dispatch_failures, j.spec`,
			rn.Zone, labels, project, rn.ID, leaseToken, lease.Seconds(), executor).Scan(&c.ID, &c.RunID, &c.ProjectID, &c.Attempt, &c.DispatchFailures, &c.Spec)
		if errors.Is(err, pgx.ErrNoRows) {
			return pgx.ErrNoRows
		}
		if err != nil {
			return fmt.Errorf("claim cicd job: %w", err)
		}
		if err := tx.QueryRow(ctx, "SELECT app_id::text, trigger, spec, event FROM cicd_run WHERE id = $1", c.RunID).Scan(&appID, &c.Trigger, &c.RunSpec, &c.Event); err != nil {
			return fmt.Errorf("read claimed cicd run: %w", err)
		}
		if _, err := tx.Exec(ctx, cc.SQLRunStarted, c.RunID); err != nil {
			return fmt.Errorf("start cicd run: %w", err)
		}
		// 前置作业的输出。
		rows, err := tx.Query(ctx, "SELECT d.name, d.outputs FROM cicd_run_job d JOIN cicd_run_job j ON j.run_id = d.run_id WHERE j.id = $1 AND d.name = ANY(j.needs) AND d.outputs <> '{}'::jsonb", c.ID)
		if err != nil {
			return fmt.Errorf("read upstream outputs: %w", err)
		}
		defer rows.Close()
		c.Outputs = map[string]map[string]string{}
		for rows.Next() {
			var name string
			var raw []byte
			if err := rows.Scan(&name, &raw); err != nil {
				return err
			}
			m := map[string]string{}
			_ = json.Unmarshal(raw, &m)
			c.Outputs[name] = m
		}
		return rows.Err()
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if appID != nil {
		c.AppID = *appID
	}
	return &c, nil
}

// Fail implements biz.QueueRepo.
func (r *jobRepo) Fail(ctx context.Context, jobID, leaseToken, failureClass, reason string) error {
	return pgx.BeginFunc(ctx, r.data.Pool, func(tx pgx.Tx) error {
		var runID string
		err := tx.QueryRow(ctx,
			`UPDATE cicd_run_job SET status = `+sqlFailed+`, failure_class = $3, error = $4, finish_time = now(), lease_token = '', lease_until = NULL
			 WHERE id = $1 AND lease_token = $2 AND status = `+sqlRunning+` RETURNING run_id::text`, jobID, leaseToken, failureClass, reason).Scan(&runID)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("fail claimed cicd job: %w", err)
		}
		return r.settleRun(ctx, tx, runID)
	})
}

// ReleaseAfter implements biz.QueueRepo：放回队列、失败计数 +1、退避 backoff 后才可再被领取（令牌围栏）。
// 已请求取消的运行不再退避等待：直接按 Release 落为已取消并结算。
func (r *jobRepo) ReleaseAfter(ctx context.Context, jobID, leaseToken string, backoff time.Duration) error {
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE cicd_run_job j SET status = `+sqlQueued+`, dispatch_failures = j.dispatch_failures + 1, next_time = now() + make_interval(secs => $3::float8),
		   runner_id = NULL, lease_token = '', lease_until = NULL, start_time = NULL
		 FROM cicd_run r WHERE r.id = j.run_id AND NOT r.cancel_requested AND j.id = $1 AND j.lease_token = $2 AND j.status = `+sqlRunning,
		jobID, leaseToken, backoff.Seconds())
	if err != nil {
		return fmt.Errorf("release cicd job with backoff: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	return r.Release(ctx, jobID, leaseToken)
}

// Release implements biz.QueueRepo：放回队列（已请求取消的运行直接落为已取消并结算）。
func (r *jobRepo) Release(ctx context.Context, jobID, leaseToken string) error {
	return pgx.BeginFunc(ctx, r.data.Pool, func(tx pgx.Tx) error {
		var runID string
		var cancelled bool
		err := tx.QueryRow(ctx,
			`UPDATE cicd_run_job j SET
			   status = CASE WHEN r.cancel_requested THEN `+strconv.Itoa(int(cc.JobCancelled))+` ELSE `+sqlQueued+` END,
			   error = CASE WHEN r.cancel_requested THEN '运行已取消' ELSE '' END,
			   finish_time = CASE WHEN r.cancel_requested THEN now() ELSE NULL END,
			   runner_id = NULL, lease_token = '', lease_until = NULL, start_time = CASE WHEN r.cancel_requested THEN j.start_time ELSE NULL END
			 FROM cicd_run r WHERE r.id = j.run_id AND j.id = $1 AND j.lease_token = $2 AND j.status = `+sqlRunning+`
			 RETURNING j.run_id::text, r.cancel_requested`, jobID, leaseToken).Scan(&runID, &cancelled)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("release claimed cicd job: %w", err)
		}
		if cancelled {
			return r.settleRun(ctx, tx, runID)
		}
		return nil
	})
}

// ---------------------------------------------------------------------------
// 组装材料
// ---------------------------------------------------------------------------

// Application implements biz.MaterialRepo.
func (r *jobRepo) Application(ctx context.Context, id string) (*biz.Application, error) {
	var a biz.Application
	var reg *string
	var tags []byte
	// protected_tags 经 to_jsonb(行) 取：库结构落后于程序（列还没加）时得到 NULL = 未配置，而不是查询报错。
	err := r.data.Pool.QueryRow(ctx, "SELECT a.id::text, a.scm_source_id::text, a.repo_url, a.default_branch, a.subdir, a.registry_id::text, to_jsonb(a) -> 'protected_tags' FROM cicd_application a WHERE a.id = $1 AND a.delete_time IS NULL", id).
		Scan(&a.ID, &a.ScmSourceID, &a.RepoURL, &a.DefaultBranch, &a.Subdir, &reg, &tags)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("load cicd application: %w", err)
	}
	if a.ProtectedTags, err = cc.DecodeProtectedTags(tags); err != nil {
		return nil, fmt.Errorf("decode protected tags of application %s: %w", id, err)
	}
	if reg != nil {
		a.RegistryID = *reg
	}
	return &a, nil
}

// ScmSource implements biz.MaterialRepo.
func (r *jobRepo) ScmSource(ctx context.Context, id string) (*biz.ScmSource, error) {
	var s biz.ScmSource
	err := r.data.Pool.QueryRow(ctx, "SELECT id::text, kind, token, ca_cert FROM cicd_scm_source WHERE id = $1 AND delete_time IS NULL AND enabled", id).Scan(&s.ID, &s.Kind, &s.Token, &s.CACert)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("load cicd scm source: %w", err)
	}
	return &s, nil
}

// Registry implements biz.MaterialRepo.
func (r *jobRepo) Registry(ctx context.Context, id string) (*biz.Registry, error) {
	var g biz.Registry
	err := r.data.Pool.QueryRow(ctx, "SELECT id::text, server, username, secret, insecure FROM cicd_registry WHERE id = $1 AND delete_time IS NULL AND enabled", id).Scan(&g.ID, &g.Server, &g.Username, &g.Secret, &g.Insecure)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("load cicd registry: %w", err)
	}
	return &g, nil
}

// Credentials implements biz.MaterialRepo：全局在前、项目级在后，同名以项目级为准。
func (r *jobRepo) Credentials(ctx context.Context, projectID string) ([]biz.Credential, error) {
	rows, err := r.data.Pool.Query(ctx,
		"SELECT name, kind, username, secret, protected FROM cicd_credential WHERE delete_time IS NULL AND (project_id IS NULL OR project_id = $1) ORDER BY project_id NULLS FIRST, name", projectID)
	if err != nil {
		return nil, fmt.Errorf("load cicd credentials: %w", err)
	}
	defer rows.Close()
	byName := map[string]int{}
	var out []biz.Credential
	for rows.Next() {
		var c biz.Credential
		if err := rows.Scan(&c.Name, &c.Kind, &c.Username, &c.Secret, &c.Protected); err != nil {
			return nil, err
		}
		if i, ok := byName[c.Name]; ok {
			out[i] = c
			continue
		}
		byName[c.Name] = len(out)
		out = append(out, c)
	}
	return out, rows.Err()
}

// ---------------------------------------------------------------------------
// 上报与结束
// ---------------------------------------------------------------------------

func lockJob(ctx context.Context, tx pgx.Tx, jobID string) (biz.JobState, string, error) {
	var cur biz.JobState
	var runID string
	var runner *string
	err := tx.QueryRow(ctx,
		`SELECT j.status, j.runner_id::text, j.lease_token, j.attempt, j.log_seq, j.log_bytes, j.log_truncated, r.cancel_requested, j.run_id::text
		 FROM cicd_run_job j JOIN cicd_run r ON r.id = j.run_id WHERE j.id = $1 FOR UPDATE OF j`, jobID).
		Scan(&cur.Status, &runner, &cur.LeaseToken, &cur.Attempt, &cur.LogSeq, &cur.LogBytes, &cur.LogTruncated, &cur.CancelRequested, &runID)
	if errors.Is(err, pgx.ErrNoRows) {
		return cur, "", biz.ErrNotFound
	}
	if err != nil {
		return cur, "", fmt.Errorf("lock cicd job: %w", err)
	}
	if runner != nil {
		cur.RunnerID = *runner
	}
	return cur, runID, nil
}

// Report implements biz.ProgressRepo.
func (r *jobRepo) Report(ctx context.Context, jobID string, decide func(cur biz.JobState) (*biz.ReportMutation, error)) (bool, error) {
	var cancel bool
	err := pgx.BeginFunc(ctx, r.data.Pool, func(tx pgx.Tx) error {
		cur, _, err := lockJob(ctx, tx, jobID)
		if err != nil {
			return err
		}
		m, err := decide(cur)
		if err != nil {
			return err
		}
		cancel = cur.CancelRequested
		if len(m.Chunks) > 0 {
			rows := make([][]any, 0, len(m.Chunks))
			for _, c := range m.Chunks {
				rows = append(rows, []any{jobID, c.Seq, c.Step, c.Content})
			}
			if _, err := tx.CopyFrom(ctx, pgx.Identifier{"cicd_step_log"}, []string{"job_id", "seq", "step", "content"}, pgx.CopyFromRows(rows)); err != nil {
				return fmt.Errorf("append cicd log: %w", err)
			}
		}
		var steps any
		if m.Steps != nil {
			raw, err := json.Marshal(m.Steps)
			if err != nil {
				return err
			}
			steps = raw
		}
		if _, err := tx.Exec(ctx,
			`UPDATE cicd_run_job SET log_seq = $2, log_bytes = $3, log_truncated = $4, steps = COALESCE($5::jsonb, steps), lease_until = now() + make_interval(secs => $6::float8) WHERE id = $1`,
			jobID, m.LogSeq, m.LogBytes, m.LogTruncated, steps, m.Lease.Seconds()); err != nil {
			return fmt.Errorf("update cicd job progress: %w", err)
		}
		return nil
	})
	return cancel, err
}

// Finish implements biz.ProgressRepo。工作区保留的截止时刻（debug_until）在结束事务提交后另写、只记告警：它只是调试终端的
// 放行条件，不该让结束落账跟着失败（迁移 0133 未应用时尤其如此）。
func (r *jobRepo) Finish(ctx context.Context, jobID string, decide func(cur biz.JobState) (*biz.FinishMutation, error)) error {
	retained := false
	err := pgx.BeginFunc(ctx, r.data.Pool, func(tx pgx.Tx) error {
		cur, runID, err := lockJob(ctx, tx, jobID)
		if err != nil {
			return err
		}
		m, err := decide(cur)
		if err != nil || m == nil {
			return err
		}
		if m.Requeue {
			if _, err := tx.Exec(ctx,
				`UPDATE cicd_run_job SET status = `+sqlQueued+`, attempt = attempt + 1, runner_id = NULL, lease_token = '', lease_until = NULL, start_time = NULL,
				   error = $2, steps = '[]'::jsonb, log_seq = 0, log_bytes = 0, log_truncated = false WHERE id = $1`, jobID, m.Error); err != nil {
				return fmt.Errorf("requeue cicd job: %w", err)
			}
			if _, err := tx.Exec(ctx, "DELETE FROM cicd_step_log WHERE job_id = $1", jobID); err != nil {
				return fmt.Errorf("reset cicd job log: %w", err)
			}
			return nil
		}
		steps, err := json.Marshal(m.Steps)
		if err != nil {
			return err
		}
		outputs, err := json.Marshal(m.Outputs)
		if err != nil {
			return err
		}
		var reports any
		if m.Reports != nil {
			raw, err := json.Marshal(m.Reports)
			if err != nil {
				return err
			}
			reports = raw
		}
		if _, err := tx.Exec(ctx,
			// 保留 lease_token：节点因网络超时重发的 Finish 要据它识别为重复（空操作），而不是 409。
			`UPDATE cicd_run_job SET status = $2, failure_class = $3, error = $4, steps = $5, outputs = $6, reports = $7, finish_time = now(), lease_until = NULL WHERE id = $1`,
			jobID, m.Status, m.FailureClass, m.Error, steps, outputs, reports); err != nil {
			return fmt.Errorf("finish cicd job: %w", err)
		}
		retained = m.Retained
		return r.settleRun(ctx, tx, runID)
	})
	if err != nil || !retained {
		return err
	}
	// 节点保留了工作区：按契约 DebugRetention 写调试终端的放行截止时刻。
	if _, err := r.data.Pool.Exec(ctx,
		`UPDATE cicd_run_job SET debug_until = now() + make_interval(secs => $2::float8) WHERE id = $1`, jobID, cc.DebugRetention.Seconds()); err != nil {
		r.log.WarnContext(ctx, "set cicd job debug_until failed (is migration 0133 applied?)", "job_id", jobID, "error", err)
	}
	return nil
}

// ---------------------------------------------------------------------------
// 清扫
// ---------------------------------------------------------------------------

// ExpireLeases implements biz.HousekeepRepo：作业置为结果未知与所属运行的结算在同一事务提交——分开提交时，
// 结算失败或进程中途退出会留下「全部作业已结束、运行仍在执行中」的孤儿（下一轮清扫按 status = 3 再也找不到它）。
func (r *jobRepo) ExpireLeases(ctx context.Context, reason string, limit int) (int, error) {
	n := 0
	err := pgx.BeginFunc(ctx, r.data.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx,
			`UPDATE cicd_run_job SET status = `+sqlUnknown+`, failure_class = $2, error = $3, finish_time = now(), lease_token = '', lease_until = NULL
			 WHERE id IN (SELECT id FROM cicd_run_job WHERE kind = `+sqlKindRun+` AND status = `+sqlRunning+` AND lease_until IS NOT NULL AND lease_until < now()
			              ORDER BY lease_until LIMIT $1 FOR UPDATE SKIP LOCKED)
			 RETURNING run_id::text`, limit, cc.FailureInfra, reason)
		if err != nil {
			return fmt.Errorf("expire cicd leases: %w", err)
		}
		runIDs, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return fmt.Errorf("expire cicd leases: %w", err)
		}
		n = len(runIDs)
		// 按 ID 排序后逐条结算：多个引擎实例同时清扫时以同一顺序锁运行行，不会互相等成环。
		slices.Sort(runIDs)
		seen := map[string]bool{}
		for _, id := range runIDs {
			if seen[id] {
				continue
			}
			seen[id] = true
			if err := r.settleRun(ctx, tx, id); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// 编译期：succeeded 字面量被 lockJob 以外的语句引用（保持与契约同步）。
var _ = sqlSucceeded
