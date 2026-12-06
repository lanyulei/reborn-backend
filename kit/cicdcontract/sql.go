package cicdcontract

import (
	"context"
	"fmt"
	"strconv"
)

// ---------------------------------------------------------------------------
// DAG 结算：一个作业到达终态之后，在同一事务里解锁下游、跳过不可能运行的作业、落运行终态。
// 引擎（runner 作业结束时）与 core（平台作业结束时、取消时）都调用这同一份，两边语义一致。
// 列：cicd_run_job(run_id, name, needs text[], run_on, status, position, failure_class, error, kind)、
// cicd_run(status, cancel_requested, failure_class, error, finish_time, start_time)。
// ---------------------------------------------------------------------------

// Execer 事务的执行面（kit/txrun.Tx 与 pgx.Tx 的包装都满足）。
type Execer interface {
	Exec(ctx context.Context, sql string, args ...any) (int64, error)
}

func lit(v int32) string { return strconv.Itoa(int(v)) }

// sqlJobTerminal 作业终态的 SQL 谓词片段（列名 d.status）。
var sqlJobTerminal = "d.status >= " + lit(JobSucceeded)

// SQLUnlockJobs 把前置条件已满足的等待中作业置为排队（$1 = run_id）。
//
//	success：全部前置成功；always：全部前置到达终态；failure：全部前置到达终态且至少一个失败。
var SQLUnlockJobs = `UPDATE cicd_run_job j SET status = ` + lit(JobQueued) + `
 WHERE j.run_id = $1 AND j.status = ` + lit(JobWaiting) + ` AND NOT EXISTS (SELECT 1 FROM cicd_run r WHERE r.id = j.run_id AND r.cancel_requested)
   AND (
     (j.run_on = '` + RunOnSuccess + `' AND NOT EXISTS (SELECT 1 FROM cicd_run_job d WHERE d.run_id = j.run_id AND d.name = ANY(j.needs) AND d.status <> ` + lit(JobSucceeded) + `))
     OR (j.run_on = '` + RunOnAlways + `' AND NOT EXISTS (SELECT 1 FROM cicd_run_job d WHERE d.run_id = j.run_id AND d.name = ANY(j.needs) AND NOT (` + sqlJobTerminal + `)))
     OR (j.run_on = '` + RunOnFailure + `' AND NOT EXISTS (SELECT 1 FROM cicd_run_job d WHERE d.run_id = j.run_id AND d.name = ANY(j.needs) AND NOT (` + sqlJobTerminal + `))
         AND EXISTS (SELECT 1 FROM cicd_run_job d WHERE d.run_id = j.run_id AND d.name = ANY(j.needs) AND d.status IN (` + lit(JobFailed) + `, ` + lit(JobUnknown) + `)))
   )`

// SQLSkipJobs 把永远不可能运行的等待中作业置为跳过（$1 = run_id）：success 条件下有前置失败 / 取消 / 跳过 /
// 结果未知；failure 条件下全部前置到达终态却没有失败；运行已请求取消时全部等待中作业置为已取消。
var SQLSkipJobs = `UPDATE cicd_run_job j SET
   status = CASE WHEN EXISTS (SELECT 1 FROM cicd_run r WHERE r.id = j.run_id AND r.cancel_requested) THEN ` + lit(JobCancelled) + ` ELSE ` + lit(JobSkipped) + ` END,
   error = CASE WHEN EXISTS (SELECT 1 FROM cicd_run r WHERE r.id = j.run_id AND r.cancel_requested) THEN '运行已取消' ELSE '前置作业未成功' END,
   finish_time = now()
 WHERE j.run_id = $1 AND j.status = ` + lit(JobWaiting) + ` AND (
     EXISTS (SELECT 1 FROM cicd_run r WHERE r.id = j.run_id AND r.cancel_requested)
     OR (j.run_on = '` + RunOnSuccess + `' AND EXISTS (SELECT 1 FROM cicd_run_job d WHERE d.run_id = j.run_id AND d.name = ANY(j.needs) AND d.status IN (` +
	lit(JobFailed) + `, ` + lit(JobCancelled) + `, ` + lit(JobSkipped) + `, ` + lit(JobUnknown) + `)))
     OR (j.run_on = '` + RunOnFailure + `' AND NOT EXISTS (SELECT 1 FROM cicd_run_job d WHERE d.run_id = j.run_id AND d.name = ANY(j.needs) AND NOT (` + sqlJobTerminal + `))
         AND NOT EXISTS (SELECT 1 FROM cicd_run_job d WHERE d.run_id = j.run_id AND d.name = ANY(j.needs) AND d.status IN (` + lit(JobFailed) + `, ` + lit(JobUnknown) + `)))
   )`

// SQLSkipMatrixSiblings 矩阵 fail_fast（$1 = run_id）：同一矩阵（spec.matrix_of 相同）里已有组合失败 / 结果未知时，把其余
// 尚未开始（等待前置 / 排队）的组合置为跳过；执行中的组合不打断，让它跑完。只命中 spec.matrix_fail_fast 为真的作业，
// 普通作业不受影响。排队中的作业可能正被引擎领取（它锁着作业行、随后要锁运行行，而这里已持有运行锁），所以用
// SKIP LOCKED 子查询跳过不等——被跳过的那条照常执行，与「执行中的不打断」同一口径。
var SQLSkipMatrixSiblings = `UPDATE cicd_run_job j SET status = ` + lit(JobSkipped) + `, error = '矩阵中的其他组合已失败（fail_fast）', finish_time = now()
 WHERE j.id IN (SELECT c.id FROM cicd_run_job c
                 WHERE c.run_id = $1 AND c.status IN (` + lit(JobWaiting) + `, ` + lit(JobQueued) + `) AND c.spec->>'matrix_fail_fast' = 'true'
                   AND EXISTS (SELECT 1 FROM cicd_run_job d WHERE d.run_id = c.run_id AND d.id <> c.id AND d.status IN (` + lit(JobFailed) + `, ` + lit(JobUnknown) + `)
                               AND d.spec->>'matrix_of' = c.spec->>'matrix_of')
                 FOR UPDATE OF c SKIP LOCKED)`

// SQLCancelQueuedJobs 运行被请求取消时，把尚未被领取的排队作业直接置为已取消（$1 = run_id）。
var SQLCancelQueuedJobs = `UPDATE cicd_run_job SET status = ` + lit(JobCancelled) + `, error = '运行已取消', finish_time = now()
 WHERE run_id = $1 AND status = ` + lit(JobQueued)

// SQLRunStarted 第一个作业开始时把运行置为执行中（$1 = run_id）。
var SQLRunStarted = `UPDATE cicd_run SET status = ` + lit(RunRunning) + `, start_time = COALESCE(start_time, now())
 WHERE id = $1 AND status IN (` + lit(RunPending) + `, ` + lit(RunQueued) + `)`

// SQLSettleRun 全部作业到达终态后落运行终态（$1 = run_id）：有失败 → 失败（取第一个失败作业的分类与原因）；
// 有结果未知且无失败 → 结果未知；已请求取消且无失败 → 已取消；否则成功。
var SQLSettleRun = `UPDATE cicd_run r SET
   status = CASE
     WHEN EXISTS (SELECT 1 FROM cicd_run_job j WHERE j.run_id = r.id AND j.status = ` + lit(JobFailed) + `) THEN ` + lit(RunFailed) + `
     WHEN EXISTS (SELECT 1 FROM cicd_run_job j WHERE j.run_id = r.id AND j.status = ` + lit(JobUnknown) + `) THEN ` + lit(RunUnknown) + `
     WHEN r.cancel_requested OR EXISTS (SELECT 1 FROM cicd_run_job j WHERE j.run_id = r.id AND j.status = ` + lit(JobCancelled) + `) THEN ` + lit(RunCancelled) + `
     ELSE ` + lit(RunSucceeded) + ` END,
   failure_class = COALESCE((SELECT j.failure_class FROM cicd_run_job j WHERE j.run_id = r.id AND j.status = ` + lit(JobFailed) + ` ORDER BY j.position LIMIT 1), ''),
   error = COALESCE(NULLIF(r.error, ''), (SELECT j.name || ': ' || j.error FROM cicd_run_job j WHERE j.run_id = r.id AND j.status IN (` + lit(JobFailed) + `, ` + lit(JobUnknown) + `) ORDER BY j.position LIMIT 1), ''),
   finish_time = now(),
   start_time = COALESCE(start_time, now())
 WHERE r.id = $1 AND r.status IN (` + lit(RunPending) + `, ` + lit(RunQueued) + `, ` + lit(RunRunning) + `)
   AND NOT EXISTS (SELECT 1 FROM cicd_run_job j WHERE j.run_id = r.id AND j.status < ` + lit(JobSucceeded) + `)`

// SQLLockRun 锁住运行行（$1 = run_id），把同一运行的并发结算串行化。
var SQLLockRun = `SELECT 1 FROM cicd_run WHERE id = $1 FOR UPDATE`

// maxSkipPasses 跳过传播的最大轮数（每轮至少让一个作业到终态，作业数本身有上限 MaxJobs）。
const maxSkipPasses = MaxJobs + 1

// Settle 一个作业到达终态后的结算：锁运行 → 跳过不可能运行的 → 解锁可运行的 → 运行终态。返回运行是否在本次到达终态。
// 调用方须在同一事务里先把该作业落为终态；锁顺序固定为「作业 → 运行」，领取与取消也遵守同一顺序。
func Settle(ctx context.Context, tx Execer, runID string) (finished bool, err error) {
	// 并发结算（同一运行的两个作业几乎同时结束、或结束与取消同时发生）各自的快照里都看不到对方的终态，
	// 两边都会判定「还有作业未结束」而谁都不落运行终态；先锁运行行让后到者等前者提交后再算。
	if _, err := tx.Exec(ctx, SQLLockRun, runID); err != nil {
		return false, fmt.Errorf("cicd settle: lock run: %w", err)
	}
	// 矩阵 fail_fast：先把失败组合的未开始兄弟置为跳过（它们是新的终态，下游由随后的跳过传播接着判定）。
	if _, err := tx.Exec(ctx, SQLSkipMatrixSiblings, runID); err != nil {
		return false, fmt.Errorf("cicd settle: skip matrix siblings: %w", err)
	}
	// 跳过会传播：被跳过的作业本身是一个新的终态，它的下游在下一轮才会被判定。单条 UPDATE 的子查询看不到
	// 本条语句自己改的行，所以要循环到没有新行被跳过为止（每轮至少减少一个等待中的作业，轮数有界）。
	for pass := 0; ; pass++ {
		n, err := tx.Exec(ctx, SQLSkipJobs, runID)
		if err != nil {
			return false, fmt.Errorf("cicd settle: skip jobs: %w", err)
		}
		if n == 0 {
			break
		}
		if pass >= maxSkipPasses {
			return false, fmt.Errorf("cicd settle: skip jobs did not converge for run %s", runID)
		}
	}
	// 解锁后排队的作业不是终态，不影响别的作业的判定，跑一次即可。
	if _, err := tx.Exec(ctx, SQLUnlockJobs, runID); err != nil {
		return false, fmt.Errorf("cicd settle: unlock jobs: %w", err)
	}
	n, err := tx.Exec(ctx, SQLSettleRun, runID)
	if err != nil {
		return false, fmt.Errorf("cicd settle: run: %w", err)
	}
	return n > 0, nil
}

// SQLActiveRunStatuses 运行未结束的状态字面量（拼进语句）。
var SQLActiveRunStatuses = lit(RunPending) + ", " + lit(RunQueued) + ", " + lit(RunRunning)

// SQLActiveReleaseStatuses 发布未结束的状态字面量。
var SQLActiveReleaseStatuses = lit(ReleasePendingApproval) + ", " + lit(ReleaseQueued) + ", " + lit(ReleaseRunning)
