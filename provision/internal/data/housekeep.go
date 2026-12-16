package data

import (
	"context"
	"fmt"
	"time"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// ExpireLeases implements biz.SweepRepo。一条语句：选出租约到期的执行中的运行（SKIP LOCKED：正在处理上报、
// 即将续租的不被误判，多实例并发清扫互不阻塞）→ 置为结果未知 → 释放它们的栈锁；会写状态的运行同时把栈的
// 围栏期推到 max(运行的最迟结束时间, 它拿到的临时凭据的到期时间, now())，不缩短已有的围栏期。到期判定与落库时间都取数据库时钟。
// 选行放在 MATERIALIZED 的 CTE 里：写成 `WHERE id IN (SELECT … SKIP LOCKED LIMIT n)` 可能被规划成对外层
// 每一行重新执行子查询，LIMIT 形同虚设。运行只会离开「执行中」，绝不回到队列。
func (r *runRepo) ExpireLeases(ctx context.Context, reason string, limit int) (int, error) {
	var n int
	err := r.data.Pool.QueryRow(ctx, `
		WITH expired AS MATERIALIZED (
			SELECT id, stack_id, kind, deadline_time, cred_expire_time FROM provision_run
			WHERE status = `+sqlRunning+` AND lease_until < now()
			ORDER BY lease_until
			FOR UPDATE SKIP LOCKED
			LIMIT $2
		), lost AS (
			UPDATE provision_run r SET status = `+sqlUnknown+`, finish_time = now(), error = $1
			FROM expired e WHERE r.id = e.id
			RETURNING r.id
		), released AS (
			UPDATE provision_stack s
			SET lock_run_id = NULL, lock_until = NULL,
			    fence_until = CASE WHEN e.kind = ANY($3::text[])
			                       THEN GREATEST(e.deadline_time, e.cred_expire_time, now(), s.fence_until)
			                       ELSE s.fence_until END
			FROM expired e
			WHERE s.id = e.stack_id AND s.lock_run_id = e.id
			RETURNING s.id
		)
		SELECT (SELECT count(*) FROM lost), (SELECT count(*) FROM released)`,
		reason, limit, runKinds(provisioncontract.RunWritesState),
	).Scan(&n, new(int))
	if err != nil {
		return 0, fmt.Errorf("expire run leases: %w", err)
	}
	return n, nil
}

// purgeRunRows 删除结束超过 retention 的运行在 table 里的行（至多 limit 行）。table 只取本文件里的两个常量。
// 从运行表出发（按提交时间的索引取范围，再按主键找它的日志 / 事件）：已删掉的行不会再被选到，
// 积压超过一批时下一条语句接着删后面的。
func (r *runRepo) purgeRunRows(ctx context.Context, table string, retention time.Duration, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx, `
		WITH doomed AS MATERIALIZED (
			SELECT t.run_id, t.seq
			FROM provision_run r JOIN `+table+` t ON t.run_id = r.id
			WHERE r.create_time < now() - $1 * interval '1 second'
			  AND r.finish_time < now() - $1 * interval '1 second'
			LIMIT $2
		)
		DELETE FROM `+table+` t USING doomed d
		WHERE t.run_id = d.run_id AND t.seq = d.seq`, seconds(retention), limit)
	if err != nil {
		return 0, fmt.Errorf("purge %s: %w", table, err)
	}
	return int(tag.RowsAffected()), nil
}

// PurgeLogs implements biz.PurgeRepo.
func (r *runRepo) PurgeLogs(ctx context.Context, retention time.Duration, limit int) (int, error) {
	return r.purgeRunRows(ctx, "provision_run_log", retention, limit)
}

// PurgeEvents implements biz.PurgeRepo.
func (r *runRepo) PurgeEvents(ctx context.Context, retention time.Duration, limit int) (int, error) {
	return r.purgeRunRows(ctx, "provision_run_event", retention, limit)
}

// PurgePlanFiles implements biz.PurgeRepo：计划已不占「当前计划」位（不是待审批 / 已批准 / 执行中，也不是仍可能
// 转入审批的被拦截状态）且最后更新超过 age 的，删掉它的计划文件；被拦截的计划过了有效期 age 之后同样清理；
// 计划类运行结束超过 age 而始终没有对应计划的（控制面没有为它建立计划）也清理。执行中的计划的文件绝不删除。
func (r *runRepo) PurgePlanFiles(ctx context.Context, age time.Duration, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx, `
		WITH doomed AS MATERIALIZED (
			SELECT b.run_id
			FROM provision_run_blob b
			JOIN provision_run r ON r.id = b.run_id
			LEFT JOIN provision_plan p ON p.run_id = b.run_id
			WHERE b.kind = `+quote(blobPlanFile)+`
			  AND CASE
			        WHEN p.id IS NULL THEN r.finish_time < now() - $1 * interval '1 second'
			        WHEN p.status = ANY($3::text[]) THEN false
			        WHEN p.status = $4 THEN p.expire_time < now() - $1 * interval '1 second'
			        ELSE p.update_time < now() - $1 * interval '1 second'
			      END
			LIMIT $2
		)
		DELETE FROM provision_run_blob b USING doomed d
		WHERE b.run_id = d.run_id AND b.kind = `+quote(blobPlanFile),
		seconds(age), limit, openPlanStatuses(), provisioncontract.PlanBlocked)
	if err != nil {
		return 0, fmt.Errorf("purge plan files: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// openPlanStatuses 仍占着「当前计划」位的计划状态（契约的 PlanOpen）。
func openPlanStatuses() []string {
	var out []string
	for _, s := range []string{
		provisioncontract.PlanBlocked, provisioncontract.PlanPending, provisioncontract.PlanApproved, provisioncontract.PlanRejected,
		provisioncontract.PlanApplying, provisioncontract.PlanApplied, provisioncontract.PlanFailed, provisioncontract.PlanVoid,
		provisioncontract.PlanExpired, provisioncontract.PlanNoChanges,
	} {
		if provisioncontract.PlanOpen(s) {
			out = append(out, s)
		}
	}
	return out
}
