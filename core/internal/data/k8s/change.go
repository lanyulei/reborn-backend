package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/k8s"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	kc "github.com/lanyulei/reborn/backend/kit/k8scontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
	"github.com/lanyulei/reborn/backend/kit/workq"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.ChangeStore     = (*changeRepo)(nil)
	_ biz.ChangeReader    = (*changeRepo)(nil)
	_ biz.ChangeFlow      = (*changeRepo)(nil)
	_ biz.ChangeQueue     = (*changeRepo)(nil)
	_ biz.ChangeRefresher = (*changeRepo)(nil)
	_ biz.OrphanSweeper   = (*changeRepo)(nil)
	_ biz.SettingRepo     = (*settingRepo)(nil)
)

// changeRepo 变更单（k8s_change）。exec 列（加密的执行计划）本包只写入、从不读出。
type changeRepo struct {
	data *basedata.Data
}

// NewChangeRepo new a changeRepo.
func NewChangeRepo(data *basedata.Data) *changeRepo { return &changeRepo{data: data} }

// changeCols 列表与详情共用的列（不含 display / params）。
const changeCols = `id::text, kind, cluster_id::text, cluster_name, namespace, api_group, api_version, resource, res_kind, name,
	action, op, summary, status, requester_id::text, requester_name, client_ip, COALESCE(ticket_id::text, ''), ticket_number,
	message, result, create_time, approve_time, expire_time, finish_time`

func changeDest(c *biz.Change, result *[]byte) []any {
	return []any{
		&c.ID, &c.Kind, &c.ClusterID, &c.ClusterName, &c.Namespace, &c.APIGroup, &c.APIVersion, &c.Resource, &c.ResKind, &c.Name,
		&c.Action, &c.Op, &c.Summary, &c.Status, &c.RequesterID, &c.RequesterName, &c.ClientIP, &c.TicketID, &c.TicketNumber,
		&c.Message, result, &c.CreateTime, &c.ApproveTime, &c.ExpireTime, &c.FinishTime,
	}
}

// Create implements biz.ChangeStore.
func (r *changeRepo) Create(ctx context.Context, c *biz.Change, exec []byte) error {
	display, err := json.Marshal(c.Display)
	if err != nil {
		return err
	}
	params := []byte(c.Params)
	if len(params) == 0 {
		params = []byte(`{}`)
	}
	if _, err := r.data.Pool.Exec(ctx,
		`INSERT INTO k8s_change (id, kind, cluster_id, cluster_name, namespace, api_group, api_version, resource, res_kind, name,
		   action, op, summary, display, exec, params, status, requester_id, requester_name, client_ip)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)`,
		c.ID, c.Kind, c.ClusterID, c.ClusterName, c.Namespace, c.APIGroup, c.APIVersion, c.Resource, c.ResKind, c.Name,
		c.Action, c.Op, c.Summary, display, dbx.NilIfEmptyBytes(exec), params, c.Status, c.RequesterID, c.RequesterName, c.ClientIP); err != nil {
		return fmt.Errorf("insert k8s change: %w", err)
	}
	return nil
}

// AttachTicket implements biz.ChangeStore.
func (r *changeRepo) AttachTicket(ctx context.Context, id, ticketID, number string) error {
	var err error
	if ticketID == "" {
		_, err = r.data.Pool.Exec(ctx, "DELETE FROM k8s_change WHERE id = $1 AND ticket_id IS NULL AND status = $2", id, kc.ChangePending)
	} else {
		_, err = r.data.Pool.Exec(ctx, "UPDATE k8s_change SET ticket_id = $2, ticket_number = $3 WHERE id = $1", id, ticketID, number)
	}
	if err != nil {
		return fmt.Errorf("attach ticket to k8s change: %w", err)
	}
	return nil
}

// Approval implements biz.ChangeStore.
func (r *changeRepo) Approval(ctx context.Context, clusterID string) (*biz.ClusterApproval, error) {
	var a biz.ClusterApproval
	err := r.data.Pool.QueryRow(ctx,
		`SELECT name, display_name, env, enabled, COALESCE(approval_template_id::text, '')
		 FROM k8s_cluster WHERE id = $1 AND delete_time IS NULL`, clusterID).
		Scan(&a.Name, &a.DisplayName, &a.Env, &a.Enabled, &a.TemplateID)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrClusterNotFound, "get k8s cluster approval")
	}
	return &a, nil
}

// List implements biz.ChangeReader.
func (r *changeRepo) List(ctx context.Context, f biz.ChangeFilter, page, pageSize int64) ([]*biz.Change, int64, error) {
	a := sqlArgs{}
	where := " WHERE true"
	switch {
	case f.RequesterID != "":
		where += " AND requester_id = " + a.add(f.RequesterID)
	case f.Access != nil:
		where += " AND (requester_id = " + a.add(f.OrRequesterID) + " OR (true" + objectScopeWhere(&a, *f.Access, "cluster_id", "namespace") + "))"
	case f.ClusterIDs != nil:
		where += " AND cluster_id = ANY(" + a.add(dbx.TextArray(f.ClusterIDs)) + "::uuid[])"
	}
	if f.ClusterID != "" {
		where += " AND cluster_id = " + a.add(f.ClusterID)
	}
	if f.Status != nil {
		where += " AND status = " + a.add(*f.Status)
	}
	if f.Start != nil {
		where += " AND create_time >= " + a.add(*f.Start)
	}
	if f.End != nil {
		where += " AND create_time < " + a.add(*f.End)
	}
	if f.Keyword != "" {
		k := a.add(dbx.LikeContains(f.Keyword))
		where += " AND (name ILIKE " + k + " OR summary ILIKE " + k + " OR requester_name ILIKE " + k + " OR ticket_number ILIKE " + k + ")"
	}
	var total int64
	if err := r.data.Pool.QueryRow(ctx, "SELECT count(*) FROM k8s_change"+where, a.args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count k8s changes: %w", err)
	}
	limit, offset := a.add(pageSize), a.add((page-1)*pageSize)
	rows, err := r.data.Pool.Query(ctx, "SELECT "+changeCols+" FROM k8s_change"+where+" ORDER BY create_time DESC, id DESC LIMIT "+limit+" OFFSET "+offset, a.args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list k8s changes: %w", err)
	}
	defer rows.Close()
	items := make([]*biz.Change, 0, pageSize)
	for rows.Next() {
		var c biz.Change
		var result []byte
		if err := rows.Scan(changeDest(&c, &result)...); err != nil {
			return nil, 0, fmt.Errorf("scan k8s change: %w", err)
		}
		_ = json.Unmarshal(result, &c.Result)
		items = append(items, &c)
	}
	return items, total, rows.Err()
}

// Get implements biz.ChangeReader.
func (r *changeRepo) Get(ctx context.Context, id string) (*biz.Change, error) {
	var c biz.Change
	var result, display, params []byte
	dest := append(changeDest(&c, &result), &display, &params)
	err := r.data.Pool.QueryRow(ctx, "SELECT "+changeCols+", display, params FROM k8s_change WHERE id = $1", id).Scan(dest...)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrChangeNotFound, "get k8s change")
	}
	_ = json.Unmarshal(result, &c.Result)
	c.Display = &kc.ChangeDisplay{}
	_ = json.Unmarshal(display, c.Display)
	c.Params = params
	return &c, nil
}

// PendingByTicketTx implements biz.ChangeFlow.
func (r *changeRepo) PendingByTicketTx(ctx context.Context, tx txrun.Tx, ticketID string) (*biz.Change, error) {
	var c biz.Change
	err := tx.QueryRow(ctx,
		"SELECT id::text, kind, requester_id::text, requester_name FROM k8s_change WHERE ticket_id = $1 AND status = $2 FOR UPDATE",
		ticketID, kc.ChangePending).Scan(&c.ID, &c.Kind, &c.RequesterID, &c.RequesterName)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("find k8s change by ticket: %w", err)
	}
	return &c, nil
}

// ResolveTx implements biz.ChangeFlow。批准：写身份、批准时间与失效时间；其余：直接进入终态。
func (r *changeRepo) ResolveTx(ctx context.Context, tx txrun.Tx, id string, status int32, message string, requester *kc.ChangeRequester, ttl time.Duration) error {
	var err error
	if status == kc.ChangeApproved {
		var raw []byte
		if raw, err = json.Marshal(requester); err != nil {
			return err
		}
		_, err = tx.Exec(ctx,
			`UPDATE k8s_change SET status = $2, requester = $3, approve_time = now(), expire_time = now() + make_interval(secs => $4), message = ''
			 WHERE id = $1 AND status = $5`, id, status, raw, ttl.Seconds(), kc.ChangePending)
	} else {
		_, err = tx.Exec(ctx, "UPDATE k8s_change SET status = $2, message = $3, finish_time = now() WHERE id = $1 AND status = $4",
			id, status, message, kc.ChangePending)
	}
	if err != nil {
		return fmt.Errorf("resolve k8s change: %w", err)
	}
	return nil
}

// ClaimPermission（旧的单条领取）已由 Claim / Done / Drop / Retry / Release 取代：执行队列跑在 kit/workq.Runner 上。

// permissionClaimReturning Claim 返回的列（领取的变更单只用到执行授权与通知所需的字段）。
const permissionClaimReturning = `t.id::text, t.cluster_id::text, t.cluster_name, t.requester_id::text, t.requester_name, t.client_ip, t.params, t.attempts`

// Claim implements biz.ChangeQueue（workq.Store）。单条语句：行锁 + SKIP LOCKED 选出到期的「申请权限」变更单——
// 已批准的，或执行中但租约已到期的（执行器崩溃后重领）——置为执行中、尝试次数 +1、租约推后；语句结束即释放行锁，
// 执行期间靠租约挡住别的实例。走 idx_k8s_change_permission_due。
func (r *changeRepo) Claim(ctx context.Context, limit int, lease time.Duration) ([]*biz.Change, error) {
	rows, err := r.data.Pool.Query(ctx,
		`UPDATE k8s_change t SET status = $3, lease_owner = 'core', lease_until = now() + make_interval(secs => $2::float8), attempts = t.attempts + 1
		 WHERE t.id IN (
		     SELECT p.id FROM k8s_change p
		     WHERE p.kind = $4 AND p.expire_time > now() AND (p.status = $5 OR (p.status = $3 AND p.lease_until <= now()))
		     ORDER BY p.approve_time, p.id LIMIT $1 FOR UPDATE SKIP LOCKED)
		 RETURNING `+permissionClaimReturning,
		limit, lease.Seconds(), kc.ChangeExecuting, kc.ChangeKindPermission, kc.ChangeApproved)
	if err != nil {
		return nil, fmt.Errorf("claim k8s permission changes: %w", err)
	}
	defer rows.Close()
	items := make([]*biz.Change, 0, limit)
	for rows.Next() {
		var c biz.Change
		var params []byte
		if err := rows.Scan(&c.ID, &c.ClusterID, &c.ClusterName, &c.RequesterID, &c.RequesterName, &c.ClientIP, &params, &c.Attempts); err != nil {
			return nil, fmt.Errorf("scan k8s permission change: %w", err)
		}
		c.Kind, c.Params, c.Status = kc.ChangeKindPermission, params, kc.ChangeExecuting
		items = append(items, &c)
	}
	return items, rows.Err()
}

// settle 以「仍是执行中且尝试次数等于领取时的值」为围栏写一条语句（$1 = id、$2 = 领取时的尝试次数由 args 给出）；
// 未命中返回 workq.ErrFenceLost（租约到期已被别的实例重领，或已被作废）。
func (r *changeRepo) settle(ctx context.Context, what, sql string, args ...any) error {
	tag, err := r.data.Pool.Exec(ctx, sql, args...)
	if err != nil {
		return fmt.Errorf("%s k8s change: %w", what, err)
	}
	if tag.RowsAffected() == 0 {
		return workq.ErrFenceLost
	}
	return nil
}

// Done implements biz.ChangeQueue：执行成功，清掉上次重试留下的说明。
func (r *changeRepo) Done(ctx context.Context, c *biz.Change) error {
	return r.settle(ctx, "finish",
		`UPDATE k8s_change SET status = $3, message = '', finish_time = now(), lease_owner = '', lease_until = NULL
		 WHERE id = $1 AND status = $4 AND attempts = $2`, c.ID, c.Attempts, kc.ChangeSucceeded, kc.ChangeExecuting)
}

// Drop implements biz.ChangeQueue：放弃（明确的失败或次数用尽），原因写入结果说明。
func (r *changeRepo) Drop(ctx context.Context, c *biz.Change, reason string) error {
	return r.settle(ctx, "fail",
		`UPDATE k8s_change SET status = $3, message = $5, finish_time = now(), lease_owner = '', lease_until = NULL
		 WHERE id = $1 AND status = $4 AND attempts = $2`, c.ID, c.Attempts, kc.ChangeFailed, kc.ChangeExecuting, reason)
}

// Retry implements biz.ChangeQueue：暂时性失败，记下原因、租约推到退避之后（到期即可被重领）；围栏未命中是空操作。
func (r *changeRepo) Retry(ctx context.Context, c *biz.Change, backoff time.Duration, reason string) error {
	err := r.settle(ctx, "retry",
		`UPDATE k8s_change SET message = $4, lease_until = now() + make_interval(secs => $5::float8)
		 WHERE id = $1 AND status = $3 AND attempts = $2`, c.ID, c.Attempts, kc.ChangeExecuting, reason, backoff.Seconds())
	if errors.Is(err, workq.ErrFenceLost) {
		return nil
	}
	return err
}

// Release implements biz.ChangeQueue（workq.Releaser）：停机打断，退回已批准、本次尝试不计。
func (r *changeRepo) Release(ctx context.Context, c *biz.Change) error {
	return r.settle(ctx, "release",
		`UPDATE k8s_change SET status = $3, attempts = attempts - 1, lease_owner = '', lease_until = NULL
		 WHERE id = $1 AND status = $4 AND attempts = $2`, c.ID, c.Attempts, kc.ChangeApproved, kc.ChangeExecuting)
}

// Expire implements biz.ChangeQueue。已批准、或执行中但租约已过期（执行器失联）的变更单，过了失效时间即作废。
func (r *changeRepo) Expire(ctx context.Context) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE k8s_change SET status = $1, finish_time = now(), lease_owner = '', lease_until = NULL,
		   message = CASE WHEN message = '' THEN '批准后超过有效期，未执行' ELSE message END
		 WHERE expire_time <= now() AND (status = $2 OR (status = $3 AND (lease_until IS NULL OR lease_until < now())))`,
		kc.ChangeExpired, kc.ChangeApproved, kc.ChangeExecuting)
	if err != nil {
		return 0, fmt.Errorf("expire k8s changes: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// NoteTx implements biz.ChangeQueue.
func (r *changeRepo) NoteTx(ctx context.Context, tx txrun.Tx) (*biz.Change, error) {
	var c biz.Change
	var result []byte
	err := tx.QueryRow(ctx,
		`UPDATE k8s_change SET noted = true
		 WHERE id = (SELECT id FROM k8s_change WHERE status >= $1 AND NOT noted ORDER BY finish_time, id LIMIT 1 FOR UPDATE SKIP LOCKED)
		 RETURNING `+changeCols, kc.ChangeSucceeded).Scan(changeDest(&c, &result)...)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim finished k8s change: %w", err)
	}
	_ = json.Unmarshal(result, &c.Result)
	return &c, nil
}

// settingRepo 平台设置（k8s_setting）。
type settingRepo struct {
	data *basedata.Data
}

// NewSettingRepo new a settingRepo.
func NewSettingRepo(data *basedata.Data) *settingRepo { return &settingRepo{data: data} }

// Get implements biz.SettingRepo.
func (r *settingRepo) Get(ctx context.Context) (map[string]string, error) {
	rows, err := r.data.Pool.Query(ctx, "SELECT name, value FROM k8s_setting")
	if err != nil {
		return nil, fmt.Errorf("list k8s settings: %w", err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			return nil, fmt.Errorf("scan k8s setting: %w", err)
		}
		out[k] = v
	}
	return out, rows.Err()
}

// Set implements biz.SettingRepo.
func (r *settingRepo) Set(ctx context.Context, values map[string]string, userID string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		for k, v := range values {
			if _, err := tx.Exec(ctx,
				`INSERT INTO k8s_setting (name, value, update_user) VALUES ($1, $2, $3)
				 ON CONFLICT (name) DO UPDATE SET value = EXCLUDED.value, update_user = EXCLUDED.update_user, update_time = now()`,
				k, v, dbx.NilIfEmpty(userID)); err != nil {
				return fmt.Errorf("set k8s setting %s: %w", k, err)
			}
		}
		return nil
	})
}

// Approved implements biz.ChangeRefresher.
func (r *changeRepo) Approved(ctx context.Context, afterID string, limit int) ([]biz.ApprovedChange, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT id::text, requester_id::text FROM k8s_change
		 WHERE status = $1 AND expire_time > now() AND ($3::uuid IS NULL OR id > $3::uuid) ORDER BY id LIMIT $2`,
		kc.ChangeApproved, limit, dbx.NilIfEmpty(afterID))
	if err != nil {
		return nil, fmt.Errorf("list approved k8s changes: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (biz.ApprovedChange, error) {
		var c biz.ApprovedChange
		return c, row.Scan(&c.ID, &c.RequesterID)
	})
}

// FailApproved implements biz.ChangeRefresher：状态栅栏只认已批准（Finish 还接受执行中，这里不能用它）。
func (r *changeRepo) FailApproved(ctx context.Context, id, message string) error {
	if _, err := r.data.Pool.Exec(ctx,
		"UPDATE k8s_change SET status = $2, message = $3, finish_time = now() WHERE id = $1 AND status = $4",
		id, kc.ChangeFailed, message, kc.ChangeApproved); err != nil {
		return fmt.Errorf("fail approved k8s change: %w", err)
	}
	return nil
}

// SweepOrphans implements biz.OrphanSweeper.
func (r *changeRepo) SweepOrphans(ctx context.Context, olderThan time.Duration) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		"DELETE FROM k8s_change WHERE status = $1 AND ticket_id IS NULL AND create_time < now() - make_interval(secs => $2)",
		kc.ChangePending, olderThan.Seconds())
	if err != nil {
		return 0, fmt.Errorf("sweep orphan k8s changes: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// RefreshRequester implements biz.ChangeRefresher。保留快照里的用户名（展示用），只换角色与超管标记。
func (r *changeRepo) RefreshRequester(ctx context.Context, id string, requester *kc.ChangeRequester) error {
	raw, err := json.Marshal(map[string]any{"roleIds": requester.RoleIDs, "isAdmin": requester.IsAdmin})
	if err != nil {
		return err
	}
	if _, err := r.data.Pool.Exec(ctx,
		"UPDATE k8s_change SET requester = COALESCE(requester, '{}'::jsonb) || $2::jsonb WHERE id = $1 AND status = $3 AND requester IS DISTINCT FROM (COALESCE(requester, '{}'::jsonb) || $2::jsonb)",
		id, raw, kc.ChangeApproved); err != nil {
		return fmt.Errorf("refresh k8s change requester: %w", err)
	}
	return nil
}
