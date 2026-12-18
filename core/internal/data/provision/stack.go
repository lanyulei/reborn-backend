package data

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var _ biz.StackRepo = (*stackRepo)(nil)

// stackColumns 栈查询列序（s = 栈，t = 模板，a = 云账号）。围栏等待期的剩余秒数与「恢复后尚未核对」都按数据库
// 时钟 / 当前纪元在 SQL 里算出。栈锁与围栏令牌（lock_*）归引擎，不读出。
const (
	stackColumns = `s.id::text, s.name, s.description, s.template_id::text, s.account_id::text, t.name, a.name, s.region, s.env,
	s.production, s.tier, s.owner_user::text, s.destroy_protect, COALESCE(s.protect_off_user::text, ''), s.status,
	COALESCE(s.current_revision_id::text, ''), COALESCE(s.active_run_id::text, ''), COALESCE(s.active_plan_id::text, ''),
	s.state_serial, s.resource_count, s.fence_until,
	COALESCE(EXTRACT(EPOCH FROM s.fence_until - now()), 0)::float8,
	COALESCE(s.unknown_run_id::text, ''), s.last_check_time, s.recovery_epoch, s.version, s.create_time, s.update_time,
	s.recovery_epoch <> (SELECT recovery_epoch FROM provision_control WHERE id = 1), COALESCE(s.project_id::text, ''),
	s.check_request_time, s.check_request_cause, s.detached_time, COALESCE(s.transfer_id::text, ''), COALESCE(s.ticket_id::text, ''),
	(EXISTS (SELECT 1 FROM provision_state_op o WHERE o.stack_id = s.id AND o.status IN ('pending', 'planned', 'failed')))`
	stackFrom = `provision_stack s JOIN provision_template t ON t.id = s.template_id JOIN provision_account a ON a.id = s.account_id`
)

func scanStack(scan func(dest ...any) error) (*biz.Stack, error) {
	var (
		s     biz.Stack
		fence float64
	)
	if err := scan(&s.ID, &s.Name, &s.Description, &s.TemplateID, &s.AccountID, &s.TemplateName, &s.AccountName, &s.Region,
		&s.Env, &s.Production, &s.Tier, &s.OwnerUser, &s.DestroyProtect, &s.ProtectOffUser, &s.Status, &s.CurrentRevisionID,
		&s.ActiveRunID, &s.ActivePlanID, &s.StateSerial, &s.ResourceCount, &s.FenceUntil, &fence, &s.UnknownRunID,
		&s.LastCheckTime, &s.RecoveryEpoch, &s.Version, &s.CreateTime, &s.UpdateTime, &s.RecoveryPending, &s.ProjectID,
		&s.CheckRequestTime, &s.CheckRequestCause, &s.DetachedTime, &s.TransferID, &s.TicketID, &s.HasStateOps); err != nil {
		return nil, err
	}
	s.FenceWait = time.Duration(fence * float64(time.Second))
	return &s, nil
}

type stackRepo struct {
	data *basedata.Data
}

// NewStackRepo new a stackRepo.
func NewStackRepo(data *basedata.Data) *stackRepo { return &stackRepo{data: data} }

// List implements biz.StackRepo.
func (r *stackRepo) List(ctx context.Context, f biz.StackFilter) ([]*biz.Stack, int64, error) {
	cond := dbx.Where().Alive("s").Keyword([]string{"s.name", "s.description", "s.env", "s.region"}, f.Keyword)
	if f.AccountID != "" {
		cond.And("s.account_id = ?", f.AccountID)
	}
	if f.TemplateID != "" {
		cond.And("s.template_id = ?", f.TemplateID)
	}
	if f.Status != "" {
		cond.And("s.status = ?", f.Status)
	}
	// 归属项目：指定了项目只列该项目下的；NoProject 只列没有归属项目的。数据范围再收一道。
	switch {
	case f.ProjectID != "":
		cond.And("s.project_id = ?", f.ProjectID)
	case f.NoProject:
		cond.And("s.project_id IS NULL")
	}
	scopeStacks(cond, "s", f.Projects)
	items := make([]*biz.Stack, 0, f.PageSize)
	total, err := dbx.Page(ctx, queryer(ctx, r.data), dbx.PageQuery{
		Name: "provision stacks", Select: stackColumns, From: stackFrom, CountFrom: "provision_stack s", Where: cond,
		Sort: dbx.Sort{"": "s.create_time DESC, s.id DESC"}, Page: f.Page, Size: f.PageSize,
		Scan: func(rows pgx.Rows) error {
			item, err := scanStack(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, item)
			return nil
		},
	})
	return items, total, err
}

// Get implements biz.StackRepo.
func (r *stackRepo) Get(ctx context.Context, id string) (*biz.Stack, error) {
	item, err := scanStack(queryer(ctx, r.data).QueryRow(ctx,
		"SELECT "+stackColumns+" FROM "+stackFrom+" WHERE s.id = $1 AND s.delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get provision stack")
	}
	return item, nil
}

// Lock implements biz.StackRepo。只锁栈行（FOR UPDATE OF s）：模板与云账号行不参与串行化。
func (r *stackRepo) Lock(ctx context.Context, tx txrun.Tx, id string) (*biz.Stack, error) {
	item, err := scanStack(tx.QueryRow(ctx,
		"SELECT "+stackColumns+" FROM "+stackFrom+" WHERE s.id = $1 AND s.delete_time IS NULL FOR UPDATE OF s", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "lock provision stack")
	}
	return item, nil
}

// LockNoWait implements biz.StackRepo。与 Lock 相同，但栈行此刻被别的事务锁着时不等待（FOR UPDATE NOWAIT）：
// 返回 biz.StackLocked。注意：拿不到锁时这个事务已被数据库置为失败，调用方只能整体回滚、稍后重试。
func (r *stackRepo) LockNoWait(ctx context.Context, tx txrun.Tx, id string) (*biz.Stack, error) {
	item, err := scanStack(tx.QueryRow(ctx,
		"SELECT "+stackColumns+" FROM "+stackFrom+" WHERE s.id = $1 AND s.delete_time IS NULL FOR UPDATE OF s NOWAIT", id).Scan)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == pgerrcode.LockNotAvailable {
		return nil, biz.StackLocked(id)
	}
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "lock provision stack without waiting")
	}
	return item, nil
}

// Create implements biz.StackRepo。恢复纪元取当前全局值：新建的栈没有什么需要核对。
func (r *stackRepo) Create(ctx context.Context, tx txrun.Tx, s *biz.Stack, actor string) error {
	if err := shareLock(ctx, tx, "provision_template", s.TemplateID, "the template does not exist"); err != nil {
		return err
	}
	if err := shareLock(ctx, tx, "provision_account", s.AccountID, "the cloud account does not exist"); err != nil {
		return err
	}
	// 归属的项目行由用例层经端口加过共享锁并确认存在（本域不直接读写别的域的表）。
	_, err := tx.Exec(ctx,
		`INSERT INTO provision_stack (id, name, description, template_id, account_id, region, env, production, tier,
		   owner_user, destroy_protect, status, recovery_epoch, create_user, update_user, project_id)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12,
		   (SELECT recovery_epoch FROM provision_control WHERE id = 1), $13, $13, $14::uuid)`,
		s.ID, s.Name, s.Description, s.TemplateID, s.AccountID, s.Region, s.Env, s.Production, s.Tier, s.OwnerUser,
		s.DestroyProtect, s.Status, dbx.NilIfEmpty(actor), dbx.NilIfEmpty(s.ProjectID))
	if dbx.IsUniqueViolation(err, "uk_provision_stack_name") {
		return biz.ErrNameExists
	}
	if err != nil {
		return fmt.Errorf("insert provision stack: %w", err)
	}
	return nil
}

// UpdateMeta implements biz.StackRepo.
func (r *stackRepo) UpdateMeta(ctx context.Context, tx txrun.Tx, s *biz.Stack, actor string) error {
	_, err := tx.Exec(ctx,
		`UPDATE provision_stack SET description = $2, owner_user = $3, env = $4, tier = $5, destroy_protect = $6,
		   protect_off_user = $7, version = version + 1, update_time = now(), update_user = $8, project_id = $9::uuid
		 WHERE id = $1 AND delete_time IS NULL`,
		s.ID, s.Description, s.OwnerUser, s.Env, s.Tier, s.DestroyProtect, dbx.NilIfEmpty(s.ProtectOffUser), dbx.NilIfEmpty(actor),
		dbx.NilIfEmpty(s.ProjectID))
	if err != nil {
		return fmt.Errorf("update provision stack: %w", err)
	}
	return nil
}

// Delete implements biz.StackRepo.
func (r *stackRepo) Delete(ctx context.Context, tx txrun.Tx, id, actor string) error {
	if _, err := tx.Exec(ctx, "DELETE FROM provision_stack_reference WHERE stack_id = $1", id); err != nil {
		return fmt.Errorf("delete provision stack references: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`UPDATE provision_stack SET delete_time = now(), delete_user = $2, version = version + 1
		 WHERE id = $1 AND delete_time IS NULL`, id, dbx.NilIfEmpty(actor)); err != nil {
		return fmt.Errorf("delete provision stack: %w", err)
	}
	return nil
}

// Patch implements biz.StackRepo。列名是代码内常量，取值全部走参数。
func (r *stackRepo) Patch(ctx context.Context, tx txrun.Tx, id string, p biz.StackPatch) error {
	a := sqlArgs{args: []any{id}}
	sets := make([]string, 0, 8)
	if p.Status != nil {
		sets = append(sets, "status = "+a.add(*p.Status))
	}
	for _, c := range []struct {
		col string
		v   *string
	}{
		{"active_run_id", p.ActiveRun},
		{"active_plan_id", p.ActivePlan},
		{"unknown_run_id", p.UnknownRun},
		{"current_revision_id", p.CurrentRevision},
		{"transfer_id", p.TransferID},
	} {
		if c.v != nil {
			sets = append(sets, c.col+" = "+a.add(dbx.NilIfEmpty(*c.v))+"::uuid")
		}
	}
	if p.CheckedNow {
		sets = append(sets, "last_check_time = now()")
	}
	if p.RecoveryEpoch != nil {
		sets = append(sets, "recovery_epoch = "+a.add(*p.RecoveryEpoch))
	}
	if p.Tier != nil {
		sets = append(sets, "tier = "+a.add(*p.Tier))
	}
	if p.ClearCheckRequest {
		sets = append(sets, "check_request_time = NULL", "check_request_cause = ''")
	}
	if p.DetachedNow {
		sets = append(sets, "detached_time = now()")
	}
	if len(sets) == 0 {
		return nil
	}
	n, err := tx.Exec(ctx, "UPDATE provision_stack SET "+strings.Join(sets, ", ")+
		", version = version + 1, update_time = now() WHERE id = $1 AND delete_time IS NULL", a.args...)
	if err != nil {
		return fmt.Errorf("patch provision stack: %w", err)
	}
	if n == 0 {
		return biz.ErrNotFound
	}
	return nil
}

// ClaimRun implements biz.StackRepo。条件更新是提交运行的单写者：N 个实例同时提交，只有一个改得到这一行。
func (r *stackRepo) ClaimRun(ctx context.Context, tx txrun.Tx, id, runID string) (bool, error) {
	n, err := tx.Exec(ctx,
		`UPDATE provision_stack SET active_run_id = $2, version = version + 1, update_time = now()
		 WHERE id = $1 AND delete_time IS NULL AND active_run_id IS NULL AND status <> $3`, id, runID, pc.StackDestroyed)
	if err != nil {
		return false, fmt.Errorf("claim provision stack run slot: %w", err)
	}
	return n == 1, nil
}

// ForceNeedsCheck implements biz.StackRepo。全部未删除、未销毁的栈让出「当前计划」位（待审批 / 已批准的计划同一事务里
// 已作废）；其中有状态的（不是空栈）置为「需要核对」。空栈没有可核对的东西，状态不变——它的恢复纪元落后于全局，
// 同样要先做一次只读核对才能再出计划。
func (r *stackRepo) ForceNeedsCheck(ctx context.Context, tx txrun.Tx) ([]biz.StackChange, error) {
	// PgxTx：一条语句返回多行（每个状态发生变化的栈一行）。
	ptx, ok := basedata.PgxTx(tx)
	if !ok {
		return nil, fmt.Errorf("force provision stacks to needs_check: transaction handle is not pgx-backed")
	}
	rows, err := ptx.Query(ctx,
		`WITH old AS (
		   SELECT id, name, status FROM provision_stack
		    WHERE delete_time IS NULL AND status <> $1 AND (status NOT IN ($2, $3) OR active_plan_id IS NOT NULL)
		    ORDER BY id FOR UPDATE
		 ), upd AS (
		   UPDATE provision_stack s
		      SET status = CASE WHEN old.status = $3 THEN old.status ELSE $2 END, active_plan_id = NULL,
		          version = s.version + 1, update_time = now()
		     FROM old WHERE s.id = old.id
		   RETURNING s.id
		 )
		 SELECT old.id::text, old.name, old.status FROM old JOIN upd ON upd.id = old.id
		  WHERE old.status NOT IN ($2, $3) ORDER BY old.id`,
		pc.StackDestroyed, pc.StackNeedsCheck, pc.StackEmpty)
	if err != nil {
		return nil, fmt.Errorf("force provision stacks to needs_check: %w", err)
	}
	defer rows.Close()
	changes := make([]biz.StackChange, 0, 16)
	for rows.Next() {
		var c biz.StackChange
		if err := rows.Scan(&c.ID, &c.Name, &c.From); err != nil {
			return nil, fmt.Errorf("scan provision stack change: %w", err)
		}
		changes = append(changes, c)
	}
	return changes, rows.Err()
}

// Names implements biz.StackRepo。
func (r *stackRepo) Names(ctx context.Context, ids []string) (map[string]string, error) {
	out := make(map[string]string, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := queryer(ctx, r.data).Query(ctx,
		"SELECT id::text, name FROM provision_stack WHERE id = ANY($1::uuid[]) AND delete_time IS NULL", uuids(ids))
	if err != nil {
		return nil, fmt.Errorf("list provision stack names: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, name string
		if err := rows.Scan(&id, &name); err != nil {
			return nil, fmt.Errorf("scan provision stack name: %w", err)
		}
		out[id] = name
	}
	return out, rows.Err()
}

// Layers implements biz.StackRepo。
func (r *stackRepo) Layers(ctx context.Context, stackIDs []string) (map[string]string, error) {
	out := make(map[string]string, len(stackIDs))
	if len(stackIDs) == 0 {
		return out, nil
	}
	rows, err := queryer(ctx, r.data).Query(ctx,
		`SELECT s.id::text, t.layer FROM provision_stack s
		   JOIN provision_template t ON t.id = s.template_id
		  WHERE s.id = ANY($1::uuid[]) AND s.delete_time IS NULL`, uuids(stackIDs))
	if err != nil {
		return nil, fmt.Errorf("list provision stack layers: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, layer string
		if err := rows.Scan(&id, &layer); err != nil {
			return nil, fmt.Errorf("scan provision stack layer: %w", err)
		}
		out[id] = layer
	}
	return out, rows.Err()
}

// NeedsCheck implements biz.StackRepo。已有在途运行的栈不取：它此刻提交不了核对，不占一批的名额。
func (r *stackRepo) NeedsCheck(ctx context.Context, v biz.Visibility, limit int) ([]string, error) {
	cond := dbx.Where().Alive("s").Raw("s.status <> '" + pc.StackDestroyed + "'").Raw("s.active_run_id IS NULL")
	if v.Projects != nil {
		scopeStacks(cond, "s", v.Projects)
	}
	cond.And("(s.recovery_epoch <> (SELECT recovery_epoch FROM provision_control WHERE id = 1) OR s.status = ?)", pc.StackNeedsCheck)
	where, args := cond.Build()
	rows, err := queryer(ctx, r.data).Query(ctx,
		"SELECT s.id::text FROM provision_stack s WHERE "+where+" ORDER BY s.name, s.id LIMIT "+strconv.Itoa(limit), args...)
	if err != nil {
		return nil, fmt.Errorf("list provision stacks needing check: %w", err)
	}
	defer rows.Close()
	out := make([]string, 0, 16)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan provision stack needing check: %w", err)
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// checkDueStatuses 定时 / 事件触发的核对只对这几种状态的栈做（与部分索引 idx_provision_stack_check_due 的谓词一致）：
// 空栈与已销毁的没有可核对的；「需要核对」要人先看过（恢复之后、执行结果未知），不由后台替人核对掉。
const checkDueStatuses = `('synced', 'partial', 'drifted')`

// checkDueAt 栈上一次核对或上一次尝试的时间里较晚的那个（与 idx_provision_stack_check_due 的表达式一致）。
const checkDueAt = `GREATEST(COALESCE(s.last_check_time, s.create_time), COALESCE(s.check_attempt_time, s.create_time))`

// checkRetryGap 事件请求的核对提交不了（围栏等待期等）时，隔多久再试：请求留着，但不让同一个栈每一轮都被领到。
const checkRetryGap = "60 seconds"

// ClaimCheckDue implements biz.StackRepo。事件请求的排在前面，其次按到期时间；锁的是栈行（SKIP LOCKED）。
// 系统发起、仍在排队的运行数是软上限：两个实例同时数到「还差一个」时会各提交一个，多出的个数不超过实例数。
func (r *stackRepo) ClaimCheckDue(ctx context.Context, tx txrun.Tx, interval time.Duration, maxQueued int, exclude []string) (*biz.Stack, error) {
	item, err := scanStack(tx.QueryRow(ctx,
		"SELECT "+stackColumns+" FROM "+stackFrom+
			` WHERE s.delete_time IS NULL AND s.active_run_id IS NULL AND s.status IN `+checkDueStatuses+`
			    AND ((s.check_request_time IS NOT NULL
			          AND (s.check_attempt_time IS NULL OR s.check_attempt_time < now() - interval '`+checkRetryGap+`'))
			         OR ($1::float8 > 0 AND `+checkDueAt+` < now() - make_interval(secs => $1::float8)))
			    AND (SELECT count(*) FROM provision_run q WHERE q.status = '`+pc.RunQueued+`' AND q.creator IS NULL) < $2
			    AND s.id <> ALL($3::uuid[])
			  ORDER BY (s.check_request_time IS NULL), `+checkDueAt+`, s.id
			  LIMIT 1 FOR UPDATE OF s SKIP LOCKED`,
		interval.Seconds(), maxQueued, uuids(exclude)).Scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim provision stack due for check: %w", err)
	}
	return item, nil
}

// TouchCheck implements biz.StackRepo.
func (r *stackRepo) TouchCheck(ctx context.Context, tx txrun.Tx, id string, submitted bool) error {
	if _, err := tx.Exec(ctx,
		`UPDATE provision_stack SET check_attempt_time = now(),
		        check_request_time = CASE WHEN $2 THEN NULL ELSE check_request_time END,
		        check_request_cause = CASE WHEN $2 THEN '' ELSE check_request_cause END
		  WHERE id = $1`, id, submitted); err != nil {
		return fmt.Errorf("touch provision stack check: %w", err)
	}
	return nil
}

// RequestCheck implements biz.StackRepo.
func (r *stackRepo) RequestCheck(ctx context.Context, tx txrun.Tx, id, cause string) error {
	if _, err := tx.Exec(ctx,
		`UPDATE provision_stack SET check_request_time = COALESCE(check_request_time, now()), check_request_cause = $2
		  WHERE id = $1 AND delete_time IS NULL`, id, cause); err != nil {
		return fmt.Errorf("request provision stack check: %w", err)
	}
	return nil
}

// CountInProject implements biz.StackRepo。
func (r *stackRepo) CountInProject(ctx context.Context, projectID string) (int64, error) {
	var n int64
	err := queryer(ctx, r.data).QueryRow(ctx,
		"SELECT count(*) FROM provision_stack WHERE project_id = $1 AND delete_time IS NULL", projectID).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("count provision stacks in project: %w", err)
	}
	return n, nil
}

// OwnerOf implements biz.StackRepo。走 idx_provision_stack_resource_external；云账号关联了采集源的栈优先。
// 带采集源（资源管理来问「这条登记归哪个栈管」）时收紧两处，免得凭一个可以由人取名的 id 把别的账号下的资源判成受管：
// 只认登记兜底认识的资源类型（状态里的 id 就是云厂商实例 ID 的那些，biz.InventoryTypes），并且这个采集源必须是
// 栈所用云账号当前登记资源的那个采集源——账号关联了云采集源就只认它，没有关联时只认兜底采集源，不再对任何采集源
// 放行。账号后来才关联云采集源时，兜底采集源里此前写入的那份登记是重复的：不再算受管，才能被清理掉。
// 不带采集源（平台内部问「这个云上标识是否已在某个栈里」）时不限类型与采集源。
func (r *stackRepo) OwnerOf(ctx context.Context, externalID, sourceID string) (stackID, address string, err error) {
	if externalID == "" {
		return "", "", nil
	}
	err = queryer(ctx, r.data).QueryRow(ctx,
		`SELECT s.id::text, sr.address
		   FROM provision_stack_resource sr
		   JOIN provision_stack s ON s.id = sr.stack_id
		   JOIN provision_account a ON a.id = s.account_id
		  WHERE sr.external_id = $1 AND s.delete_time IS NULL
		    AND ($2::uuid IS NULL
		         OR (sr.type = ANY($3::text[]) AND COALESCE(a.cmdb_source_id, a.managed_source_id) = $2::uuid))
		  ORDER BY (a.cmdb_source_id IS NULL), s.id LIMIT 1`, externalID, dbx.NilIfEmpty(sourceID), biz.InventoryTypes()).Scan(&stackID, &address)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", nil
	}
	if err != nil {
		return "", "", fmt.Errorf("find provision stack of resource: %w", err)
	}
	return stackID, address, nil
}

// AddressInstances implements biz.StackRepo。实例地址 = 配置地址 + 下标：按「配置地址[」做前缀匹配，
// 不用 LIKE（地址里的下划线会被当成通配符）。
func (r *stackRepo) AddressInstances(ctx context.Context, stackID, address string) ([]string, error) {
	base := address
	if i := strings.IndexByte(address, '['); i >= 0 {
		base = address[:i]
	}
	rows, err := queryer(ctx, r.data).Query(ctx,
		`SELECT address FROM provision_stack_resource
		  WHERE stack_id = $1 AND (address = $2 OR starts_with(address, $2 || '['))
		  ORDER BY address LIMIT 500`, stackID, base)
	if err != nil {
		return nil, fmt.Errorf("list provision stack resource addresses: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (string, error) {
		var a string
		return a, row.Scan(&a)
	})
	return out, err
}

// AccountRegions implements biz.StackRepo。只为判断「是不是恰好一个地域」：调用方给 limit = 2 就够，不随栈数增长。
func (r *stackRepo) AccountRegions(ctx context.Context, accountID string, limit int) ([]string, error) {
	rows, err := queryer(ctx, r.data).Query(ctx,
		`SELECT DISTINCT region FROM provision_stack
		  WHERE account_id = $1 AND delete_time IS NULL
		  ORDER BY region LIMIT $2`, accountID, limit)
	if err != nil {
		return nil, fmt.Errorf("list regions of provision stacks under account: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (string, error) {
		var region string
		return region, row.Scan(&region)
	})
	if err != nil {
		return nil, fmt.Errorf("scan regions of provision stacks under account: %w", err)
	}
	return out, nil
}
