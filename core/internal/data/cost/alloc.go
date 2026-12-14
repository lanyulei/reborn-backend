package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

// reallocateLock 重算归属的会话级建议锁键（全局一把：同一时刻只有一个实例在重算）。
const reallocateLock = "cost:reallocate"

// allocRepo implements biz.AllocRepo（表 cost_alloc_rule / cost_alloc_state，重算时读写 cost_resource）。
type allocRepo struct {
	data *basedata.Data
}

// NewAllocRepo new an allocRepo.
func NewAllocRepo(data *basedata.Data) *allocRepo { return &allocRepo{data: data} }

const ruleColumns = `r.id::text, r.name, r.priority, r.enabled, r.conditions, COALESCE(r.dept_id::text, ''), r.share_mode, r.shares,
	r.description, r.version, r.create_time, r.update_time`

func scanRule(scan func(dest ...any) error, extra ...any) (*biz.AllocRule, error) {
	var (
		r      biz.AllocRule
		conds  dbx.JSON[[]biz.Condition]
		shares dbx.JSON[[]biz.Share]
		mode   int16
	)
	dest := append([]any{&r.ID, &r.Name, &r.Priority, &r.Enabled, &conds, &r.DeptID, &mode, &shares, &r.Description, &r.Version, &r.CreateTime, &r.UpdateTime}, extra...)
	if err := scan(dest...); err != nil {
		return nil, err
	}
	r.Conditions, r.ShareMode, r.Shares = conds.V, int32(mode), shares.V
	return &r, nil
}

func sharesJSON(shares []biz.Share) (string, error) {
	if shares == nil {
		shares = []biz.Share{}
	}
	bs, err := json.Marshal(shares)
	if err != nil {
		return "", fmt.Errorf("encode cost alloc shares: %w", err)
	}
	return string(bs), nil
}

// ListRules implements biz.AllocRepo：按生效顺序，带每条规则名下的资源数。
func (r *allocRepo) ListRules(ctx context.Context) ([]*biz.AllocRule, error) {
	rows, err := r.data.Pool.Query(ctx,
		"SELECT "+ruleColumns+`, COALESCE(n.resources, 0)
		 FROM cost_alloc_rule r
		 LEFT JOIN (SELECT rule_id, count(*) AS resources FROM cost_resource WHERE rule_id IS NOT NULL GROUP BY rule_id) n ON n.rule_id = r.id
		 WHERE r.delete_time IS NULL ORDER BY r.priority, r.create_time, r.id LIMIT $1`, biz.MaxAllocRules)
	if err != nil {
		return nil, fmt.Errorf("list cost alloc rules: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*biz.AllocRule, error) {
		var count int64
		rule, err := scanRule(row.Scan, &count)
		if err != nil {
			return nil, err
		}
		rule.ResourceCount = count
		return rule, nil
	})
	if err != nil {
		return nil, fmt.Errorf("scan cost alloc rule: %w", err)
	}
	return out, nil
}

// GetRule implements biz.AllocRepo.
func (r *allocRepo) GetRule(ctx context.Context, id string) (*biz.AllocRule, error) {
	rule, err := scanRule(r.data.Pool.QueryRow(ctx,
		"SELECT "+ruleColumns+" FROM cost_alloc_rule r WHERE r.id = $1 AND r.delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get cost alloc rule")
	}
	return rule, nil
}

func ruleWriteErr(err error, what string) error {
	if dbx.IsUniqueViolation(err, "uk_cost_alloc_rule_name") {
		return biz.ErrNameExists
	}
	return fmt.Errorf("%s cost alloc rule: %w", what, err)
}

// bumpVersion 规则集版本 +1。行级排他锁同时把并发的规则写入串行化，并等待持有共享锁的入库事务提交。
func bumpVersion(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, "UPDATE cost_alloc_state SET version = version + 1 WHERE id = 1"); err != nil {
		return fmt.Errorf("bump cost allocation version: %w", err)
	}
	return nil
}

func conditionsJSON(conds []biz.Condition) (string, error) {
	bs, err := json.Marshal(conds)
	if err != nil {
		return "", fmt.Errorf("encode cost alloc conditions: %w", err)
	}
	return string(bs), nil
}

// CreateRule implements biz.AllocRepo：先推版本（拿到状态行的锁），再计数、写入——数量上限不会被并发突破。
func (r *allocRepo) CreateRule(ctx context.Context, rule *biz.AllocRule, userID string, limit int) error {
	conds, err := conditionsJSON(rule.Conditions)
	if err != nil {
		return err
	}
	shares, err := sharesJSON(rule.Shares)
	if err != nil {
		return err
	}
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := bumpVersion(ctx, tx); err != nil {
			return err
		}
		var n int
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM cost_alloc_rule WHERE delete_time IS NULL").Scan(&n); err != nil {
			return fmt.Errorf("count cost alloc rules: %w", err)
		}
		if n >= limit {
			return biz.Detail(biz.ErrInvalidArgument, "at most %d allocation rules", limit)
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO cost_alloc_rule (id, name, priority, enabled, conditions, dept_id, share_mode, shares, description, create_user, update_user)
			 VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, $8::jsonb, $9, $10, $10)`,
			rule.ID, rule.Name, rule.Priority, rule.Enabled, conds, dbx.NilIfEmpty(rule.DeptID), rule.ShareMode, shares, rule.Description,
			dbx.NilIfEmpty(userID)); err != nil {
			return ruleWriteErr(err, "insert")
		}
		return nil
	})
}

// UpdateRule implements biz.AllocRepo（乐观锁）。改的是共享规则（改前或改后）时，归在它名下的资源的账号标记为
// 「汇总待重建」：占比变了资源的归属（部门 / 规则）没变，重算归属不会发现，汇总却要按新占比重拆。
func (r *allocRepo) UpdateRule(ctx context.Context, rule *biz.AllocRule, userID string) error {
	conds, err := conditionsJSON(rule.Conditions)
	if err != nil {
		return err
	}
	shares, err := sharesJSON(rule.Shares)
	if err != nil {
		return err
	}
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := bumpVersion(ctx, tx); err != nil {
			return err
		}
		var oldMode int16
		if err := tx.QueryRow(ctx, "SELECT share_mode FROM cost_alloc_rule WHERE id = $1 AND delete_time IS NULL", rule.ID).Scan(&oldMode); err != nil {
			return dbx.OrNotFoundf(err, biz.ErrNotFound, "get cost alloc rule")
		}
		tag, err := tx.Exec(ctx,
			`UPDATE cost_alloc_rule SET name = $3, priority = $4, enabled = $5, conditions = $6::jsonb, dept_id = $7, share_mode = $8,
			   shares = $9::jsonb, description = $10, version = version + 1, update_time = now(), update_user = $11
			 WHERE id = $1 AND version = $2 AND delete_time IS NULL`,
			rule.ID, rule.Version, rule.Name, rule.Priority, rule.Enabled, conds, dbx.NilIfEmpty(rule.DeptID), rule.ShareMode, shares,
			rule.Description, dbx.NilIfEmpty(userID))
		if err != nil {
			return ruleWriteErr(err, "update")
		}
		if tag.RowsAffected() == 0 {
			return dbx.MissingOrConflict(ctx, tx, "cost_alloc_rule", rule.ID, biz.ErrNotFound, biz.ErrVersionConflict)
		}
		if oldMode != 0 || rule.ShareMode != 0 {
			if _, err := tx.Exec(ctx,
				`UPDATE cost_account a SET alloc_seq = a.alloc_seq + 1
				 WHERE EXISTS (SELECT 1 FROM cost_resource x WHERE x.account_id = a.id AND x.rule_id = $1)`, rule.ID); err != nil {
				return fmt.Errorf("mark accounts of a shared rule dirty: %w", err)
			}
		}
		return nil
	})
}

// DeleteRule implements biz.AllocRepo（软删）。
func (r *allocRepo) DeleteRule(ctx context.Context, id, userID string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := bumpVersion(ctx, tx); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx,
			`UPDATE cost_alloc_rule SET delete_time = now(), update_time = now(), update_user = $2 WHERE id = $1 AND delete_time IS NULL`,
			id, dbx.NilIfEmpty(userID))
		if err != nil {
			return fmt.Errorf("delete cost alloc rule: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrNotFound
		}
		return nil
	})
}

// State implements biz.AllocRepo.
func (r *allocRepo) State(ctx context.Context) (biz.AllocState, error) {
	var s biz.AllocState
	err := r.data.Pool.QueryRow(ctx,
		`SELECT version, applied_version, applied_time, (SELECT count(*) FROM cost_resource WHERE dept_id IS NULL AND rule_id IS NULL)
		 FROM cost_alloc_state WHERE id = 1`).Scan(&s.Version, &s.AppliedVersion, &s.AppliedTime, &s.Unallocated)
	if err != nil {
		return s, fmt.Errorf("get cost allocation state: %w", err)
	}
	return s, nil
}

// Snapshot implements biz.AllocRepo：一条语句读出版本与全部启用的规则（同一个快照）。
func (r *allocRepo) Snapshot(ctx context.Context) (int64, []*biz.AllocRule, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT s.version, r.id IS NOT NULL, COALESCE(r.id::text, ''), COALESCE(r.priority, 0), COALESCE(r.conditions, '[]'::jsonb),
		        COALESCE(r.dept_id::text, ''), COALESCE(r.create_time, now())
		 FROM cost_alloc_state s LEFT JOIN cost_alloc_rule r ON r.delete_time IS NULL AND r.enabled
		 WHERE s.id = 1`)
	if err != nil {
		return 0, nil, fmt.Errorf("read cost alloc snapshot: %w", err)
	}
	defer rows.Close()
	var (
		version int64
		rules   []*biz.AllocRule
	)
	for rows.Next() {
		var (
			has   bool
			rule  = biz.AllocRule{Enabled: true}
			conds dbx.JSON[[]biz.Condition]
		)
		if err := rows.Scan(&version, &has, &rule.ID, &rule.Priority, &conds, &rule.DeptID, &rule.CreateTime); err != nil {
			return 0, nil, fmt.Errorf("scan cost alloc snapshot: %w", err)
		}
		if has {
			rule.Conditions = conds.V
			rules = append(rules, &rule)
		}
	}
	if err := rows.Err(); err != nil {
		return 0, nil, fmt.Errorf("read cost alloc snapshot: %w", err)
	}
	if version == 0 {
		return 0, nil, errors.New("cost_alloc_state has no row (migration 0163 not applied?)")
	}
	return version, rules, nil
}

// ResourcesAfter implements biz.AllocRepo.
func (r *allocRepo) ResourcesAfter(ctx context.Context, version int64, afterID string, limit int) ([]*biz.StoredResource, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT id::text, account_id::text, service_code, region, resource_id, service_name, resource_name, sub_account, project, tags,
		        COALESCE(ci_id::text, ''), COALESCE(dept_id::text, ''), COALESCE(rule_id::text, '')
		 FROM cost_resource
		 WHERE alloc_version < $1 AND ($2 = '' OR id > NULLIF($2, '')::uuid)
		 ORDER BY id LIMIT $3`, version, afterID, limit)
	if err != nil {
		return nil, fmt.Errorf("list cost resources: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*biz.StoredResource, error) {
		var (
			s    biz.StoredResource
			tags dbx.JSON[map[string]string]
		)
		if err := row.Scan(&s.ID, &s.AccountID, &s.ServiceCode, &s.Region, &s.ResourceID, &s.ServiceName, &s.ResourceName,
			&s.SubAccount, &s.Project, &tags, &s.CIID, &s.DeptID, &s.RuleID); err != nil {
			return nil, err
		}
		s.Tags = tags.V
		return &s, nil
	})
	if err != nil {
		return nil, fmt.Errorf("scan cost resource: %w", err)
	}
	return out, nil
}

// ApplyAllocations implements biz.AllocRepo：o 是语句开始前的快照，据此判断归属（部门或规则）有没有变；变了的账号
// 同事务把归属序号 +1（汇总待重建）。规则变了也算：共享资源的部门为空，换了规则就换了占比。
func (r *allocRepo) ApplyAllocations(ctx context.Context, version int64, rows []biz.ResourceAlloc) (int, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	ids, cis, depts, rules := make([]string, len(rows)), make([]string, len(rows)), make([]string, len(rows)), make([]string, len(rows))
	for i, a := range rows {
		ids[i], cis[i], depts[i], rules[i] = a.ID, a.CIID, a.DeptID, a.RuleID
	}
	changed := 0
	err := dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx,
			`WITH input AS (
			   SELECT * FROM unnest($2::uuid[], $3::text[], $4::text[], $5::text[]) AS u(id, ci_id, dept_id, rule_id)
			 ), up AS (
			   UPDATE cost_resource r SET ci_id = NULLIF(i.ci_id, '')::uuid, dept_id = NULLIF(i.dept_id, '')::uuid,
			     rule_id = NULLIF(i.rule_id, '')::uuid, alloc_version = $1, update_time = now()
			   FROM input i JOIN cost_resource o ON o.id = i.id
			   WHERE r.id = i.id AND r.alloc_version < $1
			   RETURNING r.account_id, (o.dept_id IS DISTINCT FROM r.dept_id OR o.rule_id IS DISTINCT FROM r.rule_id) AS moved
			 ), dirty AS (
			   UPDATE cost_account a SET alloc_seq = a.alloc_seq + 1
			   WHERE a.id IN (SELECT account_id FROM up WHERE moved)
			 )
			 SELECT count(*) FILTER (WHERE moved) FROM up`, version, ids, cis, depts, rules).Scan(&changed)
	})
	if err != nil {
		return 0, fmt.Errorf("apply cost allocations: %w", err)
	}
	return changed, nil
}

// DirtyAccounts implements biz.AllocRepo.
func (r *allocRepo) DirtyAccounts(ctx context.Context) ([]string, error) {
	rows, err := r.data.Pool.Query(ctx,
		"SELECT id::text FROM cost_account WHERE delete_time IS NULL AND alloc_seq > daily_seq ORDER BY id")
	if err != nil {
		return nil, fmt.Errorf("list dirty cost accounts: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("scan dirty cost account: %w", err)
	}
	return out, nil
}

// RebuildDaily implements biz.AllocRepo：逐月各一个事务（每个事务都取账号锁，与入库串行），整个账号重建的
// 时间再长也不会让一条语句撞上语句超时或长时间挡住入库。已锁定的月份跳过。
func (r *allocRepo) RebuildDaily(ctx context.Context, accountID string) error {
	var (
		seq         int64
		first, last *time.Time
	)
	err := r.data.Pool.QueryRow(ctx,
		`SELECT a.alloc_seq, (SELECT min(billing_day) FROM cost_line l WHERE l.account_id = a.id),
		        (SELECT max(billing_day) FROM cost_line l WHERE l.account_id = a.id)
		 FROM cost_account a WHERE a.id = $1 AND a.delete_time IS NULL`, accountID).Scan(&seq, &first, &last)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil // 账号已删除：没有要重建的
		}
		return fmt.Errorf("read cost account bill range: %w", err)
	}
	if first != nil && last != nil {
		for m := biz.MonthStart(*first); !m.After(*last); m = m.AddDate(0, 1, 0) {
			if err := ctx.Err(); err != nil {
				return err
			}
			err := dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
				currency, err := lockAccount(ctx, tx, accountID)
				if err != nil {
					return err
				}
				// 已锁定的月份不重建：它的汇总就是锁定时定格的数字。
				if _, err := shareAllocState(ctx, tx); err != nil {
					return err
				}
				locked, err := lockedMonthsOf(ctx, tx, []time.Time{m})
				if err != nil || len(locked) > 0 {
					return err
				}
				return rebuildDaily(ctx, tx, accountID, currency, m, m.AddDate(0, 1, -1))
			})
			if errors.Is(err, biz.ErrNotFound) {
				return nil
			}
			if err != nil {
				return err
			}
		}
	}
	if _, err := r.data.Pool.Exec(ctx, "UPDATE cost_account SET daily_seq = $2 WHERE id = $1 AND daily_seq < $2", accountID, seq); err != nil {
		return fmt.Errorf("mark cost daily rebuilt: %w", err)
	}
	return nil
}

// MarkApplied implements biz.AllocRepo.
func (r *allocRepo) MarkApplied(ctx context.Context, version int64) error {
	if _, err := r.data.Pool.Exec(ctx,
		"UPDATE cost_alloc_state SET applied_version = $1, applied_time = now() WHERE id = 1 AND applied_version < $1", version); err != nil {
		return fmt.Errorf("mark cost allocation applied: %w", err)
	}
	return nil
}

// TryLock implements biz.AllocRepo.
func (r *allocRepo) TryLock(ctx context.Context) (func(), bool, error) {
	return dbx.TryAdvisoryLock(ctx, r.data.Pool, reallocateLock)
}
