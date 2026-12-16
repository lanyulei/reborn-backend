package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/jackc/pgx/v5"
)

var _ biz.AccountRepo = (*accountRepo)(nil)

// accountColumns 云账号查询列序。凭据密文（read_env / write_env）不读出。
// 「写凭据可围栏」不读 write_fenceable 列（旧版本实例还在写它），一律由 write_sts 是否为空推导。
const accountColumns = `id::text, name, provider, description, write_sts, allow_production, max_concurrency,
	paused, pause_reason, version, create_time, update_time`

func scanAccount(scan func(dest ...any) error) (*biz.Account, error) {
	var a biz.Account
	var sts []byte
	if err := scan(&a.ID, &a.Name, &a.Provider, &a.Description, &sts, &a.AllowProduction, &a.MaxConcurrency,
		&a.Paused, &a.PauseReason, &a.Version, &a.CreateTime, &a.UpdateTime); err != nil {
		return nil, err
	}
	if sts != nil {
		// 配置读不懂也算「已配置」：引擎会拒绝派发并给出原因，不能因此退回成长期密钥的口径。
		a.WriteSTS, a.WriteFenceable = &provisioncontract.WriteSTS{}, true
		if err := json.Unmarshal(sts, a.WriteSTS); err != nil {
			a.WriteSTS = &provisioncontract.WriteSTS{}
		}
	}
	return &a, nil
}

type accountRepo struct {
	data *basedata.Data
}

// NewAccountRepo new an accountRepo.
func NewAccountRepo(data *basedata.Data) *accountRepo { return &accountRepo{data: data} }

// List implements biz.AccountRepo.
func (r *accountRepo) List(ctx context.Context, keyword string, page, pageSize int64) ([]*biz.Account, int64, error) {
	items := make([]*biz.Account, 0, pageSize)
	total, err := dbx.Page(ctx, queryer(ctx, r.data), dbx.PageQuery{
		Name: "provision accounts", Select: accountColumns, From: "provision_account",
		Where: dbx.Where().Alive().Keyword([]string{"name", "provider", "description"}, keyword),
		Sort:  dbx.NewestFirst, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			item, err := scanAccount(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, item)
			return nil
		},
	})
	return items, total, err
}

// Get implements biz.AccountRepo.
func (r *accountRepo) Get(ctx context.Context, id string) (*biz.Account, error) {
	item, err := scanAccount(queryer(ctx, r.data).QueryRow(ctx,
		"SELECT "+accountColumns+" FROM provision_account WHERE id = $1 AND delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get provision account")
	}
	return item, nil
}

// writeSTSJSON 签发配置的 jsonb 文本；nil = SQL NULL（不签发）。
func writeSTSJSON(c *provisioncontract.WriteSTS) (*string, error) {
	if c == nil {
		return nil, nil
	}
	raw, err := json.Marshal(c)
	if err != nil {
		return nil, fmt.Errorf("encode provision account write_sts: %w", err)
	}
	out := string(raw)
	return &out, nil
}

func accountWriteErr(err error, what string) error {
	if dbx.IsUniqueViolation(err, "uk_provision_account_name") {
		return biz.ErrNameExists
	}
	return fmt.Errorf("%s provision account: %w", what, err)
}

// Create implements biz.AccountRepo.
func (r *accountRepo) Create(ctx context.Context, tx txrun.Tx, a *biz.Account, sec biz.AccountSecrets, actor string) error {
	sts, err := writeSTSJSON(a.WriteSTS)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO provision_account (id, name, provider, description, read_env, write_env, write_sts, write_fenceable,
		   allow_production, max_concurrency, paused, pause_reason, create_user, update_user)
		 VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $7::jsonb IS NOT NULL, $8, $9, $10, $11, $12, $12)`,
		a.ID, a.Name, a.Provider, a.Description, sec.ReadEnv, sec.WriteEnv, sts, a.AllowProduction,
		a.MaxConcurrency, a.Paused, a.PauseReason, dbx.NilIfEmpty(actor))
	if err != nil {
		return accountWriteErr(err, "insert")
	}
	return nil
}

// Update implements biz.AccountRepo。密文为 nil（SQL NULL）时保留原值。
func (r *accountRepo) Update(ctx context.Context, tx txrun.Tx, a *biz.Account, sec biz.AccountSecrets, expectVersion int32, actor string) error {
	if err := lockVersion(ctx, tx, "provision_account", a.ID, expectVersion); err != nil {
		return err
	}
	sts, err := writeSTSJSON(a.WriteSTS)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx,
		`UPDATE provision_account SET name = $2, provider = $3, description = $4,
		   read_env = COALESCE($5, read_env), write_env = COALESCE($6, write_env),
		   write_sts = $7::jsonb, write_fenceable = $7::jsonb IS NOT NULL,
		   allow_production = $8, max_concurrency = $9, paused = $10, pause_reason = $11,
		   version = version + 1, update_time = now(), update_user = $12
		 WHERE id = $1`,
		a.ID, a.Name, a.Provider, a.Description, sec.ReadEnv, sec.WriteEnv, sts, a.AllowProduction,
		a.MaxConcurrency, a.Paused, a.PauseReason, dbx.NilIfEmpty(actor))
	if err != nil {
		return accountWriteErr(err, "update")
	}
	return nil
}

// Delete implements biz.AccountRepo.
func (r *accountRepo) Delete(ctx context.Context, tx txrun.Tx, id, actor string) error {
	return softDelete(ctx, tx, "provision_account", "account_id", id, actor, "the cloud account is still used by stacks")
}

// softDelete 行锁 → 确认没有栈在用 → 软删（table / col 为代码内常量）。
func softDelete(ctx context.Context, tx txrun.Tx, table, col, id, actor, inUse string) error {
	if err := lockAlive(ctx, tx, table, id, "FOR UPDATE"); err != nil {
		return dbx.OrNotFoundf(err, biz.ErrNotFound, "lock "+table)
	}
	used, err := stackUsing(ctx, tx, col, id)
	if err != nil {
		return fmt.Errorf("check %s usage: %w", table, err)
	}
	if used {
		return biz.InUse("%s", inUse)
	}
	if _, err := tx.Exec(ctx,
		"UPDATE "+table+" SET delete_time = now(), delete_user = $2, version = version + 1 WHERE id = $1",
		id, dbx.NilIfEmpty(actor)); err != nil {
		return fmt.Errorf("delete %s: %w", table, err)
	}
	return nil
}

// shareLock 对被引用的配置行加共享锁（与它的删除互斥）；不存在返回 biz.Invalid(missing)。
func shareLock(ctx context.Context, tx txrun.Tx, table, id, missing string) error {
	err := lockAlive(ctx, tx, table, id, "FOR SHARE")
	if errors.Is(err, pgx.ErrNoRows) {
		return biz.Invalid("%s", missing)
	}
	if err != nil {
		return fmt.Errorf("lock %s: %w", table, err)
	}
	return nil
}
