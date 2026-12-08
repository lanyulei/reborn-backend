package data

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

// 编译期断言锁住 biz 契约。
var (
	_ biz.IdentityProviderRepo = (*identityRepo)(nil)
	_ biz.UserIdentityRepo     = (*identityRepo)(nil)
	_ biz.AuthStateRepo        = (*identityRepo)(nil)
)

// identityProviderUniqueErrors 唯一约束名 → 业务哨兵。
var identityProviderUniqueErrors = map[string]error{
	"uk_system_identity_provider_code": biz.ErrIdentityProviderCodeExists,
}

// userIdentityUniqueErrors 绑定表的两条唯一约束都表达「已绑定」。
var userIdentityUniqueErrors = map[string]error{
	"uk_system_user_identity_subject": biz.ErrExternalIdentityBound,
	"uk_system_user_identity_user":    biz.ErrExternalIdentityBound,
}

// identityProviderColumns 身份源查询列序（含已绑定账号数），与 scanIdentityProvider 对应。p 为表别名。
const identityProviderColumns = "p.id::text, p.code, p.name, p.type, p.enabled, p.sort, p.auto_create, p.match_email, p.config, p.secret, " +
	"p.create_time, p.update_time, (SELECT count(*) FROM system_user_identity i WHERE i.provider_id = p.id)"

func scanIdentityProvider(scan func(dest ...any) error) (*biz.IdentityProvider, error) {
	var (
		p      biz.IdentityProvider
		config []byte
	)
	if err := scan(&p.ID, &p.Code, &p.Name, &p.Type, &p.Enabled, &p.Sort, &p.AutoCreate, &p.MatchEmail, &config, &p.Secret,
		&p.CreateTime, &p.UpdateTime, &p.IdentityCount); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(config, &p.Config); err != nil {
		return nil, fmt.Errorf("decode config of identity provider %s: %w", p.Code, err)
	}
	return &p, nil
}

// userIdentityColumns 绑定查询列序，与 scanUserIdentity 对应。
const userIdentityColumns = "id::text, user_id::text, provider_id::text, subject, display_name, create_time, last_login_time"

func scanUserIdentity(scan func(dest ...any) error) (*biz.UserIdentity, error) {
	var it biz.UserIdentity
	if err := scan(&it.ID, &it.UserID, &it.ProviderID, &it.Subject, &it.DisplayName, &it.CreateTime, &it.LastLoginTime); err != nil {
		return nil, err
	}
	return &it, nil
}

// identityRepo 身份源、外部身份绑定与授权中间状态仓储的 PostgreSQL 实现。
type identityRepo struct {
	data *basedata.Data
}

// NewIdentityRepo new an identityRepo.
func NewIdentityRepo(data *basedata.Data) *identityRepo {
	return &identityRepo{data: data}
}

// ListProviders implements biz.IdentityProviderRepo.
func (r *identityRepo) ListProviders(ctx context.Context, enabledOnly bool) ([]*biz.IdentityProvider, error) {
	query := "SELECT " + identityProviderColumns + " FROM system_identity_provider p WHERE p.delete_time IS NULL"
	if enabledOnly {
		query += " AND p.enabled"
	}
	rows, err := r.data.Pool.Query(ctx, query+" ORDER BY p.sort, p.code")
	if err != nil {
		return nil, fmt.Errorf("list identity providers: %w", err)
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*biz.IdentityProvider, error) {
		return scanIdentityProvider(row.Scan)
	})
	if err != nil {
		return nil, fmt.Errorf("list identity providers: %w", err)
	}
	return items, nil
}

// GetProvider implements biz.IdentityProviderRepo.
func (r *identityRepo) GetProvider(ctx context.Context, id string) (*biz.IdentityProvider, error) {
	p, err := scanIdentityProvider(r.data.Pool.QueryRow(ctx,
		"SELECT "+identityProviderColumns+" FROM system_identity_provider p WHERE p.id = $1 AND p.delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrIdentityProviderNotFound, "get identity provider")
	}
	return p, nil
}

// GetProviderByCode implements biz.IdentityProviderRepo.
func (r *identityRepo) GetProviderByCode(ctx context.Context, code string) (*biz.IdentityProvider, error) {
	p, err := scanIdentityProvider(r.data.Pool.QueryRow(ctx,
		"SELECT "+identityProviderColumns+" FROM system_identity_provider p WHERE p.code = $1 AND p.delete_time IS NULL", code).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrIdentityProviderNotFound, "get identity provider by code")
	}
	return p, nil
}

// encodeIdentityConfig 非密钥配置的 jsonb 编码。
func encodeIdentityConfig(c biz.IdentityProviderConfig) (string, error) {
	raw, err := json.Marshal(c)
	if err != nil {
		return "", fmt.Errorf("encode identity provider config: %w", err)
	}
	return string(raw), nil
}

// CreateProvider implements biz.IdentityProviderRepo.
func (r *identityRepo) CreateProvider(ctx context.Context, p *biz.IdentityProvider) error {
	config, err := encodeIdentityConfig(p.Config)
	if err != nil {
		return err
	}
	if _, err := r.data.Pool.Exec(ctx,
		`INSERT INTO system_identity_provider (id, code, name, type, enabled, sort, auto_create, match_email, config, secret,
		   create_user, update_user, create_time, update_time)
		 VALUES ($1, $2, $3, $4, false, $5, $6, $7, $8::jsonb, $9, $10, $10, $11, $11)`,
		p.ID, p.Code, p.Name, p.Type, p.Sort, p.AutoCreate, p.MatchEmail, config, dbx.NilIfEmptyBytes(p.Secret),
		basedata.OperatorArg(ctx), p.CreateTime); err != nil {
		return dbx.MapUniqueViolation(fmt.Errorf("insert identity provider: %w", err), identityProviderUniqueErrors)
	}
	return nil
}

// UpdateProvider implements biz.IdentityProviderRepo.
func (r *identityRepo) UpdateProvider(ctx context.Context, p *biz.IdentityProvider) error {
	config, err := encodeIdentityConfig(p.Config)
	if err != nil {
		return err
	}
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE system_identity_provider
		 SET name = $2, sort = $3, auto_create = $4, match_email = $5, config = $6::jsonb, secret = $7, update_user = $8, update_time = now()
		 WHERE id = $1 AND delete_time IS NULL`,
		p.ID, p.Name, p.Sort, p.AutoCreate, p.MatchEmail, config, dbx.NilIfEmptyBytes(p.Secret), basedata.OperatorArg(ctx))
	if err != nil {
		return fmt.Errorf("update identity provider: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrIdentityProviderNotFound
	}
	return nil
}

// SetProviderEnabled implements biz.IdentityProviderRepo.
func (r *identityRepo) SetProviderEnabled(ctx context.Context, id string, enabled bool) error {
	tag, err := r.data.Pool.Exec(ctx,
		"UPDATE system_identity_provider SET enabled = $2, update_user = $3, update_time = now() WHERE id = $1 AND delete_time IS NULL",
		id, enabled, basedata.OperatorArg(ctx))
	if err != nil {
		return fmt.Errorf("set identity provider enabled: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrIdentityProviderNotFound
	}
	return nil
}

// DeleteProvider implements biz.IdentityProviderRepo：软删身份源，同事务物理删除其绑定与授权中间状态
// （软删不触发外键级联）。
func (r *identityRepo) DeleteProvider(ctx context.Context, id string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			"UPDATE system_identity_provider SET delete_time = now(), enabled = false, update_user = $2, update_time = now() WHERE id = $1 AND delete_time IS NULL",
			id, basedata.OperatorArg(ctx))
		if err != nil {
			return fmt.Errorf("delete identity provider: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrIdentityProviderNotFound
		}
		if _, err := tx.Exec(ctx, "DELETE FROM system_user_identity WHERE provider_id = $1", id); err != nil {
			return fmt.Errorf("delete identities of provider: %w", err)
		}
		if _, err := tx.Exec(ctx, "DELETE FROM system_auth_state WHERE provider_id = $1", id); err != nil {
			return fmt.Errorf("delete auth states of provider: %w", err)
		}
		return nil
	})
}

// FindIdentity implements biz.UserIdentityRepo.
func (r *identityRepo) FindIdentity(ctx context.Context, providerID, subject string) (*biz.UserIdentity, error) {
	it, err := scanUserIdentity(r.data.Pool.QueryRow(ctx,
		"SELECT "+userIdentityColumns+" FROM system_user_identity WHERE provider_id = $1 AND subject = $2", providerID, subject).Scan)
	if err != nil {
		return nil, dbx.OrNotFound(err, biz.ErrUserIdentityNotFound)
	}
	return it, nil
}

// ListUserIdentities implements biz.UserIdentityRepo.
func (r *identityRepo) ListUserIdentities(ctx context.Context, userID string) ([]*biz.UserIdentity, error) {
	rows, err := r.data.Pool.Query(ctx,
		"SELECT "+userIdentityColumns+" FROM system_user_identity WHERE user_id = $1 ORDER BY create_time", userID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*biz.UserIdentity, error) {
		return scanUserIdentity(row.Scan)
	})
}

// CreateIdentity implements biz.UserIdentityRepo.
func (r *identityRepo) CreateIdentity(ctx context.Context, it *biz.UserIdentity) error {
	if _, err := r.data.Pool.Exec(ctx,
		`INSERT INTO system_user_identity (id, user_id, provider_id, subject, display_name, create_time, last_login_time)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		it.ID, it.UserID, it.ProviderID, it.Subject, it.DisplayName, it.CreateTime, it.LastLoginTime); err != nil {
		return dbx.MapUniqueViolation(fmt.Errorf("insert user identity: %w", err), userIdentityUniqueErrors)
	}
	return nil
}

// TouchIdentity implements biz.UserIdentityRepo。显示名为空时保留原值。
func (r *identityRepo) TouchIdentity(ctx context.Context, id, displayName string, login bool) error {
	_, err := r.data.Pool.Exec(ctx,
		`UPDATE system_user_identity
		 SET display_name = CASE WHEN $2 = '' THEN display_name ELSE $2 END,
		     last_login_time = CASE WHEN $3 THEN now() ELSE last_login_time END
		 WHERE id = $1`, id, displayName, login)
	return err
}

// DeleteIdentity implements biz.UserIdentityRepo.
func (r *identityRepo) DeleteIdentity(ctx context.Context, id string) error {
	_, err := r.data.Pool.Exec(ctx, "DELETE FROM system_user_identity WHERE id = $1", id)
	return err
}

// DeleteUserIdentity implements biz.UserIdentityRepo.
func (r *identityRepo) DeleteUserIdentity(ctx context.Context, userID, providerID string) error {
	_, err := r.data.Pool.Exec(ctx, "DELETE FROM system_user_identity WHERE user_id = $1 AND provider_id = $2", userID, providerID)
	return err
}

// SaveState implements biz.AuthStateRepo：插入状态并清理过期行（同一条语句的两个 CTE，表不会无限增长）。
func (r *identityRepo) SaveState(ctx context.Context, st *biz.AuthState) error {
	if _, err := r.data.Pool.Exec(ctx,
		`WITH expired AS (DELETE FROM system_auth_state WHERE expire_time < now())
		 INSERT INTO system_auth_state (state_hash, provider_id, redirect_uri, nonce, code_verifier, bind_user_id, expire_time)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		st.Hash, st.ProviderID, st.RedirectURI, st.Nonce, st.CodeVerifier, dbx.NilIfEmpty(st.BindUserID), st.ExpireTime); err != nil {
		return fmt.Errorf("insert auth state: %w", err)
	}
	return nil
}

// ConsumeState implements biz.AuthStateRepo：DELETE … RETURNING 保证一条 state 只被取走一次；已过期的行删掉但不返回。
func (r *identityRepo) ConsumeState(ctx context.Context, hash []byte) (*biz.AuthState, error) {
	var (
		st     biz.AuthState
		expire time.Time
	)
	err := r.data.Pool.QueryRow(ctx,
		`DELETE FROM system_auth_state WHERE state_hash = $1
		 RETURNING provider_id::text, redirect_uri, nonce, code_verifier, COALESCE(bind_user_id::text, ''), expire_time`, hash).
		Scan(&st.ProviderID, &st.RedirectURI, &st.Nonce, &st.CodeVerifier, &st.BindUserID, &expire)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrAuthStateNotFound, "consume auth state")
	}
	if !expire.After(time.Now()) {
		return nil, biz.ErrAuthStateNotFound
	}
	st.Hash, st.ExpireTime = hash, expire
	return &st, nil
}
