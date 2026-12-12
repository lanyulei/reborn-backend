package data

import (
	"context"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// 编译期断言锁住 biz 契约。
var (
	_ biz.MfaFactorRepo    = (*mfaRepo)(nil)
	_ biz.MfaChallengeRepo = (*mfaRepo)(nil)
)

// mfaPasskeyUniqueErrors 凭据 ID 全局唯一：同一个凭据登记第二次（给谁都一样）按状态冲突返回。
var mfaPasskeyUniqueErrors = map[string]error{
	"uk_system_mfa_passkey_credential": biz.ErrMfaStateInvalid,
}

// mfaRepo 登录二次验证的验证方式与票据仓储的 PostgreSQL 实现。
type mfaRepo struct {
	data *basedata.Data
}

// NewMfaRepo new a mfaRepo.
func NewMfaRepo(data *basedata.Data) *mfaRepo {
	return &mfaRepo{data: data}
}

// lockUserMfa 串行化同一用户的验证方式变更（事务级 advisory lock，事务结束自动释放）：「这是不是第一种验证方式」
// 「删掉的是不是最后一种」都是先查后写，两个并发的变更必须排队，否则可能两边都生成恢复码，或删完最后一种后恢复码还留着。
func lockUserMfa(ctx context.Context, tx pgx.Tx, userID string) error {
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended('system:mfa:' || $1::text, 0))", userID); err != nil {
		return fmt.Errorf("lock user mfa: %w", err)
	}
	return nil
}

// requireTicketOrNoFactor 没有出示管理票据的写入（调用方已持有 lockUserMfa）：账号此刻已有生效的验证方式即拒绝。
// 与 firstFactor 在同一把锁下互斥，所以「没开启时不需要票据」的判定和随后的写入之间插不进「第一种验证方式生效」。
func requireTicketOrNoFactor(ctx context.Context, tx pgx.Tx, userID string, ticketed bool) error {
	if ticketed {
		return nil
	}
	var enabled bool
	if err := tx.QueryRow(ctx, "SELECT "+mfaEnabledSQL, userID).Scan(&enabled); err != nil {
		return fmt.Errorf("check mfa state: %w", err)
	}
	if enabled {
		return biz.ErrMfaVerificationRequired
	}
	return nil
}

// mfaSummarySQL 一条语句取概况：生效的动态口令、通行密钥数、没用过的恢复码数。
const mfaSummarySQL = `SELECT
	(SELECT confirm_time FROM system_mfa_totp WHERE user_id = $1 AND confirm_time IS NOT NULL),
	(SELECT count(*) FROM system_mfa_passkey WHERE user_id = $1),
	(SELECT count(*) FROM system_mfa_recovery_code WHERE user_id = $1 AND used_time IS NULL)`

func scanMfaSummary(row pgx.Row) (*biz.MfaSummary, error) {
	var s biz.MfaSummary
	if err := row.Scan(&s.TotpTime, &s.Passkeys, &s.RecoveryLeft); err != nil {
		return nil, err
	}
	return &s, nil
}

// MfaSummary implements biz.MfaFactorRepo.
func (r *mfaRepo) MfaSummary(ctx context.Context, userID string) (*biz.MfaSummary, error) {
	return scanMfaSummary(r.data.Pool.QueryRow(ctx, mfaSummarySQL, userID))
}

// mfaEnabledSQL 用户是否有任一已生效的验证方式（$1 = 用户 ID）。
const mfaEnabledSQL = `(EXISTS (SELECT 1 FROM system_mfa_totp WHERE user_id = $1 AND confirm_time IS NOT NULL)
	OR EXISTS (SELECT 1 FROM system_mfa_passkey WHERE user_id = $1))`

// HasMfa implements biz.MfaFactorRepo.
func (r *mfaRepo) HasMfa(ctx context.Context, userID string) (bool, error) {
	var enabled bool
	if err := r.data.Pool.QueryRow(ctx, "SELECT "+mfaEnabledSQL, userID).Scan(&enabled); err != nil {
		return false, err
	}
	return enabled, nil
}

// MfaEnabledUsers implements biz.MfaFactorRepo.
func (r *mfaRepo) MfaEnabledUsers(ctx context.Context, userIDs []string) (map[string]bool, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT user_id::text FROM system_mfa_totp WHERE user_id = ANY($1::uuid[]) AND confirm_time IS NOT NULL
		 UNION
		 SELECT user_id::text FROM system_mfa_passkey WHERE user_id = ANY($1::uuid[])`, userIDs)
	if err != nil {
		return nil, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	enabled := make(map[string]bool, len(ids))
	for _, id := range ids {
		enabled[id] = true
	}
	return enabled, nil
}

// GetTotp implements biz.MfaFactorRepo.
func (r *mfaRepo) GetTotp(ctx context.Context, userID string) (*biz.MfaTotp, error) {
	t := biz.MfaTotp{UserID: userID}
	err := r.data.Pool.QueryRow(ctx,
		"SELECT secret, confirm_time, create_time FROM system_mfa_totp WHERE user_id = $1", userID).
		Scan(&t.Secret, &t.ConfirmTime, &t.CreateTime)
	if err != nil {
		return nil, dbx.OrNotFound(err, biz.ErrMfaTotpNotFound)
	}
	return &t, nil
}

// SavePendingTotp implements biz.MfaFactorRepo：一条带条件的 upsert——已有生效的记录时不动它（影响 0 行）。
func (r *mfaRepo) SavePendingTotp(ctx context.Context, userID string, secret []byte, ticketed bool) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := lockUserMfa(ctx, tx, userID); err != nil {
			return err
		}
		if err := requireTicketOrNoFactor(ctx, tx, userID, ticketed); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx,
			`INSERT INTO system_mfa_totp AS t (user_id, secret) VALUES ($1, $2)
			 ON CONFLICT (user_id) DO UPDATE SET secret = EXCLUDED.secret, last_step = 0, create_time = now()
			 WHERE t.confirm_time IS NULL`, userID, secret)
		if err != nil {
			return fmt.Errorf("save pending totp: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrMfaStateInvalid
		}
		return nil
	})
}

// firstFactor 启用第一种验证方式时的收尾（调用方已持有 lockUserMfa）：写入恢复码，并清掉这个账号其它没有完成的
// 登记——没有验证方式时发起的登记不需要管理票据，账号一旦有了验证方式，它们就不能再被拿来绕过票据。
// keepTotp 为真时保留动态口令行（刚生效的那一行）。
func firstFactor(ctx context.Context, tx pgx.Tx, userID string, hashes [][]byte, keepTotp bool) error {
	if err := replaceRecoveryCodes(ctx, tx, userID, hashes); err != nil {
		return err
	}
	if !keepTotp {
		if _, err := tx.Exec(ctx, "DELETE FROM system_mfa_totp WHERE user_id = $1 AND confirm_time IS NULL", userID); err != nil {
			return fmt.Errorf("delete pending totp: %w", err)
		}
	}
	if _, err := tx.Exec(ctx, "DELETE FROM system_mfa_challenge WHERE user_id = $1 AND purpose = $2", userID, biz.MfaPurposeRegister); err != nil {
		return fmt.Errorf("delete pending passkey registrations: %w", err)
	}
	return nil
}

// replaceRecoveryCodes 整组替换恢复码。
func replaceRecoveryCodes(ctx context.Context, tx pgx.Tx, userID string, hashes [][]byte) error {
	if _, err := tx.Exec(ctx, "DELETE FROM system_mfa_recovery_code WHERE user_id = $1", userID); err != nil {
		return fmt.Errorf("delete recovery codes: %w", err)
	}
	if _, err := tx.Exec(ctx,
		"INSERT INTO system_mfa_recovery_code (user_id, code_hash) SELECT $1, unnest($2::bytea[])", userID, hashes); err != nil {
		return fmt.Errorf("insert recovery codes: %w", err)
	}
	return nil
}

// lastFactorGone 删掉一种验证方式之后的收尾（调用方已持有 lockUserMfa）：一种都不剩时恢复码与票据一并清除
// （二次验证关闭：留着的恢复码没有意义，留着的管理票据也不该再有效）。
func lastFactorGone(ctx context.Context, tx pgx.Tx, userID string) error {
	var enabled bool
	if err := tx.QueryRow(ctx, "SELECT "+mfaEnabledSQL, userID).Scan(&enabled); err != nil {
		return fmt.Errorf("check remaining factors: %w", err)
	}
	if enabled {
		return nil
	}
	if _, err := tx.Exec(ctx, "DELETE FROM system_mfa_recovery_code WHERE user_id = $1", userID); err != nil {
		return fmt.Errorf("delete recovery codes: %w", err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM system_mfa_challenge WHERE user_id = $1", userID); err != nil {
		return fmt.Errorf("delete mfa challenges: %w", err)
	}
	return nil
}

// ActivateTotp implements biz.MfaFactorRepo.
func (r *mfaRepo) ActivateTotp(ctx context.Context, userID string, step int64, recoveryHashes [][]byte) (issued bool, err error) {
	err = dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := lockUserMfa(ctx, tx, userID); err != nil {
			return err
		}
		var passkeys int
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM system_mfa_passkey WHERE user_id = $1", userID).Scan(&passkeys); err != nil {
			return fmt.Errorf("count passkeys: %w", err)
		}
		tag, err := tx.Exec(ctx,
			"UPDATE system_mfa_totp SET confirm_time = now(), last_step = $2 WHERE user_id = $1 AND confirm_time IS NULL", userID, step)
		if err != nil {
			return fmt.Errorf("activate totp: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrMfaStateInvalid
		}
		if passkeys > 0 {
			return nil
		}
		issued = true
		return firstFactor(ctx, tx, userID, recoveryHashes, true)
	})
	return issued && err == nil, err
}

// UseTotpStep implements biz.MfaFactorRepo：条件更新收口——两个实例同时校验同一个验证码，只有一个能把 last_step 推进。
func (r *mfaRepo) UseTotpStep(ctx context.Context, userID string, step int64) (bool, error) {
	tag, err := r.data.Pool.Exec(ctx,
		"UPDATE system_mfa_totp SET last_step = $2 WHERE user_id = $1 AND confirm_time IS NOT NULL AND last_step < $2", userID, step)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// RemoveTotp implements biz.MfaFactorRepo.
func (r *mfaRepo) RemoveTotp(ctx context.Context, userID string, ticketed bool) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := lockUserMfa(ctx, tx, userID); err != nil {
			return err
		}
		if err := requireTicketOrNoFactor(ctx, tx, userID, ticketed); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "DELETE FROM system_mfa_totp WHERE user_id = $1", userID); err != nil {
			return fmt.Errorf("delete totp: %w", err)
		}
		return lastFactorGone(ctx, tx, userID)
	})
}

// ListPasskeys implements biz.MfaFactorRepo。一个用户至多 10 个，不分页。
func (r *mfaRepo) ListPasskeys(ctx context.Context, userID string) ([]*biz.Passkey, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT id::text, user_id::text, name, credential_id, credential, create_time, last_used_time
		 FROM system_mfa_passkey WHERE user_id = $1 ORDER BY create_time, id`, userID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*biz.Passkey, error) {
		var p biz.Passkey
		if err := row.Scan(&p.ID, &p.UserID, &p.Name, &p.CredentialID, &p.Data, &p.CreateTime, &p.LastUsedTime); err != nil {
			return nil, err
		}
		return &p, nil
	})
}

// AddPasskey implements biz.MfaFactorRepo.
func (r *mfaRepo) AddPasskey(ctx context.Context, p *biz.Passkey, limit int, recoveryHashes [][]byte) (issued bool, err error) {
	err = dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := lockUserMfa(ctx, tx, p.UserID); err != nil {
			return err
		}
		var (
			passkeys int
			totp     bool
		)
		if err := tx.QueryRow(ctx,
			`SELECT (SELECT count(*) FROM system_mfa_passkey WHERE user_id = $1),
			        EXISTS (SELECT 1 FROM system_mfa_totp WHERE user_id = $1 AND confirm_time IS NOT NULL)`, p.UserID).
			Scan(&passkeys, &totp); err != nil {
			return fmt.Errorf("read mfa state: %w", err)
		}
		if passkeys >= limit {
			return biz.ErrMfaStateInvalid
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO system_mfa_passkey (id, user_id, name, credential_id, credential, create_time)
			 VALUES ($1, $2, $3, $4, $5, $6)`, p.ID, p.UserID, p.Name, p.CredentialID, p.Data, p.CreateTime); err != nil {
			return dbx.MapUniqueViolation(fmt.Errorf("insert passkey: %w", err), mfaPasskeyUniqueErrors)
		}
		if passkeys > 0 || totp {
			return nil
		}
		issued = true
		return firstFactor(ctx, tx, p.UserID, recoveryHashes, false)
	})
	return issued && err == nil, err
}

// TouchPasskey implements biz.MfaFactorRepo.
func (r *mfaRepo) TouchPasskey(ctx context.Context, id string, data []byte) error {
	_, err := r.data.Pool.Exec(ctx,
		"UPDATE system_mfa_passkey SET credential = $2, last_used_time = now() WHERE id = $1", id, data)
	return err
}

// RemovePasskey implements biz.MfaFactorRepo.
func (r *mfaRepo) RemovePasskey(ctx context.Context, userID, id string, ticketed bool) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := lockUserMfa(ctx, tx, userID); err != nil {
			return err
		}
		if err := requireTicketOrNoFactor(ctx, tx, userID, ticketed); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "DELETE FROM system_mfa_passkey WHERE id = $1 AND user_id = $2", id, userID); err != nil {
			return fmt.Errorf("delete passkey: %w", err)
		}
		return lastFactorGone(ctx, tx, userID)
	})
}

// UseRecoveryCode implements biz.MfaFactorRepo：条件更新收口——同一个恢复码并发提交两次，只有一次能把 used_time 置位。
func (r *mfaRepo) UseRecoveryCode(ctx context.Context, userID string, hash []byte) (ok bool, left int, err error) {
	err = r.data.Pool.QueryRow(ctx,
		`WITH used AS (
		   UPDATE system_mfa_recovery_code SET used_time = now()
		   WHERE user_id = $1 AND code_hash = $2 AND used_time IS NULL RETURNING 1)
		 SELECT (SELECT count(*) FROM used) = 1,
		        (SELECT count(*) FROM system_mfa_recovery_code WHERE user_id = $1 AND used_time IS NULL) - (SELECT count(*) FROM used)`,
		userID, hash).Scan(&ok, &left)
	if err != nil {
		return false, 0, err
	}
	return ok, left, nil
}

// ReplaceRecoveryCodes implements biz.MfaFactorRepo.
func (r *mfaRepo) ReplaceRecoveryCodes(ctx context.Context, userID string, hashes [][]byte) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := lockUserMfa(ctx, tx, userID); err != nil {
			return err
		}
		var enabled bool
		if err := tx.QueryRow(ctx, "SELECT "+mfaEnabledSQL, userID).Scan(&enabled); err != nil {
			return fmt.Errorf("check mfa state: %w", err)
		}
		if !enabled {
			return biz.ErrMfaStateInvalid
		}
		return replaceRecoveryCodes(ctx, tx, userID, hashes)
	})
}

// ResetMfa implements biz.MfaFactorRepo.
func (r *mfaRepo) ResetMfa(ctx context.Context, userID string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := lockUserMfa(ctx, tx, userID); err != nil {
			return err
		}
		return deleteUserMfa(ctx, tx, userID)
	})
}

// deleteUserMfa 删除一个用户的全部二次验证数据（重置 / 删号；调用方负责事务）。
func deleteUserMfa(ctx context.Context, tx pgx.Tx, userID string) error {
	for _, table := range []string{"system_mfa_totp", "system_mfa_passkey", "system_mfa_recovery_code", "system_mfa_challenge"} {
		// 表名取自上面的固定清单，不含外部输入。
		if _, err := tx.Exec(ctx, "DELETE FROM "+table+" WHERE user_id = $1", userID); err != nil {
			return fmt.Errorf("delete %s of user: %w", table, err)
		}
	}
	return nil
}

// mfaMaxOpenChallenges 一个用户同一用途至多保留的未过期票据数：再多就挤掉最早的。正常使用远到不了（一次登录 /
// 一次登记一张）；它挡的是通过了第一步的调用方反复登录把票据表撑大——每张票据的试错次数另有账号级的上限，
// 多开票据换不来更多次猜测。
const mfaMaxOpenChallenges = 20

// mfaExecer 连接池与事务共有的写入口。
type mfaExecer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// insertMfaChallenge 插入票据，同一条语句里清理过期行并挤掉该用户同用途里超出上限的旧票据（表不会无限增长）。
// 过期时间按数据库时钟算。
func insertMfaChallenge(ctx context.Context, q mfaExecer, c *biz.MfaChallenge, ttl time.Duration) error {
	if _, err := q.Exec(ctx,
		`WITH expired AS (DELETE FROM system_mfa_challenge WHERE expire_time < now()),
		 crowded AS (DELETE FROM system_mfa_challenge WHERE token_hash IN (
		   SELECT token_hash FROM system_mfa_challenge WHERE user_id = $2 AND purpose = $3
		   ORDER BY create_time DESC, token_hash OFFSET $7))
		 INSERT INTO system_mfa_challenge (token_hash, user_id, purpose, password_stamp, session, expire_time)
		 VALUES ($1, $2, $3, $4, $5, now() + make_interval(secs => $6::float8))`,
		c.Hash, c.UserID, c.Purpose, c.PasswordStamp, dbx.NilIfEmptyBytes(c.Session), ttl.Seconds(), mfaMaxOpenChallenges-1); err != nil {
		return fmt.Errorf("insert mfa challenge: %w", err)
	}
	return nil
}

// SaveChallenge implements biz.MfaChallengeRepo.
func (r *mfaRepo) SaveChallenge(ctx context.Context, c *biz.MfaChallenge, ttl time.Duration) error {
	return insertMfaChallenge(ctx, r.data.Pool, c, ttl)
}

// SaveRegistration implements biz.MfaChallengeRepo.
func (r *mfaRepo) SaveRegistration(ctx context.Context, c *biz.MfaChallenge, ttl time.Duration, ticketed bool) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := lockUserMfa(ctx, tx, c.UserID); err != nil {
			return err
		}
		if err := requireTicketOrNoFactor(ctx, tx, c.UserID, ticketed); err != nil {
			return err
		}
		return insertMfaChallenge(ctx, tx, c, ttl)
	})
}

// mfaChallengeReturning 票据查询 / RETURNING 的列序，与 scanMfaChallenge 对应。
const mfaChallengeReturning = "user_id::text, purpose, password_stamp, session"

func scanMfaChallenge(row pgx.Row, hash []byte) (*biz.MfaChallenge, error) {
	c := biz.MfaChallenge{Hash: hash}
	if err := row.Scan(&c.UserID, &c.Purpose, &c.PasswordStamp, &c.Session); err != nil {
		return nil, dbx.OrNotFound(err, biz.ErrMfaChallengeNotFound)
	}
	return &c, nil
}

// GetChallenge implements biz.MfaChallengeRepo.
func (r *mfaRepo) GetChallenge(ctx context.Context, hash []byte, purpose int16) (*biz.MfaChallenge, error) {
	return scanMfaChallenge(r.data.Pool.QueryRow(ctx,
		"SELECT "+mfaChallengeReturning+" FROM system_mfa_challenge WHERE token_hash = $1 AND purpose = $2 AND expire_time > now()",
		hash, purpose), hash)
}

// ClaimChallenge implements biz.MfaChallengeRepo：先计数后返回——条件更新保证并发的尝试合计不超过上限。
func (r *mfaRepo) ClaimChallenge(ctx context.Context, hash []byte, purpose int16, maxAttempts int) (*biz.MfaChallenge, error) {
	return scanMfaChallenge(r.data.Pool.QueryRow(ctx,
		`UPDATE system_mfa_challenge SET attempts = attempts + 1
		 WHERE token_hash = $1 AND purpose = $2 AND expire_time > now() AND attempts < $3
		 RETURNING `+mfaChallengeReturning, hash, purpose, maxAttempts), hash)
}

// SetChallengeSession implements biz.MfaChallengeRepo.
func (r *mfaRepo) SetChallengeSession(ctx context.Context, hash []byte, purpose int16, session []byte) error {
	tag, err := r.data.Pool.Exec(ctx,
		"UPDATE system_mfa_challenge SET session = $3 WHERE token_hash = $1 AND purpose = $2 AND expire_time > now()",
		hash, purpose, session)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrMfaChallengeNotFound
	}
	return nil
}

// ConsumeChallenge implements biz.MfaChallengeRepo：DELETE … RETURNING 保证一张票据只被取走一次；已过期的不删也不返回
// （留给新建票据时的清理）。
func (r *mfaRepo) ConsumeChallenge(ctx context.Context, hash []byte, purpose int16) (*biz.MfaChallenge, error) {
	return scanMfaChallenge(r.data.Pool.QueryRow(ctx,
		`DELETE FROM system_mfa_challenge WHERE token_hash = $1 AND purpose = $2 AND expire_time > now()
		 RETURNING `+mfaChallengeReturning, hash, purpose), hash)
}
