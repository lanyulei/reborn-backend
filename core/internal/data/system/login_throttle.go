package data

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync/atomic"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
)

var _ biz.LoginThrottleStore = (*loginThrottleRepo)(nil)

const (
	// loginThrottlePurgeInterval 顺带清理过期计数行的最小间隔（每实例）；loginThrottlePurgeTimeout 单次清理的时限。
	loginThrottlePurgeInterval = 10 * time.Minute
	loginThrottlePurgeTimeout  = 30 * time.Second
	// loginThrottlePurgeKeep 行在最近一次失败之后至少保留这么久（不短于业务侧的计数窗口；过期行不参与任何判定，
	// 晚清只多占一点空间）。
	loginThrottlePurgeKeep = time.Hour
)

// loginThrottleRepo 登录失败计数的数据库实现（system_login_throttle）：时间一律取数据库时钟，各实例共用一份。
type loginThrottleRepo struct {
	data      *basedata.Data
	lastPurge atomic.Int64
}

// NewLoginThrottleRepo new a loginThrottleRepo.
func NewLoginThrottleRepo(data *basedata.Data) *loginThrottleRepo {
	return &loginThrottleRepo{data: data}
}

// throttleKey 计数键落库的形式：保留类别前缀（p: / u: / i:），其余取摘要——用户名是匿名可控的任意文本，
// 定长摘要不撑列宽，也不在表里留下用户名与来源地址的原文。
func throttleKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	prefix := ""
	if len(key) >= 2 && key[1] == ':' {
		prefix = key[:2]
	}
	return prefix + hex.EncodeToString(sum[:])
}

func throttleKeys(keys []string) []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = throttleKey(k)
	}
	return out
}

// Locked implements biz.LoginThrottleStore。没有锁定行时只是一次主键查询；命中时顺手把「已记过日志」置上，
// 并发的被拒请求里只有第一条得到 record = true（行锁下后来者读到的是置过的值）。
func (r *loginThrottleRepo) Locked(ctx context.Context, keys []string) (blocked, record bool, err error) {
	err = r.data.Pool.QueryRow(ctx,
		`WITH hit AS (
		   SELECT key, lock_logged FROM system_login_throttle
		   WHERE key = ANY($1::text[]) AND locked_until > now() ORDER BY key FOR UPDATE),
		 mark AS (
		   UPDATE system_login_throttle t SET lock_logged = true FROM hit WHERE t.key = hit.key AND NOT hit.lock_logged)
		 SELECT count(*) > 0, COALESCE(bool_or(NOT lock_logged), false) FROM hit`,
		throttleKeys(keys)).Scan(&blocked, &record)
	if err != nil {
		return false, false, fmt.Errorf("check login throttle: %w", err)
	}
	return blocked, record, nil
}

// loginThrottleNext 这次失败之后窗口内的失败次数：距上次失败超过窗口（$3 秒）就从 1 重新数。
const loginThrottleNext = `(CASE WHEN t.last_failure_time < now() - make_interval(secs => $3::float8) THEN 1 ELSE t.failures + 1 END)`

// loginThrottleFailSQL 记一次失败：达到阈值（$2）即锁定 $4 秒并清零（锁定结束后重新累计）。
const loginThrottleFailSQL = `INSERT INTO system_login_throttle AS t (key, failures, last_failure_time, locked_until)
	VALUES ($1, CASE WHEN $2::int <= 1 THEN 0 ELSE 1 END, now(),
	        CASE WHEN $2::int <= 1 THEN now() + make_interval(secs => $4::float8) END)
	ON CONFLICT (key) DO UPDATE SET
	  failures = CASE WHEN ` + loginThrottleNext + ` >= $2::int THEN 0 ELSE ` + loginThrottleNext + ` END,
	  locked_until = CASE WHEN ` + loginThrottleNext + ` >= $2::int THEN now() + make_interval(secs => $4::float8) ELSE t.locked_until END,
	  lock_logged = CASE WHEN ` + loginThrottleNext + ` >= $2::int THEN false ELSE t.lock_logged END,
	  last_failure_time = now()`

// Fail implements biz.LoginThrottleStore。每个键一条独立的语句（各自一个事务）：不同请求涉及的键有交叠，
// 放进同一个事务就要操心加锁顺序。
func (r *loginThrottleRepo) Fail(ctx context.Context, keys []string, limits []int, window, lockout time.Duration) error {
	for i, key := range keys {
		if _, err := r.data.Pool.Exec(ctx, loginThrottleFailSQL,
			throttleKey(key), limits[i], window.Seconds(), lockout.Seconds()); err != nil {
			return fmt.Errorf("record login failure: %w", err)
		}
	}
	r.maybePurge()
	return nil
}

// Clear implements biz.LoginThrottleStore.
func (r *loginThrottleRepo) Clear(ctx context.Context, key string) error {
	if _, err := r.data.Pool.Exec(ctx, "DELETE FROM system_login_throttle WHERE key = $1", throttleKey(key)); err != nil {
		return fmt.Errorf("clear login throttle: %w", err)
	}
	return nil
}

// maybePurge 顺带清理早已过期的计数行（后台执行，不占登录请求的时间）：至多每 loginThrottlePurgeInterval 一次，
// 多实例各自触发互不依赖（重复删除幂等）。不清的话随机用户名的失败登录会让表只增不减。
func (r *loginThrottleRepo) maybePurge() {
	now := time.Now().Unix()
	last := r.lastPurge.Load()
	if now-last < int64(loginThrottlePurgeInterval/time.Second) || !r.lastPurge.CompareAndSwap(last, now) {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), loginThrottlePurgeTimeout)
		defer cancel()
		_, _ = r.data.Pool.Exec(ctx,
			`DELETE FROM system_login_throttle
			 WHERE last_failure_time < now() - make_interval(secs => $1::float8) AND (locked_until IS NULL OR locked_until < now())`,
			loginThrottlePurgeKeep.Seconds())
	}()
}
