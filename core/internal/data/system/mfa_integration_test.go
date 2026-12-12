//go:build integration

package data

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
)

const (
	mfaUserA = "0195f3a0-aaaa-7000-8000-000000000001"
	mfaUserB = "0195f3a0-aaaa-7000-8000-000000000002"
)

func newMfaIntegrationRepo(t *testing.T) (*mfaRepo, *basedata.Data) {
	t.Helper()
	d := newIntegrationData(t)
	if _, err := d.Pool.Exec(context.Background(),
		"TRUNCATE TABLE system_mfa_totp, system_mfa_passkey, system_mfa_recovery_code, system_mfa_challenge"); err != nil {
		t.Fatalf("truncate mfa tables: %v", err)
	}
	return NewMfaRepo(d), d
}

func mfaHashes(prefix string, n int) [][]byte {
	out := make([][]byte, n)
	for i := range out {
		out[i] = []byte(fmt.Sprintf("%s-%02d", prefix, i))
	}
	return out
}

func mfaPasskey(n int, userID string) *biz.Passkey {
	return &biz.Passkey{
		ID: fmt.Sprintf("0195f3a0-bbbb-7000-8000-%012x", n), UserID: userID, Name: fmt.Sprintf("key-%d", n),
		CredentialID: []byte(fmt.Sprintf("cred-%d", n)), Data: []byte(`{"signCount":0}`), CreateTime: time.Now().UTC(),
	}
}

// race 并发跑 n 次 fn，返回其中报告成功的次数。
func race(t *testing.T, n int, fn func(i int) (bool, error)) int {
	t.Helper()
	var (
		wg  sync.WaitGroup
		won atomic.Int32
	)
	start := make(chan struct{})
	for i := range n {
		wg.Go(func() {
			<-start
			ok, err := fn(i)
			if err != nil {
				t.Errorf("concurrent call %d: %v", i, err)
			}
			if ok {
				won.Add(1)
			}
		})
	}
	close(start)
	wg.Wait()
	return int(won.Load())
}

// TestIntegration_MfaTotp 动态口令的生命周期：待确认可覆盖、生效后不可覆盖；第一种验证方式生效时写入恢复码；
// 时间步只进不退，并发提交同一个验证码只有一个通过（多实例防重放靠这条条件更新）。
func TestIntegration_MfaTotp(t *testing.T) {
	repo, _ := newMfaIntegrationRepo(t)
	ctx := context.Background()

	if _, err := repo.GetTotp(ctx, mfaUserA); !errors.Is(err, biz.ErrMfaTotpNotFound) {
		t.Fatalf("GetTotp(none) error = %v, want ErrMfaTotpNotFound", err)
	}
	if _, err := repo.ActivateTotp(ctx, mfaUserA, 100, mfaHashes("a", 10)); !errors.Is(err, biz.ErrMfaStateInvalid) {
		t.Fatalf("ActivateTotp(no pending) error = %v, want ErrMfaStateInvalid", err)
	}
	for _, secret := range []string{"sealed-1", "sealed-2"} {
		if err := repo.SavePendingTotp(ctx, mfaUserA, []byte(secret), false); err != nil {
			t.Fatalf("SavePendingTotp() error = %v", err)
		}
	}
	got, err := repo.GetTotp(ctx, mfaUserA)
	if err != nil || string(got.Secret) != "sealed-2" || got.ConfirmTime != nil {
		t.Fatalf("GetTotp(pending) = %+v, err %v", got, err)
	}
	// 待确认的不算开启，也不能消耗时间步。
	if on, err := repo.HasMfa(ctx, mfaUserA); err != nil || on {
		t.Fatalf("HasMfa(pending) = %v, %v", on, err)
	}
	if ok, err := repo.UseTotpStep(ctx, mfaUserA, 100); err != nil || ok {
		t.Fatalf("UseTotpStep(pending) = %v, %v", ok, err)
	}

	issued, err := repo.ActivateTotp(ctx, mfaUserA, 100, mfaHashes("a", 10))
	if err != nil || !issued {
		t.Fatalf("ActivateTotp() = %v, %v; want recovery codes issued", issued, err)
	}
	sum, err := repo.MfaSummary(ctx, mfaUserA)
	if err != nil || !sum.Enabled() || sum.TotpTime == nil || sum.RecoveryLeft != 10 || sum.Passkeys != 0 {
		t.Fatalf("MfaSummary() = %+v, err %v", sum, err)
	}
	// 已开启之后：没有票据的发起绑定 / 发起登记 / 移除在临界区里被拒绝，什么都不改。
	for name, call := range map[string]func() error{
		"SavePendingTotp": func() error { return repo.SavePendingTotp(ctx, mfaUserA, []byte("evil"), false) },
		"RemoveTotp":      func() error { return repo.RemoveTotp(ctx, mfaUserA, false) },
		"RemovePasskey":   func() error { return repo.RemovePasskey(ctx, mfaUserA, mfaPasskey(1, mfaUserA).ID, false) },
		"SaveRegistration": func() error {
			return repo.SaveRegistration(ctx, &biz.MfaChallenge{Hash: []byte("evil-reg"), UserID: mfaUserA, Purpose: biz.MfaPurposeRegister}, time.Minute, false)
		},
	} {
		if err := call(); !errors.Is(err, biz.ErrMfaVerificationRequired) {
			t.Fatalf("%s(no ticket, mfa on) error = %v, want ErrMfaVerificationRequired", name, err)
		}
	}
	if got, err := repo.GetTotp(ctx, mfaUserA); err != nil || got.ConfirmTime == nil || string(got.Secret) != "sealed-2" {
		t.Fatalf("totp after rejected writes = %+v, err %v", got, err)
	}
	if _, err := repo.GetChallenge(ctx, []byte("evil-reg"), biz.MfaPurposeRegister); !errors.Is(err, biz.ErrMfaChallengeNotFound) {
		t.Fatalf("a registration challenge was stored without a ticket: %v", err)
	}
	if err := repo.SaveRegistration(ctx, &biz.MfaChallenge{Hash: []byte("ok-reg"), UserID: mfaUserA, Purpose: biz.MfaPurposeRegister, Session: []byte(`{}`)}, time.Minute, true); err != nil {
		t.Fatalf("SaveRegistration(ticketed) error = %v", err)
	}
	if err := repo.SavePendingTotp(ctx, mfaUserA, []byte("sealed-3"), true); !errors.Is(err, biz.ErrMfaStateInvalid) {
		t.Fatalf("SavePendingTotp(active) error = %v, want ErrMfaStateInvalid", err)
	}
	if _, err := repo.ActivateTotp(ctx, mfaUserA, 101, mfaHashes("x", 10)); !errors.Is(err, biz.ErrMfaStateInvalid) {
		t.Fatalf("ActivateTotp(active) error = %v, want ErrMfaStateInvalid", err)
	}
	// 确认绑定用掉的那一步、以及更早的步都不能再用。
	for _, step := range []int64{99, 100} {
		if ok, err := repo.UseTotpStep(ctx, mfaUserA, step); err != nil || ok {
			t.Fatalf("UseTotpStep(%d) = %v, %v; want rejected", step, ok, err)
		}
	}
	if won := race(t, 16, func(int) (bool, error) { return repo.UseTotpStep(ctx, mfaUserA, 101) }); won != 1 {
		t.Fatalf("concurrent UseTotpStep(same step) accepted %d times, want exactly 1", won)
	}
	enabled, err := repo.MfaEnabledUsers(ctx, []string{mfaUserA, mfaUserB})
	if err != nil || !enabled[mfaUserA] || enabled[mfaUserB] {
		t.Fatalf("MfaEnabledUsers() = %v, err %v", enabled, err)
	}

	// 唯一的验证方式移除后：恢复码与票据一并清掉。
	if err := repo.SaveChallenge(ctx, &biz.MfaChallenge{Hash: []byte("ticket-a"), UserID: mfaUserA, Purpose: biz.MfaPurposeTicket}, time.Minute); err != nil {
		t.Fatalf("SaveChallenge() error = %v", err)
	}
	if err := repo.RemoveTotp(ctx, mfaUserA, true); err != nil {
		t.Fatalf("RemoveTotp() error = %v", err)
	}
	if sum, _ := repo.MfaSummary(ctx, mfaUserA); sum.Enabled() || sum.RecoveryLeft != 0 {
		t.Fatalf("after removing the last factor: %+v", sum)
	}
	if _, err := repo.GetChallenge(ctx, []byte("ticket-a"), biz.MfaPurposeTicket); !errors.Is(err, biz.ErrMfaChallengeNotFound) {
		t.Fatalf("ticket survived disabling mfa: %v", err)
	}
}

// TestIntegration_MfaRecoveryCodes 恢复码一次性：并发提交同一个只成功一次，剩余个数准确；别人的、不存在的不通过；
// 重新生成后旧的全部作废；没有开启二次验证时不能生成。
func TestIntegration_MfaRecoveryCodes(t *testing.T) {
	repo, _ := newMfaIntegrationRepo(t)
	ctx := context.Background()
	if err := repo.ReplaceRecoveryCodes(ctx, mfaUserA, mfaHashes("n", 10)); !errors.Is(err, biz.ErrMfaStateInvalid) {
		t.Fatalf("ReplaceRecoveryCodes(mfa off) error = %v, want ErrMfaStateInvalid", err)
	}
	if issued, err := repo.AddPasskey(ctx, mfaPasskey(1, mfaUserA), 10, mfaHashes("a", 10)); err != nil || !issued {
		t.Fatalf("AddPasskey(first) = %v, %v", issued, err)
	}
	hashes := mfaHashes("a", 10)
	if won := race(t, 16, func(int) (bool, error) {
		ok, _, err := repo.UseRecoveryCode(ctx, mfaUserA, hashes[0])
		return ok, err
	}); won != 1 {
		t.Fatalf("concurrent UseRecoveryCode(same code) accepted %d times, want exactly 1", won)
	}
	ok, left, err := repo.UseRecoveryCode(ctx, mfaUserA, hashes[1])
	if err != nil || !ok || left != 8 {
		t.Fatalf("UseRecoveryCode() = %v, left %d, err %v; want ok with 8 left", ok, left, err)
	}
	for name, call := range map[string]func() (bool, int, error){
		"used":         func() (bool, int, error) { return repo.UseRecoveryCode(ctx, mfaUserA, hashes[1]) },
		"unknown":      func() (bool, int, error) { return repo.UseRecoveryCode(ctx, mfaUserA, []byte("nope")) },
		"other's code": func() (bool, int, error) { return repo.UseRecoveryCode(ctx, mfaUserB, hashes[2]) },
	} {
		if ok, _, err := call(); err != nil || ok {
			t.Errorf("UseRecoveryCode(%s) = %v, %v; want rejected", name, ok, err)
		}
	}
	if err := repo.ReplaceRecoveryCodes(ctx, mfaUserA, mfaHashes("b", 10)); err != nil {
		t.Fatalf("ReplaceRecoveryCodes() error = %v", err)
	}
	if ok, _, _ := repo.UseRecoveryCode(ctx, mfaUserA, hashes[5]); ok {
		t.Fatal("an old recovery code still works after regeneration")
	}
	if sum, _ := repo.MfaSummary(ctx, mfaUserA); sum.RecoveryLeft != 10 {
		t.Fatalf("RecoveryLeft after regeneration = %d, want 10", sum.RecoveryLeft)
	}
}

// TestIntegration_MfaPasskeys 通行密钥：数量上限、凭据 ID 全局唯一、写回、只能删自己的、最后一种删掉后清恢复码。
func TestIntegration_MfaPasskeys(t *testing.T) {
	repo, _ := newMfaIntegrationRepo(t)
	ctx := context.Background()
	first := mfaPasskey(1, mfaUserA)
	if issued, err := repo.AddPasskey(ctx, first, 2, mfaHashes("a", 10)); err != nil || !issued {
		t.Fatalf("AddPasskey(first) = %v, %v", issued, err)
	}
	if issued, err := repo.AddPasskey(ctx, mfaPasskey(2, mfaUserA), 2, mfaHashes("x", 10)); err != nil || issued {
		t.Fatalf("AddPasskey(second) = %v, %v; want no new recovery codes", issued, err)
	}
	if _, err := repo.AddPasskey(ctx, mfaPasskey(3, mfaUserA), 2, nil); !errors.Is(err, biz.ErrMfaStateInvalid) {
		t.Fatalf("AddPasskey(over limit) error = %v, want ErrMfaStateInvalid", err)
	}
	// 同一个凭据不能再登记给别人。
	dup := mfaPasskey(9, mfaUserB)
	dup.CredentialID = first.CredentialID
	if _, err := repo.AddPasskey(ctx, dup, 10, mfaHashes("d", 10)); !errors.Is(err, biz.ErrMfaStateInvalid) {
		t.Fatalf("AddPasskey(duplicate credential) error = %v, want ErrMfaStateInvalid", err)
	}
	if sum, _ := repo.MfaSummary(ctx, mfaUserB); sum.Enabled() || sum.RecoveryLeft != 0 {
		t.Fatalf("a rejected registration left state behind: %+v", sum)
	}
	if err := repo.TouchPasskey(ctx, first.ID, []byte(`{"signCount":7}`)); err != nil {
		t.Fatalf("TouchPasskey() error = %v", err)
	}
	list, err := repo.ListPasskeys(ctx, mfaUserA)
	if err != nil || len(list) != 2 || list[0].ID != first.ID || list[0].LastUsedTime == nil || list[1].LastUsedTime != nil {
		t.Fatalf("ListPasskeys() = %+v, err %v", list, err)
	}
	// 别人删不掉我的通行密钥。
	if err := repo.RemovePasskey(ctx, mfaUserB, first.ID, true); err != nil {
		t.Fatalf("RemovePasskey(other user) error = %v", err)
	}
	if list, _ := repo.ListPasskeys(ctx, mfaUserA); len(list) != 2 {
		t.Fatalf("another user removed my passkey: %d left", len(list))
	}
	if err := repo.RemovePasskey(ctx, mfaUserA, first.ID, true); err != nil {
		t.Fatalf("RemovePasskey() error = %v", err)
	}
	if sum, _ := repo.MfaSummary(ctx, mfaUserA); !sum.Enabled() || sum.RecoveryLeft != 10 {
		t.Fatalf("after removing one of two: %+v, want still enabled", sum)
	}
	if err := repo.RemovePasskey(ctx, mfaUserA, list[1].ID, true); err != nil {
		t.Fatalf("RemovePasskey(last) error = %v", err)
	}
	if sum, _ := repo.MfaSummary(ctx, mfaUserA); sum.Enabled() || sum.RecoveryLeft != 0 {
		t.Fatalf("after removing the last passkey: %+v", sum)
	}
}

// TestIntegration_MfaFirstFactorRace 动态口令确认与通行密钥登记并发成为「第一种验证方式」：恰好一边发恢复码，
// 库里恰好一组（10 个）；先生效的一方会让另一方没完成的登记作废。
func TestIntegration_MfaFirstFactorRace(t *testing.T) {
	repo, d := newMfaIntegrationRepo(t)
	ctx := context.Background()
	for round := range 8 {
		if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE system_mfa_totp, system_mfa_passkey, system_mfa_recovery_code, system_mfa_challenge"); err != nil {
			t.Fatalf("truncate: %v", err)
		}
		if err := repo.SavePendingTotp(ctx, mfaUserA, []byte("sealed"), false); err != nil {
			t.Fatalf("SavePendingTotp() error = %v", err)
		}
		if err := repo.SaveRegistration(ctx, &biz.MfaChallenge{Hash: []byte("stale-reg"), UserID: mfaUserA, Purpose: biz.MfaPurposeRegister, Session: []byte(`{}`)}, time.Minute, false); err != nil {
			t.Fatalf("SaveRegistration() error = %v", err)
		}
		issued := race(t, 4, func(i int) (bool, error) {
			switch i {
			case 2:
				// 没有票据的发起登记与「第一种验证方式生效」并发：要么排在前面（随后被清掉），要么排在后面（被拒绝）。
				err := repo.SaveRegistration(ctx, &biz.MfaChallenge{Hash: []byte("racing-reg"), UserID: mfaUserA, Purpose: biz.MfaPurposeRegister}, time.Minute, false)
				if errors.Is(err, biz.ErrMfaVerificationRequired) {
					err = nil
				}
				return false, err
			case 3:
				// 没有票据的移除：只可能删到没确认的绑定，删不到已经生效的。
				err := repo.RemoveTotp(ctx, mfaUserA, false)
				if errors.Is(err, biz.ErrMfaVerificationRequired) {
					err = nil
				}
				return false, err
			}
			if i == 0 {
				ok, err := repo.ActivateTotp(ctx, mfaUserA, 100, mfaHashes("t", 10))
				if errors.Is(err, biz.ErrMfaStateInvalid) {
					// 通行密钥先成为第一种验证方式：没确认的动态口令绑定被清掉。
					return false, nil
				}
				return ok, err
			}
			return repo.AddPasskey(ctx, mfaPasskey(round+1, mfaUserA), 10, mfaHashes("p", 10))
		})
		sum, err := repo.MfaSummary(ctx, mfaUserA)
		if err != nil || issued != 1 || sum.RecoveryLeft != 10 || sum.Passkeys != 1 {
			t.Fatalf("round %d: issued %d times, summary %+v, err %v; want exactly one set of 10 codes", round, issued, sum, err)
		}
		for _, hash := range []string{"stale-reg", "racing-reg"} {
			if _, err := repo.GetChallenge(ctx, []byte(hash), biz.MfaPurposeRegister); !errors.Is(err, biz.ErrMfaChallengeNotFound) {
				t.Fatalf("round %d: registration %q begun without a ticket survived the first factor: %v", round, hash, err)
			}
		}
	}
}

// TestIntegration_MfaChallenge 票据：用途隔离、过期按数据库时钟、试错上限在并发下不被突破、核销只成功一次、
// 新建时顺带清理过期行。
func TestIntegration_MfaChallenge(t *testing.T) {
	repo, d := newMfaIntegrationRepo(t)
	ctx := context.Background()
	save := func(hash string, purpose int16, ttl time.Duration) {
		t.Helper()
		if err := repo.SaveChallenge(ctx, &biz.MfaChallenge{Hash: []byte(hash), UserID: mfaUserA, Purpose: purpose, PasswordStamp: "stamp"}, ttl); err != nil {
			t.Fatalf("SaveChallenge() error = %v", err)
		}
	}
	save("login", biz.MfaPurposeLogin, time.Minute)
	got, err := repo.GetChallenge(ctx, []byte("login"), biz.MfaPurposeLogin)
	if err != nil || got.UserID != mfaUserA || got.PasswordStamp != "stamp" || got.Session != nil {
		t.Fatalf("GetChallenge() = %+v, err %v", got, err)
	}
	// 用途不符一律当作不存在（登录票据不能当管理票据用）。
	for _, purpose := range []int16{biz.MfaPurposeRegister, biz.MfaPurposeVerify, biz.MfaPurposeTicket} {
		if _, err := repo.GetChallenge(ctx, []byte("login"), purpose); !errors.Is(err, biz.ErrMfaChallengeNotFound) {
			t.Errorf("GetChallenge(purpose=%d) error = %v, want not found", purpose, err)
		}
		if _, err := repo.ConsumeChallenge(ctx, []byte("login"), purpose); !errors.Is(err, biz.ErrMfaChallengeNotFound) {
			t.Errorf("ConsumeChallenge(purpose=%d) error = %v, want not found", purpose, err)
		}
	}
	if err := repo.SetChallengeSession(ctx, []byte("login"), biz.MfaPurposeLogin, []byte(`{"challenge":"abc"}`)); err != nil {
		t.Fatalf("SetChallengeSession() error = %v", err)
	}
	if err := repo.SetChallengeSession(ctx, []byte("missing"), biz.MfaPurposeLogin, []byte(`{}`)); !errors.Is(err, biz.ErrMfaChallengeNotFound) {
		t.Fatalf("SetChallengeSession(missing) error = %v, want not found", err)
	}

	const limit = 5
	if won := race(t, 24, func(int) (bool, error) {
		ch, err := repo.ClaimChallenge(ctx, []byte("login"), biz.MfaPurposeLogin, limit)
		if errors.Is(err, biz.ErrMfaChallengeNotFound) {
			return false, nil
		}
		return ch != nil && string(ch.Session) != "", err
	}); won != limit {
		t.Fatalf("concurrent ClaimChallenge granted %d attempts, want exactly %d", won, limit)
	}
	// 次数用尽后仍能被核销（核销由通过校验的那个请求做），且只成功一次。
	if won := race(t, 8, func(int) (bool, error) {
		_, err := repo.ConsumeChallenge(ctx, []byte("login"), biz.MfaPurposeLogin)
		if errors.Is(err, biz.ErrMfaChallengeNotFound) {
			return false, nil
		}
		return err == nil, err
	}); won != 1 {
		t.Fatalf("concurrent ConsumeChallenge succeeded %d times, want exactly 1", won)
	}

	// 过期：读不到、领不到、核销不到；下一次新建时被清理。
	save("expired", biz.MfaPurposeLogin, time.Minute)
	if _, err := d.Pool.Exec(ctx, "UPDATE system_mfa_challenge SET expire_time = now() - interval '1 second' WHERE token_hash = $1", []byte("expired")); err != nil {
		t.Fatalf("expire challenge: %v", err)
	}
	if _, err := repo.GetChallenge(ctx, []byte("expired"), biz.MfaPurposeLogin); !errors.Is(err, biz.ErrMfaChallengeNotFound) {
		t.Fatalf("GetChallenge(expired) error = %v", err)
	}
	if _, err := repo.ClaimChallenge(ctx, []byte("expired"), biz.MfaPurposeLogin, limit); !errors.Is(err, biz.ErrMfaChallengeNotFound) {
		t.Fatalf("ClaimChallenge(expired) error = %v", err)
	}
	if _, err := repo.ConsumeChallenge(ctx, []byte("expired"), biz.MfaPurposeLogin); !errors.Is(err, biz.ErrMfaChallengeNotFound) {
		t.Fatalf("ConsumeChallenge(expired) error = %v", err)
	}
	save("fresh", biz.MfaPurposeTicket, time.Minute)
	var rows int
	if err := d.Pool.QueryRow(ctx, "SELECT count(*) FROM system_mfa_challenge").Scan(&rows); err != nil || rows != 1 {
		t.Fatalf("challenge rows after cleanup = %d, err %v; want only the fresh one", rows, err)
	}

	// 同一用户同一用途的未过期票据有上限：反复登录不会把表撑大，最新的一张始终可用；别的用途 / 别的用户不受影响。
	for i := range mfaMaxOpenChallenges + 15 {
		save(fmt.Sprintf("flood-%03d", i), biz.MfaPurposeLogin, time.Minute)
	}
	if err := d.Pool.QueryRow(ctx, "SELECT count(*) FROM system_mfa_challenge WHERE purpose = $1", biz.MfaPurposeLogin).Scan(&rows); err != nil || rows != mfaMaxOpenChallenges {
		t.Fatalf("open login challenges = %d, err %v; want capped at %d", rows, err, mfaMaxOpenChallenges)
	}
	if _, err := repo.GetChallenge(ctx, []byte(fmt.Sprintf("flood-%03d", mfaMaxOpenChallenges+14)), biz.MfaPurposeLogin); err != nil {
		t.Fatalf("the newest challenge was evicted: %v", err)
	}
	if _, err := repo.GetChallenge(ctx, []byte("fresh"), biz.MfaPurposeTicket); err != nil {
		t.Fatalf("a challenge of another purpose was evicted: %v", err)
	}
}

// TestIntegration_MfaResetAndDeleteUser 管理员重置与删除用户都清空该用户的全部二次验证数据，不碰别人的。
func TestIntegration_MfaResetAndDeleteUser(t *testing.T) {
	repo, d := newMfaIntegrationRepo(t)
	ctx := context.Background()
	users := NewUserRepo(d)
	seed := func(userID string, n int) {
		t.Helper()
		if err := repo.SavePendingTotp(ctx, userID, []byte("sealed"), false); err != nil {
			t.Fatalf("SavePendingTotp() error = %v", err)
		}
		if _, err := repo.ActivateTotp(ctx, userID, 1, mfaHashes(userID, 10)); err != nil {
			t.Fatalf("ActivateTotp() error = %v", err)
		}
		if _, err := repo.AddPasskey(ctx, mfaPasskey(n, userID), 10, nil); err != nil {
			t.Fatalf("AddPasskey() error = %v", err)
		}
		if err := repo.SaveChallenge(ctx, &biz.MfaChallenge{Hash: []byte("t-" + userID), UserID: userID, Purpose: biz.MfaPurposeTicket}, time.Minute); err != nil {
			t.Fatalf("SaveChallenge() error = %v", err)
		}
	}
	rows := func(userID string) int {
		t.Helper()
		var n int
		if err := d.Pool.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM system_mfa_totp WHERE user_id = $1) + (SELECT count(*) FROM system_mfa_passkey WHERE user_id = $1) +
			(SELECT count(*) FROM system_mfa_recovery_code WHERE user_id = $1) + (SELECT count(*) FROM system_mfa_challenge WHERE user_id = $1)`,
			userID).Scan(&n); err != nil {
			t.Fatalf("count mfa rows: %v", err)
		}
		return n
	}
	a, b := newTestUser(mfaUserA, "mfa_a"), newTestUser(mfaUserB, "mfa_b")
	for _, u := range []*biz.User{a, b} {
		if err := users.CreateUser(ctx, u); err != nil {
			t.Fatalf("CreateUser() error = %v", err)
		}
	}
	seed(mfaUserA, 1)
	seed(mfaUserB, 2)
	if err := repo.ResetMfa(ctx, mfaUserA); err != nil {
		t.Fatalf("ResetMfa() error = %v", err)
	}
	if rows(mfaUserA) != 0 || rows(mfaUserB) != 13 {
		t.Fatalf("after reset: a=%d b=%d rows, want 0 / 13", rows(mfaUserA), rows(mfaUserB))
	}
	if err := users.DeleteUser(ctx, mfaUserB); err != nil {
		t.Fatalf("DeleteUser() error = %v", err)
	}
	if rows(mfaUserB) != 0 {
		t.Fatalf("mfa rows of a deleted user = %d, want 0", rows(mfaUserB))
	}
}
