package biz

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/secretbox"

	"github.com/go-kratos/kratos/v3/errors"
)

// mfaStoreStub 二次验证仓储的内存实现，语义对齐 data 层契约（先计数后校验、一次性核销、第一种验证方式生成恢复码、
// 最后一种删除后清空）。now 可由测试拨动，用来让票据过期。
type mfaStoreStub struct {
	mu         sync.Mutex
	now        func() time.Time
	totp       map[string]*MfaTotp
	lastStep   map[string]int64
	passkeys   map[string][]*Passkey
	recovery   map[string]map[string]bool // userID → hash → used
	challenges map[string]*challengeRow
	// before 测试钩子：在指定方法取锁之前调用（模拟「事务外的判定」与写入之间插进来的并发请求）。
	before map[string]func()
}

// interleave 调用并摘掉 op 的钩子（只触发一次）。
func (s *mfaStoreStub) interleave(op string) {
	s.mu.Lock()
	hook := s.before[op]
	delete(s.before, op)
	s.mu.Unlock()
	if hook != nil {
		hook()
	}
}

type challengeRow struct {
	MfaChallenge
	attempts int
	expire   time.Time
}

func newMfaStoreStub() *mfaStoreStub {
	return &mfaStoreStub{
		now: time.Now, totp: map[string]*MfaTotp{}, lastStep: map[string]int64{}, passkeys: map[string][]*Passkey{},
		recovery: map[string]map[string]bool{}, challenges: map[string]*challengeRow{}, before: map[string]func(){},
	}
}

func (s *mfaStoreStub) enabled(userID string) bool {
	t := s.totp[userID]
	return (t != nil && t.ConfirmTime != nil) || len(s.passkeys[userID]) > 0
}

func (s *mfaStoreStub) MfaSummary(_ context.Context, userID string) (*MfaSummary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sum := &MfaSummary{Passkeys: len(s.passkeys[userID])}
	if t := s.totp[userID]; t != nil {
		sum.TotpTime = t.ConfirmTime
	}
	for _, used := range s.recovery[userID] {
		if !used {
			sum.RecoveryLeft++
		}
	}
	return sum, nil
}

func (s *mfaStoreStub) HasMfa(_ context.Context, userID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.enabled(userID), nil
}

func (s *mfaStoreStub) MfaEnabledUsers(_ context.Context, userIDs []string) (map[string]bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]bool{}
	for _, id := range userIDs {
		if s.enabled(id) {
			out[id] = true
		}
	}
	return out, nil
}

func (s *mfaStoreStub) GetTotp(_ context.Context, userID string) (*MfaTotp, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.totp[userID]
	if !ok {
		return nil, ErrMfaTotpNotFound
	}
	cp := *t
	return &cp, nil
}

func (s *mfaStoreStub) SavePendingTotp(_ context.Context, userID string, secret []byte, ticketed bool) error {
	s.interleave("SavePendingTotp")
	s.mu.Lock()
	defer s.mu.Unlock()
	if !ticketed && s.enabled(userID) {
		return ErrMfaVerificationRequired
	}
	if t := s.totp[userID]; t != nil && t.ConfirmTime != nil {
		return ErrMfaStateInvalid
	}
	s.totp[userID] = &MfaTotp{UserID: userID, Secret: secret, CreateTime: s.now()}
	s.lastStep[userID] = 0
	return nil
}

func (s *mfaStoreStub) setRecovery(userID string, hashes [][]byte) {
	codes := map[string]bool{}
	for _, h := range hashes {
		codes[string(h)] = false
	}
	s.recovery[userID] = codes
}

func (s *mfaStoreStub) dropChallenges(userID string, purpose int16) {
	for k, c := range s.challenges {
		if c.UserID == userID && (purpose == 0 || c.Purpose == purpose) {
			delete(s.challenges, k)
		}
	}
}

func (s *mfaStoreStub) ActivateTotp(_ context.Context, userID string, step int64, hashes [][]byte) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.totp[userID]
	if t == nil || t.ConfirmTime != nil {
		return false, ErrMfaStateInvalid
	}
	first := len(s.passkeys[userID]) == 0
	now := s.now()
	t.ConfirmTime, s.lastStep[userID] = &now, step
	if first {
		s.setRecovery(userID, hashes)
		s.dropChallenges(userID, MfaPurposeRegister)
	}
	return first, nil
}

func (s *mfaStoreStub) UseTotpStep(_ context.Context, userID string, step int64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t := s.totp[userID]; t == nil || t.ConfirmTime == nil || s.lastStep[userID] >= step {
		return false, nil
	}
	s.lastStep[userID] = step
	return true, nil
}

func (s *mfaStoreStub) lastFactorGone(userID string) {
	if !s.enabled(userID) {
		delete(s.recovery, userID)
		s.dropChallenges(userID, 0)
	}
}

func (s *mfaStoreStub) RemoveTotp(_ context.Context, userID string, ticketed bool) error {
	s.interleave("RemoveTotp")
	s.mu.Lock()
	defer s.mu.Unlock()
	if !ticketed && s.enabled(userID) {
		return ErrMfaVerificationRequired
	}
	delete(s.totp, userID)
	s.lastFactorGone(userID)
	return nil
}

func (s *mfaStoreStub) ListPasskeys(_ context.Context, userID string) ([]*Passkey, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.passkeys[userID]), nil
}

func (s *mfaStoreStub) AddPasskey(_ context.Context, p *Passkey, limit int, hashes [][]byte) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.passkeys[p.UserID]) >= limit {
		return false, ErrMfaStateInvalid
	}
	for _, list := range s.passkeys {
		for _, other := range list {
			if bytes.Equal(other.CredentialID, p.CredentialID) {
				return false, ErrMfaStateInvalid
			}
		}
	}
	first := !s.enabled(p.UserID)
	s.passkeys[p.UserID] = append(s.passkeys[p.UserID], p)
	if first {
		s.setRecovery(p.UserID, hashes)
		if t := s.totp[p.UserID]; t != nil && t.ConfirmTime == nil {
			delete(s.totp, p.UserID)
		}
		s.dropChallenges(p.UserID, MfaPurposeRegister)
	}
	return first, nil
}

func (s *mfaStoreStub) TouchPasskey(_ context.Context, id string, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, list := range s.passkeys {
		for _, p := range list {
			if p.ID == id {
				now := s.now()
				p.Data, p.LastUsedTime = data, &now
			}
		}
	}
	return nil
}

func (s *mfaStoreStub) RemovePasskey(_ context.Context, userID, id string, ticketed bool) error {
	s.interleave("RemovePasskey")
	s.mu.Lock()
	defer s.mu.Unlock()
	if !ticketed && s.enabled(userID) {
		return ErrMfaVerificationRequired
	}
	s.passkeys[userID] = slices.DeleteFunc(s.passkeys[userID], func(p *Passkey) bool { return p.ID == id })
	s.lastFactorGone(userID)
	return nil
}

func (s *mfaStoreStub) UseRecoveryCode(_ context.Context, userID string, hash []byte) (bool, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	codes := s.recovery[userID]
	used, ok := codes[string(hash)]
	if ok && !used {
		codes[string(hash)] = true
	}
	left := 0
	for _, u := range codes {
		if !u {
			left++
		}
	}
	return ok && !used, left, nil
}

func (s *mfaStoreStub) ReplaceRecoveryCodes(_ context.Context, userID string, hashes [][]byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.enabled(userID) {
		return ErrMfaStateInvalid
	}
	s.setRecovery(userID, hashes)
	return nil
}

func (s *mfaStoreStub) ResetMfa(_ context.Context, userID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.totp, userID)
	delete(s.passkeys, userID)
	delete(s.recovery, userID)
	s.dropChallenges(userID, 0)
	return nil
}

func (s *mfaStoreStub) SaveChallenge(_ context.Context, c *MfaChallenge, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.challenges[string(c.Hash)] = &challengeRow{MfaChallenge: *c, expire: s.now().Add(ttl)}
	return nil
}

func (s *mfaStoreStub) SaveRegistration(_ context.Context, c *MfaChallenge, ttl time.Duration, ticketed bool) error {
	s.interleave("SaveRegistration")
	s.mu.Lock()
	defer s.mu.Unlock()
	if !ticketed && s.enabled(c.UserID) {
		return ErrMfaVerificationRequired
	}
	s.challenges[string(c.Hash)] = &challengeRow{MfaChallenge: *c, expire: s.now().Add(ttl)}
	return nil
}

// live 取未过期且用途相符的票据行。
func (s *mfaStoreStub) live(hash []byte, purpose int16) *challengeRow {
	row := s.challenges[string(hash)]
	if row == nil || row.Purpose != purpose || !row.expire.After(s.now()) {
		return nil
	}
	return row
}

func (s *mfaStoreStub) GetChallenge(_ context.Context, hash []byte, purpose int16) (*MfaChallenge, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.live(hash, purpose)
	if row == nil {
		return nil, ErrMfaChallengeNotFound
	}
	cp := row.MfaChallenge
	return &cp, nil
}

func (s *mfaStoreStub) ClaimChallenge(_ context.Context, hash []byte, purpose int16, maxAttempts int) (*MfaChallenge, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.live(hash, purpose)
	if row == nil || row.attempts >= maxAttempts {
		return nil, ErrMfaChallengeNotFound
	}
	row.attempts++
	cp := row.MfaChallenge
	return &cp, nil
}

func (s *mfaStoreStub) SetChallengeSession(_ context.Context, hash []byte, purpose int16, session []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.live(hash, purpose)
	if row == nil {
		return ErrMfaChallengeNotFound
	}
	row.Session = session
	return nil
}

func (s *mfaStoreStub) ConsumeChallenge(_ context.Context, hash []byte, purpose int16) (*MfaChallenge, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.live(hash, purpose)
	if row == nil {
		return nil, ErrMfaChallengeNotFound
	}
	delete(s.challenges, string(hash))
	cp := row.MfaChallenge
	return &cp, nil
}

// throttleStub 失败计数共享存储的内存实现：达到阈值即锁定，直到 Clear 或测试手工解锁。
type throttleStub struct {
	mu       sync.Mutex
	failures map[string]int
	locked   map[string]bool
	logged   map[string]bool
}

func newThrottleStub() *throttleStub {
	return &throttleStub{failures: map[string]int{}, locked: map[string]bool{}, logged: map[string]bool{}}
}

func (s *throttleStub) Locked(_ context.Context, keys []string) (blocked, record bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, k := range keys {
		if s.locked[k] {
			blocked = true
			if !s.logged[k] {
				s.logged[k], record = true, true
			}
		}
	}
	return blocked, record, nil
}

func (s *throttleStub) Fail(_ context.Context, keys []string, limits []int, _, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, k := range keys {
		s.failures[k]++
		if s.failures[k] >= limits[i] {
			s.failures[k], s.locked[k], s.logged[k] = 0, true, false
		}
	}
	return nil
}

func (s *throttleStub) Clear(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.failures, key)
	delete(s.locked, key)
	return nil
}

// passkeyStub 通行密钥协议的替身：断言 / 登记的「浏览器应答」是纯文本——"ok:<凭据 ID>" 通过，其余拒绝；
// session 原样回显，用来核对两步之间确实带回了发起时的状态。
type passkeyStub struct {
	available bool
	sessions  int
}

func (p *passkeyStub) Available() bool { return p.available }

func (p *passkeyStub) BeginRegistration(user PasskeyUser, _ []*Passkey) (options, session []byte, err error) {
	p.sessions++
	return []byte(`{"publicKey":{}}`), []byte(`"reg:` + user.ID + `"`), nil
}

func (p *passkeyStub) FinishRegistration(user PasskeyUser, _ []*Passkey, session, response []byte) (credentialID, data []byte, err error) {
	id, ok := strings.CutPrefix(string(response), "ok:")
	if !ok || string(session) != `"reg:`+user.ID+`"` {
		return nil, nil, errors.New(400, "REJECTED", "attestation rejected")
	}
	return []byte(id), []byte(`{"signCount":0}`), nil
}

func (p *passkeyStub) BeginAssertion(user PasskeyUser, _ []*Passkey) (options, session []byte, err error) {
	p.sessions++
	return []byte(`{"publicKey":{}}`), []byte(`"get:` + user.ID + `"`), nil
}

func (p *passkeyStub) FinishAssertion(user PasskeyUser, passkeys []*Passkey, session, response []byte) (string, []byte, error) {
	id, ok := strings.CutPrefix(string(response), "ok:")
	if !ok || string(session) != `"get:`+user.ID+`"` {
		return "", nil, errors.New(400, "REJECTED", "assertion rejected")
	}
	for _, pk := range passkeys {
		if string(pk.CredentialID) == id {
			return pk.ID, []byte(`{"signCount":1}`), nil
		}
	}
	return "", nil, errors.New(400, "REJECTED", "unknown credential")
}

// mfaFixture 一套装好的二次验证用例与替身。
type mfaFixture struct {
	auth     *AuthUsecase
	mfa      *MfaUsecase
	users    *userStoreStub
	refresh  *refreshStoreStub
	logs     *loginLogStub
	store    *mfaStoreStub
	throttle *throttleStub
	passkeys *passkeyStub
	clock    time.Time
}

// newMfaFixture 装配认证 + 二次验证用例。require 是 security.mfa.require 的取值。
func newMfaFixture(t *testing.T, require string) *mfaFixture {
	t.Helper()
	f := &mfaFixture{
		users: newUserStoreStub(), refresh: newRefreshStoreStub(), logs: &loginLogStub{}, store: newMfaStoreStub(),
		throttle: newThrottleStub(), passkeys: &passkeyStub{available: true}, clock: time.Unix(1_800_000_000, 0),
	}
	f.store.now = func() time.Time { return f.clock }
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	settings, err := NewMfaSettings(&conf.Security{Mfa: &conf.Security_Mfa{Require: require}})
	if err != nil {
		t.Fatalf("NewMfaSettings() error = %v", err)
	}
	authz := NewAuthzUsecase(f.users, f.users, nil, nil)
	gate := NewMfaGate(settings, f.store, f.store, f.passkeys, authz, f.users)
	f.auth, err = NewAuthUsecase(AuthDeps{
		UserReader: f.users, Roles: f.users, RefreshReader: f.refresh, RefreshWriter: f.refresh, Hasher: testHasher(t),
		Signer: newDefaultSigner(t), LoginLogWriter: f.logs, Mfa: gate, Logger: logger,
	})
	if err != nil {
		t.Fatalf("NewAuthUsecase() error = %v", err)
	}
	box, err := secretbox.New("unit-test-master-key")
	if err != nil {
		t.Fatalf("secretbox.New() error = %v", err)
	}
	f.mfa, err = NewMfaUsecase(&MfaDeps{
		Settings: settings, Factors: f.store, Challenges: f.store, Passkeys: f.passkeys, Box: box, Throttle: f.throttle,
		Auth: f.auth, Users: f.users, Sessions: f.refresh, Logger: logger,
	})
	if err != nil {
		t.Fatalf("NewMfaUsecase() error = %v", err)
	}
	f.mfa.now = func() time.Time { return f.clock }
	return f
}

// code 用户验证器此刻显示的动态口令（由落库的密文解出密钥后计算，等价于真实 App）。
func (f *mfaFixture) code(t *testing.T, userID string) string {
	t.Helper()
	row, err := f.store.GetTotp(context.Background(), userID)
	if err != nil {
		t.Fatalf("GetTotp() error = %v", err)
	}
	secret, err := f.mfa.d.Box.Open(row.Secret)
	if err != nil {
		t.Fatalf("open secret: %v", err)
	}
	key, err := totpEncoding.DecodeString(secret)
	if err != nil {
		t.Fatalf("decode secret: %v", err)
	}
	return totpCode(key, totpStep(f.clock))
}

// enableTotp 走完整的绑定流程（发起 + 确认），返回恢复码。之后把时钟拨到下一个时间步（确认用掉了当前这一步）。
func (f *mfaFixture) enableTotp(t *testing.T, userID, ticket string) []string {
	t.Helper()
	ctx := context.Background()
	if _, _, err := f.mfa.StartTotp(ctx, userID, ticket); err != nil {
		t.Fatalf("StartTotp() error = %v", err)
	}
	codes, err := f.mfa.ConfirmTotp(ctx, userID, f.code(t, userID))
	if err != nil {
		t.Fatalf("ConfirmTotp() error = %v", err)
	}
	f.tick()
	return codes
}

// tick 时钟前进一个时间步。
func (f *mfaFixture) tick() { f.clock = f.clock.Add(totpPeriod * time.Second) }

// login 口令登录的第一步：期望进入第二步，返回票据。
func (f *mfaFixture) login(t *testing.T, username string) *MfaRequired {
	t.Helper()
	user, pair, err := f.auth.Login(context.Background(), username, "plain-secret", "10.0.0.1", "ua")
	pending, ok := AsMfaRequired(err)
	if !ok {
		t.Fatalf("Login() = (%v, %v, %v), want *MfaRequired", user, pair, err)
	}
	if user != nil || pair != nil {
		t.Fatalf("Login() returned user / tokens together with MfaRequired")
	}
	return pending
}

func (f *mfaFixture) results() []int32 {
	out := make([]int32, 0, len(f.logs.entries))
	for _, e := range f.logs.entries {
		out = append(out, e.Result)
	}
	return out
}

// TestTotp_RFC6238Vectors RFC 6238 附录 B 的 SHA-1 测试向量（取 8 位结果的后 6 位）。
func TestTotp_RFC6238Vectors(t *testing.T) {
	key := []byte("12345678901234567890")
	for unix, want := range map[int64]string{
		59: "287082", 1111111109: "081804", 1111111111: "050471", 1234567890: "005924", 2000000000: "279037", 20000000000: "353130",
	} {
		if got := totpCode(key, totpStep(time.Unix(unix, 0))); got != want {
			t.Errorf("totpCode(t=%d) = %s, want %s", unix, got, want)
		}
	}
}

// TestTotp_MatchWindow 前后各一个时间步内的验证码都接受并报告命中的是哪一步；再远的不接受。
func TestTotp_MatchWindow(t *testing.T) {
	secret, err := newTotpSecret()
	if err != nil {
		t.Fatalf("newTotpSecret() error = %v", err)
	}
	key, _ := totpEncoding.DecodeString(secret)
	now := time.Unix(1_800_000_015, 0)
	current := totpStep(now)
	for delta, wantOK := range map[int64]bool{-2: false, -1: true, 0: true, 1: true, 2: false} {
		step, ok, err := matchTotp(secret, totpCode(key, current+delta), now)
		if err != nil {
			t.Fatalf("matchTotp() error = %v", err)
		}
		if ok != wantOK || (ok && step != current+delta) {
			t.Errorf("matchTotp(delta=%d) = (%d, %v), want ok=%v step=%d", delta, step, ok, wantOK, current+delta)
		}
	}
	if _, _, err := matchTotp("not base32 !!", "000000", now); err == nil {
		t.Error("matchTotp() with a corrupt secret returned no error")
	}
	if got := totpURI("My Ops", "alice", "ABC"); got != "otpauth://totp/My%20Ops:alice?algorithm=SHA1&digits=6&issuer=My+Ops&period=30&secret=ABC" {
		t.Errorf("totpURI() = %s", got)
	}
}

// TestRecoveryCodes 生成的恢复码各不相同、形态固定；输入的大小写 / 分隔符不敏感；形态不对的不进库查。
func TestRecoveryCodes(t *testing.T) {
	codes, hashes, err := newRecoveryCodes()
	if err != nil {
		t.Fatalf("newRecoveryCodes() error = %v", err)
	}
	if len(codes) != mfaRecoveryCodes || len(hashes) != mfaRecoveryCodes {
		t.Fatalf("got %d codes / %d hashes, want %d", len(codes), len(hashes), mfaRecoveryCodes)
	}
	seen := map[string]bool{}
	for i, code := range codes {
		if len(code) != 19 || strings.Count(code, "-") != 3 || seen[code] {
			t.Fatalf("code %q is malformed or duplicated", code)
		}
		seen[code] = true
		for _, variant := range []string{code, strings.ToUpper(code), strings.ReplaceAll(code, "-", " "), " " + strings.ReplaceAll(code, "-", "")} {
			normalized, ok := normalizeRecoveryCode(variant)
			if !ok || !bytes.Equal(hashRecoveryCode(normalized), hashes[i]) {
				t.Errorf("variant %q does not normalize to the stored hash", variant)
			}
		}
	}
	for _, bad := range []string{"", "123456", "abcd-efgh-ijkl-mno", "abcd-efgh-ijkl-mnop-q", "abcd-efgh-ijkl-mn0p", "abcd_efgh_ijkl_mnop"} {
		if _, ok := normalizeRecoveryCode(bad); ok {
			t.Errorf("normalizeRecoveryCode(%q) accepted a malformed code", bad)
		}
	}
}

// TestMfaSettings 部署参数的解析：缺省值、强制范围、站点配置的各类写错都在装配时拦住。
func TestMfaSettings(t *testing.T) {
	s, err := NewMfaSettings(&conf.Security{})
	if err != nil {
		t.Fatalf("NewMfaSettings(empty) error = %v", err)
	}
	if s.require != mfaRequireOff || s.Issuer() != mfaDefaultIssuer || s.PasskeyConfigured() || s.appliesTo(true) {
		t.Fatalf("defaults = %+v, want off / %s / no passkey site", s, mfaDefaultIssuer)
	}
	s, err = NewMfaSettings(&conf.Security{Mfa: &conf.Security_Mfa{
		Require: " Admin ", Issuer: "Ops", RpId: "Example.com", RpOrigins: "https://Ops.Example.com/, https://example.com:8443",
	}})
	if err != nil {
		t.Fatalf("NewMfaSettings(valid) error = %v", err)
	}
	rpID, origins := s.PasskeySite()
	if !s.appliesTo(true) || s.appliesTo(false) || rpID != "example.com" || !slices.Equal(origins, []string{"https://ops.example.com", "https://example.com:8443"}) {
		t.Fatalf("parsed = require %q rp %q origins %v", s.require, rpID, origins)
	}
	origins[0] = "mutated"
	if _, again := s.PasskeySite(); again[0] != "https://ops.example.com" {
		t.Fatal("PasskeySite() leaked the internal origins slice")
	}
	// 本机开发：localhost 允许明文 http。
	if _, err := NewMfaSettings(&conf.Security{Mfa: &conf.Security_Mfa{RpId: "localhost", RpOrigins: "http://localhost:8000"}}); err != nil {
		t.Fatalf("NewMfaSettings(localhost) error = %v", err)
	}
	for name, m := range map[string]*conf.Security_Mfa{
		"localhost for a real rp": {RpId: "example.com", RpOrigins: "http://localhost:8000"},
		"unknown require":         {Require: "yes"},
		"issuer with colon":       {Issuer: "a:b"},
		"issuer too long":         {Issuer: strings.Repeat("x", mfaMaxIssuerLen+1)},
		"origins without rp":      {RpOrigins: "https://ops.example.com"},
		"rp without origins":      {RpId: "example.com"},
		"rp with scheme":          {RpId: "https://example.com", RpOrigins: "https://example.com"},
		"plain http origin":       {RpId: "example.com", RpOrigins: "http://ops.example.com"},
		"origin of other site":    {RpId: "example.com", RpOrigins: "https://example.com.evil.test"},
		"origin suffix trick":     {RpId: "example.com", RpOrigins: "https://notexample.com"},
		"origin with path":        {RpId: "example.com", RpOrigins: "https://example.com/app"},
		"origin with userinfo":    {RpId: "example.com", RpOrigins: "https://u@example.com"},
	} {
		if _, err := NewMfaSettings(&conf.Security{Mfa: m}); err == nil {
			t.Errorf("NewMfaSettings(%s) accepted an invalid config", name)
		}
	}
}

// TestMfaLogin_Totp 开启动态口令后的登录：第一步不签发令牌、不落登录日志；第二步验证码正确才签发，
// 同一验证码与同一票据都不能用第二次。
func TestMfaLogin_Totp(t *testing.T) {
	f := newMfaFixture(t, "")
	ctx := context.Background()
	u := seedLoginUser(t, f.users, "alice", StatusEnabled)
	codes := f.enableTotp(t, u.ID, "")
	if len(codes) != mfaRecoveryCodes {
		t.Fatalf("first factor issued %d recovery codes, want %d", len(codes), mfaRecoveryCodes)
	}

	pending := f.login(t, "alice")
	if !slices.Equal(pending.Methods, []string{MfaMethodTotp, MfaMethodRecovery}) {
		t.Fatalf("methods = %v", pending.Methods)
	}
	if len(f.refresh.tokens) != 0 || len(f.logs.entries) != 0 {
		t.Fatalf("first step issued tokens or wrote login logs: tokens=%d logs=%v", len(f.refresh.tokens), f.results())
	}

	if _, _, _, err := f.mfa.CompleteLogin(ctx, pending.Token, "000000", "", "10.0.0.1", "ua"); !errors.Is(err, ErrMfaCodeInvalid) {
		t.Fatalf("CompleteLogin(wrong code) error = %v, want ErrMfaCodeInvalid", err)
	}
	code := f.code(t, u.ID)
	user, pair, left, err := f.mfa.CompleteLogin(ctx, pending.Token, code, "", "10.0.0.1", "ua")
	if err != nil {
		t.Fatalf("CompleteLogin() error = %v", err)
	}
	if user.ID != u.ID || user.Password != "" || !user.MfaEnabled || pair.AccessToken == "" || pair.RefreshToken == "" || left != -1 {
		t.Fatalf("CompleteLogin() = user %+v left %d", user, left)
	}
	if got := f.results(); !slices.Equal(got, []int32{LoginResultMfaFailed, LoginResultSuccess}) {
		t.Fatalf("login log results = %v", got)
	}
	// 票据已核销：同一张票据换不出第二组令牌。
	if _, _, _, err := f.mfa.CompleteLogin(ctx, pending.Token, code, "", "", ""); !errors.Is(err, ErrMfaChallengeInvalid) {
		t.Fatalf("CompleteLogin(reused token) error = %v, want ErrMfaChallengeInvalid", err)
	}
	// 同一个验证码在新的登录里也不能再用（时间步已被消耗）。
	second := f.login(t, "alice")
	if _, _, _, err := f.mfa.CompleteLogin(ctx, second.Token, code, "", "", ""); !errors.Is(err, ErrMfaCodeInvalid) {
		t.Fatalf("CompleteLogin(replayed code) error = %v, want ErrMfaCodeInvalid", err)
	}
	f.tick()
	if _, _, _, err := f.mfa.CompleteLogin(ctx, second.Token, f.code(t, u.ID), "", "", ""); err != nil {
		t.Fatalf("CompleteLogin(next step) error = %v", err)
	}
}

// TestMfaLogin_RecoveryCode 恢复码登录：每个只能用一次，返回剩余个数。
func TestMfaLogin_RecoveryCode(t *testing.T) {
	f := newMfaFixture(t, "")
	ctx := context.Background()
	u := seedLoginUser(t, f.users, "alice", StatusEnabled)
	codes := f.enableTotp(t, u.ID, "")

	pending := f.login(t, "alice")
	_, _, left, err := f.mfa.CompleteLogin(ctx, pending.Token, strings.ToUpper(codes[0]), "", "", "")
	if err != nil || left != mfaRecoveryCodes-1 {
		t.Fatalf("CompleteLogin(recovery) = left %d, err %v", left, err)
	}
	pending = f.login(t, "alice")
	if _, _, _, err := f.mfa.CompleteLogin(ctx, pending.Token, codes[0], "", "", ""); !errors.Is(err, ErrMfaCodeInvalid) {
		t.Fatalf("CompleteLogin(used recovery code) error = %v, want ErrMfaCodeInvalid", err)
	}
}

// TestMfaLogin_AttemptsAndLockout 一张票据至多试 mfaMaxAttempts 次；失败累计到阈值后该用户的二次验证被锁定，
// 锁定期内换新票据、给对的验证码也不放行，且每轮锁定只落一条「被锁定」的登录日志。
func TestMfaLogin_AttemptsAndLockout(t *testing.T) {
	f := newMfaFixture(t, "")
	ctx := context.Background()
	u := seedLoginUser(t, f.users, "alice", StatusEnabled)
	f.enableTotp(t, u.ID, "")

	pending := f.login(t, "alice")
	for i := range mfaMaxAttempts {
		if _, _, _, err := f.mfa.CompleteLogin(ctx, pending.Token, "000000", "", "", ""); !errors.Is(err, ErrMfaCodeInvalid) {
			t.Fatalf("attempt %d error = %v, want ErrMfaCodeInvalid", i+1, err)
		}
	}
	// 票据的次数用尽：哪怕验证码正确也作废。
	if _, _, _, err := f.mfa.CompleteLogin(ctx, pending.Token, f.code(t, u.ID), "", "", ""); !errors.Is(err, ErrMfaChallengeInvalid) {
		t.Fatalf("exhausted token error = %v, want ErrMfaChallengeInvalid", err)
	}
	// 五次失败已触发锁定：新票据 + 正确验证码仍被拒。
	fresh := f.login(t, "alice")
	for range 2 {
		if _, _, _, err := f.mfa.CompleteLogin(ctx, fresh.Token, f.code(t, u.ID), "", "", ""); !errors.Is(err, ErrLoginThrottled) {
			t.Fatalf("locked user error = %v, want ErrLoginThrottled", err)
		}
	}
	throttled := 0
	for _, r := range f.results() {
		if r == LoginResultThrottled {
			throttled++
		}
	}
	if throttled != 1 {
		t.Fatalf("throttled login logs = %d, want 1 per lockout", throttled)
	}
	if len(f.refresh.tokens) != 0 {
		t.Fatal("tokens were issued while locked")
	}
	// 登录后的管理前验证共用同一个计数：锁定期内同样被拒。
	if _, _, err := f.mfa.Verify(ctx, u.ID, f.code(t, u.ID), "", ""); !errors.Is(err, ErrLoginThrottled) {
		t.Fatalf("Verify() while locked error = %v, want ErrLoginThrottled", err)
	}
}

// TestMfaLogin_TokenInvalidation 票据在这些情况下作废：过期、第一步之后口令被改过、账号被停用、账号被删除。
func TestMfaLogin_TokenInvalidation(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		mutate func(f *mfaFixture, u *User)
		want   *errors.Error
	}{
		"expired":          {func(f *mfaFixture, _ *User) { f.clock = f.clock.Add(mfaLoginTTL + time.Second) }, ErrMfaChallengeInvalid},
		"password changed": {func(_ *mfaFixture, u *User) { u.Password += "x" }, ErrMfaChallengeInvalid},
		"account disabled": {func(_ *mfaFixture, u *User) { u.Status = StatusDisabled }, ErrAccountDisabled},
		"account deleted":  {func(f *mfaFixture, u *User) { delete(f.users.users, u.ID) }, ErrMfaChallengeInvalid},
	} {
		t.Run(name, func(t *testing.T) {
			f := newMfaFixture(t, "")
			u := seedLoginUser(t, f.users, "alice", StatusEnabled)
			f.enableTotp(t, u.ID, "")
			pending := f.login(t, "alice")
			tc.mutate(f, u)
			code := "000000"
			if _, ok := f.users.users[u.ID]; ok {
				code = f.code(t, u.ID)
			}
			if _, _, _, err := f.mfa.CompleteLogin(ctx, pending.Token, code, "", "", ""); !errors.Is(err, tc.want) {
				t.Fatalf("CompleteLogin() error = %v, want %v", err, tc.want)
			}
			if len(f.refresh.tokens) != 0 {
				t.Fatal("tokens were issued for an invalidated challenge")
			}
		})
	}
	// 完全不认识的票据。
	f := newMfaFixture(t, "")
	if _, _, _, err := f.mfa.CompleteLogin(ctx, "no-such-token", "123456", "", "", ""); !errors.Is(err, ErrMfaChallengeInvalid) {
		t.Fatalf("CompleteLogin(unknown token) error = %v, want ErrMfaChallengeInvalid", err)
	}
	if _, err := f.mfa.StartLoginPasskey(ctx, "no-such-token"); !errors.Is(err, ErrMfaChallengeInvalid) {
		t.Fatalf("StartLoginPasskey(unknown token) error = %v, want ErrMfaChallengeInvalid", err)
	}
}

// TestMfaLogin_Passkey 通行密钥作第二步：必须先凭票据取断言选项（仪式状态存在票据上），别的用途的票据不能顶替。
func TestMfaLogin_Passkey(t *testing.T) {
	f := newMfaFixture(t, "")
	ctx := context.Background()
	u := seedLoginUser(t, f.users, "alice", StatusEnabled)
	challenge, _, err := f.mfa.StartPasskey(ctx, u.ID, "")
	if err != nil {
		t.Fatalf("StartPasskey() error = %v", err)
	}
	passkey, codes, err := f.mfa.ConfirmPasskey(ctx, u.ID, challenge, "ok:cred-1", " YubiKey ")
	if err != nil || passkey.Name != "YubiKey" || len(codes) != mfaRecoveryCodes {
		t.Fatalf("ConfirmPasskey() = %+v, %d codes, err %v", passkey, len(codes), err)
	}
	// 登记用的 challenge 一次性。
	if _, _, err := f.mfa.ConfirmPasskey(ctx, u.ID, challenge, "ok:cred-2", "again"); !errors.Is(err, ErrMfaStateInvalid) {
		t.Fatalf("ConfirmPasskey(reused challenge) error = %v, want ErrMfaStateInvalid", err)
	}

	pending := f.login(t, "alice")
	if !slices.Equal(pending.Methods, []string{MfaMethodPasskey, MfaMethodRecovery}) {
		t.Fatalf("methods = %v", pending.Methods)
	}
	// 没有发起断言就提交：没有仪式状态，拒绝。
	if _, _, _, err := f.mfa.CompleteLogin(ctx, pending.Token, "", "ok:cred-1", "", ""); !errors.Is(err, ErrMfaCodeInvalid) {
		t.Fatalf("CompleteLogin(no ceremony) error = %v, want ErrMfaCodeInvalid", err)
	}
	if _, err := f.mfa.StartLoginPasskey(ctx, pending.Token); err != nil {
		t.Fatalf("StartLoginPasskey() error = %v", err)
	}
	if _, _, _, err := f.mfa.CompleteLogin(ctx, pending.Token, "", "bad", "", ""); !errors.Is(err, ErrMfaCodeInvalid) {
		t.Fatalf("CompleteLogin(bad assertion) error = %v, want ErrMfaCodeInvalid", err)
	}
	user, pair, _, err := f.mfa.CompleteLogin(ctx, pending.Token, "", "ok:cred-1", "", "")
	if err != nil || user.ID != u.ID || pair.AccessToken == "" {
		t.Fatalf("CompleteLogin(passkey) = %v, err %v", user, err)
	}
	if got := f.store.passkeys[u.ID][0]; got.LastUsedTime == nil || string(got.Data) != `{"signCount":1}` {
		t.Fatalf("passkey was not written back after the assertion: %+v", got)
	}
	// 登录票据不能当管理票据用，登记 challenge 也不能当登录票据用。
	other := f.login(t, "alice")
	if err := f.mfa.RemovePasskey(ctx, u.ID, passkey.ID, other.Token); !errors.Is(err, ErrMfaVerificationRequired) {
		t.Fatalf("RemovePasskey(login token as ticket) error = %v, want ErrMfaVerificationRequired", err)
	}
	// 部署撤掉 WebAuthn 站点之后：通行密钥不再列为可用方式，恢复码仍可登录。
	f.passkeys.available = false
	if p := f.login(t, "alice"); !slices.Equal(p.Methods, []string{MfaMethodRecovery}) {
		t.Fatalf("methods without webauthn site = %v", p.Methods)
	}
}

// TestMfaManage_TicketRequired 账号已有验证方式之后，增加 / 移除 / 重新生成都要管理票据；票据只对本人、在有效期内有效。
func TestMfaManage_TicketRequired(t *testing.T) {
	f := newMfaFixture(t, "")
	ctx := context.Background()
	alice := seedLoginUser(t, f.users, "alice", StatusEnabled)
	bob := seedLoginUser(t, f.users, "bob", StatusEnabled)
	f.enableTotp(t, alice.ID, "")
	f.enableTotp(t, bob.ID, "")

	for name, call := range map[string]func(ticket string) error{
		"RemoveTotp":              func(ticket string) error { return f.mfa.RemoveTotp(ctx, alice.ID, ticket) },
		"RemovePasskey":           func(ticket string) error { return f.mfa.RemovePasskey(ctx, alice.ID, "x", ticket) },
		"StartPasskey":            func(ticket string) error { _, _, err := f.mfa.StartPasskey(ctx, alice.ID, ticket); return err },
		"RegenerateRecoveryCodes": func(ticket string) error { _, err := f.mfa.RegenerateRecoveryCodes(ctx, alice.ID, ticket); return err },
	} {
		for _, ticket := range []string{"", "forged"} {
			if err := call(ticket); !errors.Is(err, ErrMfaVerificationRequired) {
				t.Errorf("%s(ticket=%q) error = %v, want ErrMfaVerificationRequired", name, ticket, err)
			}
		}
	}

	if _, _, err := f.mfa.Verify(ctx, alice.ID, "000000", "", ""); !errors.Is(err, ErrMfaCodeInvalid) {
		t.Fatalf("Verify(wrong code) error = %v, want ErrMfaCodeInvalid", err)
	}
	ticket, ttl, err := f.mfa.Verify(ctx, alice.ID, f.code(t, alice.ID), "", "")
	if err != nil || ticket == "" || ttl != mfaTicketTTL {
		t.Fatalf("Verify() = %q, %v, %v", ticket, ttl, err)
	}
	// 别人的票据不能用在自己身上。
	if err := f.mfa.RemoveTotp(ctx, bob.ID, ticket); !errors.Is(err, ErrMfaVerificationRequired) {
		t.Fatalf("RemoveTotp(other user's ticket) error = %v, want ErrMfaVerificationRequired", err)
	}
	// 有效期内可多次使用：重新生成恢复码、再登记一个通行密钥。
	codes, err := f.mfa.RegenerateRecoveryCodes(ctx, alice.ID, ticket)
	if err != nil || len(codes) != mfaRecoveryCodes {
		t.Fatalf("RegenerateRecoveryCodes() = %d codes, err %v", len(codes), err)
	}
	challenge, _, err := f.mfa.StartPasskey(ctx, alice.ID, ticket)
	if err != nil {
		t.Fatalf("StartPasskey() error = %v", err)
	}
	if _, issued, err := f.mfa.ConfirmPasskey(ctx, alice.ID, challenge, "ok:cred-a", "key"); err != nil || issued != nil {
		t.Fatalf("ConfirmPasskey(second factor) issued %d codes, err %v; want no new codes", len(issued), err)
	}
	// 已开启动态口令时不能再发起绑定。
	if _, _, err := f.mfa.StartTotp(ctx, alice.ID, ticket); !errors.Is(err, ErrMfaStateInvalid) {
		t.Fatalf("StartTotp(already enabled) error = %v, want ErrMfaStateInvalid", err)
	}
	// 过期后失效。
	f.clock = f.clock.Add(mfaTicketTTL + time.Second)
	if err := f.mfa.RemoveTotp(ctx, alice.ID, ticket); !errors.Is(err, ErrMfaVerificationRequired) {
		t.Fatalf("RemoveTotp(expired ticket) error = %v, want ErrMfaVerificationRequired", err)
	}
	// 用通行密钥换票据，移除动态口令（还剩通行密钥：恢复码保留）；再移除通行密钥（最后一种：恢复码清空）。
	verify, _, err := f.mfa.StartVerification(ctx, alice.ID)
	if err != nil {
		t.Fatalf("StartVerification() error = %v", err)
	}
	if _, _, err := f.mfa.Verify(ctx, bob.ID, "", verify, "ok:cred-a"); !errors.Is(err, ErrMfaCodeInvalid) {
		t.Fatalf("Verify(other user's challenge) error = %v, want ErrMfaCodeInvalid", err)
	}
	ticket, _, err = f.mfa.Verify(ctx, alice.ID, "", verify, "ok:cred-a")
	if err != nil {
		t.Fatalf("Verify(passkey) error = %v", err)
	}
	if _, _, err := f.mfa.Verify(ctx, alice.ID, "", verify, "ok:cred-a"); !errors.Is(err, ErrMfaCodeInvalid) {
		t.Fatalf("Verify(reused challenge) error = %v, want ErrMfaCodeInvalid", err)
	}
	if err := f.mfa.RemoveTotp(ctx, alice.ID, ticket); err != nil {
		t.Fatalf("RemoveTotp() error = %v", err)
	}
	if sum, _ := f.store.MfaSummary(ctx, alice.ID); !sum.Enabled() || sum.RecoveryLeft != mfaRecoveryCodes {
		t.Fatalf("after removing totp: %+v, want still enabled with recovery codes", sum)
	}
	if err := f.mfa.RemovePasskey(ctx, alice.ID, f.store.passkeys[alice.ID][0].ID, ticket); err != nil {
		t.Fatalf("RemovePasskey() error = %v", err)
	}
	if sum, _ := f.store.MfaSummary(ctx, alice.ID); sum.Enabled() || sum.RecoveryLeft != 0 {
		t.Fatalf("after removing the last factor: %+v, want disabled without recovery codes", sum)
	}
	// 关闭之后登录回到一步。
	if _, pair, err := f.auth.Login(ctx, "alice", "plain-secret", "", ""); err != nil || pair == nil {
		t.Fatalf("Login() after disabling mfa error = %v", err)
	}
	if _, _, err := f.mfa.Verify(ctx, alice.ID, "000000", "", ""); !errors.Is(err, ErrMfaStateInvalid) {
		t.Fatalf("Verify() without mfa error = %v, want ErrMfaStateInvalid", err)
	}
}

// TestMfaManage_PendingEnrollmentCannotBypassTicket 账号还没有验证方式时发起的登记不需要票据；一旦别的验证方式先生效，
// 那些没完成的登记必须作废——否则拿到会话的人可以用它们绕过票据给账号加上自己的验证方式。
func TestMfaManage_PendingEnrollmentCannotBypassTicket(t *testing.T) {
	f := newMfaFixture(t, "")
	ctx := context.Background()
	u := seedLoginUser(t, f.users, "alice", StatusEnabled)

	// 攻击者（持有会话）先发起通行密钥登记与动态口令绑定，都不确认。
	stale, _, err := f.mfa.StartPasskey(ctx, u.ID, "")
	if err != nil {
		t.Fatalf("StartPasskey() error = %v", err)
	}
	if _, _, err := f.mfa.StartTotp(ctx, u.ID, ""); err != nil {
		t.Fatalf("StartTotp() error = %v", err)
	}
	attackerCode := f.code(t, u.ID)
	// 正主登记了自己的通行密钥（第一种验证方式）。
	mine, _, err := f.mfa.StartPasskey(ctx, u.ID, "")
	if err != nil {
		t.Fatalf("StartPasskey() error = %v", err)
	}
	if _, _, err := f.mfa.ConfirmPasskey(ctx, u.ID, mine, "ok:owner", "mine"); err != nil {
		t.Fatalf("ConfirmPasskey() error = %v", err)
	}
	if _, _, err := f.mfa.ConfirmPasskey(ctx, u.ID, stale, "ok:attacker", "evil"); !errors.Is(err, ErrMfaStateInvalid) {
		t.Fatalf("ConfirmPasskey(stale challenge) error = %v, want ErrMfaStateInvalid", err)
	}
	if _, err := f.mfa.ConfirmTotp(ctx, u.ID, attackerCode); !errors.Is(err, ErrMfaStateInvalid) {
		t.Fatalf("ConfirmTotp(stale pending secret) error = %v, want ErrMfaStateInvalid", err)
	}
	if n := len(f.store.passkeys[u.ID]); n != 1 {
		t.Fatalf("passkeys = %d, want only the owner's", n)
	}
}

// TestMfaManage_FirstFactorRaceCannotBypassTicket 「账号还没有验证方式，所以不需要票据」是事务外的快照：判定之后、
// 写入之前，正主的第一种验证方式刚好生效——这时没有票据的发起绑定 / 发起登记 / 移除都必须被拒绝，否则拿到会话的人
// 可以借这个窗口给账号加上自己的验证方式，或把正主刚开启的删掉。
func TestMfaManage_FirstFactorRaceCannotBypassTicket(t *testing.T) {
	ctx := context.Background()
	for name, attack := range map[string]func(f *mfaFixture, userID string) error{
		"SavePendingTotp":  func(f *mfaFixture, userID string) error { _, _, err := f.mfa.StartTotp(ctx, userID, ""); return err },
		"SaveRegistration": func(f *mfaFixture, userID string) error { _, _, err := f.mfa.StartPasskey(ctx, userID, ""); return err },
		"RemoveTotp":       func(f *mfaFixture, userID string) error { return f.mfa.RemoveTotp(ctx, userID, "") },
		"RemovePasskey":    func(f *mfaFixture, userID string) error { return f.mfa.RemovePasskey(ctx, userID, "0-owner", "") },
	} {
		t.Run(name, func(t *testing.T) {
			f := newMfaFixture(t, "")
			u := seedLoginUser(t, f.users, "alice", StatusEnabled)
			f.store.before[name] = func() {
				// 正主的通行密钥在攻击者的判定与写入之间生效。
				if _, err := f.store.AddPasskey(ctx, &Passkey{ID: "0-owner", UserID: u.ID, CredentialID: []byte("owner")}, mfaMaxPasskeys, nil); err != nil {
					t.Errorf("owner AddPasskey() error = %v", err)
				}
			}
			if err := attack(f, u.ID); !errors.Is(err, ErrMfaVerificationRequired) {
				t.Fatalf("%s racing with the first factor: error = %v, want ErrMfaVerificationRequired", name, err)
			}
			sum, _ := f.store.MfaSummary(ctx, u.ID)
			if sum.Passkeys != 1 || sum.TotpTime != nil || f.store.totp[u.ID] != nil {
				t.Fatalf("state after the rejected write = %+v (pending totp %v), want only the owner's passkey", sum, f.store.totp[u.ID])
			}
			for _, c := range f.store.challenges {
				if c.Purpose == MfaPurposeRegister {
					t.Fatal("a registration challenge was stored without a ticket on an account with mfa")
				}
			}
		})
	}
}

// TestMfaManage_Limits 通行密钥数量上限、名字校验、没有主密钥 / 没有站点配置时的口径。
func TestMfaManage_Limits(t *testing.T) {
	f := newMfaFixture(t, "")
	ctx := context.Background()
	u := seedLoginUser(t, f.users, "alice", StatusEnabled)
	for _, name := range []string{"", "   ", strings.Repeat("名", mfaMaxNameLen+1)} {
		challenge, _, err := f.mfa.StartPasskey(ctx, u.ID, "")
		if err != nil {
			t.Fatalf("StartPasskey() error = %v", err)
		}
		if _, _, err := f.mfa.ConfirmPasskey(ctx, u.ID, challenge, "ok:x", name); !errors.Is(err, ErrMfaStateInvalid) {
			t.Fatalf("ConfirmPasskey(name=%q) error = %v, want ErrMfaStateInvalid", name, err)
		}
	}
	for i := range mfaMaxPasskeys {
		f.store.passkeys[u.ID] = append(f.store.passkeys[u.ID], &Passkey{ID: "p" + string(rune('a'+i)), UserID: u.ID, CredentialID: []byte{byte(i)}})
	}
	f.store.challenges = map[string]*challengeRow{}
	ticket, err := f.mfa.issue(ctx, u.ID, MfaPurposeTicket, nil, mfaTicketTTL)
	if err != nil {
		t.Fatalf("issue() error = %v", err)
	}
	if _, _, err := f.mfa.StartPasskey(ctx, u.ID, ticket); !errors.Is(err, ErrMfaStateInvalid) {
		t.Fatalf("StartPasskey(at limit) error = %v, want ErrMfaStateInvalid", err)
	}

	f.passkeys.available = false
	if _, _, err := f.mfa.StartPasskey(ctx, u.ID, ticket); !errors.Is(err, ErrMfaUnavailable) {
		t.Fatalf("StartPasskey(no site) error = %v, want ErrMfaUnavailable", err)
	}
	if _, _, err := f.mfa.StartVerification(ctx, u.ID); !errors.Is(err, ErrMfaUnavailable) {
		t.Fatalf("StartVerification(no site) error = %v, want ErrMfaUnavailable", err)
	}
	f.mfa.d.Box, _ = secretbox.New("")
	if _, _, err := f.mfa.StartTotp(ctx, u.ID, ticket); !errors.Is(err, ErrMfaUnavailable) {
		t.Fatalf("StartTotp(no master key) error = %v, want ErrMfaUnavailable", err)
	}
	st, err := f.mfa.Status(ctx, u.ID)
	if err != nil || st.TotpAvailable || st.PasskeyAvailable || len(st.Passkeys) != mfaMaxPasskeys {
		t.Fatalf("Status() = %+v, err %v", st, err)
	}
}

// TestMfaReset 管理员重置：清空验证方式与恢复码、吊销会话、解除锁定；之后登录回到一步。
func TestMfaReset(t *testing.T) {
	f := newMfaFixture(t, "")
	ctx := context.Background()
	u := seedLoginUser(t, f.users, "alice", StatusEnabled)
	f.enableTotp(t, u.ID, "")
	pending := f.login(t, "alice")
	for range mfaMaxFailures {
		_, _, _, _ = f.mfa.CompleteLogin(ctx, pending.Token, "000000", "", "", "")
	}
	if err := f.mfa.Reset(ctx, u.ID); err != nil {
		t.Fatalf("Reset() error = %v", err)
	}
	if sum, _ := f.store.MfaSummary(ctx, u.ID); sum.Enabled() || sum.RecoveryLeft != 0 || len(f.store.challenges) != 0 {
		t.Fatalf("after reset: %+v, challenges %d", sum, len(f.store.challenges))
	}
	if !slices.Contains(f.refresh.deleted, u.ID) {
		t.Fatal("Reset() did not revoke the user's sessions")
	}
	if blocked, _, _ := f.throttle.Locked(ctx, []string{mfaThrottleKey(u.ID)}); blocked {
		t.Fatal("Reset() left the user locked out")
	}
	if _, pair, err := f.auth.Login(ctx, "alice", "plain-secret", "", ""); err != nil || pair == nil {
		t.Fatalf("Login() after reset error = %v", err)
	}
	if err := f.mfa.Reset(ctx, "missing"); !errors.Is(err, ErrUserNotFound) {
		t.Fatalf("Reset(unknown user) error = %v, want ErrUserNotFound", err)
	}
	enabled, err := f.mfa.EnabledUsers(ctx, []string{u.ID})
	if err != nil || enabled[u.ID] {
		t.Fatalf("EnabledUsers() = %v, err %v", enabled, err)
	}
}

// TestMfaGate_Required 强制范围：off 不拦也不读库；admin 只拦没开启的超管；all 拦所有没开启的；开启后立即放行。
func TestMfaGate_Required(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		require              string
		wantAdmin, wantPlain bool
	}{{"off", false, false}, {"admin", true, false}, {"all", true, true}} {
		f := newMfaFixture(t, tc.require)
		admin := seedLoginUser(t, f.users, "root", StatusEnabled)
		admin.IsAdmin = true
		plain := seedLoginUser(t, f.users, "alice", StatusEnabled)
		gate := f.auth.mfa
		for u, want := range map[*User]bool{admin: tc.wantAdmin, plain: tc.wantPlain} {
			got, err := gate.Required(ctx, u.ID)
			if err != nil || got != want {
				t.Errorf("require=%s Required(%s) = %v, %v; want %v", tc.require, u.Username, got, err, want)
			}
			// 登录应答与「当前登录者」里的提示位与拦截同口径。
			logged, _, err := f.auth.Login(ctx, u.Username, "plain-secret", "", "")
			if err != nil || logged.MfaEnrollmentRequired != want {
				t.Errorf("require=%s Login(%s).MfaEnrollmentRequired = %v, err %v; want %v", tc.require, u.Username, logged, err, want)
			}
			profile, _, err := f.auth.Profile(ctx, u.ID)
			if err != nil || profile.MfaEnrollmentRequired != want || profile.MfaEnabled {
				t.Errorf("require=%s Profile(%s) = %+v, err %v", tc.require, u.Username, profile, err)
			}
		}
		f.enableTotp(t, admin.ID, "")
		if got, err := gate.Required(ctx, admin.ID); err != nil || got {
			t.Errorf("require=%s Required(admin with mfa) = %v, %v; want false", tc.require, got, err)
		}
		if profile, _, _ := f.auth.Profile(ctx, admin.ID); !profile.MfaEnabled || profile.MfaEnrollmentRequired {
			t.Errorf("require=%s Profile(admin with mfa) = %+v", tc.require, profile)
		}
	}
	var none *MfaGate
	if none.Enforced() {
		t.Error("nil gate reports Enforced")
	}
	if got, err := none.Required(ctx, "u"); got || err != nil {
		t.Errorf("nil gate Required() = %v, %v", got, err)
	}
}

// TestMfaGate_MachineAccountExempt 机器账号（User.Machine，种子迁移写入）不适用强制开启：
// 即使 require=all，门槛与登录 / Profile 的提示位都放行——它没有可失窃的第二因子（builtin_agent 这类账号
// 的口令列不是合法哈希，不能交互登录）。
func TestMfaGate_MachineAccountExempt(t *testing.T) {
	ctx := context.Background()
	f := newMfaFixture(t, "all")
	bot := seedLoginUser(t, f.users, "builtin_agent", StatusEnabled)
	bot.Machine = true
	gate := f.auth.mfa
	if got, err := gate.Required(ctx, bot.ID); err != nil || got {
		t.Errorf("Required(machine) = %v, %v; want false", got, err)
	}
	logged, _, err := f.auth.Login(ctx, "builtin_agent", "plain-secret", "", "")
	if err != nil || logged.MfaEnrollmentRequired {
		t.Errorf("Login(machine).MfaEnrollmentRequired = %v, err %v; want false", logged.MfaEnrollmentRequired, err)
	}
	profile, _, err := f.auth.Profile(ctx, bot.ID)
	if err != nil || profile.MfaEnrollmentRequired {
		t.Errorf("Profile(machine).MfaEnrollmentRequired = %v, err %v; want false", profile.MfaEnrollmentRequired, err)
	}
}

// TestMfaLogin_ExternalSignIn 外部身份源确认过身份的登录（loginResolved）同样进入第二步。
func TestMfaLogin_ExternalSignIn(t *testing.T) {
	f := newMfaFixture(t, "")
	ctx := context.Background()
	u := seedLoginUser(t, f.users, "alice", StatusEnabled)
	f.enableTotp(t, u.ID, "")
	user, pair, err := f.auth.loginResolved(ctx, u.ID, "10.0.0.1", "ua")
	pending, ok := AsMfaRequired(err)
	if !ok || user != nil || pair != nil {
		t.Fatalf("loginResolved() = (%v, %v, %v), want *MfaRequired", user, pair, err)
	}
	if _, _, _, err := f.mfa.CompleteLogin(ctx, pending.Token, f.code(t, u.ID), "", "", ""); err != nil {
		t.Fatalf("CompleteLogin() error = %v", err)
	}
}
