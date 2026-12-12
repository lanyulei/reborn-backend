package testfake

// 二次验证的替身：语义对齐 data/system 的 mfaRepo 与登录失败计数存储，供 server 层端到端测试装配真实的 MfaUsecase。
// biz 包自己的单测用的是包内同语义的替身（包内测试不能反向依赖本包）；本文件由那份替身改名而来，两处改动要一起改。

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"

	"github.com/go-kratos/kratos/v3/errors"
)

// 编译期断言锁住 biz 契约。
var (
	_ biz.MfaFactorRepo      = (*MfaStore)(nil)
	_ biz.MfaChallengeRepo   = (*MfaStore)(nil)
	_ biz.LoginThrottleStore = (*MfaThrottle)(nil)
	_ biz.PasskeyEngine      = (*MfaPasskeys)(nil)
)

// MfaStore 二次验证仓储的内存实现，语义对齐 data 层契约（先计数后校验、一次性核销、第一种验证方式生成恢复码、
// 最后一种删除后清空）。now 可由测试拨动，用来让票据过期。
type MfaStore struct {
	mu sync.Mutex
	// Now 测试可拨动的时钟（票据过期按它算）。
	Now        func() time.Time
	totp       map[string]*biz.MfaTotp
	lastStep   map[string]int64
	passkeys   map[string][]*biz.Passkey
	recovery   map[string]map[string]bool // userID → hash → used
	challenges map[string]*challengeRow
	// before 测试钩子：在指定方法取锁之前调用（模拟「事务外的判定」与写入之间插进来的并发请求）。
	before map[string]func()
}

// interleave 调用并摘掉 op 的钩子（只触发一次）。
func (s *MfaStore) interleave(op string) {
	s.mu.Lock()
	hook := s.before[op]
	delete(s.before, op)
	s.mu.Unlock()
	if hook != nil {
		hook()
	}
}

type challengeRow struct {
	biz.MfaChallenge
	attempts int
	expire   time.Time
}

func NewMfaStore() *MfaStore {
	return &MfaStore{
		Now: time.Now, totp: map[string]*biz.MfaTotp{}, lastStep: map[string]int64{}, passkeys: map[string][]*biz.Passkey{},
		recovery: map[string]map[string]bool{}, challenges: map[string]*challengeRow{}, before: map[string]func(){},
	}
}

func (s *MfaStore) enabled(userID string) bool {
	t := s.totp[userID]
	return (t != nil && t.ConfirmTime != nil) || len(s.passkeys[userID]) > 0
}

func (s *MfaStore) MfaSummary(_ context.Context, userID string) (*biz.MfaSummary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sum := &biz.MfaSummary{Passkeys: len(s.passkeys[userID])}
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

func (s *MfaStore) HasMfa(_ context.Context, userID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.enabled(userID), nil
}

func (s *MfaStore) MfaEnabledUsers(_ context.Context, userIDs []string) (map[string]bool, error) {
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

func (s *MfaStore) GetTotp(_ context.Context, userID string) (*biz.MfaTotp, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.totp[userID]
	if !ok {
		return nil, biz.ErrMfaTotpNotFound
	}
	cp := *t
	return &cp, nil
}

func (s *MfaStore) SavePendingTotp(_ context.Context, userID string, secret []byte, ticketed bool) error {
	s.interleave("SavePendingTotp")
	s.mu.Lock()
	defer s.mu.Unlock()
	if !ticketed && s.enabled(userID) {
		return biz.ErrMfaVerificationRequired
	}
	if t := s.totp[userID]; t != nil && t.ConfirmTime != nil {
		return biz.ErrMfaStateInvalid
	}
	s.totp[userID] = &biz.MfaTotp{UserID: userID, Secret: secret, CreateTime: s.Now()}
	s.lastStep[userID] = 0
	return nil
}

func (s *MfaStore) setRecovery(userID string, hashes [][]byte) {
	codes := map[string]bool{}
	for _, h := range hashes {
		codes[string(h)] = false
	}
	s.recovery[userID] = codes
}

func (s *MfaStore) dropChallenges(userID string, purpose int16) {
	for k, c := range s.challenges {
		if c.UserID == userID && (purpose == 0 || c.Purpose == purpose) {
			delete(s.challenges, k)
		}
	}
}

func (s *MfaStore) ActivateTotp(_ context.Context, userID string, step int64, hashes [][]byte) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.totp[userID]
	if t == nil || t.ConfirmTime != nil {
		return false, biz.ErrMfaStateInvalid
	}
	first := len(s.passkeys[userID]) == 0
	now := s.Now()
	t.ConfirmTime, s.lastStep[userID] = &now, step
	if first {
		s.setRecovery(userID, hashes)
		s.dropChallenges(userID, biz.MfaPurposeRegister)
	}
	return first, nil
}

func (s *MfaStore) UseTotpStep(_ context.Context, userID string, step int64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t := s.totp[userID]; t == nil || t.ConfirmTime == nil || s.lastStep[userID] >= step {
		return false, nil
	}
	s.lastStep[userID] = step
	return true, nil
}

func (s *MfaStore) lastFactorGone(userID string) {
	if !s.enabled(userID) {
		delete(s.recovery, userID)
		s.dropChallenges(userID, 0)
	}
}

func (s *MfaStore) RemoveTotp(_ context.Context, userID string, ticketed bool) error {
	s.interleave("RemoveTotp")
	s.mu.Lock()
	defer s.mu.Unlock()
	if !ticketed && s.enabled(userID) {
		return biz.ErrMfaVerificationRequired
	}
	delete(s.totp, userID)
	s.lastFactorGone(userID)
	return nil
}

func (s *MfaStore) ListPasskeys(_ context.Context, userID string) ([]*biz.Passkey, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.passkeys[userID]), nil
}

func (s *MfaStore) AddPasskey(_ context.Context, p *biz.Passkey, limit int, hashes [][]byte) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.passkeys[p.UserID]) >= limit {
		return false, biz.ErrMfaStateInvalid
	}
	for _, list := range s.passkeys {
		for _, other := range list {
			if bytes.Equal(other.CredentialID, p.CredentialID) {
				return false, biz.ErrMfaStateInvalid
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
		s.dropChallenges(p.UserID, biz.MfaPurposeRegister)
	}
	return first, nil
}

func (s *MfaStore) TouchPasskey(_ context.Context, id string, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, list := range s.passkeys {
		for _, p := range list {
			if p.ID == id {
				now := s.Now()
				p.Data, p.LastUsedTime = data, &now
			}
		}
	}
	return nil
}

func (s *MfaStore) RemovePasskey(_ context.Context, userID, id string, ticketed bool) error {
	s.interleave("RemovePasskey")
	s.mu.Lock()
	defer s.mu.Unlock()
	if !ticketed && s.enabled(userID) {
		return biz.ErrMfaVerificationRequired
	}
	s.passkeys[userID] = slices.DeleteFunc(s.passkeys[userID], func(p *biz.Passkey) bool { return p.ID == id })
	s.lastFactorGone(userID)
	return nil
}

func (s *MfaStore) UseRecoveryCode(_ context.Context, userID string, hash []byte) (bool, int, error) {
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

func (s *MfaStore) ReplaceRecoveryCodes(_ context.Context, userID string, hashes [][]byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.enabled(userID) {
		return biz.ErrMfaStateInvalid
	}
	s.setRecovery(userID, hashes)
	return nil
}

func (s *MfaStore) ResetMfa(_ context.Context, userID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.totp, userID)
	delete(s.passkeys, userID)
	delete(s.recovery, userID)
	s.dropChallenges(userID, 0)
	return nil
}

func (s *MfaStore) SaveChallenge(_ context.Context, c *biz.MfaChallenge, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.challenges[string(c.Hash)] = &challengeRow{MfaChallenge: *c, expire: s.Now().Add(ttl)}
	return nil
}

func (s *MfaStore) SaveRegistration(_ context.Context, c *biz.MfaChallenge, ttl time.Duration, ticketed bool) error {
	s.interleave("SaveRegistration")
	s.mu.Lock()
	defer s.mu.Unlock()
	if !ticketed && s.enabled(c.UserID) {
		return biz.ErrMfaVerificationRequired
	}
	s.challenges[string(c.Hash)] = &challengeRow{MfaChallenge: *c, expire: s.Now().Add(ttl)}
	return nil
}

// live 取未过期且用途相符的票据行。
func (s *MfaStore) live(hash []byte, purpose int16) *challengeRow {
	row := s.challenges[string(hash)]
	if row == nil || row.Purpose != purpose || !row.expire.After(s.Now()) {
		return nil
	}
	return row
}

func (s *MfaStore) GetChallenge(_ context.Context, hash []byte, purpose int16) (*biz.MfaChallenge, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.live(hash, purpose)
	if row == nil {
		return nil, biz.ErrMfaChallengeNotFound
	}
	cp := row.MfaChallenge
	return &cp, nil
}

func (s *MfaStore) ClaimChallenge(_ context.Context, hash []byte, purpose int16, maxAttempts int) (*biz.MfaChallenge, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.live(hash, purpose)
	if row == nil || row.attempts >= maxAttempts {
		return nil, biz.ErrMfaChallengeNotFound
	}
	row.attempts++
	cp := row.MfaChallenge
	return &cp, nil
}

func (s *MfaStore) SetChallengeSession(_ context.Context, hash []byte, purpose int16, session []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.live(hash, purpose)
	if row == nil {
		return biz.ErrMfaChallengeNotFound
	}
	row.Session = session
	return nil
}

func (s *MfaStore) ConsumeChallenge(_ context.Context, hash []byte, purpose int16) (*biz.MfaChallenge, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.live(hash, purpose)
	if row == nil {
		return nil, biz.ErrMfaChallengeNotFound
	}
	delete(s.challenges, string(hash))
	cp := row.MfaChallenge
	return &cp, nil
}

// MfaThrottle 失败计数共享存储的内存实现：达到阈值即锁定，直到 Clear 或测试手工解锁。
type MfaThrottle struct {
	mu       sync.Mutex
	failures map[string]int
	locked   map[string]bool
	logged   map[string]bool
}

func NewMfaThrottle() *MfaThrottle {
	return &MfaThrottle{failures: map[string]int{}, locked: map[string]bool{}, logged: map[string]bool{}}
}

func (s *MfaThrottle) Locked(_ context.Context, keys []string) (blocked, record bool, err error) {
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

func (s *MfaThrottle) Fail(_ context.Context, keys []string, limits []int, _, _ time.Duration) error {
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

func (s *MfaThrottle) Clear(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.failures, key)
	delete(s.locked, key)
	return nil
}

// MfaPasskeys 通行密钥协议的替身：断言 / 登记的「浏览器应答」是纯文本——"ok:<凭据 ID>" 通过，其余拒绝；
// session 原样回显，用来核对两步之间确实带回了发起时的状态。
type MfaPasskeys struct {
	// Site 部署是否配置了 WebAuthn 站点（测试可拨动）。
	Site     bool
	sessions int
}

func (p *MfaPasskeys) Available() bool { return p.Site }

func (p *MfaPasskeys) BeginRegistration(user biz.PasskeyUser, _ []*biz.Passkey) (options, session []byte, err error) {
	p.sessions++
	return []byte(`{"publicKey":{}}`), []byte(`"reg:` + user.ID + `"`), nil
}

func (p *MfaPasskeys) FinishRegistration(user biz.PasskeyUser, _ []*biz.Passkey, session, response []byte) (credentialID, data []byte, err error) {
	id, ok := strings.CutPrefix(string(response), "ok:")
	if !ok || string(session) != `"reg:`+user.ID+`"` {
		return nil, nil, errors.New(400, "REJECTED", "attestation rejected")
	}
	return []byte(id), []byte(`{"signCount":0}`), nil
}

func (p *MfaPasskeys) BeginAssertion(user biz.PasskeyUser, _ []*biz.Passkey) (options, session []byte, err error) {
	p.sessions++
	return []byte(`{"publicKey":{}}`), []byte(`"get:` + user.ID + `"`), nil
}

func (p *MfaPasskeys) FinishAssertion(user biz.PasskeyUser, passkeys []*biz.Passkey, session, response []byte) (string, []byte, error) {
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
