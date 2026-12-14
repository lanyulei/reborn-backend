package biz

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/deps"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// BillingTimezone 计费日所在的时区。阿里云、腾讯云国内站的账单按北京时间切日；「昨天」「本月」都按它算
// （时刻取数据库时钟，换算在 SQL 里做）。
const BillingTimezone = "Asia/Shanghai"

const (
	// maxBackfillMonths 新建账号时至多回溯的月数。
	maxBackfillMonths = 24
	// maxManualSyncDays 一次手动重拉至多的天数。
	maxManualSyncDays = 366
	// testTimeout 测试账号时一次云厂商调用的上界。
	testTimeout = 15 * time.Second
)

// AccountDeps 账单账号用例的依赖。
type AccountDeps struct {
	Accounts AccountRepo
	Sync     SyncRepo
	Bills    BillRepo
	Periods  PeriodRepo
	Box      SecretBox
	Sources  []BillSource
	Txs      txrun.Manager
	Log      *slog.Logger
}

// AccountUsecase 账单账号的管理、手动重拉与对账查询。
type AccountUsecase struct {
	d       AccountDeps
	sources map[string]BillSource
}

// NewAccountUsecase new an AccountUsecase.
func NewAccountUsecase(d AccountDeps) (*AccountUsecase, error) {
	if err := deps.Require("cost account usecase", map[string]any{
		"Accounts": d.Accounts, "Sync": d.Sync, "Bills": d.Bills, "Periods": d.Periods, "Box": d.Box, "Txs": d.Txs, "Log": d.Log,
	}); err != nil {
		return nil, err
	}
	return &AccountUsecase{d: d, sources: sourceMap(d.Sources)}, nil
}

func sourceMap(sources []BillSource) map[string]BillSource {
	m := make(map[string]BillSource, len(sources))
	for _, s := range sources {
		m[s.Provider()] = s
	}
	return m
}

// List 分页查询账号。
func (uc *AccountUsecase) List(ctx context.Context, filter AccountFilter, page, pageSize int64) ([]*Account, int64, error) {
	return uc.d.Accounts.List(ctx, filter, page, pageSize)
}

// Get 查询账号。
func (uc *AccountUsecase) Get(ctx context.Context, id string) (*Account, error) {
	return uc.d.Accounts.Get(ctx, id)
}

// normalize 整理并校验可编辑内容。
func (uc *AccountUsecase) normalize(a *Account) error {
	a.Name = strings.TrimSpace(a.Name)
	a.AccessKeyID = strings.TrimSpace(a.AccessKeyID)
	if a.Name == "" {
		return Detail(ErrInvalidArgument, "name is required")
	}
	switch a.Provider {
	case ProviderFile:
		if a.AccessKeyID != "" {
			return Detail(ErrInvalidArgument, "a file account has no access key")
		}
	default:
		if _, ok := uc.sources[a.Provider]; !ok {
			return Detail(ErrInvalidArgument, "unsupported provider %q", a.Provider)
		}
		if a.AccessKeyID == "" {
			return Detail(ErrInvalidArgument, "access key id is required")
		}
	}
	return nil
}

// Create 新建账号。按接口拉取的账号必须带密钥，并从 SyncFrom（缺省上个月 1 日，至多回溯 24 个月）起回填。
func (uc *AccountUsecase) Create(ctx context.Context, userID string, a *Account, secret string) (*Account, error) {
	if a.Currency == "" {
		a.Currency = DefaultCurrency
	}
	if err := uc.normalize(a); err != nil {
		return nil, err
	}
	yesterday, err := uc.d.Sync.Yesterday(ctx, BillingTimezone)
	if err != nil {
		return nil, err
	}
	today := yesterday.AddDate(0, 0, 1)
	if a.SyncFrom.IsZero() {
		a.SyncFrom = MonthStart(today).AddDate(0, -1, 0)
	}
	if a.SyncFrom.After(today) || a.SyncFrom.Before(MonthStart(today).AddDate(0, -maxBackfillMonths, 0)) {
		return nil, Detail(ErrInvalidArgument, "sync_from must be within the last %d months", maxBackfillMonths)
	}
	var sealed []byte
	if a.Syncable() {
		if secret == "" {
			return nil, ErrSecretRequired
		}
		if sealed, err = uc.d.Box.Seal(secret); err != nil {
			return nil, err
		}
	} else if secret != "" {
		return nil, Detail(ErrInvalidArgument, "a file account has no secret")
	}
	if a.ID, err = idgen.NewID(); err != nil {
		return nil, err
	}
	if err := uc.d.Accounts.Create(ctx, a, sealed, userID, BillingTimezone); err != nil {
		return nil, err
	}
	recordChange(ctx, uc.d.Txs, auditObjectAccount, a.ID, a.Name, auditCreate, nil, accountSnapshot(a))
	return uc.d.Accounts.Get(ctx, a.ID)
}

// Update 修改账号。云厂商、币种、起始日不可改；改了 AccessKey ID 必须重填密钥（旧密钥对新 ID 没有意义）。
func (uc *AccountUsecase) Update(ctx context.Context, userID string, in *Account, secret *string) (*Account, error) {
	cur, err := uc.d.Accounts.Get(ctx, in.ID)
	if err != nil {
		return nil, err
	}
	if (in.Provider != "" && in.Provider != cur.Provider) || (in.Currency != "" && in.Currency != cur.Currency) ||
		(!in.SyncFrom.IsZero() && !in.SyncFrom.Equal(cur.SyncFrom)) {
		return nil, Detail(ErrInvalidArgument, "provider, currency and sync_from cannot be changed")
	}
	next := *cur
	next.Name, next.AccessKeyID, next.Enabled, next.Description, next.Version = in.Name, in.AccessKeyID, in.Enabled, in.Description, in.Version
	if err := uc.normalize(&next); err != nil {
		return nil, err
	}
	var sealed *[]byte
	if next.Syncable() {
		if secret == nil && (next.AccessKeyID != cur.AccessKeyID || !cur.HasSecret) {
			return nil, ErrSecretRequired
		}
		if secret != nil {
			s, err := uc.d.Box.Seal(*secret)
			if err != nil {
				return nil, err
			}
			sealed = &s
		}
	} else if secret != nil {
		return nil, Detail(ErrInvalidArgument, "a file account has no secret")
	}
	if err := uc.d.Accounts.Update(ctx, &next, sealed, userID); err != nil {
		return nil, err
	}
	before, after := accountSnapshot(cur), accountSnapshot(&next)
	if sealed != nil {
		before["secret_replaced"], after["secret_replaced"] = false, true
	}
	recordChange(ctx, uc.d.Txs, auditObjectAccount, next.ID, next.Name, auditUpdate, before, after)
	return uc.d.Accounts.Get(ctx, next.ID)
}

// Delete 删除账号及其全部账单数据。
func (uc *AccountUsecase) Delete(ctx context.Context, userID, id string) error {
	cur, err := uc.d.Accounts.Get(ctx, id)
	if err != nil {
		return err
	}
	if err := uc.d.Accounts.Delete(ctx, id, userID); err != nil {
		return err
	}
	recordChange(ctx, uc.d.Txs, auditObjectAccount, id, cur.Name, auditDelete, accountSnapshot(cur), nil)
	return nil
}

// accountSnapshot 变更记录里的账号快照（不含密钥）。
func accountSnapshot(a *Account) map[string]any {
	return map[string]any{
		"name": a.Name, "provider": a.Provider, "access_key_id": a.AccessKeyID, "currency": a.Currency,
		"enabled": a.Enabled, "description": a.Description, "sync_from": FormatDay(a.SyncFrom),
	}
}

// credentialOf 取出并解开账号的凭据。
func credentialOf(ctx context.Context, accounts AccountRepo, box SecretBox, a *Account) (Credential, error) {
	sealed, err := accounts.Secret(ctx, a.ID)
	if err != nil {
		return Credential{}, err
	}
	if len(sealed) == 0 {
		return Credential{}, ErrAccountNotSyncable
	}
	secret, err := box.Open(sealed)
	if err != nil {
		return Credential{}, err
	}
	return Credential{AccessKeyID: a.AccessKeyID, Secret: secret}, nil
}

// Test 用已保存的凭据拉一次昨天的账单（只读、只取第一页就停），核对凭据与权限。云厂商拒绝时 ok = false、
// message 是厂商的说明；其它错误原样返回。
func (uc *AccountUsecase) Test(ctx context.Context, id string) (ok bool, message string, err error) {
	a, err := uc.d.Accounts.Get(ctx, id)
	if err != nil {
		return false, "", err
	}
	src, found := uc.sources[a.Provider]
	if !found {
		return false, "", ErrAccountNotSyncable
	}
	cred, err := credentialOf(ctx, uc.d.Accounts, uc.d.Box, a)
	if err != nil {
		return false, "", err
	}
	day, err := uc.d.Sync.Yesterday(ctx, BillingTimezone)
	if err != nil {
		return false, "", err
	}
	ctx, cancel := context.WithTimeout(ctx, testTimeout)
	defer cancel()
	err = src.FetchDay(ctx, cred, day, func([]RawLine) error { return errStopFetch })
	switch {
	case err == nil, errors.Is(err, errStopFetch):
		return true, "", nil
	case errors.Is(err, ErrProviderRejected), errors.Is(err, ErrProviderUnavailable):
		return false, messageOf(err), nil
	}
	return false, "", err
}

// errStopFetch 测试时拿到第一页就中止拉取。
var errStopFetch = errors.New("stop after the first page")

// Sync 手动重拉 [from, to] 的账单，返回新登记的任务数。范围里有已锁定的月份返回 ErrPeriodLocked。
func (uc *AccountUsecase) Sync(ctx context.Context, id string, from, to time.Time) (int64, error) {
	a, err := uc.d.Accounts.Get(ctx, id)
	if err != nil {
		return 0, err
	}
	if !a.Syncable() || !a.Enabled || !a.HasSecret {
		return 0, ErrAccountNotSyncable
	}
	yesterday, err := uc.d.Sync.Yesterday(ctx, BillingTimezone)
	if err != nil {
		return 0, err
	}
	if to.Before(from) || from.Before(a.SyncFrom) || to.After(yesterday) {
		return 0, Detail(ErrInvalidArgument, "the range must be between %s and %s", FormatDay(a.SyncFrom), FormatDay(yesterday))
	}
	if int(to.Sub(from).Hours()/24)+1 > maxManualSyncDays {
		return 0, Detail(ErrInvalidArgument, "at most %d days per request", maxManualSyncDays)
	}
	// 明说哪个月锁着，而不是悄悄跳过：调用者以为重拉了，其实没有。
	if err := ensureUnlocked(ctx, uc.d.Periods, from, to); err != nil {
		return 0, err
	}
	n, err := uc.d.Sync.Enqueue(ctx, id, from, to, ReasonManual)
	if err != nil {
		return 0, err
	}
	auditModule.RecordDetached(ctx, uc.d.Txs, auditEntry(auditObjectAccount, id, a.Name, auditSync,
		map[string]any{"start": FormatDay(from), "end": FormatDay(to), "enqueued": n}))
	return n, nil
}

// ListTasks 分页查询拉取任务。
func (uc *AccountUsecase) ListTasks(ctx context.Context, filter TaskFilter, page, pageSize int64) ([]*Task, int64, error) {
	return uc.d.Sync.ListTasks(ctx, filter, page, pageSize)
}

// maxMonthChecks 一次返回的对账月份数。
const maxMonthChecks = 36

// MonthChecks 某账号各月的对账结果。
func (uc *AccountUsecase) MonthChecks(ctx context.Context, id string) ([]*MonthCheck, error) {
	if _, err := uc.d.Accounts.Get(ctx, id); err != nil {
		return nil, err
	}
	return uc.d.Bills.ListMonthChecks(ctx, id, maxMonthChecks)
}
