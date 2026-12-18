package biz

import (
	"context"
	"encoding/json"
	"regexp"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

var (
	envNamePattern  = regexp.MustCompile(`^[A-Z_][A-Z0-9_]{0,63}$`)
	providerCodePat = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)
)

const (
	maxEnvEntries         = 20
	defaultMaxConcurrency = 3
	maxMaxConcurrency     = 20
)

// AccountUsecase 云账号用例。凭据只加密写入，没有读出入口。
type AccountUsecase struct {
	k *Kernel
}

// NewAccountUsecase new an AccountUsecase.
func NewAccountUsecase(k *Kernel) *AccountUsecase { return &AccountUsecase{k: k} }

// List 分页查询云账号。
func (uc *AccountUsecase) List(ctx context.Context, keyword string, page, pageSize int64) ([]*Account, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	return uc.k.Accounts.List(ctx, strings.TrimSpace(keyword), page, pageSize)
}

// Get 查看云账号。
func (uc *AccountUsecase) Get(ctx context.Context, id string) (*Account, error) {
	return uc.k.Accounts.Get(ctx, id)
}

// normalizeAccount 校验并规整输入；create 为真时两份凭据必填。
func normalizeAccount(in *AccountInput, create bool) error {
	in.Name = strings.TrimSpace(in.Name)
	in.Description = strings.TrimSpace(in.Description)
	in.PauseReason = strings.TrimSpace(in.PauseReason)
	if in.MaxConcurrency == 0 {
		in.MaxConcurrency = defaultMaxConcurrency
	}
	if !in.Paused {
		in.PauseReason = ""
	}
	switch {
	case in.Name == "":
		return detail(ErrInvalid, "name must not be blank")
	case !providerCodePat.MatchString(in.Provider):
		return detail(ErrInvalid, "invalid provider code")
	case in.MaxConcurrency < 1 || in.MaxConcurrency > maxMaxConcurrency:
		return detail(ErrInvalid, "max_concurrency must be between 1 and %d", maxMaxConcurrency)
	case create && (len(in.ReadEnv) == 0 || len(in.WriteEnv) == 0):
		return detail(ErrInvalid, "both the read-only and the write credentials are required")
	}
	if in.WriteSTS != nil {
		sts := *in.WriteSTS // 不改调用方的对象
		sts.Kind, sts.RoleARN, sts.Region = strings.TrimSpace(sts.Kind), strings.TrimSpace(sts.RoleARN), strings.TrimSpace(sts.Region)
		sts.Normalize()
		if err := sts.Validate(); err != nil {
			return detail(ErrInvalid, "%s", strings.TrimPrefix(err.Error(), pc.ErrSTSInvalid.Error()+": "))
		}
		in.WriteSTS = &sts
		if err := stsKeyPresent(&sts, in.WriteEnv); err != nil {
			return err
		}
	}
	ids, err := pc.NormalizeAuditIdentities(in.AuditIdentities)
	if err != nil {
		return detail(ErrInvalid, "%s", err.Error())
	}
	in.AuditIdentities = ids
	in.CmdbSourceID = strings.TrimSpace(in.CmdbSourceID)
	switch {
	case in.AuditEnabled && pc.AuditKind(in.Provider) == "":
		return detail(ErrInvalid, "the operation audit log is only supported for alicloud and tencentcloud accounts")
	case in.CmdbSourceID != "" && !idgen.IsUUID(in.CmdbSourceID):
		return detail(ErrInvalid, "cmdb_source_id must be a uuid")
	}
	for _, env := range []map[string]string{in.ReadEnv, in.WriteEnv} {
		if len(env) > maxEnvEntries {
			return detail(ErrInvalid, "at most %d environment variables per credential", maxEnvEntries)
		}
		for name := range env {
			if !envNamePattern.MatchString(name) {
				return detail(ErrInvalid, "invalid environment variable name %q", name)
			}
			if reservedEnvName(name) {
				return detail(ErrInvalid, "environment variable %q is reserved for the platform and the executor", name)
			}
		}
	}
	return nil
}

// stsKeyPresent 配置了临时凭据签发时，提交的写凭据里须有签发要用的那对访问密钥变量（引擎用它调云的 STS）。
// 没有提交写凭据（编辑时保留原值）不在这里判断，见 stsNeedsKey。
func stsKeyPresent(sts *pc.WriteSTS, writeEnv map[string]string) error {
	if len(writeEnv) == 0 {
		return nil
	}
	names, _ := pc.STSEnvNames(sts.Kind)
	if strings.TrimSpace(writeEnv[names.KeyID]) == "" || strings.TrimSpace(writeEnv[names.Secret]) == "" {
		return detail(ErrInvalid, "with temporary credentials enabled the write credentials must contain %s and %s", names.KeyID, names.Secret)
	}
	return nil
}

// stsNeedsKey 编辑时没有提交写凭据：只有签发方式与原来相同才允许保留原值——首次配置或更换签发方式时，
// 库里的写凭据是否含有对应的访问密钥无从核对（密文只写不读），必须一并提交。
func stsNeedsKey(before *Account, in *AccountInput) error {
	if in.WriteSTS == nil || len(in.WriteEnv) > 0 {
		return nil
	}
	if before.WriteSTS != nil && before.WriteSTS.Kind == in.WriteSTS.Kind {
		return nil
	}
	return detail(ErrInvalid, "submit the write credentials together when enabling temporary credentials or changing their kind")
}

// reservedEnvName 凭据里不许出现的环境变量名：执行器自己的开关（TF_ / TOFU_ 开头，能改插件目录、注入变量与命令行参数）
// 与节点进程的运行环境（PATH、HOME、LD_ / DOCKER_ 开头）。口径与执行节点一致，节点在运行时同样会拒绝。
func reservedEnvName(name string) bool {
	if name == "PATH" || name == "HOME" {
		return true
	}
	for _, prefix := range []string{"TF_", "TOFU_", "LD_", "DOCKER_"} {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

// sealEnv 把一份凭据（环境变量名到取值）编码成 JSON 后加密；空 = nil（保留原值）。
func sealEnv(sealer Sealer, env map[string]string) ([]byte, error) {
	if len(env) == 0 {
		return nil, nil
	}
	plain, err := json.Marshal(env)
	if err != nil {
		return nil, err
	}
	return sealer.Seal(string(plain))
}

func (uc *AccountUsecase) seal(in AccountInput) (AccountSecrets, error) {
	read, err := sealEnv(uc.k.Sealer, in.ReadEnv)
	if err != nil {
		return AccountSecrets{}, err
	}
	write, err := sealEnv(uc.k.Sealer, in.WriteEnv)
	if err != nil {
		return AccountSecrets{}, err
	}
	return AccountSecrets{ReadEnv: read, WriteEnv: write}, nil
}

// accountSnapshot 变更记录里的云账号快照（不含凭据；凭据只记「是否更换」）。
func accountSnapshot(a *Account) map[string]any {
	snap := map[string]any{
		"name": a.Name, "provider": a.Provider, "description": a.Description,
		"allow_production": a.AllowProduction, "max_concurrency": a.MaxConcurrency, "paused": a.Paused,
		"pause_reason": a.PauseReason, "audit_enabled": a.AuditEnabled, "audit_identities": len(a.AuditIdentities),
		"cmdb_source_id": a.CmdbSourceID,
		// 签发配置不含密钥，逐项留痕；未配置时各项为空。
		"write_sts_kind": "", "write_sts_role_arn": "", "write_sts_max_duration_seconds": int32(0), "write_sts_region": "",
	}
	if s := a.WriteSTS; s != nil {
		snap["write_sts_kind"], snap["write_sts_role_arn"] = s.Kind, s.RoleARN
		snap["write_sts_max_duration_seconds"], snap["write_sts_region"] = s.MaxDurationSeconds, s.Region
	}
	return snap
}

func accountOf(id string, in AccountInput) *Account {
	return &Account{
		ID: id, Name: in.Name, Provider: in.Provider, Description: in.Description, WriteFenceable: in.WriteSTS != nil,
		WriteSTS: in.WriteSTS, AllowProduction: in.AllowProduction, MaxConcurrency: in.MaxConcurrency, Paused: in.Paused, PauseReason: in.PauseReason,
		AuditEnabled: in.AuditEnabled, AuditIdentities: in.AuditIdentities, CmdbSourceID: in.CmdbSourceID,
	}
}

// Create 新建云账号。
func (uc *AccountUsecase) Create(ctx context.Context, userID string, in AccountInput) (*Account, error) {
	if err := normalizeAccount(&in, true); err != nil {
		return nil, err
	}
	sec, err := uc.seal(in)
	if err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	if err := uc.checkCmdbSource(ctx, in.CmdbSourceID); err != nil {
		return nil, err
	}
	a := accountOf(id, in)
	err = uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		if err := uc.k.Accounts.Create(ctx, tx, a, sec, userID); err != nil {
			return err
		}
		d, _ := auditevent.Diff(nil, accountSnapshot(a))
		return uc.k.record(ctx, tx, auditevent.Entry{ObjectType: objAccount, ObjectID: id, ObjectName: a.Name, Action: actCreate, Detail: d})
	})
	if err != nil {
		return nil, err
	}
	return uc.k.Accounts.Get(ctx, id)
}

// Update 编辑云账号（整体替换；凭据不传保留原值）。
func (uc *AccountUsecase) Update(ctx context.Context, userID, id string, in AccountInput, version int32) (*Account, error) {
	if err := normalizeAccount(&in, false); err != nil {
		return nil, err
	}
	sec, err := uc.seal(in)
	if err != nil {
		return nil, err
	}
	a := accountOf(id, in)
	// fallback 本次编辑把账号关联上云采集源时，它原来的兜底采集源（提交后清理其中的重复登记）。
	var fallback string
	err = uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		before, err := uc.k.Accounts.Get(ctx, id)
		if err != nil {
			return err
		}
		fallback = ""
		if before.CmdbSourceID == "" && in.CmdbSourceID != "" {
			fallback = before.ManagedSourceID
		}
		if err := stsNeedsKey(before, &in); err != nil {
			return err
		}
		if in.CmdbSourceID != before.CmdbSourceID {
			if err := uc.checkCmdbSource(ctx, in.CmdbSourceID); err != nil {
				return err
			}
		}
		if err := uc.k.Accounts.Update(ctx, tx, a, sec, version, userID); err != nil {
			return err
		}
		prev, next := accountSnapshot(before), accountSnapshot(a)
		// 凭据只记「换没换」，取值不进明细。
		prev["read_credential_replaced"], prev["write_credential_replaced"] = false, false
		next["read_credential_replaced"], next["write_credential_replaced"] = sec.ReadEnv != nil, sec.WriteEnv != nil
		d, changed := auditevent.Diff(prev, next)
		if !changed {
			return nil
		}
		return uc.k.record(ctx, tx, auditevent.Entry{ObjectType: objAccount, ObjectID: id, ObjectName: a.Name, Action: actUpdate, Detail: d})
	})
	if err != nil {
		return nil, err
	}
	uc.retireFallbackInventory(ctx, id, fallback)
	return uc.k.Accounts.Get(ctx, id)
}

// retireFallbackTimeout 清理兜底采集源里重复登记的那一次快照写入的时限（一条插入，正常是毫秒级）。
const retireFallbackTimeout = 5 * time.Second

// retireFallbackInventory 账号关联上云采集源之后，往它原来的兜底采集源 sourceID 写一份空的权威全量快照：此后
// 这个账号的资源由云采集源登记，兜底采集源里此前写入的那份成了重复的，由此走资源管理的消失 → 宽限期 → 退役流程
// （受管判定同时只认云采集源，见 StackRepo.OwnerOf，那份重复登记不再被受管拦截挡住）。
//
// 旁路：在保存提交之后做，失败只记日志，不影响保存——重复登记留在资源管理里，可以人工退役。不随请求取消
// （context.WithoutCancel，带时限）：保存已经生效，客户端断开不该让清理落空。重复执行是幂等的（空的全量快照
// 写几遍结果一样）；登记兜底循环不会与它交错——关联了云采集源的账号不再被那个循环领取，而正在写清单的账号
// 行被它锁着，保存要等它提交。
func (uc *AccountUsecase) retireFallbackInventory(ctx context.Context, accountID, sourceID string) {
	if sourceID == "" || uc.k.Managed == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), retireFallbackTimeout)
	defer cancel()
	if uc.k.Inventory != nil {
		// 兜底采集源可能已被人删掉：没了就没有要清理的。
		ok, err := uc.k.Inventory.SourceExists(ctx, sourceID)
		if err != nil {
			uc.k.Log.WarnContext(ctx, "provision-account: check the fallback inventory source failed; resources registered there stay until retired by hand",
				"account", accountID, "source", sourceID, "error", err)
			return
		}
		if !ok {
			return
		}
	}
	if err := uc.k.Managed.Push(ctx, sourceID, nil, true, inventoryModelList()); err != nil {
		uc.k.Log.WarnContext(ctx, "provision-account: retire the fallback inventory failed; resources registered there stay until retired by hand",
			"account", accountID, "source", sourceID, "error", err)
		return
	}
	uc.k.Log.InfoContext(ctx, "provision-account: the account is now linked to a cloud collection source; "+
		"an empty authoritative snapshot was written to its fallback inventory source", "account", accountID, "source", sourceID)
}

// checkCmdbSource 关联的资源管理采集源要存在（没有装配资源管理的对接时不允许关联）。
func (uc *AccountUsecase) checkCmdbSource(ctx context.Context, sourceID string) error {
	if sourceID == "" {
		return nil
	}
	if uc.k.Inventory == nil {
		return detail(ErrInvalid, "linking a resource collection source is not available")
	}
	ok, err := uc.k.Inventory.SourceExists(ctx, sourceID)
	if err != nil {
		return err
	}
	if !ok {
		return detail(ErrInvalid, "the resource collection source does not exist")
	}
	return nil
}

// Delete 删除云账号：仍有栈在用时拒绝。
func (uc *AccountUsecase) Delete(ctx context.Context, userID, id string) error {
	return uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		before, err := uc.k.Accounts.Get(ctx, id)
		if err != nil {
			return err
		}
		if err := uc.k.Accounts.Delete(ctx, tx, id, userID); err != nil {
			return err
		}
		return uc.k.record(ctx, tx, auditevent.Entry{ObjectType: objAccount, ObjectID: id, ObjectName: before.Name, Action: actDelete})
	})
}
