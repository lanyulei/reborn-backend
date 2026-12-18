package biz

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/operator"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/throttle"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// ---------------------------------------------------------------------------
// core 一侧的执行引擎内部接口用例（三期）：实时候选项、状态导出 / 迁入。
// 引擎只做它独占的那一段（解凭据查云、解开 / 写入状态文件）；这里管用户的数据范围、频控与变更记录。
// ---------------------------------------------------------------------------

// 限额。
const (
	// optionsInflight 每个用户同时进行的候选项查询数：超出的直接拒绝（实例自我保护；引擎那边还有缓存）。
	optionsInflight = 2
	// verifyInflight 每个用户同时进行的云账号连通性检查数：一次检查要调两次云接口，不让同一个人并发着点
	// （实例自我保护：N 个实例就是 N 倍，这里不是全局配额）。
	verifyInflight = 1
	// maxExportFileBytes 上传的状态文件上限（与引擎一致）。
	maxExportFileBytes = provisioncontract.MaxStateBytes
)

// ExportCounter 最近一段时间里某用户做过几次按用户限次的操作（数统一变更记录里本模块、动作码为 action 的记录：
// 状态导出是 export_state，把孤儿资源导入状态是 import_orphan；各算各的）。
// 时间窗按数据库时钟算（create_time > now() - window），不拿各实例的本机时钟比较；数到 limit 就够了。
// 调用方在「按用户串行化」的事务里调用（Kernel.takeQuota）：前一次的记录已经提交，这里读连接池或 ctx 里的事务都可以。
type ExportCounter interface {
	RecentExports(ctx context.Context, userID, action string, window time.Duration, limit int) (int, error)
}

// exportWindow 按用户限次的时间窗。
const exportWindow = time.Hour

// ExportFailedKey 限次记录在变更记录（audit_event）里的口径，ExportCounter 的实现按它计数：模块
// AuditModule().Code()、调用方给的动作码；明细里带 ExportFailedKey 的是「引擎没有给出导出包」的补充说明
// （noteExportFailed），与它说明的那一次导出是同一次，不重复计数。
const ExportFailedKey = "failed"

// takeQuota 按用户限次（provision.export_rate_per_hour，状态导出与把孤儿资源导入状态共用这一个配置值，次数按
// 动作各算各的）。在调用方的事务里：先取按用户、按动作的事务级 advisory lock（同一用户并发的同类请求在这里排队，
// N 个实例也一样），锁内按数据库时钟数最近一小时里动作码为 action 的变更记录，达到上限返回 ErrRateLimited（429）。
// 调用方随后在同一个事务里写下这一次的变更记录（动作码须是同一个）——并发的 N 个请求不会都读到「未超限」。
// counts 为 nil = 不限次。
func (k *Kernel) takeQuota(ctx context.Context, tx txrun.Tx, counts ExportCounter, userID, action string) error {
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", quotaLockKey(action, userID)); err != nil {
		return fmt.Errorf("provision quota: lock the user's %s quota: %w", action, err)
	}
	if counts == nil {
		return nil
	}
	limit := int(k.Config.ExportRatePerHour)
	n, err := counts.RecentExports(ctx, userID, action, exportWindow, limit)
	if err != nil {
		return err
	}
	if n >= limit {
		return detail(ErrRateLimited, "you did this %d times in the last hour; the limit is %d, retry later", n, limit)
	}
	return nil
}

// quotaLockKey 按用户限次的串行化键（按动作、按用户）。
func quotaLockKey(action, userID string) string { return "provision-quota:" + action + ":" + userID }

// OptionsQuery 查一个变量的实时候选项。StackID 非空 = 在已有的栈上改配置：云账号与地域取栈的，请求里的不看；
// 为空 = 新建栈的表单：AccountID / Region 是表单里选的，ProjectID / Production 是表单里选的归属项目与环境。
// 新建栈时 AccountID 必填；Region 为空时用这个云账号下已有栈的地域（恰好一个时），否则必须给。
type OptionsQuery struct {
	VersionID, Variable string
	StackID             string
	AccountID, Region   string
	ProjectID           string
	Production          bool
	// Values 表单里此刻的取值（JSON 字面量），依赖项（专有网络 / 可用区）从这里取。
	Values map[string]json.RawMessage
}

// PlaneUsecase 执行引擎内部接口在 core 一侧的用例。
type PlaneUsecase struct {
	k          *Kernel
	gate       *throttle.Gate
	verifyGate *throttle.Gate
	counts     ExportCounter
}

// NewPlaneUsecase new a PlaneUsecase。counts 为 nil = 不限次（测试用）。
func NewPlaneUsecase(k *Kernel, counts ExportCounter) *PlaneUsecase {
	return &PlaneUsecase{
		k: k, gate: throttle.NewGate(throttle.GateOptions{MaxInflight: optionsInflight}),
		verifyGate: throttle.NewGate(throttle.GateOptions{MaxInflight: verifyInflight}), counts: counts,
	}
}

// planeReady 引擎内部接口是否可用。
func (k *Kernel) planeReady() error {
	if k.Plane == nil || !k.Plane.Configured() {
		return detail(ErrPlaneUnavailable, "the engine's internal endpoint is not configured (provision.engine_addr / provision.internal_key)")
	}
	return nil
}

// VerifyAccount 云账号的连通性检查：让引擎用两组凭据各向云厂商查一次「当前身份」，不访问也不改动任何资源。
// 保存云账号时只校验格式，凭据对不对靠它提前知道。结论按每组凭据给出；这里只在引擎不可用、账号不存在、
// 同一个人已有一次检查在进行时返回错误。
func (uc *PlaneUsecase) VerifyAccount(ctx context.Context, userID, accountID string) (*provisioncontract.AccountVerifyResponse, error) {
	if err := uc.k.planeReady(); err != nil {
		return nil, err
	}
	if uc.k.Verifier == nil {
		return nil, detail(ErrPlaneUnavailable, "the engine's internal endpoint is not configured (provision.engine_addr / provision.internal_key)")
	}
	if _, err := uc.k.Accounts.Get(ctx, accountID); err != nil {
		return nil, err
	}
	leave, err := uc.verifyGate.Enter(ctx, userID)
	if err != nil {
		return nil, detail(ErrRateLimited, "a connectivity check is already in progress, retry in a moment")
	}
	defer leave()
	return uc.k.Verifier.VerifyAccount(ctx, accountID)
}

// VariableOptions 模板版本里某个变量的实时候选项：按变量的 options_source 查云（引擎用云账号的只读凭据）。
// 依赖项还没填时返回空列表。查的是云账号里真实的资源清单（专有网络、子网、安全组、镜像），所以先确定
// 调用者有权用这个云账号查（optionsTarget），不凭请求里给的账号就去查。
func (uc *PlaneUsecase) VariableOptions(ctx context.Context, userID string, q OptionsQuery) ([]provisioncontract.OptionItem, error) {
	if err := uc.k.planeReady(); err != nil {
		return nil, err
	}
	v, err := uc.k.Versions.Get(ctx, q.VersionID)
	if err != nil {
		return nil, err
	}
	accountID, region, err := uc.optionsTarget(ctx, userID, q, v)
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(v.Variables, func(d provisioncontract.Variable) bool { return d.Name == q.Variable })
	if i < 0 || v.Variables[i].OptionsSource == nil {
		return nil, detail(ErrInvalid, "variable %q has no live options", q.Variable)
	}
	src := v.Variables[i].OptionsSource
	params := map[string]string{}
	if src.Param != "" {
		j := slices.IndexFunc(v.Variables, func(d provisioncontract.Variable) bool { return d.Name == src.Param })
		if j < 0 {
			return nil, detail(ErrInvalid, "the options of %q depend on an undeclared variable", q.Variable)
		}
		var value string
		if raw := q.Values[src.Param]; len(raw) > 0 && json.Unmarshal(raw, &value) == nil && value != "" {
			params[src.Param] = value
		}
		if len(params) == 0 {
			return []provisioncontract.OptionItem{}, nil // 依赖项还没填
		}
	}
	leave, err := uc.gate.Enter(ctx, userID)
	if err != nil {
		return nil, detail(ErrRateLimited, "too many live option queries in progress, retry in a moment")
	}
	defer leave()
	resp, err := uc.k.Plane.Options(ctx, provisioncontract.OptionsRequest{
		AccountID: accountID, Query: src.Query, Region: region, Params: params,
	})
	if err != nil {
		return nil, err
	}
	return resp.Items, nil
}

// optionsTarget 这次候选项查询用哪个云账号、哪个地域，以及调用者能不能用它查：
//   - 给了栈：栈须对调用者可见且够档位改（候选项是改配置时用的），模板版本须属于栈的模板；账号与地域取栈的；
//   - 新建栈：云账号必填；调用者须能在所选的项目下新建这样的栈（与建栈同一口径：canCreate）；没给地域时，
//     在确认能用这个账号查之后，用账号下已有栈的地域——恰好一个才用，没有或不止一个都要求给出；
//   - 两种情形云账号都须存在、未暂停，且与模板是同一家云（checkOptionsAccount），地域形态合法。
func (uc *PlaneUsecase) optionsTarget(ctx context.Context, userID string, q OptionsQuery, v *TemplateVersion) (accountID, region string, err error) {
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return "", "", err
	}
	production := q.Production
	if q.StackID != "" {
		s, err := uc.k.Stacks.Get(ctx, q.StackID)
		if err != nil {
			return "", "", err
		}
		if err := requireWrite(sc, s); err != nil {
			return "", "", err
		}
		if s.TemplateID != v.TemplateID {
			return "", "", detail(ErrInvalid, "the template version does not belong to the stack's template")
		}
		accountID, region, production = s.AccountID, s.Region, s.Production
	} else {
		if q.ProjectID != "" && !idgen.IsUUID(q.ProjectID) {
			return "", "", detail(ErrInvalid, "project_id must be a uuid")
		}
		if q.AccountID == "" {
			return "", "", detail(ErrInvalid, "account_id is required when no stack_id is given")
		}
		if !sc.canCreate(q.ProjectID, q.Production) {
			return "", "", createForbidden(sc, q.ProjectID, q.Production)
		}
		accountID, region = q.AccountID, q.Region
	}
	acct, err := uc.k.Accounts.Get(ctx, accountID)
	if err != nil {
		return "", "", invalidIfMissing(err, "the cloud account does not exist")
	}
	if err := checkOptionsAccount(acct, v, production); err != nil {
		return "", "", err
	}
	if q.StackID == "" && region == "" {
		if region, err = uc.inferRegion(ctx, acct); err != nil {
			return "", "", err
		}
	}
	if !regionPattern.MatchString(region) {
		return "", "", detail(ErrInvalid, "region is required and must look like a cloud region")
	}
	return accountID, region, nil
}

// inferRegion 新建栈的表单没给地域时：云账号下未删除的栈恰好都在同一个地域就用它，否则要求给出。
func (uc *PlaneUsecase) inferRegion(ctx context.Context, acct *Account) (string, error) {
	regions, err := uc.k.Stacks.AccountRegions(ctx, acct.ID, 2)
	if err != nil {
		return "", err
	}
	switch len(regions) {
	case 1:
		return regions[0], nil
	case 0:
		return "", detail(ErrInvalid, "region is required: cloud account %q has no stack to take the region from", acct.Name)
	default:
		return "", detail(ErrInvalid, "region is required: cloud account %q has stacks in more than one region", acct.Name)
	}
}

// checkOptionsAccount 这个云账号能不能用来给这个模板版本查实时候选项（纯函数）：没有暂停；是支持实时候选项的
// 那几家云，且模板声明的 provider 里有同一家的；生产环境的栈还要是执行得了生产栈的账号（与建栈同一口径）。
func checkOptionsAccount(acct *Account, v *TemplateVersion, production bool) error {
	kind := provisioncontract.AuditKind(acct.Provider)
	switch {
	case acct.Paused:
		return detail(ErrInvalid, "cloud account %q is paused", acct.Name)
	case kind == "":
		return detail(ErrInvalid, "live options are not available for cloud accounts of provider %q", acct.Provider)
	case !slices.ContainsFunc(v.Providers, func(source string) bool {
		return provisioncontract.AuditKind(source[strings.LastIndexByte(source, '/')+1:]) == kind
	}):
		return detail(ErrInvalid, "cloud account %q is not of a provider the template uses", acct.Name)
	}
	return checkProductionAccount(production, acct)
}

// ExportStackState 导出栈（迁出平台用）：状态文件、模块文件、非敏感变量与说明打成 tar.gz。
// 导出包里是状态文件的明文（含敏感属性）：要够档位改这个栈（生产环境的栈要发布档），只有查看档不行。
// 栈须有状态、没有在途的运行（导出是某一时刻的快照）。
//
// 按用户限次（provision.export_rate_per_hour，见 Kernel.takeQuota）。限次与留痕在调引擎之前、同一个事务里完成：
// 没超限就写下这一次的变更记录并提交——并发的 N 个请求不会都读到「未超限」，留痕也不会因为引擎那一步之后
// 出错而丢。引擎失败时再旁路补一条失败说明（这一次仍计入次数）。
func (uc *PlaneUsecase) ExportStackState(ctx context.Context, userID, stackID string) ([]byte, error) {
	if err := uc.k.planeReady(); err != nil {
		return nil, err
	}
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	s, err := uc.k.Stacks.Get(ctx, stackID)
	if err != nil {
		return nil, err
	}
	if err := requireWrite(sc, s); err != nil {
		return nil, err
	}
	switch {
	case s.StateSerial == 0:
		return nil, detail(ErrStackState, "the stack has no state to export")
	case s.ActiveRunID != "":
		return nil, detail(ErrStackBusy, "the stack has a run in progress; export after it finishes")
	}
	err = uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		if err := uc.k.takeQuota(ctx, tx, uc.counts, userID, actExportState); err != nil {
			return err
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objStack, ObjectID: s.ID, ObjectName: s.Name, Action: actExportState,
			Summary: "导出资源栈", Detail: map[string]any{"state_serial": s.StateSerial},
		})
	})
	if err != nil {
		return nil, err
	}
	data, err := uc.k.Plane.ExportState(ctx, s.ID, userID)
	if err != nil {
		uc.noteExportFailed(ctx, s, err)
		return nil, err
	}
	return data, nil
}

// noteExportFailed 导出已经留痕、引擎却没给出导出包：旁路补一条说明（失败只记日志，不影响返回给用户的错误）。
// 用 WithoutCancel：用户这时多半已经断开，说明仍然要写下。
func (uc *PlaneUsecase) noteExportFailed(ctx context.Context, s *Stack, cause error) {
	ctx = context.WithoutCancel(ctx)
	err := uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objStack, ObjectID: s.ID, ObjectName: s.Name, Action: actExportState,
			Summary: "导出资源栈失败：执行引擎没有给出导出包",
			Detail:  map[string]any{"state_serial": s.StateSerial, ExportFailedKey: true, "error": kerrReason(cause)},
		})
	})
	if err != nil {
		uc.k.Log.WarnContext(ctx, "provision: recording the failed state export failed", "stack", s.ID, "error", err)
	}
}

// InspectStackState 预检一份要迁入的状态文件（不写入）：栈须是没有状态的空栈、没有在途的运行与计划。
// 响应里 foreign_resources 非空表示状态里有资源已属于别的栈——这样的状态不能迁入。
func (uc *PlaneUsecase) InspectStackState(ctx context.Context, userID, stackID string, raw []byte) (*provisioncontract.StateInspectResponse, error) {
	if err := uc.k.requirePhase3(); err != nil {
		return nil, err
	}
	if err := uc.k.planeReady(); err != nil {
		return nil, err
	}
	s, err := uc.importable(ctx, userID, stackID)
	if err != nil {
		return nil, err
	}
	resp, err := uc.k.Plane.InspectState(ctx, s.ID, raw)
	if err != nil {
		return nil, planeDetail(err)
	}
	return resp, nil
}

// ImportStackState 迁入：把状态文件写成栈的第 1 个状态版本，随后自动提交一次确认计划（先只读核对，没有差异
// 才生成计划）。不可逆：栈从此以这份状态为准。
//
// 引擎写状态与 core 的收尾不在一个事务里（两个进程），所以分三步，每一步之后进程退出都留下一个说得清的栈：
//  1. beginImport（core 事务）：栈行锁内复核可迁入，把栈置为「需要核对」并记下「开始迁入」的变更记录。
//     此后栈不再是「空栈」：重复的迁入、普通计划都进不来，定时核对与外部写操作检测不再把它当空栈。
//  2. 引擎写入状态版本（它在自己的栈行锁里再核一遍「没有状态、没有在途运行」）。失败时 abandonImport 把栈放回
//     空栈；连这一步也没做成（进程退出）时栈停在「需要核对」、没有状态——做一次只读核对即回到空栈。
//  3. afterImport（core 事务）：栈置为「部分完成」（有状态、声明是否一致待确认），记变更记录并提交确认计划；
//     确认计划以「没有变更」结束时落账把栈置为「已同步」。这一步丢了（进程退出）时栈停在「需要核对」、已有
//     状态——做一次只读核对：没有差异即「已同步」，有差异即「漂移待处理」，之后照常使用。
func (uc *PlaneUsecase) ImportStackState(ctx context.Context, userID, stackID string, raw []byte) (*ImportResult, error) {
	if err := uc.k.requirePhase3(); err != nil {
		return nil, err
	}
	if err := uc.k.planeReady(); err != nil {
		return nil, err
	}
	s, err := uc.importable(ctx, userID, stackID)
	if err != nil {
		return nil, err
	}
	actor := operator.FromContext(ctx)
	// 先预检（不写入）：状态里已属于别的栈的资源整份拒绝，原因带回是哪几个。
	inspected, err := uc.k.Plane.InspectState(ctx, s.ID, raw)
	if err != nil {
		return nil, planeDetail(err)
	}
	if len(inspected.ForeignResources) > 0 {
		return nil, detail(ErrInUse, "%d resource(s) in the state file already belong to another stack (%s)", len(inspected.ForeignResources),
			inspected.ForeignResources[0])
	}
	if err := uc.beginImport(ctx, userID, s.ID, len(raw)); err != nil {
		return nil, err
	}
	res, err := uc.k.Plane.ImportState(ctx, s.ID, userID, raw)
	if err != nil {
		uc.abandonImport(ctx, s.ID, err)
		return nil, planeDetail(err)
	}
	confirmID, err := uc.afterImport(ctx, s.ID, res, actor)
	if err != nil {
		return nil, err
	}
	return &ImportResult{
		VersionID: res.VersionID, ExecutorSerial: res.Serial, Lineage: res.Lineage,
		ResourceCount: res.ResourceCount, Resources: res.Resources, ConfirmRunID: confirmID,
	}, nil
}

// ImportResult 迁入的结果。
type ImportResult struct {
	VersionID string
	// ExecutorSerial / Lineage 状态文件自带的序号与谱系标识（平台里它是栈的第 1 个状态版本）。
	ExecutorSerial int64
	Lineage        string
	ResourceCount  int32
	Resources      []provisioncontract.StateResourceRef
	// ConfirmRunID 确认计划的运行（先只读核对，没有差异才生成计划）；提交不了时为空（迁移记录里写明原因）。
	ConfirmRunID string
}

// checkImportable 栈此刻能不能迁入状态文件（纯函数）：没有状态的空栈、没有在途的运行与计划、不在迁移中。
func checkImportable(s *Stack) error {
	switch {
	case s.StateSerial != 0 || s.Status != provisioncontract.StackEmpty:
		return detail(ErrStackState, "the stack already has a state or is %s; import is only for an empty stack", s.Status)
	case s.ActiveRunID != "" || s.ActivePlanID != "":
		return detail(ErrStackBusy, "the stack has a run or a plan in progress")
	case s.TransferID != "":
		return detail(ErrStackBusy, "the stack takes part in a stack transfer")
	}
	return nil
}

// importable 迁入之前在 core 一侧的检查（不加锁的预检；beginImport 在栈行锁内再核一遍）：栈可见可改、可迁入
// （checkImportable）、有修订（确认计划要有声明可用）。返回栈。
func (uc *PlaneUsecase) importable(ctx context.Context, userID, stackID string) (*Stack, error) {
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	s, err := uc.k.Stacks.Get(ctx, stackID)
	if err != nil {
		return nil, err
	}
	if err := requireWrite(sc, s); err != nil {
		return nil, err
	}
	if err := checkImportable(s); err != nil {
		return nil, err
	}
	if _, err := uc.k.Revisions.Latest(ctx, s.ID); kerrIs(err, ErrNotFound) {
		return nil, detail(ErrInvalid, "the stack has no revision; save its configuration before importing a state")
	} else if err != nil {
		return nil, err
	}
	return s, nil
}

// beginImport 迁入的第一步（一个事务，栈行锁内）：复核可迁入、没有待审核的未采纳状态，把栈置为「需要核对」并
// 记下「开始迁入」。两个人同时迁入同一个栈，后到的在这里得到「不是空栈」。
func (uc *PlaneUsecase) beginImport(ctx context.Context, userID, stackID string, size int) error {
	return uc.k.inStackTxAs(ctx, userID, stackID, true, func(ctx context.Context, tx txrun.Tx, _ *Control, s *Stack) error {
		if err := checkImportable(s); err != nil {
			return err
		}
		if err := uc.k.requireNoPendingState(ctx, tx, s.ID); err != nil {
			return err
		}
		if err := uc.k.patchStack(ctx, tx, s, StackPatch{Status: ptr(provisioncontract.StackNeedsCheck)},
			map[string]any{"cause": "state_import"}); err != nil {
			return err
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objStack, ObjectID: s.ID, ObjectName: s.Name, Action: actImportState,
			Summary: "迁入状态文件：开始", Detail: map[string]any{"phase": "begin", "bytes": size, "source": "user"},
		})
	})
}

// abandonImport 引擎没有写入状态：把栈放回空栈并留痕（旁路：失败只记日志——栈停在「需要核对」，做一次只读
// 核对即回到空栈）。只在栈仍是 beginImport 留下的样子时才放回：没有状态、需要核对、没有在途运行。
// 用 WithoutCancel：请求被取消时这一步仍然要做。
func (uc *PlaneUsecase) abandonImport(ctx context.Context, stackID string, cause error) {
	ctx = context.WithoutCancel(ctx)
	err := uc.k.inStackTx(ctx, stackID, func(ctx context.Context, tx txrun.Tx, _ *Control, s *Stack) error {
		if s.StateSerial != 0 || s.Status != provisioncontract.StackNeedsCheck || s.ActiveRunID != "" {
			return nil
		}
		if err := uc.k.patchStack(ctx, tx, s, StackPatch{Status: ptr(provisioncontract.StackEmpty)},
			map[string]any{"cause": "state_import_failed"}); err != nil {
			return err
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objStack, ObjectID: s.ID, ObjectName: s.Name, Action: actImportState,
			Summary: "迁入状态文件：没有写入", Detail: map[string]any{"phase": "abandon", "error": kerrReason(cause), "source": "system"},
		})
	})
	if err != nil {
		uc.k.Log.WarnContext(ctx, "provision: rolling back a failed state import failed; the stack stays needs_check", "stack", stackID, "error", err)
	}
}

// afterImport 迁入之后在 core 一侧的收尾（一个事务，栈行锁内）：确认引擎已写入状态版本，把栈从「需要核对」置为
// 「部分完成」（有状态了，声明与它是否一致要由确认计划说了算——确认计划「没有变更」时落账置为「已同步」），
// 记变更记录并提交确认计划。提交不了确认计划（业务上的拒绝）不算迁入失败：状态已经写入，原因记进变更记录，
// 由人之后手动发起计划。栈已不是 beginImport 留下的样子（这期间有人做了只读核对）时不改它的状态。
func (uc *PlaneUsecase) afterImport(ctx context.Context, stackID string, res *provisioncontract.StateImportResponse, actor string) (string, error) {
	runID, err := idgen.NewID()
	if err != nil {
		return "", err
	}
	confirmID := ""
	err = uc.k.inStackTx(ctx, stackID, func(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack) error {
		if s.StateSerial < 1 {
			return fmt.Errorf("provision import: the engine reported state version %s but the stack's state serial is %d", res.VersionID, s.StateSerial)
		}
		detailMap := map[string]any{
			"phase": "done", "version_id": res.VersionID, "lineage": res.Lineage, "resources": res.ResourceCount, "source": "user",
		}
		if s.Status == provisioncontract.StackNeedsCheck && s.ActiveRunID == "" {
			if err := uc.k.patchStack(ctx, tx, s, StackPatch{Status: ptr(provisioncontract.StackPartial)},
				map[string]any{"cause": "state_import", "version_id": res.VersionID}); err != nil {
				return err
			}
		}
		_, err := uc.k.submitRun(ctx, tx, ctl, s, runSpec{
			ID: runID, Kind: provisioncontract.RunPlan, Trigger: provisioncontract.TriggerConfirm, Creator: actor,
		})
		switch {
		case err == nil:
			confirmID = runID
		case isBusinessError(err):
			detailMap["confirm_run_error"] = kerrReason(err)
		default:
			return err
		}
		detailMap["confirm_run_id"] = confirmID
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objStack, ObjectID: s.ID, ObjectName: s.Name, Action: actImportState,
			Summary: "迁入状态文件", Detail: detailMap,
		})
	})
	if err != nil {
		return "", err
	}
	return confirmID, nil
}

// planeDetail 引擎返回的错误：已是资源编排域的错误原样返回；别的（网络、映射不了）按引擎不可用。
func planeDetail(err error) error {
	if kerrIs(err, ErrPlaneUnavailable) || kerrIs(err, ErrNotFound) || kerrIs(err, ErrForbidden) || kerrIs(err, ErrInvalid) ||
		kerrIs(err, ErrStackBusy) {
		return err
	}
	return detail(ErrPlaneUnavailable, "%v", kerrReason(err))
}

// regionPattern 云地域标识的形态（与引擎一致）。
var regionPattern = regexp.MustCompile(`^[a-z][a-z0-9-]{1,62}$`)
