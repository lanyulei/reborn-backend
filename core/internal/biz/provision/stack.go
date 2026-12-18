package biz

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// StackUsecase 栈、修订与跨栈引用用例。这里只改声明，不执行任何运行：对云的改动一律经 RunUsecase 提交计划并审批。
//
// 数据范围：带身份的入口都先解析用户在交付项目上的档位（Kernel.scopeOf）。归属了项目的栈，查看要查看档，
// 改动要开发档（生产环境的栈要发布档）；没有归属项目的栈只看菜单与按钮权限。
type StackUsecase struct {
	k *Kernel
}

// NewStackUsecase new a StackUsecase.
func NewStackUsecase(k *Kernel) *StackUsecase { return &StackUsecase{k: k} }

// StackDetail 栈详情：栈、最新的修订、当前登记的跨栈引用、引用了本栈的上层栈。
type StackDetail struct {
	Stack      *Stack
	Latest     *Revision
	References []Reference
	// ReferencedBy 引用了本栈输出的上层栈（未删除、未销毁）。
	ReferencedBy []ReferenceTo
	// StaleReferences 最新修订里已与下层栈当前值不一致的引用变量名（「输入已过期」）：要重新保存配置取到新值，
	// 再重新生成计划。空 = 没有过期的。
	StaleReferences []string
	// OpenDrifts 栈上待处理的漂移项计数。
	OpenDrifts DriftCounts
	// AccountAuditEnabled 栈所用的云账号是否接入了操作审计日志（没接时外部写操作与孤儿资源发现不了，页面据此提示）；
	// InventoryLinked 云账号是否关联了资源管理的云采集源（没关联时资源由登记兜底写入，属性不全）。
	AccountAuditEnabled, InventoryLinked bool
}

// List 分页查询栈（只列用户可见的），返回当前页与总数。
func (uc *StackUsecase) List(ctx context.Context, userID string, f StackFilter) ([]*Stack, int64, error) {
	f.Page, f.PageSize = paging.Normalize(f.Page, f.PageSize)
	f.Keyword = strings.TrimSpace(f.Keyword)
	f.ProjectID = strings.TrimSpace(f.ProjectID)
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, 0, err
	}
	f.Visibility = sc.visibility()
	items, total, err := uc.k.Stacks.List(ctx, f)
	if err != nil {
		return nil, 0, err
	}
	// 项目名称一批取齐，回显在列表上。
	uc.nameProjects(ctx, items)
	return items, total, nil
}

// nameProjects 给列表里的栈补上归属项目的名称（一次批量，取不到的留空）。
func (uc *StackUsecase) nameProjects(ctx context.Context, items []*Stack) {
	ids := make([]string, 0, len(items))
	for _, s := range items {
		if s.ProjectID != "" {
			ids = append(ids, s.ProjectID)
		}
	}
	if len(ids) == 0 {
		return
	}
	names := uc.projectNames(ctx, ids)
	for _, s := range items {
		s.ProjectName = names[s.ProjectID]
	}
}

// projectNames 一批交付项目的名称；取不到名称的（已删除的项目）不在结果里。
func (uc *StackUsecase) projectNames(ctx context.Context, ids []string) map[string]string {
	out := map[string]string{}
	options, err := uc.k.Directory.Names(ctx, ids)
	if err != nil {
		// 只是回显用的名称：取不到不影响列表，留空由页面显示「未知项目」。
		return out
	}
	for _, option := range options {
		out[option.ID] = option.Name
	}
	return out
}

// Projects 用户可用的交付项目（新建、编辑资源栈时选归属）。
func (uc *StackUsecase) Projects(ctx context.Context, userID, keyword string) ([]ProjectOption, error) {
	return uc.k.Directory.List(ctx, userID, strings.TrimSpace(keyword))
}

// Get 查看栈。
func (uc *StackUsecase) Get(ctx context.Context, userID, id string) (*StackDetail, error) {
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	s, err := uc.k.Stacks.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := requireRead(sc, s); err != nil {
		return nil, err
	}
	latest, err := uc.k.Revisions.Latest(ctx, id)
	if err != nil {
		return nil, err
	}
	refs, err := uc.k.References.List(ctx, id)
	if err != nil {
		return nil, err
	}
	by, err := uc.k.References.ReferencedBy(ctx, id, nil)
	if err != nil {
		return nil, err
	}
	drifts, err := uc.k.Drifts.Counts(ctx, id)
	if err != nil {
		return nil, err
	}
	uc.nameProjects(ctx, []*Stack{s})
	// 引用了本栈输出的上层栈里，用户看不到的不列（别的项目里的栈，名称也不外露）。
	by = slices.DeleteFunc(by, func(to ReferenceTo) bool { return !sc.reads(to.ProjectID) })
	d := &StackDetail{
		Stack: s, Latest: latest, References: refs, ReferencedBy: by,
		StaleReferences: uc.staleReferences(ctx, latest), OpenDrifts: drifts,
	}
	// 云账号读不到（并发删除）不影响栈详情：两项提示按「未接入」显示。
	if acct, err := uc.k.Accounts.Get(ctx, s.AccountID); err == nil {
		d.AccountAuditEnabled, d.InventoryLinked = acct.AuditEnabled, acct.CmdbSourceID != ""
	} else if !kerrIs(err, ErrNotFound) {
		return nil, err
	}
	return d, nil
}

// staleReferences 修订里固化的引用中，下层栈当前的状态序号或输出值已与快照不一致的变量名。
func (uc *StackUsecase) staleReferences(ctx context.Context, rev *Revision) []string {
	if rev == nil {
		return nil
	}
	var out []string
	for _, snap := range rev.Refs {
		stale := true
		if src, err := uc.k.Stacks.Get(ctx, snap.SourceStackID); err == nil && src.Status != pc.StackDestroyed {
			if serial, outputs, err := uc.k.States.Outputs(ctx, snap.SourceStackID); err == nil {
				stale = staleReference(snap, serial, outputs)
			}
		}
		if stale {
			out = append(out, snap.Variable)
		}
	}
	return out
}

// resolveReferences 逐条取跨栈引用当前的快照：下层栈须存在、未销毁、对当前用户可见，输出须在其当前状态里且不敏感。
func (uc *StackUsecase) resolveReferences(ctx context.Context, sc Scope, refs []Reference) ([]pc.ReferenceSnapshot, error) {
	type source struct {
		serial  int64
		outputs map[string]pc.StateOutput
	}
	sources := map[string]source{}
	out := make([]pc.ReferenceSnapshot, 0, len(refs))
	for _, r := range refs {
		src, ok := sources[r.SourceStackID]
		if !ok {
			s, err := uc.k.Stacks.Get(ctx, r.SourceStackID)
			if err != nil {
				return nil, refInvalid("the stack referenced by variable %q does not exist", r.Variable)
			}
			if s.Status == pc.StackDestroyed {
				return nil, refInvalid("stack %q has been destroyed and cannot be referenced", s.Name)
			}
			// 别的项目里的栈，看不到的也不能引用（它的输出值会变成本栈的变量）。
			if err := requireRead(sc, s); err != nil {
				return nil, refInvalid("the stack referenced by variable %q does not exist", r.Variable)
			}
			serial, outputs, err := uc.k.States.Outputs(ctx, r.SourceStackID)
			if err != nil {
				return nil, err
			}
			src = source{serial: serial, outputs: outputs}
			sources[r.SourceStackID] = src
		}
		snap, err := snapshotReference(r, src.serial, src.outputs)
		if err != nil {
			return nil, err
		}
		out = append(out, snap)
	}
	slices.SortFunc(out, func(a, b pc.ReferenceSnapshot) int { return strings.Compare(a.Variable, b.Variable) })
	return out, nil
}

// checkReferenceDirection 引用方向（设计 4.1：上层栈只能引用下层的输出）：from 是本栈模板的分层，
// layers 是各下层栈的分层。不合规的返回错误，指出是哪一个变量。
func (uc *StackUsecase) checkReferenceDirection(ctx context.Context, from string, refs []Reference) error {
	if len(refs) == 0 {
		return nil
	}
	ids := make([]string, 0, len(refs))
	for _, r := range refs {
		ids = append(ids, r.SourceStackID)
	}
	layers, err := uc.k.Stacks.Layers(ctx, ids)
	if err != nil {
		return err
	}
	for _, r := range refs {
		if !referenceAllowed(from, layers[r.SourceStackID]) {
			return refInvalid("variable %q: a %s stack cannot reference a %s stack; only an upper layer references lower ones "+
				"(compute → data / network, data → network)", r.Variable, from, layers[r.SourceStackID])
		}
	}
	return nil
}

// sealSecrets 把敏感变量（变量名到 JSON 字面量）编码成一个 JSON 对象后加密；没有则为 nil。
func (uc *StackUsecase) sealSecrets(secrets map[string]json.RawMessage) ([]byte, error) {
	if len(secrets) == 0 {
		return nil, nil
	}
	plain, err := json.Marshal(secrets)
	if err != nil {
		return nil, err
	}
	return uc.k.Sealer.Seal(string(plain))
}

func refVars(refs []Reference) []string {
	out := make([]string, 0, len(refs))
	for _, r := range refs {
		out = append(out, r.Variable)
	}
	return out
}

func validTier(t string) bool { return t == pc.TierStandard || t == pc.TierStrict }

// requireAudit 严格档的资格靠云操作审计日志持续验证（受管资源上出现人工写操作即自动降档）：云账号没有接入审计
// 日志时不能把栈设为严格档。对账号行加共享锁，与「关掉审计」互斥。升级前已是严格档的栈不受影响。
func (k *Kernel) requireAudit(ctx context.Context, tx txrun.Tx, accountID string) error {
	enabled, err := k.Accounts.AuditEnabledShared(ctx, tx, accountID)
	if err != nil {
		return invalidIfMissing(err, "the cloud account does not exist")
	}
	if !enabled {
		return detail(ErrInvalid, "the strict tier needs the cloud account's operation audit log; turn it on for the account first")
	}
	return nil
}

// checkAuditRequired 配置了 provision.require_audit 时，云账号没有接入操作审计日志就不能新建栈、不能提交变更计划
// （设计 2.2：没有审计日志，受管资源上的外部写操作与孤儿资源都发现不了）。整栈销毁、回滚、核对不受限。
func (k *Kernel) checkAuditRequired(acct *Account) error {
	if !k.Config.RequireAudit || acct.AuditEnabled {
		return nil
	}
	return detail(ErrInvalid, "cloud account %q has no operation audit log connected; this platform requires it (provision.require_audit)", acct.Name)
}

// Create 新建栈并写入第 1 个修订；不执行任何运行。生产环境的栈「禁止销毁」强制打开。
func (uc *StackUsecase) Create(ctx context.Context, userID string, in StackCreate) (*Stack, *Revision, error) {
	in.Name = strings.TrimSpace(in.Name)
	in.Description = strings.TrimSpace(in.Description)
	in.Env = strings.TrimSpace(in.Env)
	in.Note = strings.TrimSpace(in.Note)
	in.ProjectID = strings.TrimSpace(in.ProjectID)
	if in.Tier == "" {
		in.Tier = pc.TierStandard
	}
	switch {
	case in.Name == "":
		return nil, nil, detail(ErrInvalid, "name must not be blank")
	case in.Region == "":
		return nil, nil, detail(ErrInvalid, "region is required")
	case !validTier(in.Tier):
		return nil, nil, detail(ErrInvalid, "invalid tier %q", in.Tier)
	case !idgen.IsUUID(in.OwnerUser):
		return nil, nil, detail(ErrInvalid, "owner_user is required")
	case in.ProjectID != "" && !idgen.IsUUID(in.ProjectID):
		return nil, nil, detail(ErrInvalid, "project_id must be a uuid")
	}
	stackID, err := idgen.NewID()
	if err != nil {
		return nil, nil, err
	}
	revID, err := idgen.NewID()
	if err != nil {
		return nil, nil, err
	}
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, nil, err
	}
	if !sc.canCreate(in.ProjectID, in.Production) {
		return nil, nil, createForbidden(sc, in.ProjectID, in.Production)
	}
	s := &Stack{
		ID: stackID, Name: in.Name, Description: in.Description, TemplateID: in.TemplateID, AccountID: in.AccountID,
		Region: in.Region, Env: in.Env, Production: in.Production, Tier: in.Tier, OwnerUser: in.OwnerUser,
		DestroyProtect: in.DestroyProtect || in.Production, Status: pc.StackEmpty, ProjectID: in.ProjectID,
	}
	rev := &Revision{ID: revID, StackID: stackID, TemplateVersionID: in.TemplateVersionID, Note: in.Note}
	err = uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		tpl, err := uc.k.Templates.Get(ctx, in.TemplateID)
		if err != nil {
			return invalidIfMissing(err, "the template does not exist")
		}
		version, err := uc.k.Versions.Get(ctx, in.TemplateVersionID)
		if err != nil {
			return invalidIfMissing(err, "the template version does not exist")
		}
		if version.TemplateID != in.TemplateID {
			return detail(ErrInvalid, "the template version does not belong to the template")
		}
		if err := uc.k.templateUsable(ctx, userID, tpl, version); err != nil {
			return invalidIfMissing(err, "the template does not exist")
		}
		acct, err := uc.k.Accounts.Get(ctx, in.AccountID)
		if err != nil {
			return invalidIfMissing(err, "the cloud account does not exist")
		}
		if err := checkProductionAccount(in.Production, acct); err != nil {
			return err
		}
		if err := uc.k.checkAuditRequired(acct); err != nil {
			return err
		}
		if in.Tier == pc.TierStrict {
			if err := uc.k.requireAudit(ctx, tx, in.AccountID); err != nil {
				return err
			}
		}
		if len(in.References) > 0 {
			if err := uc.k.References.LockGraph(ctx, tx); err != nil {
				return err
			}
		}
		if err := checkReferences(stackID, version.Variables, in.Variables, in.References); err != nil {
			return err
		}
		if err := uc.checkReferenceDirection(ctx, tpl.Layer, in.References); err != nil {
			return err
		}
		if rev.Refs, err = uc.resolveReferences(ctx, sc, in.References); err != nil {
			return err
		}
		vars, err := checkVariables(varsInput{
			Defs: version.Variables, Values: in.Variables, Secrets: in.Secrets, RefVars: refVars(in.References),
			StackStatus: pc.StackEmpty,
		})
		if err != nil {
			return err
		}
		rev.Variables, rev.SecretNames = vars.Values, vars.SecretNames
		sealed, err := uc.sealSecrets(in.Secrets)
		if err != nil {
			return err
		}
		// 归属项目：对项目行加共享锁并确认它没被删除（锁持续到本事务结束，与删除项目互斥）。
		if in.ProjectID != "" {
			if err := lockProject(ctx, tx, uc.k, in.ProjectID); err != nil {
				return err
			}
		}
		if err := uc.k.Stacks.Create(ctx, tx, s, userID); err != nil {
			return err
		}
		if err := uc.k.References.Replace(ctx, tx, stackID, in.References, userID); err != nil {
			return err
		}
		if err := uc.k.Revisions.Create(ctx, tx, rev, sealed, "", userID); err != nil {
			return err
		}
		d, _ := auditevent.Diff(nil, map[string]any{
			"name": s.Name, "description": s.Description, "template_id": s.TemplateID, "template_version_id": in.TemplateVersionID,
			"account_id": s.AccountID, "region": s.Region, "env": s.Env, "production": s.Production, "tier": s.Tier,
			"owner_user": s.OwnerUser, "destroy_protect": s.DestroyProtect, "variables": slices.Sorted(maps.Keys(rev.Variables)),
			"sensitive_variables": rev.SecretNames, "references": refVars(in.References), "project_id": s.ProjectID,
		})
		return uc.k.record(ctx, tx, auditevent.Entry{ObjectType: objStack, ObjectID: stackID, ObjectName: s.Name, Action: actCreate, Detail: d})
	})
	if err != nil {
		return nil, nil, err
	}
	created, err := uc.k.Stacks.Get(ctx, stackID)
	if err != nil {
		return nil, nil, err
	}
	saved, err := uc.k.Revisions.Get(ctx, revID)
	uc.nameProjects(ctx, []*Stack{created})
	return created, saved, err
}

// lockProject 在当前事务里对交付项目行加共享锁并确认它存在且未删除；不存在按参数不合法返回。
func lockProject(ctx context.Context, tx txrun.Tx, k *Kernel, projectID string) error {
	if projectID == "" {
		return nil
	}
	ctx = txrun.NewContext(ctx, tx)
	if err := k.Projects.Lock(ctx, tx, projectID); err != nil {
		return detail(ErrInvalid, "the project does not exist")
	}
	return nil
}

// createForbidden 在项目下新建这样配置的栈时档位不够的错误说明。
func createForbidden(sc Scope, projectID string, production bool) error {
	need := int32(LevelWrite)
	if production {
		need = LevelWriteProduction
	}
	return detail(ErrForbidden, "creating a %s stack requires level %d (%s) in the project, you have %d (%s)",
		stackKind(production), need, levelName(need), sc.level(projectID), levelName(sc.level(projectID)))
}

// stackKind 「production」 / 「non-production」（错误说明用）。
func stackKind(production bool) string {
	if production {
		return "production"
	}
	return "non-production"
}

// Update 编辑栈的说明、负责人、环境、档位、归属项目与「禁止销毁」开关。关闭开关记下操作人（此人之后不能批准
// 本栈的销毁许可）并单独留痕；生产环境的栈也只能经这里显式关闭。
func (uc *StackUsecase) Update(ctx context.Context, userID, id string, in StackUpdate, version int32) (*Stack, error) {
	in.Description = strings.TrimSpace(in.Description)
	in.Env = strings.TrimSpace(in.Env)
	if in.ProjectID != nil {
		projectID := strings.TrimSpace(*in.ProjectID)
		in.ProjectID = &projectID
	}
	switch {
	case !validTier(in.Tier):
		return nil, detail(ErrInvalid, "invalid tier %q", in.Tier)
	case !idgen.IsUUID(in.OwnerUser):
		return nil, detail(ErrInvalid, "owner_user is required")
	case in.ProjectID != nil && *in.ProjectID != "" && !idgen.IsUUID(*in.ProjectID):
		return nil, detail(ErrInvalid, "project_id must be a uuid")
	}
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	err = uc.k.inStackTxAs(ctx, userID, id, true, func(ctx context.Context, tx txrun.Tx, _ *Control, s *Stack) error {
		if err := notTransferring(s); err != nil {
			return err
		}
		if s.Version != version {
			return ErrVersionConflict
		}
		before := stackMetaSnapshot(s)
		if in.Tier == pc.TierStrict && s.Tier != pc.TierStrict {
			if err := uc.k.requireAudit(ctx, tx, s.AccountID); err != nil {
				return err
			}
		}
		protectOff := s.DestroyProtect && !in.DestroyProtect
		s.Description, s.OwnerUser, s.Env, s.Tier, s.DestroyProtect = in.Description, in.OwnerUser, in.Env, in.Tier, in.DestroyProtect
		if protectOff {
			s.ProtectOffUser = userID
		}
		if in.ProjectID != nil && *in.ProjectID != s.ProjectID {
			// 换归属：旧项目、新项目都要够档位（改这个栈需要的档位）；新项目行加共享锁并确认存在。
			if !sc.canWrite(&Stack{ProjectID: *in.ProjectID, Production: s.Production}) {
				return createForbidden(sc, *in.ProjectID, s.Production)
			}
			if err := lockProject(ctx, tx, uc.k, *in.ProjectID); err != nil {
				return err
			}
			s.ProjectID = *in.ProjectID
		}
		d, changed := auditevent.Diff(before, stackMetaSnapshot(s))
		if !changed {
			return nil
		}
		if err := uc.k.Stacks.UpdateMeta(ctx, tx, s, userID); err != nil {
			return err
		}
		if err := uc.k.record(ctx, tx, auditevent.Entry{ObjectType: objStack, ObjectID: id, ObjectName: s.Name, Action: actUpdate, Detail: d}); err != nil {
			return err
		}
		if !protectOff {
			return nil
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objStack, ObjectID: id, ObjectName: s.Name, Action: actProtectOff,
			Summary: "关闭「禁止销毁」开关", Detail: map[string]any{"production": s.Production},
		})
	})
	if err != nil {
		return nil, err
	}
	return uc.k.Stacks.Get(ctx, id)
}

func stackMetaSnapshot(s *Stack) map[string]any {
	return map[string]any{
		"description": s.Description, "owner_user": s.OwnerUser, "env": s.Env, "tier": s.Tier, "destroy_protect": s.DestroyProtect,
		"project_id": s.ProjectID,
	}
}

// Delete 删除栈：只有空栈（从未写过状态）与已销毁的栈可删，且没有在途的运行与计划、不被其它未删除的栈引用。
func (uc *StackUsecase) Delete(ctx context.Context, userID, id string) error {
	// 与「别的栈新增对它的引用」互斥。
	return uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		if err := uc.k.References.LockGraph(ctx, tx); err != nil {
			return err
		}
		s, err := uc.k.Stacks.Lock(ctx, tx, id)
		if err != nil {
			return err
		}
		sc, err := uc.k.scopeOf(ctx, userID)
		if err != nil {
			return err
		}
		if err := requireWrite(sc, s); err != nil {
			return err
		}
		if err := notTransferring(s); err != nil {
			return err
		}
		dependents, err := uc.k.References.Dependents(ctx, id, true)
		if err != nil {
			return err
		}
		if err := checkStackDelete(s, dependents); err != nil {
			return err
		}
		if err := uc.k.Stacks.Delete(ctx, tx, id, userID); err != nil {
			return err
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objStack, ObjectID: id, ObjectName: s.Name, Action: actDelete, Detail: map[string]any{"status": s.Status},
		})
	})
}

// checkStackDelete 栈能否删除（纯判定）。
func checkStackDelete(s *Stack, dependents int) error {
	switch {
	case s.ActiveRunID != "" || s.ActivePlanID != "":
		return detail(ErrStackBusy, "the stack has a run in progress or an open plan")
	case s.Status != pc.StackDestroyed && (s.Status != pc.StackEmpty || s.StateSerial != 0):
		return detail(ErrStackState, "only an empty or a destroyed stack can be deleted; destroy its resources first")
	case dependents > 0:
		return InUse("the stack is still referenced by %d other stack(s)", dependents)
	}
	return nil
}

// SaveRevision 保存一个新的修订（新的变量取值和 / 或新的模板版本）；只保存，不执行任何运行。跨栈引用按栈上当前
// 登记的那一组重新取值并固化。敏感变量的沿用规则见 checkVariables。
func (uc *StackUsecase) SaveRevision(ctx context.Context, userID, stackID string, in RevisionInput) (*Revision, error) {
	in.Note = strings.TrimSpace(in.Note)
	revID, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	err = uc.k.inStackTxAs(ctx, userID, stackID, true, func(ctx context.Context, tx txrun.Tx, _ *Control, s *Stack) error {
		if err := notTransferring(s); err != nil {
			return err
		}
		if s.Status == pc.StackDestroyed {
			return detail(ErrStackState, "the stack has been destroyed")
		}
		prev, err := uc.k.Revisions.Latest(ctx, stackID)
		if err != nil {
			return err
		}
		versionID := in.TemplateVersionID
		if versionID == "" {
			versionID = prev.TemplateVersionID
		}
		version, err := uc.k.Versions.Get(ctx, versionID)
		if err != nil {
			return invalidIfMissing(err, "the template version does not exist")
		}
		versionChanged := versionID != prev.TemplateVersionID
		if versionChanged {
			if version.TemplateID != s.TemplateID {
				return detail(ErrInvalid, "the template version does not belong to the stack's template")
			}
			tpl, err := uc.k.Templates.Get(ctx, s.TemplateID)
			if err != nil {
				return err
			}
			// 换到别的版本才查（启用、可申请、校验通过）；沿用原版本只改变量的不受后来收紧的影响。
			if err := uc.k.templateUsable(ctx, userID, tpl, version); err != nil {
				return invalidIfMissing(err, "the template does not exist")
			}
		}
		refs, err := uc.k.References.List(ctx, stackID)
		if err != nil {
			return err
		}
		if err := checkReferences(stackID, version.Variables, in.Variables, refs); err != nil {
			return err
		}
		snaps, err := uc.resolveReferences(ctx, sc, refs)
		if err != nil {
			return err
		}
		vars, err := checkVariables(varsInput{
			Defs: version.Variables, Values: in.Variables, Secrets: in.Secrets, RefVars: refVars(refs),
			Prev: prev, StackStatus: s.Status,
		})
		if err != nil {
			return err
		}
		secretsKept := vars.Carry || (len(in.Secrets) == 0 && len(prev.SecretNames) == 0)
		sameVars := sameValues(prev.Variables, vars.Values) && secretsKept
		if !versionChanged && sameVars && slices.Equal(prev.Refs, snaps) {
			return detail(ErrInvalid, "nothing changed since the latest revision")
		}
		rev := &Revision{
			ID: revID, StackID: stackID, TemplateVersionID: versionID, Variables: vars.Values, SecretNames: vars.SecretNames,
			Refs: snaps, Note: in.Note,
			// 只升级了模板版本：变量与引用关系都没变。
			Upgrade: versionChanged && sameVars && sameRefTargets(prev.Refs, snaps),
		}
		carryFrom := ""
		var sealed []byte
		if vars.Carry {
			carryFrom = prev.ID
		} else if sealed, err = uc.sealSecrets(in.Secrets); err != nil {
			return err
		}
		if err := uc.k.Revisions.Create(ctx, tx, rev, sealed, carryFrom, userID); err != nil {
			return err
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objStack, ObjectID: stackID, ObjectName: s.Name, Action: actSaveRevision,
			Summary: "保存修订",
			Detail: map[string]any{
				"revision_id": revID, "seq": rev.Seq, "template_version_id": versionID, "upgrade": rev.Upgrade,
				"variables": slices.Sorted(maps.Keys(rev.Variables)), "sensitive_variables": rev.SecretNames,
				"sensitive_replaced": !vars.Carry && len(in.Secrets) > 0,
			},
		})
	})
	if err != nil {
		return nil, err
	}
	return uc.k.Revisions.Get(ctx, revID)
}

// sameRefTargets 两组引用快照指向的（变量、下层栈、输出）是否相同（不比较取值）。
func sameRefTargets(a, b []pc.ReferenceSnapshot) bool {
	return slices.EqualFunc(a, b, func(x, y pc.ReferenceSnapshot) bool {
		return x.Variable == y.Variable && x.SourceStackID == y.SourceStackID && x.Output == y.Output
	})
}

// SetReferences 整组替换栈的跨栈引用。引用只读、单向、不成环，且新增的引用只能上层引用下层
// （已登记的引用原样保留时不再判定，见 freshReferences）；下一次保存修订时取值并固化。
func (uc *StackUsecase) SetReferences(ctx context.Context, userID, stackID string, refs []Reference) ([]Reference, error) {
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	err = uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		// 成环检查与写入对其它实例互斥：两个栈同时互相引用时只有一个能成功。
		if err := uc.k.References.LockGraph(ctx, tx); err != nil {
			return err
		}
		s, err := uc.k.Stacks.Lock(ctx, tx, stackID)
		if err != nil {
			return err
		}
		if err := requireWrite(sc, s); err != nil {
			return err
		}
		if err := notTransferring(s); err != nil {
			return err
		}
		if s.Status == pc.StackDestroyed {
			return detail(ErrStackState, "the stack has been destroyed")
		}
		before, err := uc.k.References.List(ctx, stackID)
		if err != nil {
			return err
		}
		latest, err := uc.k.Revisions.Latest(ctx, stackID)
		if err != nil {
			return err
		}
		version, err := uc.k.Versions.Get(ctx, latest.TemplateVersionID)
		if err != nil {
			return err
		}
		if err := checkReferences(stackID, version.Variables, latest.Variables, refs); err != nil {
			return err
		}
		tpl, err := uc.k.Templates.Get(ctx, s.TemplateID)
		if err != nil {
			return err
		}
		if err := uc.checkReferenceDirection(ctx, tpl.Layer, freshReferences(before, refs)); err != nil {
			return err
		}
		if _, err := uc.resolveReferences(ctx, sc, refs); err != nil {
			return err
		}
		sources := make([]string, 0, len(refs))
		for _, r := range refs {
			sources = append(sources, r.SourceStackID)
		}
		cyclic, err := reachable(stackID, sources, func(ids []string) (map[string][]string, error) {
			return uc.k.References.Edges(ctx, ids)
		})
		if err != nil {
			return err
		}
		if cyclic {
			return refInvalid("these references would form a cycle between stacks")
		}
		if err := uc.k.References.Replace(ctx, tx, stackID, refs, userID); err != nil {
			return err
		}
		d, changed := auditevent.Diff(map[string]any{"references": refList(before)}, map[string]any{"references": refList(refs)})
		if !changed {
			return nil
		}
		return uc.k.record(ctx, tx, auditevent.Entry{ObjectType: objStack, ObjectID: stackID, ObjectName: s.Name, Action: actSetReferences, Detail: d})
	})
	if err != nil {
		return nil, err
	}
	return uc.k.References.List(ctx, stackID)
}

// refList 引用在变更记录里的写法（按变量名升序）。
func refList(refs []Reference) []string {
	out := make([]string, 0, len(refs))
	for _, r := range refs {
		out = append(out, r.Variable+" <- "+r.SourceStackID+"."+r.Output)
	}
	slices.Sort(out)
	return out
}

// ---------------------------------------------------------------------------
// 栈的只读查询：先过数据范围（看不到的栈按不存在返回），再查
// ---------------------------------------------------------------------------

// ListRevisions 分页查询栈的修订。
func (uc *StackUsecase) ListRevisions(ctx context.Context, userID, stackID string, page, pageSize int64) ([]*Revision, int64, error) {
	if _, err := uc.k.stackRead(ctx, userID, stackID); err != nil {
		return nil, 0, err
	}
	page, pageSize = paging.Normalize(page, pageSize)
	return uc.k.Revisions.List(ctx, stackID, page, pageSize)
}

// ListResources 分页查询栈当前状态里的资源。
func (uc *StackUsecase) ListResources(ctx context.Context, userID, stackID, keyword string, page, pageSize int64) ([]*StackResource, int64, error) {
	if _, err := uc.k.stackRead(ctx, userID, stackID); err != nil {
		return nil, 0, err
	}
	page, pageSize = paging.Normalize(page, pageSize)
	items, total, err := uc.k.States.ListResources(ctx, stackID, strings.TrimSpace(keyword), page, pageSize)
	if err != nil || uc.k.Index == nil || len(items) == 0 {
		return items, total, err
	}
	// 资源管理里有没有登记（一页一次批量查询）。查不到登记情况不影响资源列表本身。
	ids := make([]string, 0, len(items))
	for _, r := range items {
		if r.ExternalID != "" {
			ids = append(ids, r.ExternalID)
		}
	}
	registered, err := uc.k.Index.Registered(ctx, ids)
	if err != nil {
		uc.k.Log.WarnContext(ctx, "provision: inventory lookup failed, registration is not shown", "stack", stackID, "error", err)
		return items, total, nil
	}
	for _, r := range items {
		r.CIID = registered[r.ExternalID]
	}
	return items, total, nil
}

// ListStateVersions 分页查询栈的状态版本（只有元数据）。
func (uc *StackUsecase) ListStateVersions(ctx context.Context, userID, stackID string, page, pageSize int64) ([]*StateVersion, int64, error) {
	if _, err := uc.k.stackRead(ctx, userID, stackID); err != nil {
		return nil, 0, err
	}
	page, pageSize = paging.Normalize(page, pageSize)
	return uc.k.States.ListVersions(ctx, stackID, page, pageSize)
}

// Output 栈的一个输出值；敏感输出没有取值。
type Output struct {
	Name      string
	Sensitive bool
	Value     json.RawMessage
}

// Outputs 栈当前状态的输出（按名称升序）与其所属的状态序号。
func (uc *StackUsecase) Outputs(ctx context.Context, userID, stackID string) (int64, []Output, error) {
	if _, err := uc.k.stackRead(ctx, userID, stackID); err != nil {
		return 0, nil, err
	}
	serial, outputs, err := uc.k.States.Outputs(ctx, stackID)
	if err != nil {
		return 0, nil, err
	}
	out := make([]Output, 0, len(outputs))
	for name, o := range outputs {
		item := Output{Name: name, Sensitive: o.Sensitive}
		if !o.Sensitive {
			item.Value = o.Value
		}
		out = append(out, item)
	}
	slices.SortFunc(out, func(a, b Output) int { return strings.Compare(a.Name, b.Name) })
	return serial, out, nil
}
