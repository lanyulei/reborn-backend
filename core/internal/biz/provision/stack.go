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
type StackUsecase struct {
	k *Kernel
}

// NewStackUsecase new a StackUsecase.
func NewStackUsecase(k *Kernel) *StackUsecase { return &StackUsecase{k: k} }

// StackDetail 栈详情：栈、最新的修订、当前登记的跨栈引用。
type StackDetail struct {
	Stack      *Stack
	Latest     *Revision
	References []Reference
}

// List 分页查询栈。
func (uc *StackUsecase) List(ctx context.Context, f StackFilter) ([]*Stack, int64, error) {
	f.Page, f.PageSize = paging.Normalize(f.Page, f.PageSize)
	f.Keyword = strings.TrimSpace(f.Keyword)
	return uc.k.Stacks.List(ctx, f)
}

// Get 查看栈。
func (uc *StackUsecase) Get(ctx context.Context, id string) (*StackDetail, error) {
	s, err := uc.k.Stacks.Get(ctx, id)
	if err != nil {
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
	return &StackDetail{Stack: s, Latest: latest, References: refs}, nil
}

// ListRevisions 分页查询栈的修订。
func (uc *StackUsecase) ListRevisions(ctx context.Context, stackID string, page, pageSize int64) ([]*Revision, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	return uc.k.Revisions.List(ctx, stackID, page, pageSize)
}

// ListResources 分页查询栈当前状态里的资源。
func (uc *StackUsecase) ListResources(ctx context.Context, stackID, keyword string, page, pageSize int64) ([]*StackResource, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	return uc.k.States.ListResources(ctx, stackID, strings.TrimSpace(keyword), page, pageSize)
}

// ListStateVersions 分页查询栈的状态版本（只有元数据）。
func (uc *StackUsecase) ListStateVersions(ctx context.Context, stackID string, page, pageSize int64) ([]*StateVersion, int64, error) {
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
func (uc *StackUsecase) Outputs(ctx context.Context, stackID string) (int64, []Output, error) {
	if _, err := uc.k.Stacks.Get(ctx, stackID); err != nil {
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

// resolveReferences 逐条取跨栈引用当前的快照：下层栈须存在、未销毁，输出须在其当前状态里且不敏感。
func (uc *StackUsecase) resolveReferences(ctx context.Context, refs []Reference) ([]pc.ReferenceSnapshot, error) {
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
			if kerrIs(err, ErrNotFound) {
				return nil, refInvalid("the stack referenced by variable %q does not exist", r.Variable)
			}
			if err != nil {
				return nil, err
			}
			if s.Status == pc.StackDestroyed {
				return nil, refInvalid("stack %q has been destroyed and cannot be referenced", s.Name)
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

// Create 新建栈并写入第 1 个修订；不执行任何运行。生产环境的栈「禁止销毁」强制打开。
func (uc *StackUsecase) Create(ctx context.Context, userID string, in StackCreate) (*Stack, *Revision, error) {
	in.Name = strings.TrimSpace(in.Name)
	in.Description = strings.TrimSpace(in.Description)
	in.Env = strings.TrimSpace(in.Env)
	in.Note = strings.TrimSpace(in.Note)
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
	}
	stackID, err := idgen.NewID()
	if err != nil {
		return nil, nil, err
	}
	revID, err := idgen.NewID()
	if err != nil {
		return nil, nil, err
	}
	s := &Stack{
		ID: stackID, Name: in.Name, Description: in.Description, TemplateID: in.TemplateID, AccountID: in.AccountID,
		Region: in.Region, Env: in.Env, Production: in.Production, Tier: in.Tier, OwnerUser: in.OwnerUser,
		DestroyProtect: in.DestroyProtect || in.Production, Status: pc.StackEmpty,
	}
	rev := &Revision{ID: revID, StackID: stackID, TemplateVersionID: in.TemplateVersionID, Note: in.Note}
	err = uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		tpl, err := uc.k.Templates.Get(ctx, in.TemplateID)
		if err != nil {
			return invalidIfMissing(err, "the template does not exist")
		}
		if !tpl.Enabled {
			return ErrTemplateDisabled
		}
		version, err := uc.k.Versions.Get(ctx, in.TemplateVersionID)
		if err != nil {
			return invalidIfMissing(err, "the template version does not exist")
		}
		if version.TemplateID != in.TemplateID {
			return detail(ErrInvalid, "the template version does not belong to the template")
		}
		if len(in.References) > 0 {
			if err := uc.k.References.LockGraph(ctx, tx); err != nil {
				return err
			}
		}
		if err := checkReferences(stackID, version.Variables, in.Variables, in.References); err != nil {
			return err
		}
		if rev.Refs, err = uc.resolveReferences(ctx, in.References); err != nil {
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
			"sensitive_variables": rev.SecretNames, "references": refVars(in.References),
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
	return created, saved, err
}

// Update 编辑栈的说明、负责人、环境、档位与「禁止销毁」开关。关闭开关记下操作人（此人之后不能批准本栈的销毁
// 许可）并单独留痕；生产环境的栈也只能经这里显式关闭。
func (uc *StackUsecase) Update(ctx context.Context, userID, id string, in StackUpdate, version int32) (*Stack, error) {
	in.Description = strings.TrimSpace(in.Description)
	in.Env = strings.TrimSpace(in.Env)
	switch {
	case !validTier(in.Tier):
		return nil, detail(ErrInvalid, "invalid tier %q", in.Tier)
	case !idgen.IsUUID(in.OwnerUser):
		return nil, detail(ErrInvalid, "owner_user is required")
	}
	err := uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		s, err := uc.k.Stacks.Lock(ctx, tx, id)
		if err != nil {
			return err
		}
		if s.Version != version {
			return ErrVersionConflict
		}
		before := stackMetaSnapshot(s)
		protectOff := s.DestroyProtect && !in.DestroyProtect
		s.Description, s.OwnerUser, s.Env, s.Tier, s.DestroyProtect = in.Description, in.OwnerUser, in.Env, in.Tier, in.DestroyProtect
		if protectOff {
			s.ProtectOffUser = userID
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
	}
}

// Delete 删除栈：只有空栈（从未写过状态）与已销毁的栈可删，且没有在途的运行与计划、不被其它未删除的栈引用。
func (uc *StackUsecase) Delete(ctx context.Context, userID, id string) error {
	return uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		// 与「别的栈新增对它的引用」互斥。
		if err := uc.k.References.LockGraph(ctx, tx); err != nil {
			return err
		}
		s, err := uc.k.Stacks.Lock(ctx, tx, id)
		if err != nil {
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
	err = uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		s, err := uc.k.Stacks.Lock(ctx, tx, stackID)
		if err != nil {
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
			if !tpl.Enabled {
				return ErrTemplateDisabled
			}
		}
		refs, err := uc.k.References.List(ctx, stackID)
		if err != nil {
			return err
		}
		if err := checkReferences(stackID, version.Variables, in.Variables, refs); err != nil {
			return err
		}
		snaps, err := uc.resolveReferences(ctx, refs)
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

// SetReferences 整组替换栈的跨栈引用。引用只读、单向、不成环；下一次保存修订时取值并固化。
func (uc *StackUsecase) SetReferences(ctx context.Context, userID, stackID string, refs []Reference) ([]Reference, error) {
	err := uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		// 成环检查与写入对其它实例互斥：两个栈同时互相引用时只有一个能成功。
		if err := uc.k.References.LockGraph(ctx, tx); err != nil {
			return err
		}
		s, err := uc.k.Stacks.Lock(ctx, tx, stackID)
		if err != nil {
			return err
		}
		if s.Status == pc.StackDestroyed {
			return detail(ErrStackState, "the stack has been destroyed")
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
		if _, err := uc.resolveReferences(ctx, refs); err != nil {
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
		before, err := uc.k.References.List(ctx, stackID)
		if err != nil {
			return err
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
