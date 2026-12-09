package biz

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// ---------------------------------------------------------------------------
// 模板版本（§3.1 模板、§6.9）：内置模板是每个 key 的 0 版，在它之上派生新版本。
// 状态机：draft（可编辑、可自测）→ canary（只对灰度项目可见）→ released（全量；同 key 只有一个 released，
// 发布新 released 时旧的置 withdrawn 并记「被 vN 取代」）；canary / released → withdrawn（撤回；不自动恢复旧版本，
// 没有 released 时模板列表退回内置的 0 版）。流水线记引用 <key>@<version>，有新 released 时提示可升级。
// ---------------------------------------------------------------------------

// 模板版本状态。
const (
	TemplateDraft     = "draft"
	TemplateCanary    = "canary"
	TemplateReleased  = "released"
	TemplateWithdrawn = "withdrawn"
	// TemplateBuiltin 内置模板在列表里的状态标记（不落库）。
	TemplateBuiltin = "builtin"
)

// TemplateVersion 模板的一个版本（cicd_template 一行）。
type TemplateVersion struct {
	ID             string
	Key            string
	Version        int32
	Name           string
	Description    string
	Languages      []string
	Params         []TemplateParam
	YAML           string
	Status         string
	CanaryProjects []string
	SelfTestRunID  string
	SelfTestStatus int32
	Note           string
	// UsageCount 引用本版本的流水线数（用例填充）。
	UsageCount     int64
	CreateUser     string
	CreateUserName string
	UpdateUser     string
	UpdateUserName string
	CreateTime     time.Time
	UpdateTime     time.Time
}

// Ref 模板引用 <key>@<version>。
func (v *TemplateVersion) Ref() string { return TemplateRef(v.Key, v.Version) }

// TemplateRef 拼模板引用。
func TemplateRef(key string, version int32) string { return key + "@" + strconv.Itoa(int(version)) }

// template 版本转成可渲染的模板（release 标记按 key 判断：只有内置的发布模板是发布流水线）。
func (v *TemplateVersion) template() *Template {
	return &Template{
		Key: v.Key, Name: v.Name, Description: v.Description, Languages: v.Languages, Params: v.Params, Release: v.Key == TemplateRelease,
		Version: v.Version, Ref: v.Ref(), Status: v.Status, yaml: v.YAML,
	}
}

var (
	templateKeyPattern   = regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`)
	templateParamPattern = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,31}$`)
)

// ParseTemplateRef 解析 <key>@<version>（没有 @ 视为版本 -1 = 「最新」）；不合法返回 ok=false。
func ParseTemplateRef(ref string) (key string, version int32, ok bool) {
	ref = strings.TrimSpace(ref)
	key, ver, hasVer := strings.Cut(ref, "@")
	if !templateKeyPattern.MatchString(key) {
		return "", 0, false
	}
	if !hasVer {
		return key, -1, true
	}
	n, err := strconv.Atoi(ver)
	if err != nil || n < 0 || n > 1_000_000 {
		return "", 0, false
	}
	return key, int32(n), true //nolint:gosec // 上面已限定 ≤ 1_000_000
}

// TemplateRepo 模板版本仓储。
type TemplateRepo interface {
	// List key 为空 = 全部；key 升序、版本号降序。
	List(ctx context.Context, key string) ([]*TemplateVersion, error)
	// Get 不存在返回 ErrTemplateNotFound。
	Get(ctx context.Context, id string) (*TemplateVersion, error)
	// ByRef 按 key + 版本号取；不存在返回 ErrTemplateNotFound。
	ByRef(ctx context.Context, key string, version int32) (*TemplateVersion, error)
	// Create 版本号由仓储分配（同 key 最大版本 + 1）并写回 v.Version。
	Create(ctx context.Context, v *TemplateVersion, actor string) error
	// Update 改草稿内容（名称 / 说明 / 语言 / 参数 / YAML / 备注）。
	Update(ctx context.Context, v *TemplateVersion, actor string) error
	// LockKeyTx 事务内锁住同 key 的状态变更（publish / withdraw 串行）。
	LockKeyTx(ctx context.Context, tx Tx, key string) error
	// SetStatusTx 现状态为 expect 时置状态、灰度项目与备注；状态已变返回 ErrTemplateState。
	SetStatusTx(ctx context.Context, tx Tx, id, expect, status string, canary []string, note, actor string) error
	// SupersedeReleasedTx 同 key 除 exceptID 外的 released 置 withdrawn 并记备注；返回条数。
	SupersedeReleasedTx(ctx context.Context, tx Tx, key, exceptID, note, actor string) (int, error)
	// SetSelfTest 记自测运行与状态。
	SetSelfTest(ctx context.Context, id, runID string, status int32) error
	// Visible 对这些项目可见的版本：全部 released + canary_projects 与 projectIDs 有交集的 canary（all 为真时全部 canary）。
	Visible(ctx context.Context, projectIDs []string, all bool) ([]*TemplateVersion, error)
	// LatestReleased 各 key 当前的 released 版本。
	LatestReleased(ctx context.Context) (map[string]*TemplateVersion, error)
	// Usage 各模板引用（<key>@<version>）被多少条流水线引用。
	Usage(ctx context.Context, refs []string) (map[string]int64, error)
}

// TemplateVersionDeps 模板版本用例的依赖。
type TemplateVersionDeps struct {
	Txs       TxManager
	Repo      TemplateRepo
	Settings  SettingRepo
	Pipelines *PipelineUsecase
	PipeRepo  PipelineRepo
	Apps      ApplicationRepo
	Runs      RunRepo
	Scopes    *ScopeUsecase
	Dir       Directory
	Clock     Clock
	Log       *slog.Logger
}

// TemplateVersionUsecase 模板版本：派生、编辑、自测、分级发布、撤回、比较（管理端；接口权限由授权中间件把关）。
type TemplateVersionUsecase struct {
	d TemplateVersionDeps
}

// NewTemplateVersionUsecase new a TemplateVersionUsecase.
func NewTemplateVersionUsecase(d TemplateVersionDeps) *TemplateVersionUsecase {
	if d.Clock == nil {
		d.Clock = time.Now
	}
	if d.Log == nil {
		d.Log = slog.Default()
	}
	return &TemplateVersionUsecase{d: d}
}

// List 版本列表（附使用数、显示名；自测状态按运行结果回填）。
func (uc *TemplateVersionUsecase) List(ctx context.Context, key string) ([]*TemplateVersion, error) {
	key = strings.TrimSpace(key)
	if key != "" && !templateKeyPattern.MatchString(key) {
		return nil, detail(ErrTemplateInvalid, "invalid template key")
	}
	items, err := uc.d.Repo.List(ctx, key)
	if err != nil {
		return nil, err
	}
	uc.fill(ctx, items)
	return items, nil
}

// Get 版本详情。
func (uc *TemplateVersionUsecase) Get(ctx context.Context, id string) (*TemplateVersion, error) {
	if !idgen.IsUUID(id) {
		return nil, ErrTemplateNotFound
	}
	v, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	uc.fill(ctx, []*TemplateVersion{v})
	return v, nil
}

// fill 使用数、显示名、自测状态回填。
func (uc *TemplateVersionUsecase) fill(ctx context.Context, items []*TemplateVersion) {
	if len(items) == 0 {
		return
	}
	refs := make([]string, 0, len(items))
	var users []string
	for _, v := range items {
		refs = append(refs, v.Ref())
		users = append(users, v.CreateUser, v.UpdateUser)
		uc.refreshSelfTest(ctx, v)
	}
	usage, _ := uc.d.Repo.Usage(ctx, refs)
	names, _ := uc.d.Dir.UserNames(ctx, users)
	for _, v := range items {
		v.UsageCount = usage[v.Ref()]
		v.CreateUserName, v.UpdateUserName = names[v.CreateUser], names[v.UpdateUser]
	}
}

// refreshSelfTest 自测运行结束后把终态写回版本。
func (uc *TemplateVersionUsecase) refreshSelfTest(ctx context.Context, v *TemplateVersion) {
	if v.SelfTestRunID == "" || !cc.RunActive(v.SelfTestStatus) {
		return
	}
	run, err := uc.d.Runs.Get(ctx, v.SelfTestRunID)
	if err != nil || run.Status == v.SelfTestStatus {
		return
	}
	v.SelfTestStatus = run.Status
	_ = uc.d.Repo.SetSelfTest(ctx, v.ID, v.SelfTestRunID, run.Status)
}

// CreateTemplateInput 新建草稿的来源。
type CreateTemplateInput struct {
	Key            string
	FromVersionID  string
	FromPipelineID string
	Name           string
	Description    string
	Note           string
}

// Create 新建草稿：从内置模板（key）、已有版本（FromVersionID）或平台定义的流水线（FromPipelineID）派生。
func (uc *TemplateVersionUsecase) Create(ctx context.Context, userID string, in CreateTemplateInput) (*TemplateVersion, error) {
	in.Key = strings.TrimSpace(in.Key)
	in.Name = strings.TrimSpace(in.Name)
	v := &TemplateVersion{Status: TemplateDraft, Description: strings.TrimSpace(in.Description), Note: truncateRunes(strings.TrimSpace(in.Note), 512)}
	switch {
	case in.FromVersionID != "":
		if !idgen.IsUUID(in.FromVersionID) {
			return nil, ErrTemplateNotFound
		}
		src, err := uc.d.Repo.Get(ctx, in.FromVersionID)
		if err != nil {
			return nil, err
		}
		if in.Key != "" && in.Key != src.Key {
			return nil, detail(ErrTemplateInvalid, "key must match the source version (%s)", src.Key)
		}
		v.Key, v.Name, v.Languages, v.Params, v.YAML = src.Key, src.Name, src.Languages, src.Params, src.YAML
		if v.Description == "" {
			v.Description = src.Description
		}
	case in.FromPipelineID != "":
		if !idgen.IsUUID(in.FromPipelineID) {
			return nil, ErrPipelineNotFound
		}
		p, err := uc.d.PipeRepo.Get(ctx, in.FromPipelineID)
		if err != nil {
			return nil, err
		}
		if _, err := uc.d.Scopes.Require(ctx, userID, p.ProjectID, cc.LevelView); err != nil {
			return nil, err
		}
		if p.Source != cc.SourcePlatform || strings.TrimSpace(p.YAML) == "" {
			return nil, detail(ErrTemplateInvalid, "only a platform-defined pipeline with YAML can be saved as a template")
		}
		if in.Key == "" {
			return nil, detail(ErrTemplateInvalid, "key is required when saving a pipeline as a template")
		}
		v.Key, v.Name, v.YAML = in.Key, p.Name, p.YAML
		if v.Description == "" {
			v.Description = p.Description
		}
	default:
		t := TemplateByKey(in.Key)
		if t == nil {
			if in.Key == "" {
				return nil, detail(ErrTemplateInvalid, "key is required")
			}
			return nil, detail(ErrTemplateNotFound, "no built-in template %q; derive from an existing version or save a pipeline as a template", in.Key)
		}
		v.Key, v.Name, v.Languages, v.Params, v.YAML = t.Key, t.Name, t.Languages, t.Params, t.yaml
		if v.Description == "" {
			v.Description = t.Description
		}
	}
	if !templateKeyPattern.MatchString(v.Key) {
		return nil, detail(ErrTemplateInvalid, "key must be lowercase letters, digits or '-', starting with a letter, at most 32 characters")
	}
	if in.Name != "" {
		v.Name = in.Name
	}
	if v.Name == "" || len(v.Name) > 64 {
		return nil, detail(ErrTemplateInvalid, "name must be 1-64 characters")
	}
	if err := uc.d.Repo.Create(ctx, v, userID); err != nil {
		return nil, err
	}
	return uc.Get(ctx, v.ID)
}

// UpdateTemplateInput 草稿的可编辑内容。
type UpdateTemplateInput struct {
	Name        string
	Description string
	Languages   []string
	Params      []TemplateParam
	YAML        string
	Note        string
}

// Update 编辑草稿；保存前按参数缺省值渲染并编译校验、扫密钥。
func (uc *TemplateVersionUsecase) Update(ctx context.Context, userID, id string, in UpdateTemplateInput) (*TemplateVersion, error) {
	v, err := uc.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if v.Status != TemplateDraft {
		return nil, detail(ErrTemplateState, "only a draft can be edited; derive a new version instead")
	}
	in.Name = strings.TrimSpace(in.Name)
	if in.Name == "" || utf8.RuneCountInString(in.Name) > 64 {
		return nil, detail(ErrTemplateInvalid, "name must be 1-64 characters")
	}
	if utf8.RuneCountInString(in.Description) > 255 {
		return nil, detail(ErrTemplateInvalid, "description is too long")
	}
	langs := make([]string, 0, len(in.Languages))
	for _, l := range in.Languages {
		l = strings.ToLower(strings.TrimSpace(l))
		if l != "" && !cc.ValidLabel(l) {
			return nil, detail(ErrTemplateInvalid, "language %q is invalid", l)
		}
		if l != "" && !containsStr(langs, l) {
			langs = append(langs, l)
		}
	}
	if err := validateTemplateParams(in.Params); err != nil {
		return nil, err
	}
	if err := lintTemplate(in.Params, in.YAML); err != nil {
		return nil, err
	}
	v.Name, v.Description, v.Languages, v.Params, v.YAML, v.Note = in.Name, strings.TrimSpace(in.Description), langs, in.Params, in.YAML, truncateRunes(strings.TrimSpace(in.Note), 512)
	if err := uc.d.Repo.Update(ctx, v, userID); err != nil {
		return nil, err
	}
	return uc.Get(ctx, id)
}

// validateTemplateParams 参数表：代码合法且唯一、类型受支持、枚举要有选项、布尔缺省值合法。
func validateTemplateParams(params []TemplateParam) error {
	seen := make(map[string]struct{}, len(params))
	for i := range params {
		p := &params[i]
		p.Code = strings.TrimSpace(p.Code)
		p.Name = strings.TrimSpace(p.Name)
		p.Default = strings.TrimSpace(p.Default)
		switch {
		case !templateParamPattern.MatchString(p.Code):
			return detail(ErrTemplateInvalid, "parameter code %q is invalid (lowercase letters, digits, '_')", p.Code)
		case len(p.Name) > 64 || len(p.Description) > 255 || len(p.Default) > 1024:
			return detail(ErrTemplateInvalid, "parameter %q has an over-long name, description or default", p.Code)
		case !cc.ValidInputType(p.Type):
			return detail(ErrTemplateInvalid, "parameter %q has unknown type %q", p.Code, p.Type)
		case p.Type == cc.InputEnum && len(p.Options) == 0:
			return detail(ErrTemplateInvalid, "enum parameter %q needs options", p.Code)
		case p.Type == cc.InputBool && p.Default != "" && p.Default != "true" && p.Default != "false":
			return detail(ErrTemplateInvalid, "bool parameter %q default must be true or false", p.Code)
		case len(p.Options) > 50:
			return detail(ErrTemplateInvalid, "parameter %q has too many options", p.Code)
		}
		if _, dup := seen[p.Code]; dup {
			return detail(ErrTemplateInvalid, "duplicate parameter %q", p.Code)
		}
		seen[p.Code] = struct{}{}
	}
	return nil
}

// lintTemplate 模板 YAML 校验：引用的参数都已声明；按缺省值渲染后能编译；不含密钥。
func lintTemplate(params []TemplateParam, yamlText string) error {
	if strings.TrimSpace(yamlText) == "" {
		return detail(ErrTemplateInvalid, "yaml is required")
	}
	declared := make(map[string]struct{}, len(params))
	for _, p := range params {
		declared[p.Code] = struct{}{}
	}
	for _, m := range paramRefPattern.FindAllStringSubmatch(yamlText, -1) {
		if _, ok := declared[m[1]]; !ok {
			return detail(ErrTemplateInvalid, "yaml references undeclared parameter %q", m[1])
		}
	}
	t := &Template{Params: params, yaml: yamlText}
	rendered, err := t.Render(nil)
	if err != nil {
		return detail(ErrTemplateInvalid, "render with defaults: %s", Message(err))
	}
	if _, issues := CompileYAML(rendered); len(issues) > 0 {
		return detail(ErrTemplateInvalid, "rendered pipeline is invalid: %s", issues[0].Error())
	}
	if hits := ScanSecretsYAML(yamlText); len(hits) > 0 {
		return secretHitError(ErrTemplateInvalid, hits, "yaml")
	}
	return nil
}

// selfTestPipelineName 自测用的隐藏流水线名（每个 key 一条，归探针示例应用所在项目，分组 selftest）。
func selfTestPipelineName(key string) string { return "tpl-selftest-" + key }

const selfTestGroup = "selftest"

// SelfTest 自测：按缺省参数渲染，在探针流水线所绑定的示例应用上以隐藏流水线跑一次（触发改成只有手动，避免被 webhook 带起）。
func (uc *TemplateVersionUsecase) SelfTest(ctx context.Context, userID, id string) (*TemplateVersion, *Run, error) {
	v, err := uc.Get(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	switch {
	case v.Status == TemplateWithdrawn:
		return nil, nil, detail(ErrTemplateState, "a withdrawn version cannot be self-tested")
	case v.Key == TemplateRelease:
		return nil, nil, detail(ErrTemplateState, "release templates cannot be self-tested (they run only inside a release)")
	}
	probe, err := uc.d.Settings.GetProbe(ctx)
	if err != nil {
		return nil, nil, err
	}
	if probe.PipelineID == "" {
		return nil, nil, detail(ErrTemplateState, "configure the probe pipeline first: self-tests run on its sample application")
	}
	probePipe, err := uc.d.PipeRepo.Get(ctx, probe.PipelineID)
	if err != nil {
		return nil, nil, err
	}
	if probePipe.AppID == "" {
		return nil, nil, detail(ErrTemplateState, "the probe pipeline must be bound to a sample application")
	}
	app, err := uc.d.Apps.Get(ctx, probePipe.AppID)
	if err != nil {
		return nil, nil, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, app.ProjectID, cc.LevelDevelop); err != nil {
		return nil, nil, err
	}
	rendered, err := v.template().Render(nil)
	if err != nil {
		return nil, nil, err
	}
	spec, issues := CompileYAML(rendered)
	if len(issues) > 0 {
		return nil, nil, compileError(issues)
	}
	spec.Triggers = cc.Triggers{Manual: &cc.ManualTrigger{}}
	hidden, err := uc.ensureSelfTestPipeline(ctx, userID, app, v, rendered, spec)
	if err != nil {
		return nil, nil, err
	}
	run, err := uc.d.Pipelines.Run(ctx, userID, hidden.ID, "", nil)
	if err != nil {
		return nil, nil, err
	}
	if err := uc.d.Repo.SetSelfTest(ctx, v.ID, run.ID, run.Status); err != nil {
		return nil, nil, err
	}
	v.SelfTestRunID, v.SelfTestStatus = run.ID, run.Status
	return v, run, nil
}

// ensureSelfTestPipeline 建或更新隐藏流水线（直接写仓储：规格的触发已改成只有手动，不走 normalize 的重新编译）。
func (uc *TemplateVersionUsecase) ensureSelfTestPipeline(ctx context.Context, userID string, app *Application, v *TemplateVersion, yamlText string, spec *cc.Spec) (*Pipeline, error) {
	name := selfTestPipelineName(v.Key)
	existing, _, err := uc.d.PipeRepo.List(ctx, PipelineFilter{ProjectID: app.ProjectID, ProjectIDs: []string{app.ProjectID}, Keyword: name, GroupName: selfTestGroup}, 1, 50)
	if err != nil {
		return nil, err
	}
	p := &Pipeline{
		ProjectID: app.ProjectID, AppID: app.ID, Name: name, Source: cc.SourcePlatform, YAML: yamlText, Spec: spec, GroupName: selfTestGroup,
		Tags: []string{"selftest"}, Owner: userID, Enabled: true, Description: "模板自测：" + v.Ref() + "（自动维护，请勿手改）", TemplateRef: v.Ref(),
	}
	for _, e := range existing {
		if e.Name == name {
			p.ID = e.ID
			if err := uc.d.PipeRepo.Update(ctx, p, e.Version, userID); err != nil {
				return nil, err
			}
			return uc.d.PipeRepo.Get(ctx, e.ID)
		}
	}
	if p.ID, err = idgen.NewID(); err != nil {
		return nil, err
	}
	if err := uc.d.PipeRepo.Create(ctx, p, userID); err != nil {
		return nil, err
	}
	return uc.d.PipeRepo.Get(ctx, p.ID)
}

// Publish 发布：canary 非空 → canary（只对这些项目可见）；空 → released（同 key 旧的 released 置 withdrawn）。
func (uc *TemplateVersionUsecase) Publish(ctx context.Context, userID, id string, canary []string, note string) (*TemplateVersion, error) {
	v, err := uc.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(canary))
	for _, c := range canary {
		c = strings.TrimSpace(c)
		if !idgen.IsUUID(c) {
			return nil, detail(ErrTemplateInvalid, "invalid canary project id %q", c)
		}
		if !containsStr(ids, c) {
			ids = append(ids, c)
		}
	}
	next, err := templateTransition(v.Status, templateActionPublish, len(ids) > 0)
	if err != nil {
		return nil, err
	}
	note = truncateRunes(strings.TrimSpace(note), 512)
	// 同 key 加锁 + 按预读状态 CAS：两个人同时发布同一 key 只有一个成功，不会出现两个 released。
	if err := uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		if err := uc.d.Repo.LockKeyTx(ctx, tx, v.Key); err != nil {
			return err
		}
		if next == TemplateReleased {
			if _, err := uc.d.Repo.SupersedeReleasedTx(ctx, tx, v.Key, v.ID, fmt.Sprintf("superseded by v%d", v.Version), userID); err != nil {
				return err
			}
			ids = nil
		}
		return uc.d.Repo.SetStatusTx(ctx, tx, v.ID, v.Status, next, ids, note, userID)
	}); err != nil {
		return nil, err
	}
	return uc.Get(ctx, id)
}

// Withdraw 撤回 canary / released。
func (uc *TemplateVersionUsecase) Withdraw(ctx context.Context, userID, id, note string) (*TemplateVersion, error) {
	v, err := uc.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	next, err := templateTransition(v.Status, templateActionWithdraw, false)
	if err != nil {
		return nil, err
	}
	if err := uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		if err := uc.d.Repo.LockKeyTx(ctx, tx, v.Key); err != nil {
			return err
		}
		return uc.d.Repo.SetStatusTx(ctx, tx, v.ID, v.Status, next, nil, truncateRunes(strings.TrimSpace(note), 512), userID)
	}); err != nil {
		return nil, err
	}
	return uc.Get(ctx, id)
}

// TemplateDiff 两个版本的 YAML 行差异。
type TemplateDiff struct {
	AgainstLabel string
	Lines        []DiffLine
	Added        int
	Removed      int
}

// Diff 与另一版本比较：against 为版本 ID、"0" / "builtin"（内置）或空（同 key 当前 released，没有则内置）。
func (uc *TemplateVersionUsecase) Diff(ctx context.Context, id, against string) (*TemplateDiff, error) {
	v, err := uc.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	var baseYAML, label string
	against = strings.TrimSpace(against)
	switch against {
	case "", "0", TemplateBuiltin:
		var released *TemplateVersion
		if against == "" {
			latest, err := uc.d.Repo.LatestReleased(ctx)
			if err != nil {
				return nil, err
			}
			if r := latest[v.Key]; r != nil && r.ID != v.ID {
				released = r
			}
		}
		if released != nil {
			baseYAML, label = released.YAML, released.Ref()+" "+released.Status
		} else {
			t := TemplateByKey(v.Key)
			if t == nil {
				return nil, detail(ErrTemplateNotFound, "template %q has no built-in version to compare with", v.Key)
			}
			baseYAML, label = t.yaml, TemplateRef(t.Key, 0)+" "+TemplateBuiltin
		}
	default:
		if !idgen.IsUUID(against) {
			return nil, ErrTemplateNotFound
		}
		other, err := uc.d.Repo.Get(ctx, against)
		if err != nil {
			return nil, err
		}
		baseYAML, label = other.YAML, other.Ref()+" "+other.Status
	}
	lines, added, removed := DiffLines(baseYAML, v.YAML)
	return &TemplateDiff{AgainstLabel: label, Lines: lines, Added: added, Removed: removed}, nil
}

// sortTemplates 按 key 升序、版本降序（列表接口的稳定顺序）。
func sortTemplates(items []*TemplateVersion) {
	sort.SliceStable(items, func(i, j int) bool {
		if items[i].Key != items[j].Key {
			return items[i].Key < items[j].Key
		}
		return items[i].Version > items[j].Version
	})
}
