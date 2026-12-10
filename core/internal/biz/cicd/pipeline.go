package biz

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"

	"github.com/robfig/cron/v3"
)

// cronParser 标准 5 段 Cron（分 时 日 月 周）。
var cronParser = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)

// PipelineDeps 流水线用例的依赖。
type PipelineDeps struct {
	Repo        PipelineRepo
	Apps        ApplicationRepo
	Projects    ProjectRepo
	Scopes      *ScopeUsecase
	Dir         Directory
	Perms       Permissions
	Runs        *RunUsecase
	Integration *IntegrationUsecase
	Identities  IdentityRepo
	Templates   TemplateRepo
	// Settings 功能开关（kubernetes 执行器）；测试可为 nil。
	Settings SettingRepo
	Site     SiteURL
	Clock    Clock
	Log      *slog.Logger
}

// PipelineUsecase 流水线：定义的保存（编译 / 校验）、手动运行、收藏、API 触发令牌、内置模板。
type PipelineUsecase struct {
	d PipelineDeps
}

// NewPipelineUsecase new a PipelineUsecase.
func NewPipelineUsecase(d PipelineDeps) *PipelineUsecase {
	if d.Clock == nil {
		d.Clock = time.Now
	}
	if d.Log == nil {
		d.Log = slog.Default()
	}
	return &PipelineUsecase{d: d}
}

// List 分页查询流水线（按数据范围；可只看收藏）。
func (uc *PipelineUsecase) List(ctx context.Context, userID string, filter PipelineFilter, favorite bool, page, pageSize int64) ([]*Pipeline, int64, []string, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	access, err := uc.d.Scopes.Resolve(ctx, userID)
	if err != nil {
		return nil, 0, nil, err
	}
	ids, ok := VisibleProjectIDs(access, filter.ProjectID)
	if !ok || (ids != nil && len(ids) == 0) {
		return nil, 0, nil, nil
	}
	filter.ProjectIDs = ids
	filter.Keyword = strings.TrimSpace(filter.Keyword)
	if favorite {
		filter.FavoriteOf = userID
	}
	items, total, err := uc.d.Repo.List(ctx, filter, page, pageSize)
	if err != nil {
		return nil, 0, nil, err
	}
	groups, err := uc.d.Repo.Groups(ctx, filter)
	if err != nil {
		return nil, 0, nil, err
	}
	uc.fill(ctx, userID, items)
	return items, total, groups, nil
}

// Get 流水线详情（须项目查看档）。
func (uc *PipelineUsecase) Get(ctx context.Context, userID, id string) (*Pipeline, *PipelineStats, error) {
	p, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, p.ProjectID, cc.LevelView); err != nil {
		if errorsIs(err, ErrProjectNotFound) {
			return nil, nil, ErrPipelineNotFound
		}
		return nil, nil, err
	}
	uc.fill(ctx, userID, []*Pipeline{p})
	stats, err := uc.d.Repo.Stats(ctx, id, uc.d.Clock().AddDate(0, 0, -30))
	if err != nil {
		return nil, nil, err
	}
	return p, stats, nil
}

// fill 填显示名、最近运行、收藏标记。
func (uc *PipelineUsecase) fill(ctx context.Context, userID string, items []*Pipeline) {
	if len(items) == 0 {
		return
	}
	var users, projects, apps, ids []string
	for _, p := range items {
		users = append(users, p.Owner)
		projects = append(projects, p.ProjectID)
		if p.AppID != "" {
			apps = append(apps, p.AppID)
		}
		ids = append(ids, p.ID)
	}
	userNames, _ := uc.d.Dir.UserNames(ctx, users)
	projectNames, _ := uc.d.Projects.Names(ctx, projects)
	appNames, _ := uc.d.Apps.Names(ctx, apps)
	recent, _ := uc.d.Repo.Recent(ctx, ids, recentRuns)
	favorites, _ := uc.d.Repo.Favorites(ctx, userID)
	fav := make(map[string]struct{}, len(favorites))
	for _, id := range favorites {
		fav[id] = struct{}{}
	}
	var latest map[string]*TemplateVersion
	for _, p := range items {
		if p.TemplateRef != "" && latest == nil {
			latest, _ = uc.d.Templates.LatestReleased(ctx)
		}
	}
	for _, p := range items {
		p.TemplateUpgradeAvailable = templateUpgradeAvailable(p.TemplateRef, latest)
		p.OwnerName = userNames[p.Owner]
		p.ProjectName = projectNames[p.ProjectID]
		p.AppName = appNames[p.AppID]
		p.Recent = recent[p.ID]
		_, p.Favorite = fav[p.ID]
		if p.BadgeToken != "" {
			p.BadgeURL = uc.badgeURL(p.ID, p.BadgeToken)
		}
	}
}

// badgeURL 徽章地址（含令牌）。
func (uc *PipelineUsecase) badgeURL(id, token string) string {
	return strings.TrimRight(string(uc.d.Site), "/") + BadgePath(id) + "?t=" + token
}

// BadgePath 徽章的站内路径。
func BadgePath(id string) string { return "/api/v1/cicd/pipeline/" + id + "/badge.svg" }

// newBadgeToken 徽章令牌：128 位随机十六进制。徽章只读、不授予任何操作，令牌只是让地址不可猜测。
func newBadgeToken() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate badge token: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// Badge 徽章状态：匿名入口，凭令牌；返回流水线名与最近一次运行状态（found=false 表示还没有运行）。
// 令牌以常数时间比较；流水线不存在与令牌不符都返回 ErrPipelineNotFound，不泄露流水线是否存在。
func (uc *PipelineUsecase) Badge(ctx context.Context, id, token, branch string) (name string, status int32, found bool, err error) {
	if !idgen.IsUUID(id) || token == "" || len(token) > 64 {
		return "", 0, false, ErrPipelineNotFound
	}
	want, name, err := uc.d.Repo.Badge(ctx, id)
	if err != nil {
		return "", 0, false, err
	}
	if want == "" || subtle.ConstantTimeCompare([]byte(want), []byte(token)) != 1 {
		return "", 0, false, ErrPipelineNotFound
	}
	if branch != "" && !cc.ValidRef(branch) {
		return "", 0, false, detail(ErrInputsInvalid, "invalid branch")
	}
	status, found, err = uc.d.Repo.LatestRunStatus(ctx, id, branch)
	if err != nil {
		return "", 0, false, err
	}
	return name, status, found, nil
}

// Revisions 定义历史（须项目查看档）。
func (uc *PipelineUsecase) Revisions(ctx context.Context, userID, id string, page, pageSize int64) ([]*PipelineRevision, int64, error) {
	cur, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, 0, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, cur.ProjectID, cc.LevelView); err != nil {
		return nil, 0, err
	}
	page, pageSize = paging.Normalize(page, pageSize)
	items, total, err := uc.d.Repo.Revisions(ctx, id, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	var actors []string
	for _, v := range items {
		if v.Actor != "" {
			actors = append(actors, v.Actor)
		}
	}
	if names, err := uc.d.Dir.UserNames(ctx, actors); err == nil {
		for _, v := range items {
			v.ActorName = names[v.Actor]
		}
	}
	return items, total, nil
}

// Revision 单个历史版本（含 YAML；须项目查看档）。
func (uc *PipelineUsecase) Revision(ctx context.Context, userID, id, revisionID string) (*PipelineRevision, error) {
	cur, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, cur.ProjectID, cc.LevelView); err != nil {
		return nil, err
	}
	if !idgen.IsUUID(revisionID) {
		return nil, ErrPipelineNotFound
	}
	v, err := uc.d.Repo.Revision(ctx, id, revisionID)
	if err != nil {
		return nil, err
	}
	if v.Actor != "" {
		if names, err := uc.d.Dir.UserNames(ctx, []string{v.Actor}); err == nil {
			v.ActorName = names[v.Actor]
		}
	}
	return v, nil
}

// normalize 规整并校验定义：平台来源编译 YAML；仓库来源要有应用与合法路径；负责人须能运行。
func (uc *PipelineUsecase) normalize(ctx context.Context, userID string, in *PipelineInput) (*cc.Spec, error) {
	in.Name = strings.TrimSpace(in.Name)
	in.Description = strings.TrimSpace(in.Description)
	in.GroupName = strings.TrimSpace(in.GroupName)
	in.RepoPath = strings.TrimSpace(in.RepoPath)
	in.AppID = strings.TrimSpace(in.AppID)
	in.Owner = strings.TrimSpace(in.Owner)
	if in.Owner == "" {
		in.Owner = userID
	}
	switch {
	case in.Name == "" || utf8.RuneCountInString(in.Name) > 64:
		return nil, detail(ErrPipelineInvalid, "name must be 1-64 characters")
	case !cc.ValidSource(in.Source):
		return nil, detail(ErrPipelineInvalid, "unknown source")
	case len(in.Tags) > 10:
		return nil, detail(ErrPipelineInvalid, "at most 10 tags")
	case utf8.RuneCountInString(in.GroupName) > 64:
		return nil, detail(ErrPipelineInvalid, "group name is too long")
	}
	tags := make([]string, 0, len(in.Tags))
	for _, t := range in.Tags {
		t = strings.TrimSpace(t)
		if t == "" {
			continue
		}
		if len(t) > 32 || !cc.ValidLabel(strings.ToLower(t)) {
			return nil, detail(ErrPipelineInvalid, "tag %q is invalid", t)
		}
		tags = append(tags, t)
	}
	in.Tags = tags
	in.TemplateRef = strings.TrimSpace(in.TemplateRef)
	if in.TemplateRef != "" {
		if _, ver, ok := ParseTemplateRef(in.TemplateRef); !ok || ver < 0 {
			return nil, detail(ErrPipelineInvalid, "template_ref must look like <key>@<version>")
		}
		if len(in.TemplateParams) > 50 {
			return nil, detail(ErrPipelineInvalid, "at most 50 template parameters")
		}
		for k, v := range in.TemplateParams {
			if !templateParamPattern.MatchString(k) || len(v) > 1024 {
				return nil, detail(ErrPipelineInvalid, "template parameter %q is invalid", k)
			}
		}
	} else {
		in.TemplateParams = nil
	}
	if err := validateVarNames(in.Variables, ErrPipelineInvalid); err != nil {
		return nil, detail(ErrPipelineInvalid, "%s", Message(err))
	}
	if in.AppID != "" {
		app, err := uc.d.Apps.Get(ctx, in.AppID)
		if err != nil {
			if errorsIs(err, ErrAppNotFound) {
				return nil, detail(ErrPipelineInvalid, "application does not exist")
			}
			return nil, err
		}
		if app.ProjectID != in.ProjectID {
			return nil, detail(ErrPipelineInvalid, "application belongs to another project")
		}
	} else if in.IsMain {
		return nil, detail(ErrPipelineInvalid, "only a pipeline bound to an application can be its main pipeline")
	}
	var spec *cc.Spec
	switch in.Source {
	case cc.SourcePlatform:
		if strings.TrimSpace(in.YAML) == "" {
			return nil, detail(ErrPipelineInvalid, "yaml is required")
		}
		compiled, issues := uc.Compile(ctx, includeScope{UserID: userID, ProjectID: in.ProjectID}, in.YAML)
		if len(issues) > 0 {
			return nil, compileError(issues)
		}
		if hits := ScanSecretsYAML(in.YAML); len(hits) > 0 {
			return nil, secretHitError(ErrPipelineInvalid, hits, "yaml")
		}
		if err := uc.requireExecutors(ctx, compiled); err != nil {
			return nil, err
		}
		spec = compiled
		in.RepoPath = ""
	case cc.SourceRepo:
		if in.AppID == "" {
			return nil, detail(ErrPipelineInvalid, "a repository-defined pipeline must be bound to an application")
		}
		if !cc.ValidFilePath(in.RepoPath) {
			return nil, detail(ErrPipelineInvalid, "repo_path must be a .yml / .yaml path inside the repository")
		}
		in.YAML = ""
	}
	if in.Owner != userID || in.Enabled {
		ok, err := uc.d.Perms.CanRun(ctx, in.Owner)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, detail(ErrForbidden, "the owner has no permission to run pipelines")
		}
	}
	return spec, nil
}

// canRunIn 以某人身份在项目里建运行的前提：有「运行流水线」权限，且在项目里至少是开发档。
// 手动运行、定时、webhook 与 API 令牌四条路径都走这里——负责人 / 令牌主人被移出项目后，不能再以其身份建运行。
func (uc *PipelineUsecase) canRunIn(ctx context.Context, userID, projectID string) error {
	ok, err := uc.d.Perms.CanRun(ctx, userID)
	if err != nil {
		return err
	}
	if !ok {
		return detail(ErrForbidden, "the owner has no permission to run pipelines")
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, projectID, cc.LevelDevelop); err != nil {
		if errorsIs(err, ErrForbidden) || errorsIs(err, ErrProjectNotFound) {
			return detail(ErrForbidden, "the owner no longer has access to the project")
		}
		return err
	}
	return nil
}

// initialSchedule 保存时算出的首个定时触发时间。平台定义的按编译结果算；仓库内定义的要先到代码平台读一次定义
// （缺省分支）——读不到就先不排定时（记在 lint_error），之后任何一次成功保存或运行解析到定义时再排。
// 仓库里的定时之后有改动，会在每次触发后按当时解析到的定义重算。
func (uc *PipelineUsecase) initialSchedule(ctx context.Context, id string, in *PipelineInput, spec *cc.Spec) (next *time.Time, lint string, err error) {
	if in.Source != cc.SourceRepo || !in.Enabled || in.AppID == "" {
		next, err = nextSchedule(spec, uc.d.Clock())
		return next, "", err
	}
	app, err := uc.d.Apps.Get(ctx, in.AppID)
	if err != nil {
		return nil, "", err
	}
	probe := &Pipeline{ID: id, ProjectID: in.ProjectID, AppID: in.AppID, Source: in.Source, RepoPath: in.RepoPath}
	resolved, err := uc.ResolveSpec(ctx, probe, app, app.DefaultBranch)
	if err != nil {
		// 定义暂时读不到不阻止保存：原因随这次保存写进 lint_error（ResolveSpec 自己的 SetLint 会被随后的整体写入覆盖）。
		uc.d.Log.WarnContext(ctx, "cicd: cannot resolve repository pipeline for scheduling", "pipeline_id", id, "error", err)
		return nil, truncateRunes(Message(err), 512), nil
	}
	next, err = nextSchedule(resolved, uc.d.Clock())
	return next, "", err
}

// nextSchedule 定时触发的下一次时间（多个定时取最早）；没有定时返回 nil。
func nextSchedule(spec *cc.Spec, after time.Time) (*time.Time, error) {
	if spec == nil || len(spec.Triggers.Schedules) == 0 {
		return nil, nil
	}
	var best *time.Time
	for _, s := range spec.Triggers.Schedules {
		tz := s.Timezone
		if tz == "" {
			tz = "Asia/Shanghai"
		}
		loc, err := time.LoadLocation(tz)
		if err != nil {
			return nil, detail(ErrPipelineInvalid, "schedule: unknown timezone %q", tz)
		}
		if strings.HasPrefix(strings.TrimSpace(s.Cron), "@") || strings.Contains(s.Cron, "TZ=") {
			return nil, detail(ErrPipelineInvalid, "schedule: cron must be 5 fields (minute hour day month weekday)")
		}
		sched, err := cronParser.Parse(s.Cron)
		if err != nil {
			return nil, detail(ErrPipelineInvalid, "schedule: invalid cron %q: %s", s.Cron, err.Error())
		}
		next := sched.Next(after.In(loc))
		if next.IsZero() {
			return nil, detail(ErrPipelineInvalid, "schedule: cron %q never fires", s.Cron)
		}
		if best == nil || next.Before(*best) {
			n := next
			best = &n
		}
	}
	return best, nil
}

// Create 新建流水线（须项目开发档）。
func (uc *PipelineUsecase) Create(ctx context.Context, userID string, in PipelineInput) (*Pipeline, error) {
	if _, err := uc.d.Scopes.Require(ctx, userID, in.ProjectID, cc.LevelDevelop); err != nil {
		return nil, err
	}
	spec, err := uc.normalize(ctx, userID, &in)
	if err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	next, lint, err := uc.initialSchedule(ctx, id, &in, spec)
	if err != nil {
		return nil, err
	}
	p := &Pipeline{
		ID: id, ProjectID: in.ProjectID, AppID: in.AppID, Name: in.Name, Source: in.Source, RepoPath: in.RepoPath, YAML: in.YAML, Spec: spec,
		Variables: in.Variables, GroupName: in.GroupName, Tags: in.Tags, Owner: in.Owner, Enabled: in.Enabled, IsMain: in.IsMain,
		Description: in.Description, NextTime: next, LintError: lint, TemplateRef: in.TemplateRef, TemplateParams: in.TemplateParams,
	}
	if in.Badge {
		if p.BadgeToken, err = newBadgeToken(); err != nil {
			return nil, err
		}
	}
	if err := uc.d.Repo.Create(ctx, p, userID); err != nil {
		return nil, err
	}
	created, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	uc.fill(ctx, userID, []*Pipeline{created})
	return created, nil
}

// Update 编辑流水线（整体替换；须项目开发档；项目不可改）。
func (uc *PipelineUsecase) Update(ctx context.Context, userID, id string, in PipelineInput, version int32) (*Pipeline, error) {
	cur, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, cur.ProjectID, cc.LevelDevelop); err != nil {
		return nil, err
	}
	if cur.IsRelease {
		return nil, detail(ErrPipelineInvalid, "the built-in release pipeline cannot be edited here")
	}
	in.ProjectID = cur.ProjectID
	spec, err := uc.normalize(ctx, userID, &in)
	if err != nil {
		return nil, err
	}
	next, lint, err := uc.initialSchedule(ctx, id, &in, spec)
	if err != nil {
		return nil, err
	}
	p := &Pipeline{
		ID: id, ProjectID: cur.ProjectID, AppID: in.AppID, Name: in.Name, Source: in.Source, RepoPath: in.RepoPath, YAML: in.YAML, Spec: spec,
		Variables: in.Variables, GroupName: in.GroupName, Tags: in.Tags, Owner: in.Owner, Enabled: in.Enabled, IsMain: in.IsMain,
		Description: in.Description, NextTime: next, LintError: lint, TemplateRef: in.TemplateRef, TemplateParams: in.TemplateParams,
	}
	// 徽章：开着就沿用令牌（地址不变），刚打开生成一枚，关掉即作废。
	switch {
	case in.Badge && cur.BadgeToken != "":
		p.BadgeToken = cur.BadgeToken
	case in.Badge:
		if p.BadgeToken, err = newBadgeToken(); err != nil {
			return nil, err
		}
	}
	if err := uc.d.Repo.Update(ctx, p, version, userID); err != nil {
		return nil, err
	}
	updated, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	uc.fill(ctx, userID, []*Pipeline{updated})
	return updated, nil
}

// Delete 删除流水线（须项目开发档）。
func (uc *PipelineUsecase) Delete(ctx context.Context, userID, id string) error {
	cur, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, cur.ProjectID, cc.LevelDevelop); err != nil {
		return err
	}
	if cur.IsRelease {
		return detail(ErrPipelineInvalid, "the built-in release pipeline cannot be deleted")
	}
	return uc.d.Repo.Delete(ctx, id, userID)
}

// Favorite 收藏 / 取消收藏（本人）。
func (uc *PipelineUsecase) Favorite(ctx context.Context, userID, id string, on bool) error {
	cur, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, cur.ProjectID, cc.LevelView); err != nil {
		return err
	}
	return uc.d.Repo.Favorite(ctx, userID, id, on)
}

// ResetToken 启用 / 重置 API 触发令牌；令牌以当前用户为负责人（须能运行）。
func (uc *PipelineUsecase) ResetToken(ctx context.Context, userID, id string) (token, url string, err error) {
	cur, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return "", "", err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, cur.ProjectID, cc.LevelDevelop); err != nil {
		return "", "", err
	}
	ok, err := uc.d.Perms.CanRun(ctx, userID)
	if err != nil {
		return "", "", err
	}
	if !ok {
		return "", "", detail(ErrForbidden, "you need permission to run pipelines to own an API token")
	}
	token, hash, err := cc.NewAPIToken()
	if err != nil {
		return "", "", err
	}
	if err := uc.d.Repo.SetToken(ctx, id, hash, userID, userID); err != nil {
		return "", "", err
	}
	return token, strings.TrimRight(string(uc.d.Site), "/") + "/api/v1/open/cicd/pipeline/" + id + "/run", nil
}

// ---------------------------------------------------------------------------
// 手动运行
// ---------------------------------------------------------------------------

// ResolveSpec 取流水线此刻的规格：平台来源直接用；仓库来源按 ref 读文件编译（并记下结果）。
func (uc *PipelineUsecase) ResolveSpec(ctx context.Context, p *Pipeline, app *Application, ref string) (*cc.Spec, error) {
	if p.Source == cc.SourcePlatform {
		if p.Spec == nil {
			return nil, detail(ErrPipelineInvalid, "pipeline has no compiled definition: %s", p.LintError)
		}
		return p.Spec, nil
	}
	if app == nil {
		return nil, detail(ErrPipelineInvalid, "repository-defined pipeline has no application")
	}
	_, client, err := uc.d.Integration.Client(ctx, app.ScmSourceID)
	if err != nil {
		return nil, err
	}
	path := repoPipelinePath(p, app)
	raw, err := client.GetFile(ctx, app.Repo, ref, path)
	if err != nil {
		if errorsIs(err, ErrFileNotFound) || err == ErrFileNotFound {
			msg := fmt.Sprintf("pipeline file %s not found at %s", path, ref)
			_ = uc.d.Repo.SetLint(ctx, p.ID, msg)
			return nil, detail(ErrPipelineInvalid, "%s", msg)
		}
		return nil, err
	}
	spec, issues := uc.Compile(ctx, includeScope{ProjectID: p.ProjectID}, string(raw))
	if len(issues) > 0 {
		_ = uc.d.Repo.SetLint(ctx, p.ID, issues[0].Error())
		return nil, compileError(issues)
	}
	if err := uc.requireExecutors(ctx, spec); err != nil {
		_ = uc.d.Repo.SetLint(ctx, p.ID, Message(err))
		return nil, err
	}
	_ = uc.d.Repo.SetLint(ctx, p.ID, "")
	return spec, nil
}

// repoPipelinePath 仓库来源流水线的定义文件在仓库里的路径（应用配了子目录时落在子目录下）。
func repoPipelinePath(p *Pipeline, app *Application) string {
	path := p.RepoPath
	if app.Subdir != "" && !strings.HasPrefix(path, app.Subdir+"/") {
		path = app.Subdir + "/" + path
	}
	return path
}

// defaultBranchSpec 读缺省分支上的流水线定义并编译，供平台动作的核对用（见 platform_ref_guard.go）。只读：不记校验结果、
// 不判功能开关——那些是「这次要运行的定义」的事。定义不存在或编译不过返回 (nil, 原因, nil)；代码平台读不到返回 error。
func (uc *PipelineUsecase) defaultBranchSpec(ctx context.Context, p *Pipeline, app *Application) (*cc.Spec, string, error) {
	if app.DefaultBranch == "" {
		return nil, "应用没有配置缺省分支", nil
	}
	_, client, err := uc.d.Integration.Client(ctx, app.ScmSourceID)
	if err != nil {
		return nil, "", err
	}
	path := repoPipelinePath(p, app)
	raw, err := client.GetFile(ctx, app.Repo, app.DefaultBranch, path)
	if err != nil {
		if errorsIs(err, ErrFileNotFound) || err == ErrFileNotFound {
			return nil, fmt.Sprintf("缺省分支上没有流水线文件 %s", path), nil
		}
		return nil, "", err
	}
	spec, issues := uc.Compile(ctx, includeScope{ProjectID: p.ProjectID}, string(raw))
	if len(issues) > 0 {
		return nil, "缺省分支上的流水线定义编译不通过：" + issues[0].Error(), nil
	}
	return spec, "", nil
}

// requireExecutors 功能开关：kubernetes 执行器关闭时拒绝 runs_on.executor: kubernetes 的规格（编译是纯函数，开关在这里判；Settings 未装配不判）。
func (uc *PipelineUsecase) requireExecutors(ctx context.Context, spec *cc.Spec) error {
	if uc.d.Settings == nil || spec == nil {
		return nil
	}
	// 同一处顺带判供应链开关（builtin/sbom、builtin/sign）。
	if err := requireSupplyChain(ctx, uc.d.Settings, spec); err != nil {
		return err
	}
	for i := range spec.Jobs {
		if spec.Jobs[i].RunsOn.Executor != cc.ExecutorNameKubernetes {
			continue
		}
		s, err := uc.d.Settings.Get(ctx)
		if err != nil {
			return err
		}
		if !s.FeatureEnabled(cc.FeatureKubernetesExecutor) {
			return detail(ErrFeatureDisabled, "job %q: runs_on.executor kubernetes is disabled by the platform", spec.Jobs[i].Name)
		}
		return nil
	}
	return nil
}

// ValidateInputs 按手动触发的输入项规整输入值：类型转换、必填、枚举；未定义的键拒绝。
func ValidateInputs(spec *cc.Spec, raw map[string]any) (map[string]any, error) {
	out := map[string]any{}
	var defs []cc.Input
	if spec.Triggers.Manual != nil {
		defs = spec.Triggers.Manual.Inputs
	}
	byCode := make(map[string]cc.Input, len(defs))
	for _, d := range defs {
		byCode[d.Code] = d
	}
	for k := range raw {
		if _, ok := byCode[k]; !ok {
			return nil, detail(ErrInputsInvalid, "unknown input %q", k)
		}
	}
	for _, d := range defs {
		v, ok := raw[d.Code]
		if !ok || v == nil || fmt.Sprint(v) == "" {
			if d.Default != "" {
				v = d.Default
			} else if d.Required {
				return nil, detail(ErrInputsInvalid, "input %q is required", d.Code)
			} else {
				continue
			}
		}
		s := strings.TrimSpace(fmt.Sprint(v))
		switch d.Type {
		case cc.InputBool:
			switch s {
			case "true", "false":
				out[d.Code] = s == "true"
			default:
				return nil, detail(ErrInputsInvalid, "input %q must be true or false", d.Code)
			}
		case cc.InputInt:
			n, err := parseIntLoose(s)
			if err != nil {
				return nil, detail(ErrInputsInvalid, "input %q must be an integer", d.Code)
			}
			out[d.Code] = n
		case cc.InputEnum:
			if !containsStr(d.Options, s) {
				return nil, detail(ErrInputsInvalid, "input %q must be one of %v", d.Code, d.Options)
			}
			out[d.Code] = s
		default:
			if len(s) > 4096 {
				return nil, detail(ErrInputsInvalid, "input %q is too long", d.Code)
			}
			out[d.Code] = s
		}
	}
	return out, nil
}

func parseIntLoose(s string) (int64, error) {
	var n int64
	_, err := fmt.Sscanf(s, "%d", &n)
	return n, err
}

// Run 手动运行：选分支 / 标签，填输入。须项目开发档。
func (uc *PipelineUsecase) Run(ctx context.Context, userID, id, ref string, inputs map[string]any) (*Run, error) {
	p, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, p.ProjectID, cc.LevelDevelop); err != nil {
		return nil, err
	}
	if !p.Enabled {
		return nil, ErrPipelineDisabled
	}
	if p.IsRelease {
		return nil, detail(ErrPipelineInvalid, "release pipelines are run by creating a release")
	}
	project, err := uc.d.Projects.Get(ctx, p.ProjectID)
	if err != nil {
		return nil, err
	}
	var app *Application
	if p.AppID != "" {
		if app, err = uc.d.Apps.Get(ctx, p.AppID); err != nil {
			return nil, err
		}
	}
	ref = strings.TrimSpace(ref)
	if ref == "" && app != nil {
		ref = app.DefaultBranch
	}
	if ref != "" && !cc.ValidRef(ref) {
		return nil, detail(ErrInputsInvalid, "invalid ref %q", ref)
	}
	spec, err := uc.ResolveSpec(ctx, p, app, ref)
	if err != nil {
		return nil, err
	}
	values, err := ValidateInputs(spec, inputs)
	if err != nil {
		return nil, err
	}
	event := cc.Event{}
	extra := map[string]string{}
	if app != nil {
		event, err = uc.resolveEvent(ctx, app, ref)
		if err != nil {
			return nil, err
		}
		extra["IMAGE"], err = uc.imageRepo(ctx, app, project)
		if err != nil {
			return nil, err
		}
	}
	return uc.d.Runs.Create(ctx, &CreateRunInput{
		Pipeline: p, Project: project, App: app, Spec: spec, Trigger: cc.TriggerManual, Actor: userID, Event: event, Inputs: values, Extra: extra,
	})
}

// resolveEvent 手动 / 定时运行的事件快照：解析 ref 到提交号。
func (uc *PipelineUsecase) resolveEvent(ctx context.Context, app *Application, ref string) (cc.Event, error) {
	_, client, err := uc.d.Integration.Client(ctx, app.ScmSourceID)
	if err != nil {
		return cc.Event{}, err
	}
	sha, err := client.ResolveRef(ctx, app.Repo, ref)
	if err != nil {
		return cc.Event{}, detail(ErrInputsInvalid, "ref %q could not be resolved: %s", ref, Message(err))
	}
	ev := cc.Event{SHA: sha}
	if strings.HasPrefix(ref, "refs/tags/") {
		ev.Ref, ev.Tag = ref, strings.TrimPrefix(ref, "refs/tags/")
	} else {
		ev.Branch = strings.TrimPrefix(ref, "refs/heads/")
		ev.Ref = "refs/heads/" + ev.Branch
	}
	return ev, nil
}

// imageRepo 应用的镜像引用（含仓库地址）。
func (uc *PipelineUsecase) imageRepo(ctx context.Context, app *Application, project *Project) (string, error) {
	var reg *Registry
	if app.RegistryID != "" {
		r, err := uc.d.Integration.GetRegistry(ctx, app.RegistryID)
		if err != nil && !errorsIs(err, ErrRegistryNotFound) {
			return "", err
		}
		reg = r
	}
	return ImageRepo(app, project, reg), nil
}

// ---------------------------------------------------------------------------
// 定时触发（后台循环）
// ---------------------------------------------------------------------------

// scheduleBatch 一轮处理的到期流水线数；scheduleLease 领取后到写回下一次时间之间的租约（进程崩溃时最多晚这么久再触发一次）。
const (
	scheduleBatch = 20
	scheduleLease = 2 * time.Minute
)

// RunSchedules 触发到期的定时流水线（后台循环；多实例安全：到期行以 CAS 推进 next_time 领取）。
// 以负责人身份运行；负责人无权限或定义不合法则跳过本次（记在 lint_error）。返回触发条数。
func (uc *PipelineUsecase) RunSchedules(ctx context.Context) (int, error) {
	due, err := uc.d.Repo.Due(ctx, scheduleBatch, scheduleLease)
	if err != nil {
		return 0, err
	}
	fired := 0
	for i, p := range due {
		// 领取时数据库的时刻（Due 把 next_time 写成了「当时 + 租约」）。
		claimedAt := uc.d.Clock()
		if p.NextTime != nil {
			if i > 0 {
				// 同批靠后的先续租：前面的触发要调代码平台，慢的时候租约可能已过、别的实例已重新领走，
				// 不确认就触发会让同一个时刻跑两次。未命中即跳过，由拿到租约的实例负责。
				renewed, ok, rerr := uc.d.Repo.RenewDue(ctx, p.ID, *p.NextTime, scheduleLease)
				if rerr != nil {
					return fired, rerr
				}
				if !ok {
					continue
				}
				p.NextTime = &renewed
			}
			claimedAt = p.NextTime.Add(-scheduleLease)
		}
		// 触发后立刻写回下一次时间（每条独立，一条失败不影响其它）；仓库内定义的流水线按本次解析到的规格算。
		spec, err := uc.fireSchedule(ctx, p)
		if err != nil {
			_ = uc.d.Repo.SetLint(ctx, p.ID, "schedule: "+Message(err))
		} else {
			fired++
		}
		if spec == nil {
			spec = p.Spec
		}
		// 下一次从「本机时钟」与「领取时的数据库时钟」里较晚的那个往后算：到期是按数据库时钟判的，本机时钟
		// 落后几秒时只按本机算会得到刚触发过的那个时刻，立刻又到期、重复触发。
		after := uc.d.Clock()
		if claimedAt.After(after) {
			after = claimedAt
		}
		next, nerr := nextSchedule(spec, after)
		if nerr != nil || next == nil {
			// 规格里已没有（合法的）定时：清掉，不再到期。解析规格失败的保留租约时间，租约到期再试。
			if err == nil || spec != nil {
				if serr := uc.d.Repo.SetNextTime(ctx, p.ID, nil); serr != nil {
					uc.d.Log.WarnContext(ctx, "cicd: clear schedule failed", "pipeline_id", p.ID, "error", serr)
				}
			}
			continue
		}
		if serr := uc.d.Repo.SetNextTime(ctx, p.ID, next); serr != nil {
			uc.d.Log.WarnContext(ctx, "cicd: advance schedule failed", "pipeline_id", p.ID, "error", serr)
		}
	}
	return fired, nil
}

// fireSchedule 以负责人身份运行一条定时流水线；返回本次使用的规格（仓库内定义的流水线为解析结果）。
func (uc *PipelineUsecase) fireSchedule(ctx context.Context, p *Pipeline) (*cc.Spec, error) {
	if !p.Enabled {
		return p.Spec, nil
	}
	if err := uc.canRunIn(ctx, p.Owner, p.ProjectID); err != nil {
		return p.Spec, err
	}
	project, err := uc.d.Projects.Get(ctx, p.ProjectID)
	if err != nil {
		return p.Spec, err
	}
	var app *Application
	if p.AppID != "" {
		if app, err = uc.d.Apps.Get(ctx, p.AppID); err != nil {
			return p.Spec, err
		}
	}
	ref := ""
	if p.Spec != nil && len(p.Spec.Triggers.Schedules) > 0 {
		ref = p.Spec.Triggers.Schedules[0].Branch
	}
	if ref == "" && app != nil {
		ref = app.DefaultBranch
	}
	spec := p.Spec
	event := cc.Event{}
	extra := map[string]string{}
	if app != nil {
		if spec, err = uc.ResolveSpec(ctx, p, app, ref); err != nil {
			return nil, err
		}
		if len(spec.Triggers.Schedules) > 0 && spec.Triggers.Schedules[0].Branch != "" && spec.Triggers.Schedules[0].Branch != ref {
			// 仓库内定义的定时指定了分支：按它再解析一次事件（规格以缺省分支上的为准）。
			ref = spec.Triggers.Schedules[0].Branch
		}
		if event, err = uc.resolveEvent(ctx, app, ref); err != nil {
			return spec, err
		}
		if extra["IMAGE"], err = uc.imageRepo(ctx, app, project); err != nil {
			return spec, err
		}
	}
	if spec == nil {
		return nil, detail(ErrPipelineInvalid, "pipeline has no compiled definition")
	}
	if len(spec.Triggers.Schedules) == 0 {
		return spec, nil // 定义里已去掉定时：本次不触发，调用方据此清掉 next_time
	}
	values, err := ValidateInputs(spec, nil)
	if err != nil {
		return spec, err
	}
	_, err = uc.d.Runs.Create(ctx, &CreateRunInput{
		Pipeline: p, Project: project, App: app, Spec: spec, Trigger: cc.TriggerSchedule, TriggerRef: p.ID, Actor: p.Owner, Event: event, Inputs: values, Extra: extra,
	})
	return spec, err
}
