package biz

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

// ---------------------------------------------------------------------------
// 合并请求评论命令（P3）：在合并请求下评论 /retest、/cancel、/deploy <环境> [应用]、/help。
//
// 安全口径：
//   - 评论人与正文不取 webhook 载荷（只凭代码源共享密钥认证，GitLab / Gitee 还是静态请求头）：执行前按评论 ID 用代码源
//     令牌向代码平台重新取一遍（SCMClient.MergeRequestNote），取不到或与载荷解析出的命令不一致就不执行；
//   - 绑定按登录名找到后还要核对代码平台上不可变的用户 ID（cicd_identity.external_id，首次核实时记下）：登录名改名 /
//     注销后被别人重新注册，不能继承原主人的权限；不一致时要求重新绑定；
//   - 评论人必须在个人设置里手动绑定过这个代码源的账号（cicd_identity.manual）。按邮箱 / 用户名自动匹配出来的映射只用于
//     通知，不能用来授权——代码平台上的登录名谁都可以起，公开仓库的合并请求谁都可以评论；
//   - 代码源配置了 OAuth 应用时只认经代码平台授权验证过的绑定（cicd_identity.verified）：手填的登录名只是声明，
//     谁都可以抢先填别人的。未配置时沿用手填的绑定（标为未验证）；
//   - 找绑定时先按评论人不可变的用户 ID 找，再按登录名找：改过登录名的人仍对得上自己的绑定，接手旧登录名的人对不上；
//   - 以绑定的平台用户身份显式判权：重跑 / 取消须持有运行流水线的接口权限 + 项目开发档（PipelineUsecase.canRunIn），
//     再交给 RunUsecase.Rerun / Cancel；发布走 ReleaseUsecase.Create（档位、策略、审批、环境锁、晋级顺序照常），
//     且只允许开发 / 测试类环境，派生仓库的合并请求不能发布；
//   - 同一条评论只处理一次（cicd_mr_command 的唯一键，兼作审计）；每个合并请求每分钟的命令数有上限；
//     只解析首行、参数限定字符集；不认识的 /xxx 一律当普通评论，不记录也不回复。
// ---------------------------------------------------------------------------

const (
	// mrCommandBodyMax 评论正文超过这个长度不解析；mrCommandLineMax 命令行（首行）的长度上限。
	mrCommandBodyMax = 16 << 10
	mrCommandLineMax = 128
	// mrCommandPerMinute 同一合并请求每分钟至多受理的命令数。
	mrCommandPerMinute = 5
	// mrCommandConcurrency 同时在后台处理的命令数；mrCommandPending 等待处理的上限（超过直接拒绝）。
	mrCommandConcurrency = 4
	mrCommandPending     = 64
	// mrCommandTimeout 单条命令的处理时限。
	mrCommandTimeout = 2 * time.Minute
	// mrCommandRunScan 一个合并请求至多回看的运行数。
	mrCommandRunScan = 50
	// mrSelfLoginTTL 代码源令牌对应登录名的缓存时长。
	mrSelfLoginTTL = 10 * time.Minute
	// mrCommandProcessing 刚登记、尚未处理完的记录上的说明；进程在处理途中退出会停在这里，由 Sweep 收口为
	// mrCommandInterrupted（超过 mrCommandStuckAfter 仍在「处理中」）。
	mrCommandProcessing  = "处理中"
	mrCommandInterrupted = "处理中断（服务重启），请重新评论一次"
	mrCommandStuckAfter  = 10 * time.Minute
	// mrDeployNotFound /deploy 找不到目标时统一的答复：不向在项目里没有查看档位的人透露应用 / 环境的名字。
	mrDeployNotFound = "未找到可部署的应用或环境"
)

// mrDeployClasses /deploy 允许的环境类别：评论命令不能发布到预发 / 生产。
var mrDeployClasses = []string{cc.EnvDev, cc.EnvTest}

// mrCommandArg 命令参数（环境名 / 应用名）的字符集。
var mrCommandArg = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)

const mrCommandHelp = "可用的评论命令（写在评论的第一行）：\n" +
	"- `/retest` 重跑这个合并请求最近一次运行里失败的作业（没有失败的则整次重跑）\n" +
	"- `/cancel` 取消这个合并请求进行中的运行\n" +
	"- `/deploy <环境> [应用]` 把当前提交构建出的版本发布到开发 / 测试类环境\n" +
	"- `/help` 显示本说明\n\n" +
	"使用前请先在平台的个人设置里绑定你在这个代码平台的账号。"

// parseMRCommand 解析评论：只看首行，须以 / 开头、命令不区分大小写。不是命令（含不认识的命令、参数个数或字符不对）返回 ok = false。
func parseMRCommand(body string) (cmd string, args []string, ok bool) {
	if len(body) > mrCommandBodyMax {
		return "", nil, false
	}
	line, _, _ := strings.Cut(body, "\n")
	line = strings.TrimSpace(line)
	if len(line) < 2 || len(line) > mrCommandLineMax || line[0] != '/' {
		return "", nil, false
	}
	fields := strings.Fields(strings.ToLower(line[1:]))
	if len(fields) == 0 {
		return "", nil, false
	}
	cmd, args = fields[0], fields[1:]
	switch cmd {
	case cc.MRCommandRetest, cc.MRCommandCancel, cc.MRCommandHelp:
		if len(args) != 0 {
			return "", nil, false
		}
		return cmd, nil, true
	case cc.MRCommandDeploy:
		if len(args) < 1 || len(args) > 2 {
			return "", nil, false
		}
		for _, a := range args {
			if !mrCommandArg.MatchString(a) {
				return "", nil, false
			}
		}
		return cmd, args, true
	}
	return "", nil, false
}

// mrCommandFacts 准入判定用到的事实。
type mrCommandFacts struct {
	Cmd string
	// Self 评论出自平台自己用的集成账号；HasApp 有启用的应用绑定了这个仓库。
	Self   bool
	HasApp bool
	// Mapped 评论人已手动绑定平台账号；Active 该平台账号可用。
	Mapped bool
	Active bool
	// Renamed 绑定记下的代码平台用户 ID 与评论人的不一致（登录名已易主）。
	Renamed bool
	// Unverified 代码源要求授权验证，而这条绑定只是手填的声明。
	Unverified bool
	// Fork 合并请求来自派生仓库。
	Fork bool
}

// mrCommandGate 执行前的准入判定（纯函数）：返回结果与给评论人的说明。accepted = 可以继续执行；rejected 会回复说明；
// ignored 不回复（平台自己的评论、与平台无关的仓库、派生仓库里未绑定账号的陌生人）。
func mrCommandGate(f mrCommandFacts) (result, message string) {
	switch {
	case f.Self:
		return cc.MRCommandIgnored, "平台集成账号自己的评论"
	case !f.HasApp:
		return cc.MRCommandIgnored, "没有启用的应用绑定这个仓库"
	case f.Cmd == cc.MRCommandHelp:
		return cc.MRCommandAccepted, ""
	case !f.Mapped && f.Fork:
		return cc.MRCommandIgnored, "派生仓库合并请求里未绑定账号的评论人"
	case !f.Mapped:
		return cc.MRCommandRejected, "你还没有绑定平台账号：请先在平台的个人设置里绑定你在这个代码平台的账号"
	case f.Unverified && f.Fork:
		// 未验证的绑定不能证明评论人就是绑定的人：在派生仓库的合并请求里与陌生人同等对待。
		return cc.MRCommandIgnored, "派生仓库合并请求里绑定未经验证的评论人"
	case f.Unverified:
		return cc.MRCommandRejected, "这个代码平台账号的绑定还没有经过验证：请在平台的个人设置里对这个代码源重新绑定（到代码平台授权）"
	case f.Renamed:
		return cc.MRCommandRejected, "这个登录名绑定的不是你现在的代码平台账号（登录名可能改过名或被重新注册）：请在平台的个人设置里重新绑定"
	case !f.Active:
		return cc.MRCommandRejected, "你绑定的平台账号已不可用"
	case f.Cmd == cc.MRCommandDeploy && f.Fork:
		return cc.MRCommandRejected, "来自派生仓库的合并请求不能用评论命令发布"
	}
	return cc.MRCommandAccepted, ""
}

// mrBindingUnverified 这条绑定在该代码源上是否不被采信：代码源配置了 OAuth 应用（oauth）而绑定没有经过授权验证。
func mrBindingUnverified(oauth bool, b *Identity) bool { return oauth && !b.Verified }

// applyBinding 把评论人对应的绑定折算成准入事实。pinned 为绑定上记下（或刚记下）的代码平台用户 ID，
// authorID 为评论人在代码平台上不可变的用户 ID。
func (f *mrCommandFacts) applyBinding(oauth bool, b *Identity, pinned, authorID string) {
	f.Mapped = true
	f.Unverified = mrBindingUnverified(oauth, b)
	f.Renamed = pinned != authorID
}

// MRCommand 一条评论命令的记录（cicd_mr_command）。
type MRCommand struct {
	ID         string
	SourceID   string
	SourceName string
	Repo       string
	MRIID      int64
	NoteID     string
	Command    string
	Args       string
	Author     string
	UserID     string
	UserName   string
	Result     string
	Message    string
	RunID      string
	ReleaseID  string
	CreateTime time.Time
}

// MRCommandFilter 记录列表过滤。
type MRCommandFilter struct {
	Repo   string
	Result string
}

// MRCommandRepo 评论命令的记录，以及命令执行要用到的两个查询。
type MRCommandRepo interface {
	// Create 登记（幂等：同一代码源同一仓库同一条评论只有第一次返回 created = true）。
	Create(ctx context.Context, c *MRCommand) (created bool, err error)
	// Finish 回写处理结果（映射到的用户、结果、说明、运行 / 发布）。
	Finish(ctx context.Context, c *MRCommand) error
	List(ctx context.Context, filter MRCommandFilter, page, pageSize int64) ([]*MRCommand, int64, error)
	// BoundUser 评论人对应的手动 / 授权绑定：先按代码平台上不可变的用户 ID 找（改过登录名的人仍对得上自己的绑定），
	// 找不到再按登录名找。没有绑定返回 nil。
	BoundUser(ctx context.Context, sourceID, login, externalID string) (*Identity, error)
	// PinIdentity 给手动绑定记下代码平台用户 ID（只在尚未记过时写入），返回写入后的值；绑定已不存在返回空串。
	PinIdentity(ctx context.Context, sourceID, login, userID, externalID string) (pinned string, err error)
	// Sweep 把停在「处理中」的旧记录收口为拒绝，并分批删除超过保留期的记录；返回删除条数。
	Sweep(ctx context.Context, s MRCommandSweep) (int, error)
	// MRRuns 这些应用里由该合并请求触发的运行（新在前，至多 limit 条，只回看近 30 天）。
	MRRuns(ctx context.Context, appIDs []string, iid int64, limit int) ([]*Run, error)
}

// MRCommandSweep 记录清理的参数。
type MRCommandSweep struct {
	Retention          time.Duration
	Limit              int
	StuckAfter         time.Duration
	ProcessingMessage  string
	InterruptedMessage string
}

// MRCommandDeps 评论命令用例的依赖。
type MRCommandDeps struct {
	Repo        MRCommandRepo
	Apps        ApplicationRepo
	Envs        EnvironmentRepo
	Runs        *RunUsecase
	Releases    *ReleaseUsecase
	PipelineUC  *PipelineUsecase
	Integration *IntegrationUsecase
	Accounts    Accounts
	Dir         Directory
	Settings    SettingRepo
	Site        SiteURL
	Log         *slog.Logger
	Clock       Clock
}

// MRCommandUsecase 合并请求评论命令。
type MRCommandUsecase struct {
	d       MRCommandDeps
	sem     chan struct{}
	waiting chan struct{}

	mu    sync.Mutex
	hits  map[string][]time.Time // 限流：代码源 + 仓库 + 合并请求 → 最近一分钟内受理的时刻
	selfs map[string]selfLogin   // 代码源 → 令牌对应的登录名
}

type selfLogin struct {
	login string
	at    time.Time
}

// NewMRCommandUsecase new a MRCommandUsecase.
func NewMRCommandUsecase(d MRCommandDeps) *MRCommandUsecase {
	if d.Clock == nil {
		d.Clock = time.Now
	}
	if d.Log == nil {
		d.Log = slog.Default()
	}
	return &MRCommandUsecase{
		d: d, sem: make(chan struct{}, mrCommandConcurrency), waiting: make(chan struct{}, mrCommandPending),
		hits: map[string][]time.Time{}, selfs: map[string]selfLogin{},
	}
}

// List 评论命令记录（管理端）。
func (uc *MRCommandUsecase) List(ctx context.Context, filter MRCommandFilter, page, pageSize int64) ([]*MRCommand, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	items, total, err := uc.d.Repo.List(ctx, filter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	var users []string
	for _, c := range items {
		if c.UserID != "" {
			users = append(users, c.UserID)
		}
	}
	names, _ := uc.d.Dir.UserNames(ctx, users)
	sources := map[string]string{} // 一页里的代码源通常只有一两个：每个只查一次
	for _, c := range items {
		c.UserName = names[c.UserID]
		name, ok := sources[c.SourceID]
		if !ok {
			if src, err := uc.d.Integration.GetSCM(ctx, c.SourceID); err == nil {
				name = src.Name
			}
			sources[c.SourceID] = name
		}
		c.SourceName = name
	}
	return items, total, nil
}

// Sweep 清理评论命令记录（保留期与 webhook 投递记录相同），并把进程退出时停在「处理中」的记录收口。由清理循环调用。
func (uc *MRCommandUsecase) Sweep(ctx context.Context) (int, error) {
	return uc.d.Repo.Sweep(ctx, MRCommandSweep{
		Retention: deliveryRetention, Limit: purgeBatch, StuckAfter: mrCommandStuckAfter,
		ProcessingMessage: mrCommandProcessing, InterruptedMessage: mrCommandInterrupted,
	})
}

// allow 限流：同一合并请求一分钟内至多 mrCommandPerMinute 条命令。
func (uc *MRCommandUsecase) allow(key string) bool {
	now := uc.d.Clock()
	uc.mu.Lock()
	defer uc.mu.Unlock()
	if len(uc.hits) > 4096 { // 清掉早已过期的键，不让表无界增长
		for k, v := range uc.hits {
			if len(v) == 0 || now.Sub(v[len(v)-1]) > time.Minute {
				delete(uc.hits, k)
			}
		}
	}
	recent := uc.hits[key][:0]
	for _, t := range uc.hits[key] {
		if now.Sub(t) < time.Minute {
			recent = append(recent, t)
		}
	}
	if len(recent) >= mrCommandPerMinute {
		uc.hits[key] = recent
		return false
	}
	uc.hits[key] = append(recent, now)
	return true
}

// Receive 受理一条合并请求评论（签名已由 webhook 入口校验）：不是命令、功能关闭、超限、重复投递都直接应答；
// 是命令则登记后在后台执行，结果回写到记录并回复在合并请求下。返回给 webhook 入口的应答内容（不落投递表：评论量大，
// 审计以 cicd_mr_command 为准）。
func (uc *MRCommandUsecase) Receive(ctx context.Context, src *ScmSource, n *mrNote) *WebhookDelivery {
	out := &WebhookDelivery{SourceID: src.ID, DeliveryID: "note:" + n.NoteID, Event: "note", Repo: n.Repo, Result: cc.DeliverySkipped, Reason: "不是评论命令"}
	if uc == nil {
		return out
	}
	cmd, args, ok := parseMRCommand(n.Body)
	if !ok {
		return out
	}
	if s, err := uc.d.Settings.Get(ctx); err != nil || !s.FeatureEnabled(cc.FeatureMRCommand) {
		out.Reason = "评论命令功能未开启"
		return out
	}
	id, err := idgen.NewID()
	if err != nil {
		out.Result, out.Reason = cc.DeliveryFailed, "登记失败"
		return out
	}
	rec := &MRCommand{
		ID: id, SourceID: src.ID, Repo: n.Repo, MRIID: n.IID, NoteID: n.NoteID, Command: cmd, Args: strings.Join(args, " "),
		Author: truncateRunes(n.Author, 128), Result: cc.MRCommandIgnored, Message: mrCommandProcessing,
	}
	created, err := uc.d.Repo.Create(ctx, rec)
	switch {
	case err != nil:
		uc.d.Log.WarnContext(ctx, "cicd: record merge request command failed", "repo", n.Repo, "mr", n.IID, "error", err)
		out.Result, out.Reason = cc.DeliveryFailed, "登记失败"
		return out
	case !created:
		out.Reason = "这条评论已处理过"
		return out
	}
	// 限流放在去重之后：代码平台重投同一条评论不消耗额度。
	if !uc.allow(src.ID + "\x00" + strings.ToLower(n.Repo) + "\x00" + fmt.Sprint(n.IID)) {
		rec.Result, rec.Message = cc.MRCommandRejected, "评论命令过于频繁"
		uc.finish(ctx, rec)
		out.Reason = rec.Message
		return out
	}
	select {
	case uc.waiting <- struct{}{}:
	default:
		rec.Result, rec.Message = cc.MRCommandRejected, "处理队列已满，请稍后再试"
		uc.finish(ctx, rec)
		out.Reason = rec.Message
		return out
	}
	go func() {
		defer func() { <-uc.waiting }()
		uc.sem <- struct{}{}
		defer func() { <-uc.sem }()
		bg, cancel := context.WithTimeout(context.WithoutCancel(ctx), mrCommandTimeout)
		defer cancel()
		uc.process(bg, rec, args)
	}()
	out.Reason = "评论命令已受理：/" + cmd
	return out
}

// finish 回写记录（不跟随处理时限：超时本身也要记下来）。
func (uc *MRCommandUsecase) finish(ctx context.Context, rec *MRCommand) {
	rec.Message = truncateRunes(rec.Message, 512)
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := uc.d.Repo.Finish(wctx, rec); err != nil {
		uc.d.Log.WarnContext(ctx, "cicd: update merge request command failed", "id", rec.ID, "error", err)
	}
}

// self 代码源令牌对应的登录名（缓存；取不到返回空串——此时不做「是否自己的评论」的判断）。
func (uc *MRCommandUsecase) self(ctx context.Context, sourceID string, client SCMClient) string {
	now := uc.d.Clock()
	uc.mu.Lock()
	cached, ok := uc.selfs[sourceID]
	uc.mu.Unlock()
	if ok && now.Sub(cached.at) < mrSelfLoginTTL {
		return cached.login
	}
	login, err := client.Test(ctx)
	if err != nil {
		return ""
	}
	uc.mu.Lock()
	uc.selfs[sourceID] = selfLogin{login: login, at: now}
	uc.mu.Unlock()
	return login
}

// mrOutcome 一条命令的执行结果。
type mrOutcome struct {
	// lines 逐项说明（回复与记录用）；ok 至少有一项执行成功。
	lines     []string
	ok        bool
	runID     string
	releaseID string
}

func (o *mrOutcome) add(format string, args ...any) {
	o.lines = append(o.lines, fmt.Sprintf(format, args...))
}

// publicMessage 给评论人看的失败原因：业务规则的拒绝用其说明，其余一律是笼统的一句（内部细节只进日志）。
func (uc *MRCommandUsecase) publicMessage(ctx context.Context, rec *MRCommand, err error) string {
	if Rejected(err) {
		return Message(err)
	}
	uc.d.Log.WarnContext(ctx, "cicd: merge request command failed", "id", rec.ID, "command", rec.Command, "error", err)
	return "平台内部错误，请稍后重试"
}

// process 执行一条已登记的命令并回写 / 回复。任何失败（含 panic）都落成记录上的结果，不停在「处理中」。
func (uc *MRCommandUsecase) process(ctx context.Context, rec *MRCommand, args []string) {
	var client SCMClient
	reply := false
	defer func() {
		if r := recover(); r != nil {
			uc.d.Log.ErrorContext(ctx, "cicd: merge request command panicked", "id", rec.ID, "panic", fmt.Sprint(r))
			rec.Result, rec.Message, reply = cc.MRCommandRejected, "处理异常", false
		}
		uc.finish(ctx, rec)
		if reply && client != nil {
			uc.reply(ctx, client, rec)
		}
	}()
	rec.Result = cc.MRCommandRejected
	src, client, err := uc.d.Integration.Client(ctx, rec.SourceID)
	if err != nil {
		rec.Message = "代码源不可用：" + uc.publicMessage(ctx, rec, err)
		return
	}
	all, err := uc.d.Apps.ByRepo(ctx, rec.SourceID, rec.Repo)
	if err != nil {
		rec.Message = uc.publicMessage(ctx, rec, err)
		return
	}
	var apps []*Application
	for _, a := range all {
		if a.Enabled {
			apps = append(apps, a)
		}
	}
	facts := mrCommandFacts{Cmd: rec.Command, HasApp: len(apps) > 0}
	var note *MRNote
	if facts.HasApp {
		// 以代码平台上的评论为准：载荷里的评论人 / 正文可以伪造。核实不了就不执行、不回复。
		if note, err = uc.verifiedNote(ctx, client, rec, args); err != nil {
			uc.d.Log.WarnContext(ctx, "cicd: merge request command not verified", "id", rec.ID, "repo", rec.Repo, "mr", rec.MRIID, "error", err)
			rec.Result, rec.Message = cc.MRCommandIgnored, "无法向代码平台核实这条评论（评论不存在、已被修改或代码平台不可达）"
			return
		}
		rec.Author = truncateRunes(note.AuthorLogin, 128)
		if login := uc.self(ctx, rec.SourceID, client); login != "" {
			facts.Self = strings.EqualFold(login, rec.Author)
		}
	}
	sha := ""
	if !facts.Self && facts.HasApp && rec.Command != cc.MRCommandHelp {
		bound, err := uc.d.Repo.BoundUser(ctx, rec.SourceID, note.AuthorLogin, note.AuthorID)
		if err != nil {
			rec.Message = uc.publicMessage(ctx, rec, err)
			return
		}
		if bound != nil {
			rec.UserID = bound.UserID
			pinned := bound.ExternalID
			// 首次核实时记下评论人不可变的用户 ID，此后只认它。要求授权验证的代码源上，未验证的绑定不记（它本来就不被采信）。
			if pinned == "" && !mrBindingUnverified(src.OAuthEnabled(), bound) {
				if pinned, err = uc.d.Repo.PinIdentity(ctx, rec.SourceID, bound.Login, rec.UserID, note.AuthorID); err != nil {
					rec.Message = uc.publicMessage(ctx, rec, err)
					return
				}
			}
			facts.applyBinding(src.OAuthEnabled(), bound, pinned, note.AuthorID)
			facts.Active, _ = uc.d.Accounts.Active(ctx, rec.UserID)
		}
		if sha, _, _, facts.Fork, err = client.MergeRequestHead(ctx, rec.Repo, rec.MRIID); err != nil {
			rec.Message = "读取合并请求失败：" + uc.publicMessage(ctx, rec, err)
			return
		}
	}
	if rec.Result, rec.Message = mrCommandGate(facts); rec.Result != cc.MRCommandAccepted {
		reply = rec.Result == cc.MRCommandRejected
		return
	}
	reply = true
	var out mrOutcome
	switch rec.Command {
	case cc.MRCommandHelp:
		out.ok = true
		out.add("%s", mrCommandHelp)
	case cc.MRCommandRetest:
		uc.retest(ctx, rec, apps, sha, facts.Fork, &out)
	case cc.MRCommandCancel:
		uc.cancel(ctx, rec, apps, &out)
	case cc.MRCommandDeploy:
		uc.deploy(ctx, rec, apps, args, sha, &out)
	}
	if !out.ok {
		rec.Result = cc.MRCommandRejected
	}
	rec.Message, rec.RunID, rec.ReleaseID = strings.Join(out.lines, "\n"), out.runID, out.releaseID
}

// verifiedNote 按评论 ID 向代码平台取这条评论，并确认它解析出的命令与登记的一致（载荷伪造、评论被编辑都会不一致）。
func (uc *MRCommandUsecase) verifiedNote(ctx context.Context, client SCMClient, rec *MRCommand, args []string) (*MRNote, error) {
	note, err := client.MergeRequestNote(ctx, rec.Repo, rec.MRIID, rec.NoteID)
	if err != nil {
		return nil, err
	}
	cmd, got, ok := parseMRCommand(note.Body)
	if !ok || cmd != rec.Command || strings.Join(got, " ") != strings.Join(args, " ") || note.AuthorLogin == "" || note.AuthorID == "" {
		return nil, detail(ErrSCMInvalid, "the comment on the code platform does not match the delivered command")
	}
	return note, nil
}

// reply 把结果回复在合并请求下（每条评论一条回复：标记带评论 ID，重复投递更新同一条）。尽力而为。
func (uc *MRCommandUsecase) reply(ctx context.Context, client SCMClient, rec *MRCommand) {
	marker := "<!-- reborn-cmd:" + rec.NoteID + " -->"
	verdict := "已受理"
	if rec.Result != cc.MRCommandAccepted {
		verdict = "未执行"
	}
	body := fmt.Sprintf("%s\n**/%s** %s\n\n%s", marker, strings.TrimSpace(rec.Command+" "+rec.Args), verdict, rec.Message)
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := client.CommentMergeRequest(cctx, rec.Repo, rec.MRIID, marker, body); err != nil {
		uc.d.Log.WarnContext(ctx, "cicd: reply merge request command failed", "id", rec.ID, "repo", rec.Repo, "mr", rec.MRIID, "error", err)
	}
}

// mrRuns 该合并请求在这些应用里触发的运行（新在前）。
func (uc *MRCommandUsecase) mrRuns(ctx context.Context, rec *MRCommand, apps []*Application, out *mrOutcome) []*Run {
	ids := make([]string, 0, len(apps))
	for _, a := range apps {
		ids = append(ids, a.ID)
	}
	runs, err := uc.d.Repo.MRRuns(ctx, ids, rec.MRIID, mrCommandRunScan)
	if err != nil {
		out.add("%s", uc.publicMessage(ctx, rec, err))
		return nil
	}
	if len(runs) == 0 {
		out.add("这个合并请求还没有触发过流水线")
	}
	return runs
}

// canRun 评论人是否可以在项目里运行流水线（接口权限 + 开发档）；不可以时记一行说明。
func (uc *MRCommandUsecase) canRun(ctx context.Context, rec *MRCommand, run *Run, out *mrOutcome) bool {
	if err := uc.d.PipelineUC.canRunIn(ctx, rec.UserID, run.ProjectID); err != nil {
		if Rejected(err) {
			out.add("- %s #%d：你没有在该项目运行流水线的权限", run.PipelineName, run.Number)
		} else {
			out.add("- %s #%d：%s", run.PipelineName, run.Number, uc.publicMessage(ctx, rec, err))
		}
		return false
	}
	return true
}

func (uc *MRCommandUsecase) runLink(run *Run) string {
	return fmt.Sprintf("[%s #%d](%s%s)", run.PipelineName, run.Number, strings.TrimRight(string(uc.d.Site), "/"), RunPath(run.ID))
}

// retest 每条流水线取该合并请求最近的一次运行：已结束的重跑（有失败则只跑失败的作业，全部成功则整次重跑）。
// 派生仓库的合并请求只重跑当前头提交已放行过的运行（有新提交未放行时不重跑旧提交）。
func (uc *MRCommandUsecase) retest(ctx context.Context, rec *MRCommand, apps []*Application, sha string, fork bool, out *mrOutcome) {
	seen := map[string]struct{}{}
	for _, run := range uc.mrRuns(ctx, rec, apps, out) {
		if _, dup := seen[run.PipelineID]; dup {
			continue
		}
		seen[run.PipelineID] = struct{}{}
		switch {
		case fork && run.Event.SHA != sha:
			out.add("- %s：派生仓库合并请求的最新提交尚未放行", run.PipelineName)
			continue
		case cc.RunActive(run.Status):
			out.add("- %s 仍在运行", uc.runLink(run))
			continue
		case !uc.canRun(ctx, rec, run, out):
			continue
		}
		failedOnly := run.Status != cc.RunSucceeded
		fresh, err := uc.d.Runs.Rerun(ctx, rec.UserID, run.ID, failedOnly)
		if err != nil {
			out.add("- %s #%d：%s", run.PipelineName, run.Number, uc.publicMessage(ctx, rec, err))
			continue
		}
		mode := "整次重跑"
		if failedOnly {
			mode = "重跑失败的作业"
		}
		out.add("- %s 已%s", uc.runLink(fresh), mode)
		out.ok = true
		if out.runID == "" {
			out.runID = fresh.ID
		}
	}
}

// cancel 取消该合并请求全部进行中的运行。
func (uc *MRCommandUsecase) cancel(ctx context.Context, rec *MRCommand, apps []*Application, out *mrOutcome) {
	runs := uc.mrRuns(ctx, rec, apps, out)
	active := 0
	for _, run := range runs {
		if !cc.RunActive(run.Status) {
			continue
		}
		active++
		if !uc.canRun(ctx, rec, run, out) {
			continue
		}
		if err := uc.d.Runs.Cancel(ctx, rec.UserID, run.ID); err != nil {
			out.add("- %s #%d：%s", run.PipelineName, run.Number, uc.publicMessage(ctx, rec, err))
			continue
		}
		out.add("- %s 已取消", uc.runLink(run))
		out.ok = true
		if out.runID == "" {
			out.runID = run.ID
		}
	}
	if len(runs) > 0 && active == 0 {
		out.add("没有进行中的运行")
	}
}

// deploy 把合并请求当前头提交最近一次成功运行产出的版本发布到指定环境（仅开发 / 测试类；以评论人的身份走 ReleaseUsecase.Create）。
func (uc *MRCommandUsecase) deploy(ctx context.Context, rec *MRCommand, apps []*Application, args []string, sha string, out *mrOutcome) {
	// 只在评论人至少有查看档位的项目里找：其余项目的应用 / 环境对他来说等同于不存在（答复也不区分）。
	viewable := map[string]bool{}
	visible := make([]*Application, 0, len(apps))
	for _, a := range apps {
		ok, seen := viewable[a.ProjectID]
		if !seen {
			_, err := uc.d.PipelineUC.d.Scopes.Require(ctx, rec.UserID, a.ProjectID, cc.LevelView)
			ok = err == nil
			viewable[a.ProjectID] = ok
		}
		if ok {
			visible = append(visible, a)
		}
	}
	if apps = visible; len(apps) == 0 {
		out.add("%s", mrDeployNotFound)
		return
	}
	app := apps[0]
	switch {
	case len(args) == 2:
		app = nil
		for _, a := range apps {
			if strings.EqualFold(a.Name, args[1]) {
				app = a
			}
		}
		if app == nil {
			out.add("%s", mrDeployNotFound)
			return
		}
	case len(apps) > 1:
		names := make([]string, 0, len(apps))
		for _, a := range apps {
			names = append(names, a.Name)
		}
		out.add("这个仓库绑定了多个应用，请写明应用：`/deploy %s <应用>`（%s）", args[0], strings.Join(names, "、"))
		return
	}
	envs, err := uc.d.Envs.List(ctx, app.ProjectID)
	if err != nil {
		out.add("%s", uc.publicMessage(ctx, rec, err))
		return
	}
	var env *Environment
	for _, e := range envs {
		if e.Name == args[0] {
			env = e
		}
	}
	switch {
	case env == nil:
		out.add("%s", mrDeployNotFound)
		return
	case !containsStr(mrDeployClasses, env.Class):
		out.add("评论命令只能发布到开发 / 测试类环境，%s 请在平台上发布", env.Name)
		return
	}
	runs, err := uc.d.Repo.MRRuns(ctx, []string{app.ID}, rec.MRIID, mrCommandRunScan)
	if err != nil {
		out.add("%s", uc.publicMessage(ctx, rec, err))
		return
	}
	versionID := ""
	for _, run := range runs {
		if run.Status == cc.RunSucceeded && run.VersionID != "" && run.Event.SHA == sha {
			versionID = run.VersionID
			break
		}
	}
	if versionID == "" {
		short := sha
		if len(short) > 7 {
			short = short[:7]
		}
		out.add("合并请求当前的提交 `%s` 还没有成功构建出版本", short)
		return
	}
	rel, err := uc.d.Releases.Create(ctx, ReleaseRequest{
		AppID: app.ID, EnvID: env.ID, VersionID: versionID, Kind: cc.ReleaseDeploy, Trigger: cc.TriggerMergeRequest, Actor: rec.UserID,
		RequestID: requestID("mrcmd", rec.ID, env.Name),
	})
	if err != nil {
		out.add("%s", uc.publicMessage(ctx, rec, err))
		return
	}
	out.ok, out.releaseID = true, rel.ID
	out.add("已发起发布：[%s → %s（%s）](%s/cicd/release/%s)，%s", app.Name, env.Name, rel.VersionName, strings.TrimRight(string(uc.d.Site), "/"), rel.ID, releaseStatusText(rel.Status))
}
