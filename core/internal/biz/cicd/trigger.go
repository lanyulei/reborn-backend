package biz

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
	"github.com/lanyulei/reborn/backend/kit/secretbox"
)

// jsonMarshal 本包的 JSON 编码入口（便于测试替换）。
var jsonMarshal = json.Marshal

// TriggerDeps 触发用例的依赖。
type TriggerDeps struct {
	Txs         TxManager
	Deliveries  DeliveryRepo
	Apps        ApplicationRepo
	Pipelines   PipelineRepo
	PipelineUC  *PipelineUsecase
	Projects    ProjectRepo
	Integration *IntegrationUsecase
	Runs        *RunUsecase
	Perms       Permissions
	Identities  IdentityRepo
	Accounts    Accounts
	Log         *slog.Logger
	Clock       Clock
	// Forks / Notifier 派生仓库合并请求的放行登记与通知（可为 nil：此时派生 MR 只记「不触发」）。
	Forks    ForkRepo
	Notifier Notifier
	// MRCommands 合并请求评论命令（可为 nil：评论事件按不关心处理）。
	MRCommands *MRCommandUsecase
}

// webhookProcessTimeout 单次投递后台处理的时限（从真正开始处理算起）；webhookConcurrency 同时在后台处理的投递数上限；
// webhookPending 等待处理的投递数上限，超过即直接记为失败（可重放），不让协程无界堆积。
const (
	webhookProcessTimeout = 2 * time.Minute
	webhookConcurrency    = 16
	webhookPending        = 256
)

// 处理被打断（进程重启）或排队过久的投递的恢复：停在「处理中」超过 webhookStuckAfter 的投递由 RecoverStuck 认领后
// 重新处理一次（带判重，不会重复建运行）。认领时把原因改成 webhookRecoveringPrefix + 认领时刻；恢复本身又被打断的
// （认领后超过 webhookRecoverStale 仍停在恢复中——按认领时刻算，不是登记时刻）记为失败，留给人工重放。
// 不变式一：webhookMaxQueueWait + webhookProcessTimeout < webhookStuckAfter —— 活着的进程里排队 / 处理中的投递
// 一定在被认领之前结束（排队超过 webhookMaxQueueWait 的那条处理者直接放弃、留在「处理中」等认领），所以认领到的投递没有别的处理者。
// 不变式二：一批认领的投递串行处理，webhookRecoverBatch ×（webhookProcessTimeout + 结果回写）< webhookRecoverBudget
// < webhookRecoverStale —— 认领者还在处理的投递不会被别的副本判成「恢复中断」；超出预算的不再处理，留给判失败。
// 只看 webhookRecoverWindow 以内登记的：更早的推送不再自动补触发。
const (
	webhookProcessing       = "处理中"
	webhookRecoveringPrefix = "处理中（恢复中，认领于 "
	webhookInterrupted      = "处理中断（服务重启），请重放"
	webhookStuckAfter       = 15 * time.Minute
	webhookMaxQueueWait     = 10 * time.Minute
	webhookRecoverWindow    = 24 * time.Hour
	webhookRecoverBatch     = 8
	webhookRecoverBudget    = 20 * time.Minute
	webhookRecoverStale     = 30 * time.Minute
)

// TriggerUsecase 外部触发：代码平台 webhook（推送 / 标签 / 合并请求）、开放接口（API 令牌）、投递重放。
type TriggerUsecase struct {
	d              TriggerDeps
	webhookSem     chan struct{}
	webhookWaiting chan struct{}
}

// NewTriggerUsecase new a TriggerUsecase.
func NewTriggerUsecase(d TriggerDeps) *TriggerUsecase {
	if d.Clock == nil {
		d.Clock = time.Now
	}
	if d.Log == nil {
		d.Log = slog.Default()
	}
	return &TriggerUsecase{d: d, webhookSem: make(chan struct{}, webhookConcurrency), webhookWaiting: make(chan struct{}, webhookPending)}
}

// WebhookHeaders 投递请求头里与认证 / 路由有关的几项。
type WebhookHeaders struct {
	// GitLab：X-Gitlab-Token / X-Gitlab-Event / X-Gitlab-Event-UUID。
	GitlabToken, GitlabEvent, GitlabUUID string
	// GitHub：X-Hub-Signature-256 / X-GitHub-Event / X-GitHub-Delivery。
	GithubSignature, GithubEvent, GithubDelivery string
	// Gitea：X-Gitea-Signature / X-Gitea-Event / X-Gitea-Delivery。
	GiteaSignature, GiteaEvent, GiteaDelivery string
	// Gitee：X-Gitee-Token / X-Gitee-Event。
	GiteeToken, GiteeEvent string
}

// parsedWebhook 归一后的投递内容。
type parsedWebhook struct {
	// Kind push / tag / merge_request；空 = 不关心的事件。
	Kind  string
	Repo  string
	Event cc.Event
	// Deleted 分支 / 标签被删除。
	Deleted bool
	// SkipCI 提交信息含 [skip ci] / [ci skip]。
	SkipCI bool
}

// verify 校验投递签名。
func verify(kind int32, h WebhookHeaders, secret string, body []byte) error {
	switch kind {
	case cc.SCMGitLab:
		if !secretbox.TokenMatches(secretbox.HashToken(secret), h.GitlabToken) {
			return ErrWebhookUnauthorized
		}
	case cc.SCMGitee:
		if !secretbox.TokenMatches(secretbox.HashToken(secret), h.GiteeToken) {
			return ErrWebhookUnauthorized
		}
	case cc.SCMGitHub, cc.SCMGitea:
		sig := h.GithubSignature
		if kind == cc.SCMGitea {
			sig = h.GiteaSignature
		}
		sig = strings.TrimPrefix(sig, "sha256=")
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write(body)
		want := hex.EncodeToString(mac.Sum(nil))
		if sig == "" || !hmac.Equal([]byte(want), []byte(strings.ToLower(sig))) {
			return ErrWebhookUnauthorized
		}
	default:
		return ErrWebhookUnauthorized
	}
	return nil
}

// deliveryID 投递标识：代码平台给的 UUID，没有则取请求体摘要。
func deliveryID(kind int32, h WebhookHeaders, body []byte) string {
	id := ""
	switch kind {
	case cc.SCMGitLab:
		id = h.GitlabUUID
	case cc.SCMGitHub:
		id = h.GithubDelivery
	case cc.SCMGitea:
		id = h.GiteaDelivery
	}
	if id = strings.TrimSpace(id); id != "" && len(id) <= 128 {
		return id
	}
	sum := sha256.Sum256(body)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// skipCI 提交信息里的跳过标记。
func skipCI(msg string) bool {
	m := strings.ToLower(msg)
	return strings.Contains(m, "[skip ci]") || strings.Contains(m, "[ci skip]")
}

// ---------------------------------------------------------------------------
// 载荷解析（纯函数）
// ---------------------------------------------------------------------------

type gitlabPayload struct {
	ObjectKind  string `json:"object_kind"`
	Ref         string `json:"ref"`
	After       string `json:"after"`
	Before      string `json:"before"`
	CheckoutSHA string `json:"checkout_sha"`
	UserName    string `json:"user_username"`
	UserEmail   string `json:"user_email"`
	User        struct {
		Username string `json:"username"`
		Email    string `json:"email"`
	} `json:"user"`
	Project struct {
		Path   string `json:"path_with_namespace"`
		WebURL string `json:"web_url"`
	} `json:"project"`
	Commits []struct {
		ID        string   `json:"id"`
		Message   string   `json:"message"`
		Timestamp string   `json:"timestamp"`
		URL       string   `json:"url"`
		Added     []string `json:"added"`
		Modified  []string `json:"modified"`
		Removed   []string `json:"removed"`
		Author    struct {
			Name  string `json:"name"`
			Email string `json:"email"`
		} `json:"author"`
	} `json:"commits"`
	Attrs struct {
		IID          int64  `json:"iid"`
		Title        string `json:"title"`
		SourceBranch string `json:"source_branch"`
		TargetBranch string `json:"target_branch"`
		URL          string `json:"url"`
		Draft        bool   `json:"draft"`
		WIP          bool   `json:"work_in_progress"`
		Action       string `json:"action"`
		State        string `json:"state"`
		SourceProj   int64  `json:"source_project_id"`
		TargetProj   int64  `json:"target_project_id"`
		LastCommit   struct {
			ID        string `json:"id"`
			Message   string `json:"message"`
			Timestamp string `json:"timestamp"`
			URL       string `json:"url"`
		} `json:"last_commit"`
	} `json:"object_attributes"`
}

func parseGitLab(body []byte) (*parsedWebhook, error) {
	var p gitlabPayload
	if err := json.Unmarshal(body, &p); err != nil {
		return nil, ErrWebhookInvalid
	}
	out := &parsedWebhook{Repo: p.Project.Path}
	author, email := p.UserName, p.UserEmail
	if author == "" {
		author, email = p.User.Username, p.User.Email
	}
	switch p.ObjectKind {
	case "push", "tag_push":
		sha := p.CheckoutSHA
		if sha == "" {
			sha = p.After
		}
		out.Event = cc.Event{Ref: p.Ref, SHA: sha, BeforeSHA: p.Before, Author: author, AuthorEmail: email, URL: p.Project.WebURL}
		if strings.Trim(sha, "0") == "" {
			out.Deleted = true
		}
		if strings.HasPrefix(p.Ref, "refs/tags/") {
			out.Kind, out.Event.Tag = "tag", strings.TrimPrefix(p.Ref, "refs/tags/")
		} else {
			out.Kind, out.Event.Branch = "push", strings.TrimPrefix(p.Ref, "refs/heads/")
		}
		paths := map[string]struct{}{}
		for _, c := range p.Commits {
			if c.ID == sha {
				out.Event.Message, out.Event.URL, out.Event.CommitTime = firstLineOf(c.Message), c.URL, normCommitTime(c.Timestamp)
				if c.Author.Email != "" {
					out.Event.AuthorEmail = c.Author.Email
				}
			}
			for _, list := range [][]string{c.Added, c.Modified, c.Removed} {
				for _, f := range list {
					paths[f] = struct{}{}
				}
			}
		}
		for f := range paths {
			out.Event.Paths = append(out.Event.Paths, f)
		}
		if len(p.Commits) > 0 && out.Event.Message == "" {
			out.Event.Message = firstLineOf(p.Commits[len(p.Commits)-1].Message)
		}
		out.SkipCI = skipCI(out.Event.Message)
	case "merge_request":
		a := p.Attrs
		if a.State != "opened" && a.State != "reopened" && a.Action != "open" && a.Action != "update" && a.Action != "reopen" {
			return out, nil // 关闭 / 合并等不触发
		}
		out.Kind = "merge_request"
		out.Event = cc.Event{
			Ref: "refs/heads/" + a.SourceBranch, Branch: a.SourceBranch, SHA: a.LastCommit.ID, Message: firstLineOf(a.LastCommit.Message),
			CommitTime: normCommitTime(a.LastCommit.Timestamp), Author: author, AuthorEmail: email, URL: a.URL,
			MR: &cc.MergeRequest{IID: a.IID, Title: a.Title, SourceBranch: a.SourceBranch, TargetBranch: a.TargetBranch, Fork: a.SourceProj != 0 && a.SourceProj != a.TargetProj, Draft: a.Draft || a.WIP, URL: a.URL},
		}
		out.SkipCI = skipCI(out.Event.Message)
	}
	return out, nil
}

type githubPayload struct {
	Ref        string `json:"ref"`
	After      string `json:"after"`
	Before     string `json:"before"`
	Deleted    bool   `json:"deleted"`
	Repository struct {
		FullName string `json:"full_name"`
		HTMLURL  string `json:"html_url"`
	} `json:"repository"`
	HeadCommit *struct {
		ID        string `json:"id"`
		Message   string `json:"message"`
		Timestamp string `json:"timestamp"`
		URL       string `json:"url"`
		Author    struct {
			Name     string `json:"name"`
			Email    string `json:"email"`
			Username string `json:"username"`
		} `json:"author"`
	} `json:"head_commit"`
	Pusher struct {
		Name  string `json:"name"`
		Email string `json:"email"`
	} `json:"pusher"`
	Sender struct {
		Login string `json:"login"`
	} `json:"sender"`
	Commits []struct {
		Added    []string `json:"added"`
		Modified []string `json:"modified"`
		Removed  []string `json:"removed"`
	} `json:"commits"`
	Action      string `json:"action"`
	PullRequest *struct {
		Number int64  `json:"number"`
		Title  string `json:"title"`
		Draft  bool   `json:"draft"`
		URL    string `json:"html_url"`
		Head   struct {
			Ref  string `json:"ref"`
			SHA  string `json:"sha"`
			Repo struct {
				FullName string `json:"full_name"`
			} `json:"repo"`
		} `json:"head"`
		Base struct {
			Ref  string `json:"ref"`
			Repo struct {
				FullName string `json:"full_name"`
			} `json:"repo"`
		} `json:"base"`
		User struct {
			Login string `json:"login"`
		} `json:"user"`
	} `json:"pull_request"`
}

func parseGitHub(event string, body []byte) (*parsedWebhook, error) {
	var p githubPayload
	if err := json.Unmarshal(body, &p); err != nil {
		return nil, ErrWebhookInvalid
	}
	out := &parsedWebhook{Repo: p.Repository.FullName}
	switch event {
	case "push":
		out.Event = cc.Event{Ref: p.Ref, SHA: p.After, BeforeSHA: p.Before, Author: p.Sender.Login, AuthorEmail: p.Pusher.Email, URL: p.Repository.HTMLURL}
		out.Deleted = p.Deleted || strings.Trim(p.After, "0") == ""
		if strings.HasPrefix(p.Ref, "refs/tags/") {
			out.Kind, out.Event.Tag = "tag", strings.TrimPrefix(p.Ref, "refs/tags/")
		} else {
			out.Kind, out.Event.Branch = "push", strings.TrimPrefix(p.Ref, "refs/heads/")
		}
		if p.HeadCommit != nil {
			out.Event.Message, out.Event.URL = firstLineOf(p.HeadCommit.Message), p.HeadCommit.URL
			if p.HeadCommit.ID == p.After {
				out.Event.CommitTime = normCommitTime(p.HeadCommit.Timestamp)
			}
			if p.HeadCommit.Author.Username != "" {
				out.Event.Author = p.HeadCommit.Author.Username
			}
			if p.HeadCommit.Author.Email != "" {
				out.Event.AuthorEmail = p.HeadCommit.Author.Email
			}
		}
		paths := map[string]struct{}{}
		for _, c := range p.Commits {
			for _, list := range [][]string{c.Added, c.Modified, c.Removed} {
				for _, f := range list {
					paths[f] = struct{}{}
				}
			}
		}
		for f := range paths {
			out.Event.Paths = append(out.Event.Paths, f)
		}
		out.SkipCI = skipCI(out.Event.Message)
	case "pull_request":
		pr := p.PullRequest
		if pr == nil || (p.Action != "opened" && p.Action != "synchronize" && p.Action != "reopened" && p.Action != "ready_for_review") {
			return out, nil
		}
		out.Kind = "merge_request"
		out.Event = cc.Event{
			Ref: "refs/heads/" + pr.Head.Ref, Branch: pr.Head.Ref, SHA: pr.Head.SHA, Message: firstLineOf(pr.Title), Author: pr.User.Login, URL: pr.URL,
			MR: &cc.MergeRequest{IID: pr.Number, Title: pr.Title, SourceBranch: pr.Head.Ref, TargetBranch: pr.Base.Ref, Fork: pr.Head.Repo.FullName != pr.Base.Repo.FullName, Draft: pr.Draft, URL: pr.URL},
		}
	}
	return out, nil
}

func firstLineOf(s string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(s), "\n")
	line = strings.TrimSpace(line)
	if r := []rune(line); len(r) > 200 {
		return string(r[:200])
	}
	return line
}

// parse 按代码源类型解析载荷。
func parse(kind int32, h WebhookHeaders, body []byte) (*parsedWebhook, error) {
	switch kind {
	case cc.SCMGitLab:
		return parseGitLab(body)
	case cc.SCMGitHub:
		return parseGitHub(h.GithubEvent, body)
	case cc.SCMGitea:
		return parseGitHub(h.GiteaEvent, body)
	case cc.SCMGitee:
		return parseGitee(h.GiteeEvent, body)
	}
	return nil, detail(ErrWebhookInvalid, "webhooks from this scm kind are not supported yet")
}

// ---------------------------------------------------------------------------
// webhook 处理
// ---------------------------------------------------------------------------

// Webhook 处理一次投递：校验签名 → 登记投递（幂等）→ 解析 → 匹配应用与流水线 → 建运行 → 回写投递结果。
// 认证失败返回 ErrWebhookUnauthorized；无法解析返回 ErrWebhookInvalid；其余情况都返回 200 并把原因记在投递上。
func (uc *TriggerUsecase) Webhook(ctx context.Context, sourceID string, h WebhookHeaders, body []byte) (*WebhookDelivery, error) {
	if !idgen.IsUUID(sourceID) {
		return nil, ErrWebhookUnauthorized
	}
	src, err := uc.d.Integration.GetSCM(ctx, sourceID)
	if err != nil {
		if errorsIs(err, ErrSCMNotFound) {
			return nil, ErrWebhookUnauthorized
		}
		return nil, err
	}
	secret, err := uc.d.Integration.WebhookSecret(ctx, sourceID)
	if err != nil || secret == "" {
		return nil, ErrWebhookUnauthorized
	}
	if err := verify(src.Kind, h, secret, body); err != nil {
		return nil, err
	}
	if !src.Enabled {
		return uc.record(ctx, src, deliveryID(src.Kind, h, body), "", "", "", body, cc.DeliverySkipped, "代码源已停用", nil)
	}
	if note := parseNote(src.Kind, h, body); note != nil { // 合并请求下的评论：评论命令（mrcommand.go）
		return uc.d.MRCommands.Receive(ctx, src, note), nil
	}
	parsed, err := parse(src.Kind, h, body)
	if err != nil {
		return nil, err
	}
	return uc.process(ctx, src, deliveryID(src.Kind, h, body), parsed, body, true, fireOptions{})
}

// process 登记并处理一次已解析的投递；async 为真时登记后即返回、处理在后台完成（webhook），为假时同步做完（重放）。
func (uc *TriggerUsecase) process(ctx context.Context, src *ScmSource, deliveryID string, parsed *parsedWebhook, body []byte, async bool, opts fireOptions) (*WebhookDelivery, error) {
	event := parsed.Kind
	if event == "" {
		event = "other"
	}
	// 不会被重放的跳过（事件本身没有触发意义）不保留载荷，省得投递表随推送量膨胀。
	switch {
	case parsed.Kind == "":
		return uc.record(ctx, src, deliveryID, event, parsed.Repo, parsed.Event.Ref, nil, cc.DeliverySkipped, "不关心的事件", nil)
	case parsed.Deleted:
		return uc.record(ctx, src, deliveryID, event, parsed.Repo, parsed.Event.Ref, nil, cc.DeliverySkipped, "分支 / 标签已删除", nil)
	case parsed.SkipCI:
		return uc.record(ctx, src, deliveryID, event, parsed.Repo, parsed.Event.Ref, nil, cc.DeliverySkipped, "提交信息含 [skip ci]", nil)
	case !cc.ValidRepoPath(parsed.Repo):
		return uc.record(ctx, src, deliveryID, event, parsed.Repo, parsed.Event.Ref, body, cc.DeliveryFailed, "无法识别仓库路径", nil)
	}
	// 幂等：同一投递只处理一次。
	d := &WebhookDelivery{SourceID: src.ID, DeliveryID: deliveryID, Event: event, Repo: parsed.Repo, Ref: parsed.Event.Ref, Result: cc.DeliverySkipped, Reason: webhookProcessing, Payload: body}
	created, err := uc.createDelivery(ctx, d)
	if err != nil {
		return nil, err
	}
	if !created {
		return d, nil
	}
	if !async {
		return uc.deliver(ctx, src, d, parsed, opts)
	}
	// 匹配与建运行可能要去代码平台取流水线文件、回写提交状态，几个应用加起来会超过代码平台等待 webhook 应答的时限
	// （多在 10 秒上下）；登记后立刻应答，剩下的在后台做，结果回写到投递记录（管理端可见、可重放）。
	select {
	case uc.webhookWaiting <- struct{}{}:
	default:
		return uc.finish(ctx, d, cc.DeliveryFailed, "处理队列已满，请稍后重放", nil)
	}
	queued := time.Now()
	go func() {
		defer func() { <-uc.webhookWaiting }()
		// 先拿到处理名额再起计时：排队等待的时间不算在处理时限里，否则排得久的投递一开始就带着过期的 ctx。
		uc.webhookSem <- struct{}{}
		defer func() { <-uc.webhookSem }()
		bg, cancel := context.WithTimeout(context.WithoutCancel(ctx), webhookProcessTimeout)
		defer cancel()
		if time.Since(queued) > webhookMaxQueueWait {
			// 排得太久：再处理就可能与 RecoverStuck 的认领重叠（见上面的不变式）。这里确定放弃、什么都不写，
			// 投递留在「处理中」，到 webhookStuckAfter 后由 RecoverStuck 认领处理（代码平台已收到应答，不会重投）。
			uc.d.Log.WarnContext(bg, "cicd: webhook delivery queued too long, left for recovery", "delivery", d.DeliveryID)
			return
		}
		_, _ = uc.deliver(bg, src, d, parsed, opts)
	}()
	return d, nil
}

// RecoverStuck 恢复处理被打断 / 排队过久的投递（进程重启时在途的后台处理丢失，代码平台重投又命中幂等键被忽略）：
// 认领是一条原子更新，多实例只有一个拿到；重新处理时每条流水线先查这次投递是否已经建过运行（fireOptions.RecoverSince），
// 所以不会重复建运行。恢复不带放行信息：派生仓库的合并请求照常登记待放行。由后台循环调用（每个副本都跑），返回恢复条数。
func (uc *TriggerUsecase) RecoverStuck(ctx context.Context) (int, error) {
	if _, err := uc.d.Deliveries.FailStuck(ctx, webhookRecoveringPrefix, webhookInterrupted, webhookRecoverStale, webhookRecoverWindow+2*webhookRecoverStale); err != nil {
		return 0, err
	}
	started := time.Now()
	items, err := uc.d.Deliveries.ClaimStuck(ctx, webhookProcessing, webhookRecoveringPrefix, webhookStuckAfter, webhookRecoverWindow, webhookRecoverBatch)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, d := range items {
		// 超出预算（或正在停机）的不再处理：它们停在恢复中，到 webhookRecoverStale 后被判失败，此时已确定没有处理者。
		if ctx.Err() != nil || time.Since(started) > webhookRecoverBudget-webhookProcessTimeout {
			break
		}
		dctx, cancel := context.WithTimeout(ctx, webhookProcessTimeout)
		uc.recoverOne(dctx, d)
		cancel()
		n++
	}
	return n, nil
}

// recoverOne 重新处理一条已认领的投递；任何失败都落到投递记录上。
func (uc *TriggerUsecase) recoverOne(ctx context.Context, d *WebhookDelivery) {
	src, err := uc.d.Integration.GetSCM(ctx, d.SourceID)
	if err == nil && !src.Enabled {
		err = detail(ErrWebhookInvalid, "the scm source is disabled")
	}
	var parsed *parsedWebhook
	if err == nil {
		parsed, err = parse(src.Kind, replayHeaders(d.Event), d.Payload)
	}
	if err != nil {
		if _, ferr := uc.finish(ctx, d, cc.DeliveryFailed, webhookInterrupted+"："+Message(err), nil); ferr != nil {
			uc.d.Log.WarnContext(ctx, "cicd: record interrupted webhook delivery failed", "delivery", d.DeliveryID, "error", ferr)
		}
		return
	}
	if _, err := uc.deliver(ctx, src, d, parsed, fireOptions{RecoverSince: d.CreateTime}); err != nil {
		uc.d.Log.WarnContext(ctx, "cicd: recover webhook delivery failed", "delivery", d.DeliveryID, "error", err)
	}
}

// deliver 处理一条已登记的投递：匹配应用与流水线 → 建运行 → 回写结果。任何失败（包括 panic）都落为「失败」而不是
// 停在「处理中」——代码平台的自动重投会命中幂等键被忽略，停在处理中的投递只能靶向重放才能恢复。
func (uc *TriggerUsecase) deliver(ctx context.Context, src *ScmSource, d *WebhookDelivery, parsed *parsedWebhook, opts fireOptions) (out *WebhookDelivery, err error) {
	opts.DeliveryID = d.ID
	defer func() {
		if r := recover(); r != nil {
			uc.d.Log.ErrorContext(ctx, "cicd: webhook processing panicked", "delivery", d.DeliveryID, "panic", fmt.Sprint(r))
			out, err = uc.finish(ctx, d, cc.DeliveryFailed, "处理异常："+truncateRunes(fmt.Sprint(r), 200), nil)
		}
	}()
	apps, err := uc.d.Apps.ByRepo(ctx, src.ID, parsed.Repo)
	if err != nil {
		uc.d.Log.WarnContext(ctx, "cicd: webhook processing failed", "delivery", d.DeliveryID, "error", err)
		return uc.finish(ctx, d, cc.DeliveryFailed, "处理失败："+Message(err), nil)
	}
	if len(apps) == 0 {
		return uc.finish(ctx, d, cc.DeliverySkipped, "没有应用绑定这个仓库", nil)
	}
	markWebhookReceived(ctx, uc.d.Apps, apps)
	// 账号映射：提交人 → 平台用户（通知与「我的运行」用）。
	if parsed.Event.Author != "" || parsed.Event.AuthorEmail != "" {
		if uid, err := uc.d.Identities.Resolve(ctx, src.ID, parsed.Event.Author, parsed.Event.AuthorEmail); err == nil && uid != "" {
			parsed.Event.AuthorUserID = uid
		} else if uid, err := uc.d.Accounts.FindByEmailOrName(ctx, parsed.Event.AuthorEmail, parsed.Event.Author); err == nil && uid != "" {
			parsed.Event.AuthorUserID = uid
			_ = uc.d.Identities.Put(ctx, &Identity{SourceID: src.ID, Login: parsed.Event.Author, Email: parsed.Event.AuthorEmail, UserID: uid})
		}
	}
	var runIDs, reasons []string
	for _, app := range apps {
		if opts.OnlyAppID != "" && app.ID != opts.OnlyAppID {
			continue
		}
		if !app.Enabled {
			reasons = append(reasons, app.Name+": 应用已停用")
			continue
		}
		if app.Subdir != "" && len(parsed.Event.Paths) > 0 && !anyUnder(parsed.Event.Paths, app.Subdir) {
			reasons = append(reasons, app.Name+": 改动不在应用目录内")
			continue
		}
		ids, why := uc.fireApp(ctx, app, parsed, opts)
		runIDs = append(runIDs, ids...)
		reasons = append(reasons, why...)
	}
	result := cc.DeliverySkipped
	if len(runIDs) > 0 {
		result = cc.DeliveryTriggered
	}
	return uc.finish(ctx, d, result, strings.Join(reasons, "；"), runIDs)
}

// markWebhookReceived 收到一条验签通过的投递即证明仓库上的 webhook 是通的：把绑定这个仓库、状态还停在
// 待创建 / 需手动配置 / 创建失败的应用标为已连接（手动配置的 webhook 没有别的途径回报状态）。写失败不影响触发。
func markWebhookReceived(ctx context.Context, repo ApplicationRepo, apps []*Application) {
	for _, app := range apps {
		if app.WebhookState == WebhookOK {
			continue
		}
		if err := repo.SetWebhookState(ctx, app.ID, WebhookOK); err == nil {
			app.WebhookState = WebhookOK
		}
	}
}

// anyUnder 是否有改动落在目录下。
func anyUnder(paths []string, dir string) bool {
	prefix := strings.TrimSuffix(dir, "/") + "/"
	for _, p := range paths {
		if strings.HasPrefix(p, prefix) {
			return true
		}
	}
	return false
}

// fireApp 对一个应用的全部启用流水线按触发规则建运行。运行身份为应用负责人，放行重放时为放行人（opts.Actor）。
// 来自派生仓库的合并请求缺省不触发：有合并请求触发的流水线时登记待放行并通知负责人（opts.AllowFork 为真时照常触发）。
func (uc *TriggerUsecase) fireApp(ctx context.Context, app *Application, parsed *parsedWebhook, opts fireOptions) (runIDs, reasons []string) {
	pipelines, err := uc.d.Pipelines.ByApp(ctx, app.ID)
	if err != nil {
		return nil, []string{app.Name + ": " + err.Error()}
	}
	if mr := parsed.Event.MR; mr != nil && mr.Fork && !opts.AllowFork {
		if !hasMRTrigger(pipelines) {
			return nil, nil
		}
		return nil, []string{uc.holdFork(ctx, app, parsed, opts.DeliveryID)}
	}
	project, err := uc.d.Projects.Get(ctx, app.ProjectID)
	if err != nil {
		return nil, []string{app.Name + ": " + Message(err)}
	}
	actor := app.Owner
	if opts.Actor != "" {
		actor = opts.Actor
	}
	if err := uc.d.PipelineUC.canRunIn(ctx, actor, app.ProjectID); err != nil {
		return nil, []string{app.Name + ": 负责人没有在该项目运行流水线的权限"}
	}
	image, err := uc.d.PipelineUC.imageRepo(ctx, app, project)
	if err != nil {
		return nil, []string{app.Name + ": " + Message(err)}
	}
	for _, p := range pipelines {
		if p.IsRelease || !p.Enabled {
			continue
		}
		spec, err := uc.d.PipelineUC.ResolveSpec(ctx, p, app, parsed.Event.SHA)
		if err != nil {
			reasons = append(reasons, p.Name+": "+Message(err))
			continue
		}
		trigger, why := matchTrigger(spec, parsed, app)
		if trigger == 0 {
			if why != "" {
				reasons = append(reasons, p.Name+": "+why)
			}
			continue
		}
		values, err := ValidateInputs(spec, nil)
		if err != nil {
			reasons = append(reasons, p.Name+": "+Message(err))
			continue
		}
		if !opts.RecoverSince.IsZero() {
			// 恢复被打断的投递：打断前已经为这条流水线建过运行的不再建。
			existing, err := uc.d.Runs.d.Runs.TriggeredSince(ctx, p.ID, trigger, parsed.Event.SHA, parsed.Event.Ref, opts.RecoverSince.Add(-time.Minute))
			if err != nil {
				reasons = append(reasons, p.Name+": "+Message(err))
				continue
			}
			if existing != "" {
				runIDs = append(runIDs, existing)
				continue
			}
		}
		run, err := uc.d.Runs.Create(ctx, &CreateRunInput{
			Pipeline: p, Project: project, App: app, Spec: spec, Trigger: trigger, TriggerRef: "", Actor: actor,
			Event: parsed.Event, Inputs: values, Extra: map[string]string{"IMAGE": image},
		})
		if err != nil {
			reasons = append(reasons, p.Name+": "+Message(err))
			continue
		}
		runIDs = append(runIDs, run.ID)
		uc.commitStatus(ctx, app, run, CommitPending, "运行已排队")
	}
	return runIDs, reasons
}

// matchTrigger 按规格的触发规则判定本次投递是否触发，返回触发来源（0 = 不触发）与原因。
func matchTrigger(spec *cc.Spec, p *parsedWebhook, app *Application) (int32, string) {
	t := spec.Triggers
	switch p.Kind {
	case "push":
		if t.Push == nil {
			return 0, ""
		}
		if !cc.MatchGlob(t.Push.Branches, p.Event.Branch) {
			return 0, "分支不匹配"
		}
		if len(p.Event.Paths) > 0 {
			rel := p.Event.Paths
			if app.Subdir != "" {
				rel = rel[:0:0]
				for _, f := range p.Event.Paths {
					if strings.HasPrefix(f, app.Subdir+"/") {
						rel = append(rel, strings.TrimPrefix(f, app.Subdir+"/"))
					}
				}
			}
			if len(t.Push.Paths) > 0 && !anyMatch(t.Push.Paths, rel) {
				return 0, "改动路径不匹配"
			}
			if len(t.Push.IgnorePaths) > 0 && allMatch(t.Push.IgnorePaths, rel) {
				return 0, "改动全部在忽略路径内"
			}
		}
		return cc.TriggerPush, ""
	case "tag":
		if t.Tag == nil {
			return 0, ""
		}
		if !cc.MatchGlob(t.Tag.Tags, p.Event.Tag) {
			return 0, "标签不匹配"
		}
		return cc.TriggerTag, ""
	case "merge_request":
		if t.MergeRequest == nil || p.Event.MR == nil {
			return 0, ""
		}
		if p.Event.MR.Draft && !t.MergeRequest.Draft {
			return 0, "草稿合并请求不触发"
		}
		if !cc.MatchGlob(t.MergeRequest.Branches, p.Event.MR.TargetBranch) {
			return 0, "目标分支不匹配"
		}
		return cc.TriggerMergeRequest, ""
	}
	return 0, ""
}

func anyMatch(patterns, paths []string) bool {
	for _, f := range paths {
		if cc.MatchGlob(patterns, f) {
			return true
		}
	}
	return false
}

func allMatch(patterns, paths []string) bool {
	if len(paths) == 0 {
		return false
	}
	for _, f := range paths {
		if !cc.MatchGlob(patterns, f) {
			return false
		}
	}
	return true
}

// commitStatus 回写提交状态（尽力而为：失败只记日志）。
func (uc *TriggerUsecase) commitStatus(ctx context.Context, app *Application, run *Run, state, desc string) {
	if run.Event.SHA == "" {
		return
	}
	_, client, err := uc.d.Integration.Client(ctx, app.ScmSourceID)
	if err != nil {
		return
	}
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := client.SetCommitStatus(cctx, app.Repo, run.Event.SHA, CommitStatus{
		State: state, Context: "reborn/" + run.PipelineName, Description: desc, TargetURL: strings.TrimRight(string(uc.d.PipelineUC.d.Site), "/") + RunPath(run.ID),
	}); err != nil {
		uc.d.Log.WarnContext(ctx, "cicd: set commit status failed", "app", app.Name, "run_id", run.ID, "error", err)
	}
}

// createDelivery 登记投递（幂等）。
func (uc *TriggerUsecase) createDelivery(ctx context.Context, d *WebhookDelivery) (bool, error) {
	id, err := idgen.NewID()
	if err != nil {
		return false, err
	}
	d.ID = id
	var created bool
	err = uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		created, err = uc.d.Deliveries.CreateTx(ctx, tx, d)
		return err
	})
	return created, err
}

// record 登记并直接落结果（没有运行要建）。
func (uc *TriggerUsecase) record(ctx context.Context, src *ScmSource, deliveryID, event, repo, ref string, body []byte, result int32, reason string, runIDs []string) (*WebhookDelivery, error) {
	d := &WebhookDelivery{SourceID: src.ID, DeliveryID: deliveryID, Event: event, Repo: repo, Ref: ref, Result: result, Reason: reason, RunIDs: runIDs, Payload: body}
	if event == "" {
		d.Event = "other"
	}
	if _, err := uc.createDelivery(ctx, d); err != nil {
		return nil, err
	}
	return d, nil
}

// finish 回写投递结果。
func (uc *TriggerUsecase) finish(ctx context.Context, d *WebhookDelivery, result int32, reason string, runIDs []string) (*WebhookDelivery, error) {
	d.Result, d.Reason, d.RunIDs = result, truncateRunes(reason, 512), runIDs
	// 结果回写不跟随处理时限：处理超时本身就是要记下来的结果，不能因为 ctx 已过期而让投递停在「处理中」。
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := uc.d.Deliveries.UpdateResult(wctx, d.ID, result, d.Reason, runIDs); err != nil {
		return nil, err
	}
	return d, nil
}

// truncateRunes 按字符截断。
func truncateRunes(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n])
}

// ---------------------------------------------------------------------------
// 投递记录与重放
// ---------------------------------------------------------------------------

// ListDeliveries 投递记录（管理端）。
func (uc *TriggerUsecase) ListDeliveries(ctx context.Context, filter DeliveryFilter, page, pageSize int64) ([]*WebhookDelivery, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	items, total, err := uc.d.Deliveries.List(ctx, filter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	for _, d := range items {
		if src, err := uc.d.Integration.GetSCM(ctx, d.SourceID); err == nil {
			d.SourceName = src.Name
		}
	}
	return items, total, nil
}

// Replay 重放一次投递：按保留的原始载荷重新匹配并触发（不再校验签名）；新建一条投递记录。
func (uc *TriggerUsecase) Replay(ctx context.Context, id string) (*WebhookDelivery, error) {
	d, err := uc.d.Deliveries.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if len(d.Payload) == 0 {
		return nil, detail(ErrWebhookInvalid, "the original payload is no longer available")
	}
	src, err := uc.d.Integration.GetSCM(ctx, d.SourceID)
	if err != nil {
		return nil, err
	}
	if !src.Enabled {
		return nil, detail(ErrWebhookInvalid, "the scm source is disabled")
	}
	parsed, err := parse(src.Kind, replayHeaders(d.Event), d.Payload)
	if err != nil {
		return nil, err
	}
	replayID, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	return uc.process(ctx, src, d.DeliveryID+":replay:"+replayID, parsed, d.Payload, false, fireOptions{})
}

// ---------------------------------------------------------------------------
// 开放接口触发（API 令牌）
// ---------------------------------------------------------------------------

// FireRequest 开放接口触发的请求内容。
type FireRequest struct {
	Ref       string         `json:"ref"`
	Inputs    map[string]any `json:"inputs"`
	RequestID string         `json:"requestId"`
}

// Fire 以 Bearer 令牌触发流水线：令牌负责人即运行身份。
func (uc *TriggerUsecase) Fire(ctx context.Context, pipelineID, bearer string, req FireRequest) (*Run, error) {
	if !idgen.IsUUID(pipelineID) || bearer == "" {
		return nil, ErrPipelineUnauthorized
	}
	hash, owner, err := uc.d.Pipelines.Token(ctx, pipelineID)
	if err != nil {
		if errorsIs(err, ErrPipelineNotFound) {
			return nil, ErrPipelineUnauthorized
		}
		return nil, err
	}
	if hash == nil || !secretbox.TokenMatches(hash, bearer) {
		// 不存在时也做一次等长比较，不让响应时间泄露令牌是否启用。
		secretbox.TokenMatches(make([]byte, 32), bearer)
		return nil, ErrPipelineUnauthorized
	}
	p, err := uc.d.Pipelines.Get(ctx, pipelineID)
	if err != nil {
		return nil, err
	}
	if !p.Enabled {
		return nil, ErrPipelineDisabled
	}
	if err := uc.d.PipelineUC.canRunIn(ctx, owner, p.ProjectID); err != nil {
		return nil, err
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
	ref := strings.TrimSpace(req.Ref)
	if ref == "" && app != nil {
		ref = app.DefaultBranch
	}
	if ref != "" && !cc.ValidRef(ref) {
		return nil, detail(ErrInputsInvalid, "invalid ref %q", ref)
	}
	spec, err := uc.d.PipelineUC.ResolveSpec(ctx, p, app, ref)
	if err != nil {
		return nil, err
	}
	values, err := ValidateInputs(spec, req.Inputs)
	if err != nil {
		return nil, err
	}
	event := cc.Event{}
	extra := map[string]string{}
	if app != nil {
		if event, err = uc.d.PipelineUC.resolveEvent(ctx, app, ref); err != nil {
			return nil, err
		}
		if extra["IMAGE"], err = uc.d.PipelineUC.imageRepo(ctx, app, project); err != nil {
			return nil, err
		}
	}
	return uc.d.Runs.Create(ctx, &CreateRunInput{
		Pipeline: p, Project: project, App: app, Spec: spec, Trigger: cc.TriggerAPI, TriggerRef: truncateRunes(req.RequestID, 128),
		Actor: owner, Event: event, Inputs: values, Extra: extra,
	})
}

var _ = fmt.Sprintf
