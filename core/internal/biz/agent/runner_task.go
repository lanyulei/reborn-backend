package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	bizassistant "github.com/lanyulei/reborn/backend/core/internal/biz/assistant"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

type runState struct {
	mu            sync.Mutex
	run           *Run
	profile       *Profile
	inc           *IncidentSnapshot
	dryRun        bool
	seen          map[string]struct{}
	seenBy        map[string]map[string]struct{}
	envs          map[string]struct{}
	resumed       bool
	metricEvid    bool
	finding       *Finding
	findingDone   bool
	comments      int
	proposals     int
	documents     int
	leaseLost     bool
	authDenied    bool
	deniedCalls   []DeniedCall
	captured      []CapturedCall
	proposalsRefs []Ref
}

// runTask 跑一条已领取的任务；所有退出路径都写任务终态。任务已绑定运行（重试）时在原运行与会话上续跑。
func (uc *RunnerUsecase) runTask(ctx context.Context, t *Task) {
	log := uc.d.Logger.With("task", t.ID, "incident", t.IncidentID, "attempt", t.Attempts, "kind", t.Kind)
	// finish 写任务终态；收尾不受运行 ctx 取消影响。任务已绑定运行（续跑）且运行仍为 running 时一并收口。
	finish := func(status, result string) {
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalizeTimeout)
		defer cancel()
		if t.RunID != "" {
			uc.closeRun(fctx, t.RunID, status)
		}
		ok, err := uc.d.Tasks.Finish(fctx, t.ID, t.LockToken, status, clip(result, 255))
		if err != nil {
			log.ErrorContext(fctx, "agent: finish task", "error", err)
			return
		}
		if !ok {
			// 持有权已丢失（被取消 / 被回收）：不再记指标。
			log.WarnContext(fctx, "agent: task no longer owned at finish", "status", status)
			return
		}
		uc.metrics().TaskFinished(fctx, status)
	}
	// retry 可重试的失败。收尾写入不随运行 ctx 取消：停机时照样把任务放回队列，否则任务停在 running，
	// 要等领取租约（任务时限 + 2 分钟）过期被回收后才重新排队。
	// 内部错误原文只进日志：result 列经任务列表 / 详情接口返回，不能带驱动报错细节。
	retry := func(result string, cause error) {
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalizeTimeout)
		defer cancel()
		if cause != nil {
			log.WarnContext(fctx, "agent: task attempt failed", "result", result, "error", cause)
		}
		uc.retryOrFail(fctx, t, result)
	}
	inc, err := uc.d.Incidents.Snapshot(ctx, t.IncidentID)
	if err != nil {
		log.WarnContext(ctx, "agent: read incident snapshot", "error", err)
		finish(TaskFailed, "故障不存在或读取失败")
		return
	}
	kind := t.Kind
	if kind == "" {
		kind = KindDiagnose
	}
	if kind == KindDiagnose && !t.DryRun && !inc.Active {
		finish(TaskCancelled, "故障已结束")
		return
	}
	// 收尾写入全部走 fctx（不随运行 ctx 取消）；时限在真正收尾时按 finalizeTimeout 另加。
	fctx := context.WithoutCancel(ctx)
	profile, skip, err := uc.pickProfile(ctx, t, kind)
	if err != nil {
		retry("选择 Profile 失败，稍后重试", err)
		return
	}
	if profile == nil {
		finish(TaskSkipped, skip)
		return
	}
	now := uc.now()
	if !t.DryRun && t.RunID == "" {
		if t.Source == SourceIncident && kind == KindDiagnose {
			if inc.RespondTime != nil && now.Sub(*inc.RespondTime) > respondedSkipAfter {
				finish(TaskSkipped, "已有人响应超过 15 分钟，不再自动分析")
				return
			}
		}
		if t.Source == SourceIncident || t.Source == SourcePostmortem {
			hour, err := uc.d.Budgets.Get(ctx, profile.ID, hourKey(now))
			if err != nil {
				retry("读取配额失败，稍后重试", err)
				return
			}
			if hour.Tasks >= profile.Spec.HourlyLimit {
				finish(TaskSkipped, fmt.Sprintf("超过 Profile 小时配额（%d）", profile.Spec.HourlyLimit))
				return
			}
		}
		day, err := uc.d.Budgets.Total(ctx, dayKey(now))
		if err != nil {
			retry("读取预算失败，稍后重试", err)
			return
		}
		if day.PromptTokens >= uc.d.Config.DailyPromptBudget || day.CompletionTokens >= uc.d.Config.DailyCompletion {
			finish(TaskExpired, "日 token 预算已耗尽")
			uc.notify(ctx, "agent.budget", "运维 Agent 日预算已耗尽", "今日 token 预算已用完，新任务直接过期；可在配置里调整 agent.daily_*_token_budget。", "budget:"+dayKey(now))
			return
		}
	}
	machine, err := uc.d.Accounts.IsMachine(ctx, profile.Spec.AgentUserID)
	if err != nil {
		retry("读取机器账号失败，稍后重试", err)
		return
	}
	if !machine {
		finish(TaskFailed, "Profile 绑定的机器账号不可用（不存在、已停用或不是机器账号）")
		uc.notify(ctx, "agent.account", "运维 Agent 机器账号不可用", "Profile「"+profile.Spec.Name+"」绑定的机器账号不可用，任务无法运行。", "account:"+profile.ID)
		return
	}
	timeout := time.Duration(profile.Spec.Budget.TimeoutS) * time.Second
	if timeout <= 0 {
		timeout = uc.d.Config.TaskTimeout
	}
	token, _, err := uc.d.Accounts.IssueToken(ctx, profile.Spec.AgentUserID, timeout+tokenGrace)
	if err != nil {
		log.WarnContext(ctx, "agent: issue machine token", "error", err)
		finish(TaskFailed, "签发机器令牌失败")
		return
	}
	// 租约：诊断任务对活跃故障必取；经验沉淀不写故障，不取租约；干跑的历史故障多已关闭，取不到就全程捕获。
	leaseHeld := false
	if kind == KindDiagnose && inc.Active {
		res, err := uc.loopback(ctx, toolAcquireLease, map[string]any{"id": inc.ID, "ttlS": int(timeout.Seconds()) + leaseGraceS}, token)
		switch {
		case err != nil:
			retry("获取 Agent 租约失败，稍后重试", err)
			return
		case res.StatusCode >= 200 && res.StatusCode < 300:
			leaseHeld = true
		case res.StatusCode == 409 || strings.HasPrefix(res.Reason, "INCIDENT_"):
			finish(TaskSkipped, "Agent 租约被占用："+res.Message)
			return
		case res.StatusCode == 401 || res.StatusCode == 403:
			finish(TaskFailed, "机器账号无权获取租约（"+res.Reason+"）")
			uc.countDenial(ctx, profile, true)
			return
		default:
			retry(fmt.Sprintf("获取 Agent 租约失败（HTTP %d %s）", res.StatusCode, res.Reason), nil)
			return
		}
	}
	// lost 任务已易主（本实例失联期间被回收并由别的实例接手）。
	lost := false
	if leaseHeld {
		defer func() {
			if lost {
				// 故障租约按机器账号可重入：新持有者用的是同一把租约，这里释放会把它正在用的租约放掉。
				return
			}
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			if _, err := uc.loopback(rctx, toolReleaseLease, map[string]any{"id": inc.ID}, token); err != nil {
				log.WarnContext(rctx, "agent: release lease", "error", err)
			}
		}()
	}
	// 运行：重试时复用任务上已绑定的运行与会话（历史延续，已完成的阶段不重做）。
	run, resumed, err := uc.openRun(ctx, t, profile, inc, kind, now)
	if err != nil {
		retry("创建运行失败，稍后重试", err)
		return
	}
	if !resumed {
		if err := uc.d.Tasks.BindRun(ctx, t.ID, t.LockToken, run.ID, profile.ID); err != nil {
			log.ErrorContext(ctx, "agent: bind run", "error", err)
		}
		// 内存里的任务也要带上运行 ID：之后的 finish / retryOrFail 据此收口运行。
		t.RunID = run.ID
		if !t.DryRun {
			_ = uc.d.Budgets.Add(ctx, profile.ID, hourKey(now), 1, 0, 0)
			_ = uc.d.Budgets.Add(ctx, profile.ID, dayKey(now), 1, 0, 0)
		}
	}
	st := &runState{run: run, profile: profile, inc: inc, dryRun: t.DryRun, resumed: resumed, seen: map[string]struct{}{inc.ID: {}}, seenBy: map[string]map[string]struct{}{}, envs: map[string]struct{}{}}
	if resumed {
		uc.rebuildState(ctx, st)
	}
	startTokens := [2]int64{run.PromptTokens, run.CompletionTokens}
	outcome := uc.runStages(ctx, t, st, token, timeout, log)
	run.EndTime = ptr(uc.now())
	run.Finding, run.Proposals, run.Denied, run.Captured = st.finding, st.proposalsRefs, st.deniedCalls, st.captured
	if run.Proposals == nil {
		run.Proposals = []Ref{}
	}
	if run.Denied == nil {
		run.Denied = []DeniedCall{}
	}
	if run.Captured == nil {
		run.Captured = []CapturedCall{}
	}
	switch outcome.kind {
	case outcomeDone:
		if st.findingDone {
			run.Status, run.EndReason = RunSucceeded, "completed"
		} else {
			run.Status, run.EndReason = RunNoFinding, "no_finding"
		}
	case outcomeCancelled:
		run.Status, run.EndReason = RunCancelled, outcome.reason
	case outcomeRetry:
		// 放回队列：运行保持 running，记下原因；重新领取时续跑未完成的阶段。
		run.Status, run.EndReason, run.EndTime = RunRunning, retryReason, nil
	case outcomeLost:
		lost = true
	default:
		run.Status, run.EndReason = RunFailed, outcome.reason
	}
	sctx, scancel := context.WithTimeout(fctx, finalizeTimeout)
	defer scancel()
	if lost {
		// 任务已易主：运行记录（仍为 running）现在归新持有者续跑，本实例一个字都不能再写——无论是
		// 这里的 SaveRunning 还是 finish 里的 closeRun，都会把新持有者正在跑的运行收口成终态。
		log.WarnContext(sctx, "agent: task taken over by another runner, result discarded", "run", run.ID)
	} else if owned, err := uc.d.Runs.SaveRunning(sctx, run); err != nil {
		// 只在运行仍为 running 时写回：运行中途被取消（Cancel 已置 cancelled）时不覆盖终态。
		log.ErrorContext(sctx, "agent: save run", "error", err)
	} else if !owned {
		log.WarnContext(sctx, "agent: run already closed elsewhere, result discarded", "run", run.ID)
	}
	if !t.DryRun {
		// 干跑不计配额（含 token 预算）。
		_ = uc.d.Budgets.Add(sctx, profile.ID, dayKey(now), 0, run.PromptTokens-startTokens[0], run.CompletionTokens-startTokens[1])
	}
	uc.metrics().Tokens(sctx, run.PromptTokens-startTokens[0], run.CompletionTokens-startTokens[1])
	switch outcome.kind {
	case outcomeDone:
		if st.findingDone {
			finish(TaskSucceeded, "")
		} else {
			finish(TaskNoFinding, "Agent 已分析，无明确结论")
		}
	case outcomeCancelled:
		finish(TaskCancelled, outcome.message)
	case outcomeRetry:
		uc.retryOrFail(sctx, t, outcome.message)
	case outcomeLost:
		// 任务终态由新持有者写；本实例的令牌已失效，写也写不进去。
	default:
		finish(TaskFailed, outcome.message)
	}
	uc.countDenial(sctx, profile, st.authDenied)
	uc.checkBreaker(sctx, profile)
	if run.EndTime != nil && !lost {
		log.InfoContext(ctx, "agent: task finished", "run", run.ID, "status", run.Status, "reason", run.EndReason,
			"prompt_tokens", run.PromptTokens, "completion_tokens", run.CompletionTokens, "duration_ms", run.EndTime.Sub(run.StartTime).Milliseconds())
	}
}

// openRun 取得本次运行：任务已绑定运行且运行仍为 running（上次放回队列）→ 复用；否则新建运行与 kind=agent 的会话。
func (uc *RunnerUsecase) openRun(ctx context.Context, t *Task, profile *Profile, inc *IncidentSnapshot, kind string, now time.Time) (*Run, bool, error) {
	if t.RunID != "" {
		run, err := uc.d.Runs.Get(ctx, t.RunID)
		// 机器账号也要一致：会话归属建运行时的账号，重试期间 Profile 换了账号的话，新账号读不了旧会话，
		// 每次续跑都会被记成一次模型不可用，一路重试到失败。
		if err == nil && run.Status == RunRunning && run.TaskID == t.ID && run.ProfileID == profile.ID && run.AgentUserID == profile.Spec.AgentUserID {
			run.EndReason = ""
			return run, true, nil
		}
		if err == nil && run.Status == RunRunning && run.TaskID == t.ID {
			// 本任务的旧运行不能续跑（Profile 或机器账号变了）：先收口再另起一条，否则它永远停在 running
			//（保留期清理只删已结束的运行）。
			uc.closeRun(ctx, run.ID, TaskCancelled)
		}
	}
	convID, err := uc.d.Conversations.Create(ctx, profile.Spec.AgentUserID, "Agent · "+inc.Number)
	if err != nil {
		return nil, false, err
	}
	runID, err := idgen.NewID()
	if err != nil {
		return nil, false, err
	}
	run := &Run{
		ID: runID, TaskID: t.ID, ProfileID: profile.ID, IncidentID: inc.ID, AgentUserID: profile.Spec.AgentUserID, ConversationID: convID,
		Status: RunRunning, DryRun: t.DryRun, StartTime: now, CreateTime: now, Proposals: []Ref{}, Denied: []DeniedCall{}, Captured: []CapturedCall{},
	}
	for _, key := range StageOrderFor(kind) {
		run.Stages = append(run.Stages, StageTrace{Key: key, Status: StagePending})
	}
	if err := uc.d.Runs.Create(ctx, run); err != nil {
		return nil, false, err
	}
	return run, false, nil
}

// closeRun 任务在运行之外的路径上到达终态时，把仍为 running 的运行一并收口（续跑早退：Profile 停用、账号不可用、租约被占等）。
func (uc *RunnerUsecase) closeRun(ctx context.Context, runID, taskStatus string) {
	status, reason := RunFailed, "error"
	switch taskStatus {
	case TaskCancelled, TaskSkipped, TaskExpired:
		status, reason = RunCancelled, "cancelled"
	case TaskSucceeded:
		status, reason = RunSucceeded, "completed"
	case TaskNoFinding:
		status, reason = RunNoFinding, "no_finding"
	}
	if _, err := uc.d.Runs.Close(ctx, runID, status, reason, uc.now()); err != nil {
		uc.d.Logger.ErrorContext(ctx, "agent: close run", "run", runID, "error", err)
	}
}

// rebuildState 续跑前从会话转录里恢复「出现过的对象 ID」与证据标记（写工具参数校验要用），并接上已有产出与写入计数。
func (uc *RunnerUsecase) rebuildState(ctx context.Context, st *runState) {
	_, calls, err := uc.d.Conversations.Transcript(ctx, st.run.ConversationID)
	if err != nil {
		uc.d.Logger.WarnContext(ctx, "agent: rebuild state from transcript", "run", st.run.ID, "error", err)
	}
	// written 转录里成功的 AddFinding 入参里的发现：写入成功后、阶段落库前崩溃时，运行记录上还没有它。
	var written *Finding
	for _, c := range calls {
		if c.Status != bizassistant.ToolStatusSucceeded && c.Status != bizassistant.ToolStatusCaptured {
			continue
		}
		if c.ToolName == toolAddFinding && c.Status == bizassistant.ToolStatusSucceeded {
			if f := parseFinding(c.Input); f != nil {
				written = f
			}
		}
		// 写入计数也要接上：续跑不能再多发评论 / 再建一篇草稿。
		switch {
		case c.ToolName == "IncidentService_AddComment":
			st.comments++
		case c.ToolName == toolCreateDocument && c.Status == bizassistant.ToolStatusCaptured:
			st.documents++ // 真正成功的建文档由下面的 observe 计数
		}
		if c.Status != bizassistant.ToolStatusSucceeded || len(c.Output) == 0 {
			continue
		}
		st.observe(c, c.Output)
	}
	st.findingDone = st.run.FindingEventID != ""
	// 发现内容：运行记录上有就用它；没有（发现已写入故障、但阶段还没落库就崩溃了）则从转录恢复——
	// AddFinding 的入参，或上面 observe 从建文档结果里得到的。否则运行以 succeeded 结束却没有发现内容，
	// 自动通过的判定（要看置信度）也恒为否。
	switch {
	case st.run.Finding != nil:
		st.finding = st.run.Finding
	case st.findingDone && st.finding == nil:
		st.finding = written
	case !st.findingDone:
		st.finding = nil
	}
	// 运行记录上已有的产出与转录里恢复出来的合并（按 ID 去重：上次放回队列前已同步过一次）。
	for _, ref := range st.run.Proposals {
		if !slices.ContainsFunc(st.proposalsRefs, func(r Ref) bool { return r.ID == ref.ID }) {
			st.proposalsRefs = append(st.proposalsRefs, ref)
		}
	}
	if len(st.deniedCalls) == 0 {
		st.deniedCalls = append(st.deniedCalls, st.run.Denied...)
	}
	if len(st.captured) == 0 {
		st.captured = append(st.captured, st.run.Captured...)
	}
	st.proposals = len(st.proposalsRefs)
}

// syncRun 把回调状态里的产出同步到运行记录（每次落库前调用，崩溃后续跑能接上）。
func (st *runState) syncRun() {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.run.Proposals = append([]Ref{}, st.proposalsRefs...)
	st.run.Denied = append([]DeniedCall{}, st.deniedCalls...)
	st.run.Captured = append([]CapturedCall{}, st.captured...)
	if st.finding != nil {
		st.run.Finding = st.finding
	}
}

// 运行结果种类。
const (
	outcomeDone      = "done"
	outcomeFailed    = "failed"
	outcomeRetry     = "retry"
	outcomeCancelled = "cancelled"
	// outcomeLost 任务已易主：本实例失联超过领取租约，任务被回收后由别的实例接手（或正等待接手）。
	outcomeLost = "lost"
)

// outcome 分阶段运行的整体结果。
type outcome struct {
	kind    string
	reason  string
	message string
}

// stageLogger 运行器要用的日志面。
type stageLogger interface {
	WarnContext(context.Context, string, ...any)
	InfoContext(context.Context, string, ...any)
}

// runStages 按阶段顺序跑完（已完成的阶段跳过；预算 / 时间不够时跳到结论），返回整体结果。
func (uc *RunnerUsecase) runStages(ctx context.Context, t *Task, st *runState, token string, timeout time.Duration, log stageLogger) outcome {
	run, profile := st.run, st.profile
	deadline := uc.now().Add(timeout)
	prev, prevMsg := "", ""
	totalSteps := 0
	resumeNote := ""
	for i := range run.Stages {
		trace := &run.Stages[i]
		if trace.Status == StageDone {
			// 续跑：沿用已完成阶段的结论与消息边界。
			totalSteps += int(trace.Steps)
			if trace.Summary != "" {
				prev = trace.Summary
			}
			prevMsg = trace.LastMessageID
			continue
		}
		if st.resumed && trace.Steps > 0 {
			// 上次尝试在本阶段中断：已花掉的步数计入预算，并提示模型这是续跑。
			totalSteps += int(trace.Steps)
			resumeNote = "（续跑：上次尝试在本阶段中断，会话里可能有未完成的工具调用，请从头完成本阶段任务。）\n"
		}
		key := trace.Key
		stage := profile.Spec.Stage(key)
		if stage == nil {
			trace.Status, trace.Summary = StageSkipped, "Profile 未配置本阶段"
			continue
		}
		now := uc.now()
		remaining := deadline.Sub(now)
		isConclude := key == StageConclude
		over := totalSteps >= int(profile.Spec.Budget.MaxSteps) || run.PromptTokens >= profile.Spec.Budget.PromptTokens || run.CompletionTokens >= profile.Spec.Budget.CompletionTokens
		if (!isConclude && (remaining < minStageTime || over)) || (isConclude && remaining < minConcludeTime) {
			trace.Status, trace.Summary = StageSkipped, "预算或时间不足，跳过"
			if isConclude {
				return outcome{kind: outcomeFailed, reason: bizassistant.HeadlessTimeout, message: "任务时限已到，未能进入结论阶段"}
			}
			prev = "（上一阶段因预算或时间不足被跳过）"
			continue
		}
		if oc, ok := uc.renew(ctx, t, remaining+claimLeaseGrace, log); !ok {
			return oc
		}
		maxSteps := int(stage.MaxSteps)
		if left := int(profile.Spec.Budget.MaxSteps) - totalSteps; left < maxSteps {
			maxSteps = left
		}
		if maxSteps <= 0 {
			maxSteps = 1
		}
		input := stageInput(profile.Spec.Kind, key, prev, "")
		if key == StageCollect {
			input = stageInput(profile.Spec.Kind, key, prev, t.Input)
		}
		input, resumeNote = resumeNote+input, ""
		system := stageSystem(profile.Spec.Kind, key, st.inc)
		trace.Status = StageRunning
		started := uc.now()
		res, err := uc.d.Headless.RunHeadless(ctx, bizassistant.HeadlessSpec{
			ConversationID: run.ConversationID, UserID: profile.Spec.AgentUserID, Bearer: "Bearer " + token,
			System: system, Tools: stage.Tools, Input: input, HistoryAfter: prevMsg,
			Decide: st.decide, Observe: st.observe, Transform: st.transform, MaxSteps: maxSteps, Timeout: remaining,
		})
		trace.DurationMS = uc.now().Sub(started).Milliseconds()
		stageDur := time.Duration(trace.DurationMS) * time.Millisecond
		if err != nil {
			trace.Status, trace.EndReason = StageFailed, "error"
			uc.metrics().StageFinished(ctx, key, StageFailed, stageDur)
			if ctx.Err() != nil {
				// 运行器停机：不算模型失败，放回队列续跑。
				return outcome{kind: outcomeRetry, reason: "shutdown", message: "运行器停机，稍后续跑"}
			}
			uc.noteLLM(false)
			if errors.Is(err, bizassistant.ErrRunBusy) {
				return outcome{kind: outcomeRetry, reason: "busy", message: "会话被占用，稍后重试"}
			}
			if errors.Is(err, bizassistant.ErrDisabled) {
				return outcome{kind: outcomeFailed, reason: "disabled", message: "助手模型未配置"}
			}
			// 错误原文只进日志：message 会写进任务的 result 列并经接口返回。
			log.WarnContext(ctx, "agent: stage failed", "stage", key, "error", err)
			if isConclude {
				return outcome{kind: outcomeFailed, reason: "error", message: "结论阶段出错，不再重试"}
			}
			return outcome{kind: outcomeRetry, reason: "error", message: "运行出错，稍后重试"}
		}
		uc.absorb(st, trace, res)
		totalSteps += res.Steps
		prevMsg = res.LastMessageID
		switch res.EndReason {
		case bizassistant.HeadlessLLMRejected:
			trace.Status = StageFailed
			uc.noteLLM(true)
			uc.metrics().ModelFailure(ctx, "rejected")
			uc.metrics().StageFinished(ctx, key, StageFailed, stageDur)
			return outcome{kind: outcomeFailed, reason: res.EndReason, message: "模型拒绝了请求（上下文过长等），不重试"}
		case bizassistant.HeadlessSessionExpired:
			trace.Status = StageFailed
			uc.metrics().StageFinished(ctx, key, StageFailed, stageDur)
			return outcome{kind: outcomeCancelled, reason: res.EndReason, message: "机器账号令牌已失效（账号可能已停用）"}
		case bizassistant.HeadlessLLMUnavailable:
			trace.Status = StageFailed
			uc.noteLLM(false)
			uc.metrics().ModelFailure(ctx, "unavailable")
			uc.metrics().StageFinished(ctx, key, StageFailed, stageDur)
			if isConclude {
				return outcome{kind: outcomeFailed, reason: res.EndReason, message: "模型不可用，结论阶段不重试"}
			}
			return outcome{kind: outcomeRetry, reason: res.EndReason, message: "模型不可用，稍后重试"}
		case bizassistant.HeadlessTimeout:
			uc.metrics().StageFinished(ctx, key, StageFailed, stageDur)
			if isConclude {
				trace.Status, trace.Summary = StageFailed, "本阶段超时"
				return outcome{kind: outcomeFailed, reason: res.EndReason, message: "结论阶段超时"}
			}
			// 非结论阶段超时：带着已掌握的信息继续；阶段记为完成（续跑时不再重做）。
			trace.Status = StageDone
			trace.Summary = clip("（本阶段超时，以下为已掌握的信息）\n"+strings.TrimSpace(res.Content), maxSummaryRunes)
			trace.LastMessageID = prevMsg
			prev = trace.Summary
			if oc, ok := uc.checkpoint(ctx, t, st, deadline, log); !ok {
				return oc
			}
			continue
		}
		uc.noteLLM(true)
		if st.leaseLost {
			trace.Status = StageDone
			uc.metrics().StageFinished(ctx, key, StageDone, stageDur)
			return outcome{kind: outcomeCancelled, reason: "lease_released", message: "Agent 租约已被释放（指挥停止了 Agent）"}
		}
		if st.authDenied && !st.dryRun {
			// 权限被收回（授权层 403）：立即结束，不再逐个阶段撞墙；干跑继续跑完以汇总「权限与范围检查」。
			trace.Status = StageDone
			uc.metrics().StageFinished(ctx, key, StageDone, stageDur)
			return outcome{kind: outcomeCancelled, reason: "permission_denied", message: "机器账号权限被拒绝（授权层 403），任务结束"}
		}
		content := strings.TrimSpace(res.Content)
		// 结构化输出解析失败：再给模型一次只输出 JSON 的机会（一步、不带工具）。
		if content != "" && looseJSON(content) == nil && totalSteps < int(profile.Spec.Budget.MaxSteps) && deadline.Sub(uc.now()) > minConcludeTime {
			fix, ferr := uc.d.Headless.RunHeadless(ctx, bizassistant.HeadlessSpec{
				ConversationID: run.ConversationID, UserID: profile.Spec.AgentUserID, Bearer: "Bearer " + token,
				System: system, Input: reformatPrompt, HistoryAfter: prevMsg,
				Decide: st.decide, Observe: st.observe, Transform: st.transform, MaxSteps: 1, Timeout: deadline.Sub(uc.now()),
			})
			if ferr == nil {
				uc.absorb(st, trace, fix)
				totalSteps += fix.Steps
				prevMsg = fix.LastMessageID
				if looseJSON(fix.Content) != nil {
					content = strings.TrimSpace(fix.Content)
				}
			}
		}
		trace.Status = StageDone
		uc.metrics().StageFinished(ctx, key, StageDone, stageDur)
		summary := content
		if summary == "" {
			summary = "（本阶段未给出结构化结论）"
		}
		if j := looseJSON(summary); j != nil {
			summary = string(j)
		}
		trace.Summary = clip(summary, maxSummaryRunes)
		trace.LastMessageID = prevMsg
		prev = trace.Summary
		if isConclude && st.finding == nil {
			st.finding = parseFinding(looseJSON(content))
		}
		if isConclude && !st.findingDone && st.finding != nil {
			// 模型只在结论里给出了发现却没有调用写工具：由运行器代为写入（干跑则记为捕获），避免整轮分析无产出。
			uc.writeFinding(ctx, st, token)
		}
		// 阶段结束即落一次运行记录：续跑时能看到已完成的阶段。运行已被外部取消或任务已易主时不写回。
		if oc, ok := uc.checkpoint(ctx, t, st, deadline, log); !ok {
			return oc
		}
	}
	return outcome{kind: outcomeDone}
}

// checkpoint 阶段结束时落运行记录：先确认任务租约仍归自己（失联被回收后别的实例可能已接手同一运行），再按
// 「运行仍为 running」写回。返回 ok=false 时携带应返回的结果。
func (uc *RunnerUsecase) checkpoint(ctx context.Context, t *Task, st *runState, deadline time.Time, log stageLogger) (outcome, bool) {
	st.syncRun()
	if oc, ok := uc.renew(ctx, t, deadline.Sub(uc.now())+claimLeaseGrace, log); !ok {
		return oc, false
	}
	owned, err := uc.d.Runs.SaveRunning(ctx, st.run)
	if err != nil {
		log.WarnContext(ctx, "agent: save run after stage", "run", st.run.ID, "error", err)
		return outcome{}, true
	}
	if !owned {
		return outcome{kind: outcomeCancelled, reason: "cancelled", message: "任务已被取消"}, false
	}
	return outcome{}, true
}

// renew 续租并确认任务仍归自己。返回 ok=false 时携带应返回的结果：
//   - 数据库错误 → 可重试的失败。一次瞬时错误（连接重置、连接池超时）不等于任务被取消，
//     不能把运行与任务写成 cancelled；
//   - 没续上、且任务仍在排队 / 进行中 → 已易主（本实例失联期间被回收，别的实例已接手或即将接手）；
//   - 其余（任务已到终态、读不到）→ 用户取消。
func (uc *RunnerUsecase) renew(ctx context.Context, t *Task, lease time.Duration, log stageLogger) (outcome, bool) {
	ok, err := uc.d.Tasks.Renew(ctx, t.ID, t.LockToken, lease)
	if err != nil {
		if ctx.Err() != nil {
			return outcome{kind: outcomeRetry, reason: "shutdown", message: "运行器停机，稍后续跑"}, false
		}
		log.WarnContext(ctx, "agent: renew task lease", "error", err)
		return outcome{kind: outcomeRetry, reason: "error", message: "任务续租失败，稍后重试"}, false
	}
	if ok {
		return outcome{}, true
	}
	// 没续上有两种可能，要分开：用户取消时 Cancel 已把运行收口，照常按取消收尾即可；易主时运行仍是
	// running、归新持有者，按取消收尾会把它正在续跑的运行写成 cancelled。
	// 续租语句带着本实例的令牌却没命中，所以任务只要还没到终态，持有者就一定不是本实例。
	if cur, gerr := uc.d.Tasks.Get(ctx, t.ID); gerr == nil && cur.Active() {
		return outcome{kind: outcomeLost, reason: "lost", message: "任务已易主"}, false
	}
	return outcome{kind: outcomeCancelled, reason: "cancelled", message: "任务已被取消"}, false
}

// writeFinding 运行器代模型写入发现（结论阶段给出了结构化发现但没调用 IncidentService_AddFinding 时）。
func (uc *RunnerUsecase) writeFinding(ctx context.Context, st *runState, token string) {
	st.mu.Lock()
	f := st.finding
	st.mu.Unlock()
	args := map[string]any{"id": st.inc.ID, "finding": map[string]any{
		"title": clip(f.Title, maxFindingTitle), "conclusion": clip(f.Conclusion, maxFindingText), "confidence": clampInt(int(f.Confidence), 0, 100),
		"evidence": f.Evidence, "nextStep": clip(f.NextStep, maxNextStep), "runId": st.run.ID,
	}}
	raw, _ := json.Marshal(args)
	if st.dryRun {
		st.mu.Lock()
		st.captured = append(st.captured, CapturedCall{Tool: toolAddFinding, Input: string(raw)})
		st.findingDone = true
		st.mu.Unlock()
		return
	}
	res, err := uc.loopback(ctx, toolAddFinding, args, token)
	if err != nil {
		uc.d.Logger.WarnContext(ctx, "agent: write finding on behalf of model", "run", st.run.ID, "error", err)
		return
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		uc.d.Logger.WarnContext(ctx, "agent: write finding on behalf of model", "run", st.run.ID, "status", res.StatusCode, "reason", res.Reason)
		if res.StatusCode == 403 {
			st.recordDenied(bizassistant.HeadlessDenied{Tool: toolAddFinding, Reason: res.Reason, Message: res.Message})
		}
		return
	}
	st.observe(&bizassistant.ToolCall{ToolName: toolAddFinding, Write: true}, res.Body)
}

// absorb 把一个阶段（或补救调用）的结果累进轨迹与运行状态。
func (uc *RunnerUsecase) absorb(st *runState, trace *StageTrace, res *bizassistant.HeadlessResult) {
	run := st.run
	trace.Steps += i32(res.Steps)
	trace.PromptTokens += res.PromptTokens
	trace.CompletionTokens += res.CompletionTokens
	trace.EndReason, trace.LastMessageID = res.EndReason, res.LastMessageID
	run.PromptTokens += res.PromptTokens
	run.CompletionTokens += res.CompletionTokens
	run.TokensEstimated = run.TokensEstimated || res.Estimated
	for _, d := range res.Denied {
		st.recordDenied(d)
	}
	for _, c := range res.Captured {
		st.captured = append(st.captured, CapturedCall{Tool: c.Tool, Input: string(c.Input)})
		if c.Tool == toolCreateDocument {
			st.documents++ // 干跑里被捕获的建文档同样占用「一次运行只建一篇」的名额（它不会触发 observe）
		}
	}
	for _, w := range res.Writes {
		if w.Tool == toolAddFinding {
			st.mu.Lock()
			st.findingDone = true
			st.mu.Unlock()
		}
	}
}

// pickProfile 选 Profile：任务已绑定的直接用；否则按优先级取第一个启用且适用（等级 / 业务）的同类型 Profile。
// 返回 (nil, 原因, nil) 表示跳过。
