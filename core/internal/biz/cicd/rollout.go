package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	notifyevents "github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/workq"
)

// 渐进式发布（灰度 / 蓝绿，Argo Rollouts）。策略步骤写在目标集群的 Rollout 对象里（更新镜像方式：绑定的工作负载
// 类型为 Rollout；表单清单方式：form.strategy 非空，由平台生成 Rollout），平台负责换镜像、展示进度、推进 / 中止。
//
// 观察（observeRollout，platform/observe 的 Rollout 分支）每次轮询读各目标的进度，写进 cicd_release.rollout，然后：
//   - 全部健康 → 作业成功；任一失败 / 已中止 → 作业失败（发布随之失败，稳定版本继续服务）；
//   - 有目标停在无时限的暂停（或蓝绿等待切流）→ 作业转入等待外部（external_ref = rollout:<第几次暂停>），通知发起人
//     一次，等人在界面推进（PromoteCicdRelease）或中止（AbortCicdRollout）；
//   - 其余（放量中、有时限的暂停）→ 按就绪观察的间隔继续轮询。
//
// 与批间暂停（batch.go）的差别：等人期间作业不是停在远未来，而是每 rolloutParkedPoll 复查一次——有人可能直接在
// 集群里（kubectl / Argo 的界面）推进或中止，平台得跟上；等人的上限 rolloutHumanWaitCap 也靠这次复查生效。
// 推进 / 中止之后把作业的 next_time 置为 now，让它立刻复查。
//
// 超时口径：with.timeout 只约束「没有进展」的时长——进度（阶段、步骤、比例、就绪副本）有变化、处于有时限的暂停、
// 或在等人，都不计入；否则一个带暂停步骤的灰度必然超时。
//
// 回滚发布（kind = 2）：把镜像改回上一个版本同样是一次更新，按步骤走一遍太慢，所以观察到 Rollout 开始更新后对它
// 做一次 promote-full 直接全量（更新进行到一半时回滚到稳定版本，控制器自己就会跳过步骤，这一步只是覆盖其余情况）。
//
// 平台自己发起的操作（回滚的全量、重试上次的中止、超时 / 取消后的中止）在要求变更审批的集群上一律不做：那里的写
// 操作会被转成变更单，没有人跟这张单，它日后被执行时可能中止 / 重试一次早已结束的发布。不做就如实写进说明，由人处理；
// 人在界面上的推进 / 中止照常走变更单（单号记在发布上，观察作业等它结束）。

const (
	// rolloutRefPrefix 等人推进时记在作业上的外部引用前缀（后接第几次暂停）。
	rolloutRefPrefix = "rollout:"
	// rolloutParkedPoll 等人推进期间复查的间隔。
	rolloutParkedPoll = time.Minute
	// rolloutHumanWaitCap 一次暂停等人的上限：超过即中止 Rollout、作业失败。
	rolloutHumanWaitCap = 24 * time.Hour
	// rolloutAbortedText 中止后发布上的错误说明。
	rolloutAbortedText = "灰度已中止"
)

// RolloutStep 灰度的一个步骤。
type RolloutStep struct {
	// Kind setWeight / pause / analysis / other。
	Kind         string `json:"kind"`
	Weight       int32  `json:"weight,omitempty"`
	PauseSeconds int64  `json:"pause_seconds,omitempty"`
}

// RolloutState 一个目标上 Rollout 的进度（Deployer.RolloutStatus）。
type RolloutState struct {
	// Strategy cc.StrategyCanary / cc.StrategyBlueGreen；Phase cc.Rollout*。
	Strategy string
	Phase    string
	Message  string
	// Step 当前步骤（从 0 起；等于 len(Steps) = 已走完）。
	Step   int32
	Steps  []RolloutStep
	Weight int32
	// Paused 正在等人推进（无时限的暂停 / 蓝绿等待切流）；Phase 为 paused 而 Paused 为假 = 有时限的暂停。
	Paused bool
	// Observed 控制器已处理过对象的当前版本；为假时其余字段可能还是上一次更新的。
	Observed bool
	// Aborted 当前这次更新已被中止（Phase 为 degraded）。
	Aborted        bool
	Ready, Desired int32
	StableImages   []string
	NewImages      []string
}

// RolloutTarget 快照里一个部署目标的进度。
type RolloutTarget struct {
	ClusterID    string        `json:"cluster_id"`
	Namespace    string        `json:"namespace"`
	Name         string        `json:"name"`
	Strategy     string        `json:"strategy"`
	Phase        string        `json:"phase"`
	Step         int32         `json:"step"`
	Steps        []RolloutStep `json:"steps"`
	Weight       int32         `json:"weight"`
	Message      string        `json:"message,omitempty"`
	Paused       bool          `json:"paused,omitempty"`
	Ready        int32         `json:"ready"`
	Desired      int32         `json:"desired"`
	StableImages []string      `json:"stable_images,omitempty"`
	NewImages    []string      `json:"new_images,omitempty"`
}

// RolloutAction 最近一次人工推进 / 中止。
type RolloutAction struct {
	Action string    `json:"action"`
	UserID string    `json:"user_id"`
	Time   time.Time `json:"time"`
	// ChangeIDs 目标集群要求变更审批时生成的变更单：执行后才生效，观察作业等它们结束。
	ChangeIDs []string `json:"change_ids,omitempty"`
	// UserName 显示名（用例填充，不落库）。
	UserName string `json:"-"`
}

// RolloutSnapshot 发布的渐进式进度快照（cicd_release.rollout）。顶层的 strategy / phase / step / steps / weight /
// message 取自最需要关注的目标（失败 > 等人推进 > 进行中 > 健康），供列表与概览直接展示。
type RolloutSnapshot struct {
	Strategy  string          `json:"strategy"`
	Phase     string          `json:"phase"`
	Step      int32           `json:"step"`
	Steps     []RolloutStep   `json:"steps"`
	Weight    int32           `json:"weight"`
	Message   string          `json:"message,omitempty"`
	UpdatedAt time.Time       `json:"updated_at"`
	Targets   []RolloutTarget `json:"targets"`
	// LastAction 由推进 / 中止写入（data 层单独更新这个键，不被观察作业的刷新覆盖）。
	LastAction *RolloutAction `json:"last_action,omitempty"`
}

// Waiting 报告是否有目标在等人推进。
func (s *RolloutSnapshot) Waiting() bool {
	if s == nil {
		return false
	}
	for _, t := range s.Targets {
		if t.Paused {
			return true
		}
	}
	return false
}

// RolloutRepo 渐进式发布的持久化（data 层由 releaseRepo 实现）。
type RolloutRepo interface {
	// Rollout 发布的进度快照；没有返回 nil。
	Rollout(ctx context.Context, releaseID string) (*RolloutSnapshot, error)
	// RolloutPhases 这些发布的阶段（列表用：只取 rollout->>'phase'，不解整个快照）；没有快照的不在结果里。
	RolloutPhases(ctx context.Context, releaseIDs []string) (map[string]string, error)
	// SetRollout 写入观察到的进度（保留 last_action）。
	SetRollout(ctx context.Context, releaseID string, s *RolloutSnapshot) error
	// SetRolloutAction 记最近一次人工操作（只改 last_action）。
	SetRolloutAction(ctx context.Context, releaseID string, a *RolloutAction) error
	// UnparkTx 让等人推进的观察作业立刻复查：external_ref 恰为 ref 且没有正被处理（attempt = 0）时把 next_time 置为
	// now。作业正被处理或已不在等这次暂停返回假（它自己会在本次或下次轮询看到新状态）。
	UnparkTx(ctx context.Context, tx Tx, jobID, ref string) (bool, error)
}

// rolloutWorkload 发布的工作负载是否是 Rollout，及其引用：更新镜像方式看绑定的工作负载类型，表单清单方式看策略。
func rolloutWorkload(cfg ReleaseConfig, appName string) (WorkloadRef, bool) {
	switch cfg.Method {
	case cc.DeploySetImage:
		if w := cfg.Deploy.Workload; w != nil && w.Kind == rolloutKind {
			ref := *w
			if ref.Name == "" {
				ref.Name = appName
			}
			return ref, true
		}
	case cc.DeployForm:
		if ref := formWorkload(cfg.Deploy.Form, appName); ref.Kind == rolloutKind {
			return ref, true
		}
	}
	return WorkloadRef{}, false
}

// ---------------------------------------------------------------------------
// 快照与判定（纯函数）
// ---------------------------------------------------------------------------

// rolloutSeverity 阶段的关注程度：失败 > 等人推进 > 进行中（含有时限的暂停）> 健康。
func rolloutSeverity(t RolloutTarget) int {
	switch {
	case t.Phase == cc.RolloutDegraded:
		return 3
	case t.Paused:
		return 2
	case t.Phase == cc.RolloutHealthy:
		return 0
	}
	return 1
}

// buildRolloutSnapshot 由各目标的进度汇总出快照。
func buildRolloutSnapshot(targets []RolloutTarget, now time.Time) *RolloutSnapshot {
	s := &RolloutSnapshot{Steps: []RolloutStep{}, UpdatedAt: now, Targets: targets}
	worst := -1
	for _, t := range targets {
		if sev := rolloutSeverity(t); sev > worst {
			worst = sev
			s.Strategy, s.Phase, s.Step, s.Steps, s.Weight, s.Message = t.Strategy, t.Phase, t.Step, t.Steps, t.Weight, t.Message
		}
	}
	return s
}

// rolloutEqual 两份快照的进度是否相同（不比时间与人工操作）。
func rolloutEqual(a, b *RolloutSnapshot) bool {
	if a == nil || b == nil {
		return a == b
	}
	x, y := *a, *b
	x.UpdatedAt, y.UpdatedAt, x.LastAction, y.LastAction = time.Time{}, time.Time{}, nil, nil
	ra, _ := json.Marshal(x)
	rb, _ := json.Marshal(y)
	return string(ra) == string(rb)
}

// rolloutVerdict 一次轮询的结论。
type rolloutVerdict int

const (
	rolloutProgressing rolloutVerdict = iota // 还在进行（放量中 / 有时限的暂停 / 控制器尚未处理）
	rolloutWaitingHuman
	rolloutDone
	rolloutFailed
)

// judgeRollout 由各目标的进度得出结论与说明。失败优先于等人：有目标已失败时再推进别的目标没有意义。
func judgeRollout(targets []RolloutTarget) (rolloutVerdict, string) {
	var failed, paused, pending []string
	for _, t := range targets {
		where, step := t.Namespace+"/"+t.Name, ""
		if n := len(t.Steps); n > 0 {
			step = fmt.Sprintf("第 %d/%d 步，", min(int(t.Step)+1, n), n)
		}
		switch {
		case t.Phase == cc.RolloutDegraded:
			failed = append(failed, where+"："+firstNonEmpty(t.Message, "Rollout 已失败或已中止"))
		case t.Paused:
			paused = append(paused, fmt.Sprintf("%s：%s新版本 %d%%，等待推进", where, step, t.Weight))
		case t.Phase != cc.RolloutHealthy:
			pending = append(pending, fmt.Sprintf("%s：%s新版本 %d%%，就绪 %d/%d", where, step, t.Weight, t.Ready, t.Desired))
		}
	}
	switch {
	case len(failed) > 0:
		return rolloutFailed, strings.Join(failed, "；")
	case len(paused) > 0:
		return rolloutWaitingHuman, strings.Join(append(paused, pending...), "；")
	case len(pending) > 0:
		return rolloutProgressing, strings.Join(pending, "；")
	}
	return rolloutDone, ""
}

// rolloutPauseKey 标识「这一次暂停」：哪些目标停在哪一步。变了就是新的一次暂停（重新通知、重新计等人时长）。
func rolloutPauseKey(targets []RolloutTarget) string {
	var parts []string
	for i, t := range targets {
		if t.Paused {
			parts = append(parts, strconv.Itoa(i)+"@"+strconv.Itoa(int(t.Step)))
		}
	}
	return strings.Join(parts, ",")
}

// rolloutProgressKey 进度指纹：变了就算有进展（重置无进展计时）。
func rolloutProgressKey(targets []RolloutTarget) string {
	var sb strings.Builder
	for _, t := range targets {
		fmt.Fprintf(&sb, "%s/%d/%d/%d;", t.Phase, t.Step, t.Weight, t.Ready)
	}
	return sb.String()
}

// timedPause 报告是否有目标处于有时限的暂停（控制器到点自己继续：不算没有进展）。
func timedPause(targets []RolloutTarget) bool {
	for _, t := range targets {
		if t.Phase == cc.RolloutPaused && !t.Paused {
			return true
		}
	}
	return false
}

func rolloutRef(n int) string { return rolloutRefPrefix + strconv.Itoa(n) }

// ---------------------------------------------------------------------------
// 观察（platform/observe 的 Rollout 分支）
// ---------------------------------------------------------------------------

// rolloutTargets 读取发布各 k8s 目标上 Rollout 的进度（以 actor 身份）。
// 出错时 where 是出错的目标（命名空间/名称）。
func rolloutTargets(ctx context.Context, d Deployer, actor string, rel *Release, ref WorkloadRef) (targets []RolloutTarget, states []*RolloutState, where string, err error) {
	for _, t := range rel.Config.Targets {
		if t.Kind == cc.TargetKindHost {
			continue
		}
		st, err := d.RolloutStatus(ctx, actor, t.ClusterID, t.Namespace, ref.Name)
		if err != nil {
			return nil, nil, t.Namespace + "/" + ref.Name, err
		}
		targets = append(targets, rolloutTargetOf(t, ref.Name, st))
		states = append(states, st)
	}
	return targets, states, "", nil
}

func rolloutTargetOf(t DeployTarget, name string, st *RolloutState) RolloutTarget {
	steps := st.Steps
	if steps == nil {
		steps = []RolloutStep{}
	}
	return RolloutTarget{
		ClusterID: t.ClusterID, Namespace: t.Namespace, Name: name, Strategy: st.Strategy, Phase: st.Phase, Step: st.Step, Steps: steps,
		Weight: st.Weight, Message: truncateRunes(st.Message, 300), Paused: st.Paused, Ready: st.Ready, Desired: st.Desired,
		StableImages: st.StableImages, NewImages: st.NewImages,
	}
}

// observeRollout 观察 Rollout 的一次轮询。timeout 是「没有进展」的秒数上限。
func (uc *PlatformUsecase) observeRollout(ctx context.Context, rel *Release, j *Job, ref WorkloadRef, timeout int32) (workq.Finisher, error) {
	targets, states, where, err := rolloutTargets(ctx, uc.d.Deployer, rel.Actor, rel, ref)
	if err != nil {
		if errors.Is(err, ErrWorkloadNotFound) || Rejected(err) {
			return uc.fail(j, cc.FailureConfig, where+"："+Message(err)), nil
		}
		return nil, err
	}
	if len(targets) == 0 {
		return uc.done(j, map[string]string{"note": "没有容器平台目标，跳过灰度观察"}), nil
	}
	now := uc.d.Clock()
	outputs := map[string]string{}
	for k, v := range j.Outputs {
		outputs[k] = v
	}
	delete(outputs, "pending")
	prev, err := uc.d.Rollouts.Rollout(ctx, rel.ID)
	if err != nil {
		return nil, err
	}
	snap := buildRolloutSnapshot(targets, now)
	if !rolloutEqual(prev, snap) {
		if err := uc.d.Rollouts.SetRollout(ctx, rel.ID, snap); err != nil {
			return nil, err
		}
	}
	var last *RolloutAction
	if prev != nil {
		last = prev.LastAction
	}
	if last != nil {
		outputs["rollout_action"] = fmt.Sprintf("%s by %s at %s", last.Action, last.UserID, last.Time.UTC().Format(time.RFC3339))
	}
	// 第一次轮询：上一次发布在这个版本上被中止过、这次又发布同一个版本时，Pod 模板没有变化，Rollout 仍停在
	// 「已中止」——先重试一次（清掉中止标记），否则同一个版本再也发不出去。
	// 只做一次，且要等控制器处理过每个目标的当前版本之后：在那之前读到的「已中止」可能是上一次更新的，数据面也
	// 因此把阶段报成进行中——那时就把这一次用掉，等真正看到已中止时就不会再重试了。
	if outputs["started"] == "" && allObserved(states) {
		outputs["started"] = "1"
		retried, skipped := uc.retryAborted(ctx, rel, ref, states)
		if len(skipped) > 0 {
			outputs["retry_skipped"] = truncateRunes(strings.Join(skipped, "、"), 300)
		}
		if retried {
			return nil, uc.wait(ctx, j, "", outputs, pollRelease)
		}
	}
	verdict, text := judgeRollout(targets)
	switch verdict {
	case rolloutDone:
		outputs["observed"] = strconv.Itoa(len(targets))
		return uc.done(j, outputs), nil
	case rolloutFailed:
		if last != nil && last.Action == cc.RolloutActionAbort {
			return uc.fail(j, cc.FailureUser, rolloutAbortedText), nil
		}
		if s := outputs["retry_skipped"]; s != "" {
			text += "（" + s + " 仍停在上一次被中止的状态；所在集群要求变更审批，平台没有自动重试，请先在集群里对它执行 retry 再重新发布）"
		}
		return uc.fail(j, cc.FailureUser, "灰度发布失败："+text), nil
	}
	// 回滚发布：Rollout 开始更新后直接全量（只做一次）。
	if rel.Kind == cc.ReleaseRollback && outputs["promoted_full"] == "" && uc.rollbackPromoteFull(ctx, rel, ref, states) {
		outputs["promoted_full"] = "1"
		return nil, uc.wait(ctx, j, "", outputs, pollRelease)
	}
	// 推进 / 中止被转成了变更单：等它们结束（等人计时照常，变更审批本身也有时限）。
	if last != nil {
		for _, id := range last.ChangeIDs {
			if st, err := uc.d.Deployer.Change(ctx, id); err == nil && !st.Finished {
				outputs["pending"] = "等待变更单执行（" + last.Action + "）"
				return nil, uc.wait(ctx, j, j.ExternalRef, outputs, pollChange)
			}
		}
	}
	if verdict == rolloutWaitingHuman {
		key := rolloutPauseKey(targets)
		if outputs["pause_key"] != key {
			n, _ := strconv.Atoi(outputs["pause_n"])
			outputs["pause_n"], outputs["pause_key"], outputs["paused_at"] = strconv.Itoa(n+1), key, strconv.FormatInt(now.Unix(), 10)
			uc.notifyRolloutPaused(ctx, rel, targets)
		}
		since, _ := strconv.ParseInt(outputs["paused_at"], 10, 64)
		if now.Sub(time.Unix(since, 0)) > rolloutHumanWaitCap {
			// 等人超时：发布要以失败结束，不能把半个灰度留在线上——中止，流量回到稳定版本。
			res := uc.abortRollouts(ctx, rel.Actor, rel, ref, "wait for promotion timed out")
			return uc.fail(j, cc.FailureUser, fmt.Sprintf("等待人工推进超过 %d 小时，%s：%s", int(rolloutHumanWaitCap.Hours()), res.text(), text)), nil
		}
		outputs["pending"] = truncateRunes(text, 1024)
		outputs["progress_at"] = strconv.FormatInt(now.Unix(), 10)
		n, _ := strconv.Atoi(outputs["pause_n"])
		return nil, uc.wait(ctx, j, rolloutRef(n), outputs, rolloutParkedPoll)
	}
	delete(outputs, "pause_key")
	delete(outputs, "paused_at")
	// 无进展计时：进度有变化、或处于有时限的暂停，都重新计。
	if key := rolloutProgressKey(targets); outputs["progress_key"] != key || outputs["progress_at"] == "" || timedPause(targets) {
		outputs["progress_key"], outputs["progress_at"] = key, strconv.FormatInt(now.Unix(), 10)
	}
	since, _ := strconv.ParseInt(outputs["progress_at"], 10, 64)
	if now.Sub(time.Unix(since, 0)) > time.Duration(timeout)*time.Second {
		// 与等人超时同一口径：发布以失败结束前先中止，不把停住的半个灰度留在线上。
		res := uc.abortRollouts(ctx, rel.Actor, rel, ref, "no progress timed out")
		return uc.fail(j, cc.FailureUser, fmt.Sprintf("灰度发布 %d 秒内没有进展，%s：%s", timeout, res.text(), text)), nil
	}
	outputs["pending"] = truncateRunes(text, 1024)
	return nil, uc.wait(ctx, j, "", outputs, pollHealth)
}

// rollbackPromoteFull 回滚发布：对已开始更新的目标做 promote-full。全部目标都处理过（或无需处理）返回真；还有目标的
// 控制器没看到这次更新时什么都不做并返回假，下次轮询再试。失败只记日志——不全量只是慢，不影响结果。
func (uc *PlatformUsecase) rollbackPromoteFull(ctx context.Context, rel *Release, ref WorkloadRef, states []*RolloutState) bool {
	for _, st := range states {
		if !st.Observed {
			return false
		}
	}
	i := 0
	for _, t := range rel.Config.Targets {
		if t.Kind == cc.TargetKindHost {
			continue
		}
		st := states[i]
		i++
		if st.Phase == cc.RolloutHealthy || st.Phase == cc.RolloutDegraded {
			continue
		}
		if need, err := uc.d.Deployer.ClusterApprovalRequired(ctx, t.ClusterID); err != nil || need {
			continue
		}
		if _, err := uc.d.Deployer.RolloutAction(ctx, rel.Actor, t.ClusterID, t.Namespace, ref.Name, cc.RolloutActionPromoteFull); err != nil {
			uc.d.Log.WarnContext(ctx, "cicd: promote-full on rollback failed", "release_id", rel.ID, "namespace", t.Namespace, "rollout", ref.Name, "error", err)
		}
	}
	return true
}

// allObserved 控制器是否已处理过每个目标的当前版本。
func allObserved(states []*RolloutState) bool {
	for _, st := range states {
		if !st.Observed {
			return false
		}
	}
	return true
}

// systemActionAllowed 平台自己发起的 Rollout 操作能否在这个集群上做：集群要求变更审批（或查不出是否要求）时不能。
func systemActionAllowed(ctx context.Context, d Deployer, clusterID string) bool {
	need, err := d.ClusterApprovalRequired(ctx, clusterID)
	return err == nil && !need
}

// retryAborted 对停在「已中止」的目标做 retry（以发布人身份）；retried = 有目标被重试，skipped = 因集群要求变更审批
// 而没有重试的目标。失败只记日志：随后的判定会把仍是已中止的目标报成失败。
func (uc *PlatformUsecase) retryAborted(ctx context.Context, rel *Release, ref WorkloadRef, states []*RolloutState) (retried bool, skipped []string) {
	i := 0
	for _, t := range rel.Config.Targets {
		if t.Kind == cc.TargetKindHost {
			continue
		}
		st := states[i]
		i++
		if !st.Observed || !st.Aborted {
			continue
		}
		if !systemActionAllowed(ctx, uc.d.Deployer, t.ClusterID) {
			uc.d.Log.WarnContext(ctx, "cicd: aborted rollout not retried, the cluster requires change approval", "release_id", rel.ID, "cluster_id", t.ClusterID, "namespace", t.Namespace, "rollout", ref.Name)
			skipped = append(skipped, t.Namespace+"/"+ref.Name)
			continue
		}
		res, err := uc.d.Deployer.RolloutAction(ctx, rel.Actor, t.ClusterID, t.Namespace, ref.Name, cc.RolloutActionRetry)
		if err != nil || (res != nil && res.ChangeID != "") {
			uc.d.Log.WarnContext(ctx, "cicd: retry aborted rollout failed", "release_id", rel.ID, "namespace", t.Namespace, "rollout", ref.Name, "change_id", changeIDOf(res), "error", err)
			continue
		}
		retried = true
	}
	return retried, skipped
}

func changeIDOf(res *DeployResult) string {
	if res == nil {
		return ""
	}
	return res.ChangeID
}

// rolloutAbortResult 一次系统中止的结果（按目标计数）。
type rolloutAbortResult struct {
	// aborted 已下发中止；skipped 所在集群要求变更审批，没有中止；failed 读状态或下发失败。
	aborted, skipped, failed int
}

// text 写进发布错误说明的一句话：如实说明中止有没有下发。
func (r rolloutAbortResult) text() string {
	switch {
	case r.skipped == 0 && r.failed == 0 && r.aborted > 0:
		return "已中止灰度（稳定版本继续服务）"
	case r.skipped == 0 && r.failed == 0:
		return "没有进行中的更新需要中止"
	}
	var parts []string
	if r.aborted > 0 {
		parts = append(parts, fmt.Sprintf("%d 个目标已中止", r.aborted))
	}
	if r.skipped > 0 {
		parts = append(parts, fmt.Sprintf("%d 个目标所在集群要求变更审批、平台没有自动中止", r.skipped))
	}
	if r.failed > 0 {
		parts = append(parts, fmt.Sprintf("%d 个目标中止失败", r.failed))
	}
	return strings.Join(parts, "，") + "（未中止的目标仍停在当前进度，请人工中止）"
}

// abortRollouts 中止各目标上进行到一半的更新（以 actor 身份；尽力而为，失败只记日志）。
func (uc *PlatformUsecase) abortRollouts(ctx context.Context, actor string, rel *Release, ref WorkloadRef, why string) rolloutAbortResult {
	return abortRollouts(ctx, uc.d.Deployer, uc.d.Log, actor, rel, ref, why)
}

// abortRollouts 平台发起的中止（超时、发布被取消）：要求变更审批的集群上不做，见文件头的说明。
func abortRollouts(ctx context.Context, d Deployer, log *slog.Logger, actor string, rel *Release, ref WorkloadRef, why string) (out rolloutAbortResult) {
	for _, t := range rel.Config.Targets {
		if t.Kind == cc.TargetKindHost {
			continue
		}
		attrs := []any{"release_id", rel.ID, "cluster_id", t.ClusterID, "namespace", t.Namespace, "rollout", ref.Name, "reason", why}
		st, err := d.RolloutStatus(ctx, actor, t.ClusterID, t.Namespace, ref.Name)
		if err == nil && (st.Phase == cc.RolloutHealthy || st.Phase == cc.RolloutDegraded) {
			continue // 没有进行中的更新
		}
		if err == nil && !systemActionAllowed(ctx, d, t.ClusterID) {
			out.skipped++
			log.WarnContext(ctx, "cicd: rollout not aborted, the cluster requires change approval", attrs...)
			continue
		}
		var res *DeployResult
		if err == nil {
			res, err = d.RolloutAction(ctx, actor, t.ClusterID, t.Namespace, ref.Name, cc.RolloutActionAbort)
		}
		switch {
		case err != nil:
			out.failed++
			log.WarnContext(ctx, "cicd: abort rollout failed", append(attrs, "error", err)...)
		case res != nil && res.ChangeID != "":
			// 判定之后集群才开启审批：中止被转成了变更单，并没有生效。
			out.skipped++
			log.WarnContext(ctx, "cicd: abort rollout turned into a change ticket nobody tracks", append(attrs, "change_id", res.ChangeID)...)
		default:
			out.aborted++
		}
	}
	return out
}

// notifyRolloutPaused 有目标停下等人推进时通知发起人（每次暂停一条：去重键含发布、目标与步骤）。
func (uc *PlatformUsecase) notifyRolloutPaused(ctx context.Context, rel *Release, targets []RolloutTarget) {
	if uc.d.Notifier == nil {
		return
	}
	idx := -1
	for i, t := range targets {
		if t.Paused {
			idx = i
			break
		}
	}
	if idx < 0 {
		return
	}
	t := targets[idx]
	uc.d.Releases.Fill(ctx, []*Release{rel})
	strategy := "灰度"
	if t.Strategy == cc.StrategyBlueGreen {
		strategy = "蓝绿"
	}
	title := fmt.Sprintf("%s发布等待推进：%s → %s（新版本 %d%%）", strategy, rel.AppName, rel.EnvName, t.Weight)
	err := uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		return uc.d.Notifier.NotifyTx(ctx, tx, Notice{
			Severity: 1,
			Title:    truncateBytes(truncateRunes(title, 80), noticeTitleMaxBytes),
			Payload: notifyevents.CicdRolloutPaused{
				CicdRelease: notifyevents.CicdRelease{
					ReleaseID: rel.ID, AppName: rel.AppName, EnvName: rel.EnvName, VersionName: rel.VersionName, Image: rel.Image, KindText: kindText(rel.Kind),
					Status: rel.Status, StatusText: releaseStatusText(rel.Status), ActorName: rel.ActorName, TicketNumber: rel.TicketNumber,
					URL: strings.TrimRight(string(uc.d.Site), "/") + "/cicd/release/" + rel.ID,
				},
				StrategyText: strategy, Target: t.Namespace + "/" + t.Name, Step: t.Step + 1, StepTotal: int32(len(t.Steps)), Weight: t.Weight, //nolint:gosec // 步骤数很小
			},
			DedupKey:   fmt.Sprintf("cicd:rollout:%s:%d:%d", strings.ReplaceAll(rel.ID, "-", ""), idx, t.Step),
			Recipients: []string{rel.Actor},
		})
	})
	if err != nil {
		uc.d.Log.WarnContext(ctx, "cicd: notify rollout paused failed", "release_id", rel.ID, "error", err)
	}
}

// ---------------------------------------------------------------------------
// 推进 / 中止（ReleaseUsecase）
// ---------------------------------------------------------------------------

// Promote 推进渐进式发布：对正处于暂停（等人推进，或有时限的暂停尚未到点）的目标做 promote（full 为真时对所有未完成的目标做 promote-full），以调用者
// 的身份操作集群。没有目标需要推进时直接成功（重复点击安全）。
func (uc *ReleaseUsecase) Promote(ctx context.Context, userID, id string, full bool) (*Release, error) {
	action := cc.RolloutActionPromote
	if full {
		action = cc.RolloutActionPromoteFull
	}
	return uc.rolloutAct(ctx, userID, id, action)
}

// AbortRollout 中止渐进式发布：各目标回到稳定版本；观察作业随后以「灰度已中止」失败，发布以失败结束。
func (uc *ReleaseUsecase) AbortRollout(ctx context.Context, userID, id string) (*Release, error) {
	return uc.rolloutAct(ctx, userID, id, cc.RolloutActionAbort)
}

// rolloutWants 某个操作是否要作用在这个目标上（按调用时读到的现状）。
func rolloutWants(action string, st *RolloutState) bool {
	switch action {
	case cc.RolloutActionPromote:
		return st.Phase == cc.RolloutPaused // 有时限的暂停也可以提前推进
	case cc.RolloutActionPromoteFull, cc.RolloutActionAbort:
		return st.Observed && st.Phase != cc.RolloutHealthy && st.Phase != cc.RolloutDegraded
	}
	return false
}

func (uc *ReleaseUsecase) rolloutAct(ctx context.Context, userID, id, action string) (*Release, error) {
	if uc.d.Settings != nil {
		if err := requireFeature(ctx, uc.d.Settings, cc.FeatureProgressive); err != nil {
			return nil, err
		}
	}
	rel, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	env, err := uc.d.Envs.Get(ctx, rel.EnvID)
	if err != nil {
		return nil, err
	}
	if err := uc.requireLevel(ctx, userID, env); err != nil {
		if errorsIs(err, ErrProjectNotFound) {
			return nil, ErrReleaseNotFound
		}
		return nil, err
	}
	app, err := uc.d.Apps.Get(ctx, rel.AppID)
	if err != nil {
		return nil, err
	}
	ref, ok := rolloutWorkload(rel.Config, app.Name)
	if !ok {
		return nil, detail(ErrRolloutState, "this release does not deploy an Argo Rollouts workload")
	}
	if rel.Status != cc.ReleaseRunning {
		return nil, detail(ErrRolloutState, "the release is not running")
	}
	snap, err := uc.d.Rollouts.Rollout(ctx, id)
	if err != nil {
		return nil, err
	}
	if snap == nil {
		return nil, detail(ErrRolloutState, "the rollout has not started yet (the release is still deploying)")
	}
	done := &RolloutAction{Action: action, UserID: userID, Time: uc.d.Clock()}
	acted := 0
	for _, t := range rel.Config.Targets {
		if t.Kind == cc.TargetKindHost {
			continue
		}
		st, err := uc.d.Deployer.RolloutStatus(ctx, userID, t.ClusterID, t.Namespace, ref.Name)
		if err != nil {
			return nil, err
		}
		if !rolloutWants(action, st) {
			continue
		}
		res, err := uc.d.Deployer.RolloutAction(ctx, userID, t.ClusterID, t.Namespace, ref.Name, action)
		if err != nil {
			return nil, err
		}
		acted++
		if res != nil && res.ChangeID != "" {
			done.ChangeIDs = append(done.ChangeIDs, res.ChangeID)
		}
	}
	if acted > 0 {
		if err := uc.d.Rollouts.SetRolloutAction(ctx, id, done); err != nil {
			return nil, err
		}
		for _, cid := range done.ChangeIDs {
			if err := uc.d.Txs.WithinTx(ctx, func(tx Tx) error { return uc.d.Repo.AddChangeTx(ctx, tx, id, cid) }); err != nil {
				return nil, err
			}
		}
	}
	// 让观察作业立刻复查（没有操作任何目标时也做：状态可能已被别人在集群里改变）。
	if err := uc.unparkRollout(ctx, rel); err != nil {
		return nil, err
	}
	return uc.Get(ctx, userID, id)
}

// unparkRollout 把发布里等人推进的观察作业的 next_time 置为 now。
func (uc *ReleaseUsecase) unparkRollout(ctx context.Context, rel *Release) error {
	if rel.RunID == "" {
		return nil
	}
	jobs, err := uc.d.RunRepo.Jobs(ctx, rel.RunID)
	if err != nil {
		return err
	}
	for _, j := range jobs {
		if j.Kind != cc.JobKindPlatform || j.Status != cc.JobWaitingExternal || !strings.HasPrefix(j.ExternalRef, rolloutRefPrefix) {
			continue
		}
		if err := uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
			_, err := uc.d.Rollouts.UnparkTx(ctx, tx, j.ID, j.ExternalRef)
			return err
		}); err != nil {
			return err
		}
	}
	return nil
}

// abortRolloutOnCancel 发布被取消后中止进行到一半的 Rollout（以取消者身份；尽力而为）。调用方须已完成数据库里的取消。
func (uc *ReleaseUsecase) abortRolloutOnCancel(ctx context.Context, userID string, rel *Release) {
	if rel.Status != cc.ReleaseRunning || uc.d.Rollouts == nil {
		return
	}
	app, err := uc.d.Apps.Get(ctx, rel.AppID)
	if err != nil {
		slog.WarnContext(ctx, "cicd: abort rollout on cancel could not read the application", "release_id", rel.ID, "error", err)
		return
	}
	if ref, ok := rolloutWorkload(rel.Config, app.Name); ok {
		abortRollouts(ctx, uc.d.Deployer, slog.Default(), userID, rel, ref, "release cancelled")
	}
}

// abortRolloutAfterCancel 发布经它的运行被取消（FinalizeTx 的钩子，在收尾事务内被调用）：等事务提交后确认发布确已
// 取消，再以发布人的身份中止进行到一半的 Rollout。尽力而为：进程在这期间退出则不会中止（发布详情仍显示灰度进度，
// 可人工中止）。
func (uc *ReleaseUsecase) abortRolloutAfterCancel(rel *Release) {
	if uc.d.Rollouts == nil || uc.d.Deployer == nil {
		return
	}
	if _, ok := rolloutWorkload(rel.Config, rel.AppID); !ok {
		return
	}
	id := rel.ID
	time.AfterFunc(autoRollbackNudgeDelay, func() {
		ctx, cancel := context.WithTimeout(context.Background(), autoRollbackAttemptTimeout)
		defer cancel()
		cur, err := uc.d.Repo.Get(ctx, id)
		if err != nil || cur.Status != cc.ReleaseCancelled {
			return
		}
		cur.Status = cc.ReleaseRunning // 取消前在运行（有运行才会走到收尾）
		uc.abortRolloutOnCancel(ctx, cur.Actor, cur)
	})
}

// fillRollout 给发布填渐进式进度：单个发布（详情）取完整快照并补操作人的显示名；多个（列表）只取阶段。
func (uc *ReleaseUsecase) fillRollout(ctx context.Context, items []*Release) {
	if uc.d.Rollouts == nil || len(items) == 0 {
		return
	}
	if len(items) == 1 {
		snap, err := uc.d.Rollouts.Rollout(ctx, items[0].ID)
		if err != nil || snap == nil {
			return
		}
		if a := snap.LastAction; a != nil {
			if names, err := uc.d.Dir.UserNames(ctx, []string{a.UserID}); err == nil {
				a.UserName = names[a.UserID]
			}
		}
		items[0].Rollout = snap
		return
	}
	ids := make([]string, 0, len(items))
	for _, r := range items {
		ids = append(ids, r.ID)
	}
	phases, err := uc.d.Rollouts.RolloutPhases(ctx, ids)
	if err != nil {
		return
	}
	for _, r := range items {
		if p, ok := phases[r.ID]; ok {
			r.Rollout = &RolloutSnapshot{Phase: p}
		}
	}
}

// previewRollout 发布预览里 Rollout 的策略与当前进度（不是 Rollout 或读取失败返回 nil）。
func (uc *ReleaseUsecase) previewRollout(ctx context.Context, actor string, t DeployTarget, ref WorkloadRef) *RolloutState {
	if ref.Kind != rolloutKind {
		return nil
	}
	st, err := uc.d.Deployer.RolloutStatus(ctx, actor, t.ClusterID, t.Namespace, ref.Name)
	if err != nil {
		return nil
	}
	return st
}
