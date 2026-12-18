package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// 进度事件的列宽（provision_run_event）。
const (
	maxEventAddressLen = 512
	maxEventActionLen  = 16
	maxEventPhaseLen   = 16
)

// maxLeaseTokenLen 领取令牌的长度上限（provision_run.lease_token 的列宽）。
const maxLeaseTokenLen = 64

// maxCategoryLen 失败原因归类的类别码长度上限。
const maxCategoryLen = 32

// maxExecutorImageLen 执行镜像引用的长度上限（provision_run.executor_image 的列宽）。
const maxExecutorImageLen = 512

// Report 处理执行中的周期上报：围栏校验 → 追加日志与进度事件 → 续运行租约与栈锁租约，应答是否已请求紧急停止
// 与已确认的日志 / 事件序号。运行不在执行中（已结束、已被判为结果未知）或领取令牌不符返回 ErrLeaseLost：
// 失联的运行不会恢复为执行中。
//
// 日志块与事件都按序号接收：不大于已确认序号的忽略（重传），恰为已确认序号 + 1 的接收，遇到第一个空洞即停
// （其后的等节点重传）。日志总量超过 MaxLogBytes 后内容丢弃并标记截断，序号照常确认。
func (uc *RunnerUsecase) Report(ctx context.Context, r *Runner, req *provisioncontract.ReportRequest) (resp *provisioncontract.ReportResponse, err error) {
	defer func() { uc.obs.ObserveCall(ctx, OpReport, resultOf(err)) }()
	if err := validateLease(req.RunID, req.LeaseToken); err != nil {
		return nil, err
	}
	if len(req.Chunks) > provisioncontract.MaxLogChunks {
		return nil, fmt.Errorf("%w: at most %d log chunks per report", ErrInvalidRequest, provisioncontract.MaxLogChunks)
	}
	for i := range req.Chunks {
		if len(req.Chunks[i].Content) > provisioncontract.MaxLogChunkBytes {
			return nil, fmt.Errorf("%w: log chunk exceeds %d bytes", ErrInvalidRequest, provisioncontract.MaxLogChunkBytes)
		}
	}
	if len(req.Events) > provisioncontract.MaxEvents {
		return nil, fmt.Errorf("%w: at most %d events per report", ErrInvalidRequest, provisioncontract.MaxEvents)
	}
	var (
		out       provisioncontract.ReportResponse
		truncated bool
	)
	err = uc.progress.Report(ctx, req.RunID, func(cur RunState) (*ReportMutation, error) {
		if cur.Status != provisioncontract.RunRunning || !holdsLease(cur, r.ID, req.LeaseToken) {
			return nil, ErrLeaseLost
		}
		m := &ReportMutation{
			LogSeq: cur.LogSeq, LogBytes: cur.LogBytes, LogTruncated: cur.LogTruncated, EventSeq: cur.EventSeq,
			Lease: uc.lease,
		}
		for i := range req.Chunks {
			c := &req.Chunks[i]
			if c.Seq <= m.LogSeq {
				continue // 已确认过的块（重传）
			}
			if c.Seq != m.LogSeq+1 {
				break // 空洞：其后的块等重传
			}
			m.LogSeq = c.Seq
			content := cleanText(c.Content)
			if m.LogTruncated || m.LogBytes+int64(len(content)) > provisioncontract.MaxLogBytes {
				// 一旦截断，其后的内容全部丢弃：保留的日志始终是完整的前缀。
				m.LogTruncated = true
				continue
			}
			m.LogBytes += int64(len(content))
			if content != "" {
				m.Chunks = append(m.Chunks, provisioncontract.LogChunk{Seq: c.Seq, Content: content})
			}
		}
		for i := range req.Events {
			e := &req.Events[i]
			if e.Seq <= m.EventSeq {
				continue
			}
			if e.Seq != m.EventSeq+1 {
				break
			}
			m.EventSeq = e.Seq
			// 事件只是展示信息：按列宽裁剪后照收，不为一条不合规的事件让节点续不上租约。
			m.Events = append(m.Events, provisioncontract.ProgressEvent{
				Seq:           e.Seq,
				Address:       column(e.Address, maxEventAddressLen),
				Action:        column(e.Action, maxEventActionLen),
				Phase:         column(e.Phase, maxEventPhaseLen),
				Message:       column(e.Message, provisioncontract.MaxErrorLen),
				ElapsedMillis: max(e.ElapsedMillis, 0),
			})
		}
		out = provisioncontract.ReportResponse{Stop: cur.StopRequested, AckSeq: m.LogSeq, AckEventSeq: m.EventSeq}
		truncated = m.LogTruncated && !cur.LogTruncated
		return m, nil
	})
	if err != nil {
		return nil, progressError("report", err)
	}
	if truncated {
		uc.obs.AddRuns(ctx, EventLogTruncated, 1)
		uc.log.WarnContext(ctx, "run log truncated: size limit reached", "run_id", req.RunID)
	}
	return &out, nil
}

// Finish 处理运行结束：围栏校验 → 推出终态 → 落账并释放栈锁。重复的结束请求（运行已由同一领取令牌结束）
// 是空操作。运行已被判为结果未知的返回 ErrLeaseLost：失联的运行不因迟到的结束请求改判，节点应改为上传未采纳状态。
//
// 终态：结束方式为 ok / no_changes，或计划类、核对类运行报告 drifted（发现漂移正是它们的成果）→ 成功；其余失败。
// 计划类运行以 ok 结束时必须带变更集（重新规范化并核对摘要）与计划文件（核对摘要后压缩加密存放）。
func (uc *RunnerUsecase) Finish(ctx context.Context, r *Runner, req *provisioncontract.FinishRequest) (err error) {
	defer func() { uc.obs.ObserveCall(ctx, OpFinish, resultOf(err)) }()
	if err := validateLease(req.RunID, req.LeaseToken); err != nil {
		return err
	}
	if !validOutcome(req.Outcome) {
		return fmt.Errorf("%w: unknown outcome", ErrInvalidRequest)
	}
	result, err := json.Marshal(cleanResult(req.Result))
	if err != nil {
		return fmt.Errorf("%w: result", ErrInvalidRequest)
	}
	drift, err := changeSetJSON(req.Drift, "drift")
	if err != nil {
		return err
	}
	var status string
	err = uc.progress.Finish(ctx, req.RunID, func(cur RunState) (*FinishMutation, error) {
		if !holdsLease(cur, r.ID, req.LeaseToken) {
			return nil, ErrLeaseLost
		}
		switch {
		case cur.Status == provisioncontract.RunRunning:
		case (cur.Status == provisioncontract.RunSucceeded || cur.Status == provisioncontract.RunFailed) && cur.Outcome != "":
			return nil, nil // 重复的结束请求
		default:
			return nil, ErrLeaseLost
		}
		m := &FinishMutation{
			Status:        finalStatus(cur.Kind, req.Outcome),
			Outcome:       req.Outcome,
			Applied:       req.Applied && cur.Kind == provisioncontract.RunApply,
			Error:         column(req.Error, provisioncontract.MaxErrorLen),
			Result:        result,
			Drift:         drift,
			ExecutorImage: column(cleanText(req.ExecutorImage), maxExecutorImageLen),
		}
		if cur.Kind == provisioncontract.RunPlan && req.Outcome == provisioncontract.OutcomeOK {
			if err := uc.planProduct(req, m); err != nil {
				return nil, err
			}
		}
		status = m.Status
		return m, nil
	})
	if err != nil {
		return progressError("finish", err)
	}
	if status != "" {
		event := EventFailed
		if status == provisioncontract.RunSucceeded {
			event = EventSucceeded
		}
		uc.obs.AddRuns(ctx, event, 1)
		uc.log.InfoContext(ctx, "run finished", "run_id", req.RunID, "runner_id", r.ID, "status", status, "outcome", req.Outcome)
	}
	return nil
}

// planProduct 核对并整理计划类运行的产出：变更集重新规范化后摘要须与上报的一致（审批人看到的就是要执行的），
// 计划文件摘要须相符且不超过上限，压缩加密后随结束落账。
func (uc *RunnerUsecase) planProduct(req *provisioncontract.FinishRequest, m *FinishMutation) error {
	if req.ChangeSet == nil {
		return fmt.Errorf("%w: change_set is required for a finished plan", ErrInvalidRequest)
	}
	cs, err := changeSetJSON(req.ChangeSet, "change_set")
	if err != nil {
		return err
	}
	digest, err := req.ChangeSet.Digest()
	if err != nil || digest != req.ChangeSetDigest {
		return fmt.Errorf("%w: change_set_digest does not match the change set", ErrInvalidRequest)
	}
	if len(req.PlanFile) == 0 || len(req.PlanFile) > provisioncontract.MaxPlanFileBytes {
		return fmt.Errorf("%w: plan_file is required and must not exceed %d bytes", ErrInvalidRequest, provisioncontract.MaxPlanFileBytes)
	}
	if sha256Hex(req.PlanFile) != req.PlanFileSHA256 {
		return fmt.Errorf("%w: plan_file_sha256 does not match the plan file", ErrInvalidRequest)
	}
	blob, err := sealBlob(uc.cipher, req.PlanFile)
	if err != nil {
		return fmt.Errorf("seal plan file: %w", err)
	}
	m.ChangeSet, m.ChangeSetDigest, m.PlanFile = cs, digest, blob
	return nil
}

// changeSetJSON 规范化变更集并序列化（就地规范化 cs）；nil 返回 nil。不合法或超过上限返回 ErrInvalidRequest。
func changeSetJSON(cs *provisioncontract.ChangeSet, field string) ([]byte, error) {
	if cs == nil {
		return nil, nil
	}
	if err := cs.Normalize(); err != nil {
		return nil, fmt.Errorf("%w: %s: %s", ErrInvalidRequest, field, cleanText(err.Error()))
	}
	raw, err := json.Marshal(cs)
	if err != nil {
		return nil, fmt.Errorf("%w: %s", ErrInvalidRequest, field)
	}
	if len(raw) > provisioncontract.MaxChangeSetBytes {
		return nil, fmt.Errorf("%w: %s exceeds %d bytes", ErrInvalidRequest, field, provisioncontract.MaxChangeSetBytes)
	}
	if hasNULEscape(raw) {
		return nil, fmt.Errorf("%w: %s contains a NUL character", ErrInvalidRequest, field)
	}
	return raw, nil
}

// cleanResult 清洗结果摘要里的文本并按列宽口径裁剪（落库为 jsonb，不接受 NUL）。
func cleanResult(in provisioncontract.RunResult) provisioncontract.RunResult {
	out := provisioncontract.RunResult{Counts: in.Counts}
	for _, f := range in.Failures {
		out.Failures = append(out.Failures, provisioncontract.ResourceFailure{
			Address: column(f.Address, maxEventAddressLen), Message: column(f.Message, provisioncontract.MaxErrorLen),
			Category: column(f.Category, maxCategoryLen),
		})
	}
	for _, v := range in.Violations {
		out.Violations = append(out.Violations, column(v, provisioncontract.MaxErrorLen))
	}
	out.ErrorCategory = column(in.ErrorCategory, maxCategoryLen)
	out.WaiversDropped = column(in.WaiversDropped, provisioncontract.MaxErrorLen)
	out.Detached = max(in.Detached, 0)
	// StateAtRisk 原样透传：它是节点对「引擎里的状态是不是执行器最后的状态」的判断，core 据此提示人工核对。
	out.StateAtRisk = in.StateAtRisk
	for i := range in.Diagnostics[:min(len(in.Diagnostics), provisioncontract.MaxDiagnostics)] {
		d := &in.Diagnostics[i]
		out.Diagnostics = append(out.Diagnostics, provisioncontract.Diagnostic{
			Severity: diagnosticSeverity(d.Severity),
			Summary:  column(d.Summary, provisioncontract.MaxErrorLen),
			Detail:   column(d.Detail, provisioncontract.MaxErrorLen),
			File:     column(d.File, maxEventAddressLen),
			Line:     max(d.Line, 0),
			Column:   max(d.Column, 0),
		})
	}
	return out
}

// 模板校验诊断的级别（provisioncontract.Diagnostic.Severity 的两个取值）。
const (
	diagnosticError   = "error"
	diagnosticWarning = "warning"
)

// diagnosticSeverity 只收契约认识的级别；不认识的一律按 error（宁可多拦，不把看不懂的诊断当成提示放过）。
func diagnosticSeverity(s string) string {
	if s == diagnosticWarning {
		return diagnosticWarning
	}
	return diagnosticError
}

// hasNULEscape 报告一段合法 JSON 里是否有字符串含 NUL（转义形式 \u0000）：jsonb 不接受它。
// 反斜杠只会出现在字符串里，逐个转义序列看即可（\\u0000 是字面的反斜杠加文本，不算）。
func hasNULEscape(raw []byte) bool {
	for i := 0; i+1 < len(raw); i++ {
		if raw[i] != '\\' {
			continue
		}
		if raw[i+1] == 'u' && i+5 < len(raw) && string(raw[i+2:i+6]) == "0000" {
			return true
		}
		i++ // 跳过被转义的字符
	}
	return false
}

// validOutcome 报告结束方式是否是契约里的取值。
func validOutcome(o string) bool {
	switch o {
	case provisioncontract.OutcomeOK, provisioncontract.OutcomeNoChanges, provisioncontract.OutcomeDrifted,
		provisioncontract.OutcomeStale, provisioncontract.OutcomeRejected, provisioncontract.OutcomeErrored,
		provisioncontract.OutcomeInterrupted, provisioncontract.OutcomeError:
		return true
	}
	return false
}

// finalStatus 由运行类型与结束方式推出终态。
func finalStatus(kind, outcome string) string {
	switch outcome {
	case provisioncontract.OutcomeOK, provisioncontract.OutcomeNoChanges:
		return provisioncontract.RunSucceeded
	case provisioncontract.OutcomeDrifted:
		if kind == provisioncontract.RunPlan || kind == provisioncontract.RunCheck {
			return provisioncontract.RunSucceeded
		}
	}
	return provisioncontract.RunFailed
}

// validateLease 校验请求里的运行 ID 与领取令牌的形态。
func validateLease(runID, leaseToken string) error {
	if !idgen.IsUUID(runID) {
		return fmt.Errorf("%w: run_id", ErrInvalidRequest)
	}
	if leaseToken == "" || len(leaseToken) > maxLeaseTokenLen {
		return fmt.Errorf("%w: lease_token", ErrInvalidRequest)
	}
	return nil
}

// holdsLease 报告请求方是否持有该运行的租约：领取令牌一致且运行确由该节点领取。
func holdsLease(cur RunState, runnerID, leaseToken string) bool {
	return leaseMatches(cur.LeaseToken, cur.RunnerID, runnerID, leaseToken)
}

// leaseMatches 领取令牌与节点都对得上（令牌为空的运行从未被领取）。
func leaseMatches(curToken, curRunner, runnerID, leaseToken string) bool {
	return curToken != "" && curToken == leaseToken && curRunner == runnerID
}

// progressError 归一化仓储错误：运行不存在按租约失效处理（节点须丢弃该任务）。
func progressError(op string, err error) error {
	switch {
	case errors.Is(err, ErrNotFound):
		return ErrLeaseLost
	case errors.Is(err, ErrLeaseLost), errors.Is(err, ErrInvalidRequest):
		return err
	}
	return fmt.Errorf("%s run: %w", op, err)
}
