package biz

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/cicd/internal/pkg/textx"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// Report 处理一次执行中的上报：令牌围栏 → 追加日志（按序号幂等、总量上限）→ 覆盖步骤状态 → 续租；返回取消标志与确认序号。
func (uc *RunnerUsecase) Report(ctx context.Context, r *Runner, req *cc.ReportRequest) (resp *cc.ReportResponse, err error) {
	defer func() { uc.obs.ObserveCall(ctx, OpReport, resultOf(err)) }()
	if err := validateReport(req); err != nil {
		return nil, err
	}
	var ack int64
	truncated, truncatedNow := false, false
	cancel, err := uc.progress.Report(ctx, req.JobID, func(cur JobState) (*ReportMutation, error) {
		if err := fence(cur, r.ID, req.LeaseToken); err != nil {
			return nil, err
		}
		m := &ReportMutation{LogSeq: cur.LogSeq, LogBytes: cur.LogBytes, LogTruncated: cur.LogTruncated, Lease: uc.lease}
		for _, c := range req.Chunks {
			if c.Seq != m.LogSeq+1 {
				if c.Seq <= m.LogSeq {
					continue // 重传的旧块
				}
				return nil, fmt.Errorf("%w: log chunk seq %d is not contiguous (have %d)", ErrInvalidRequest, c.Seq, m.LogSeq)
			}
			m.LogSeq = c.Seq
			if m.LogTruncated {
				continue
			}
			content := textx.Clean(c.Content)
			if m.LogBytes+int64(len(content)) > cc.MaxLogBytes {
				m.LogTruncated, truncatedNow = true, true
				continue
			}
			m.LogBytes += int64(len(content))
			m.Chunks = append(m.Chunks, cc.LogChunk{Seq: c.Seq, Step: c.Step, Content: content})
		}
		if req.Steps != nil {
			m.Steps = cleanSteps(req.Steps)
		}
		ack, truncated = m.LogSeq, m.LogTruncated
		return m, nil
	})
	if err != nil {
		return nil, err
	}
	if truncatedNow {
		uc.obs.AddJobs(ctx, EventLogTruncated, 1)
	}
	return &cc.ReportResponse{Cancel: cancel, AckSeq: ack, Truncated: truncated}, nil
}

// Finish 处理作业结束：令牌围栏 → 终态（或基础设施失败重试）→ DAG 结算。重复的结束请求是空操作。
func (uc *RunnerUsecase) Finish(ctx context.Context, r *Runner, req *cc.FinishRequest) (err error) {
	defer func() { uc.obs.ObserveCall(ctx, OpFinish, resultOf(err)) }()
	if err := validateFinish(req); err != nil {
		return err
	}
	requeued, applied := false, false
	err = uc.progress.Finish(ctx, req.JobID, func(cur JobState) (*FinishMutation, error) {
		if cur.Status >= cc.JobSucceeded {
			if cur.LeaseToken == req.LeaseToken && cur.RunnerID == r.ID {
				return nil, nil // 重复的结束
			}
			return nil, ErrLeaseLost
		}
		if err := fence(cur, r.ID, req.LeaseToken); err != nil {
			return nil, err
		}
		status := cc.FinalJobStatus(req.Outcome, req.Steps)
		class := cc.FailureClassOf(req.Outcome, req.FailureClass)
		if status == cc.JobSucceeded {
			class = ""
		}
		errMsg := textx.TruncateRunes(textx.Clean(req.Error), cc.MaxErrorLen)
		// 基础设施类失败（拉不到镜像、执行器故障）且没有步骤真正开始过：换节点重试一次。
		if status == cc.JobFailed && class == cc.FailureInfra && req.Outcome == cc.OutcomeError && cur.Attempt <= cc.MaxInfraRetries && !cur.CancelRequested && !anyStepStarted(req.Steps) {
			requeued, applied = true, true
			return &FinishMutation{Requeue: true, Error: errMsg}, nil
		}
		applied = true
		m := &FinishMutation{Status: status, FailureClass: class, Error: errMsg, Steps: cleanSteps(req.Steps), Outputs: cleanOutputs(req.Outputs), Reports: cleanReports(req.Reports)}
		// 工作区保留只对失败的作业有意义（成功的没有可排查的；重试的换了节点）。
		m.Retained = req.Retained && status == cc.JobFailed
		return m, nil
	})
	if err != nil {
		return err
	}
	if !applied {
		return nil // 重复的结束：不计指标、不动队列提示
	}
	uc.queueMaybeChanged()
	if requeued {
		uc.obs.AddJobs(ctx, EventRequeued, 1)
	} else {
		uc.obs.AddJobs(ctx, EventFinished, 1)
	}
	return nil
}

// maxReportFailures 报告里保留的失败用例名条数上限。
const maxReportFailures = 20

// cleanReports 清洗节点上报的报告摘要：文本去控制字符并限长、计数非负、百分比有限且落在 [0, 100]。
// 不清洗会让含 NUL 的用例名在 jsonb 落库时失败，Finish 反复 500 直到租约过期。
func cleanReports(in *cc.Reports) *cc.Reports {
	if in == nil {
		return nil
	}
	out := &cc.Reports{}
	if t := in.Tests; t != nil {
		tt := cc.TestReport{Total: max(t.Total, 0), Passed: max(t.Passed, 0), Failed: max(t.Failed, 0), Skipped: max(t.Skipped, 0)}
		for i, f := range t.Failures {
			if i >= maxReportFailures {
				break
			}
			if f = textx.TruncateRunes(textx.Clean(f), 256); f != "" {
				tt.Failures = append(tt.Failures, f)
			}
		}
		out.Tests = &tt
	}
	if c := in.Coverage; c != nil && !math.IsNaN(c.Percent) && !math.IsInf(c.Percent, 0) {
		out.Coverage = &cc.CoverageReport{Percent: min(max(c.Percent, 0), 100)}
	}
	if v := in.Vulns; v != nil {
		out.Vulns = &cc.VulnReport{Critical: max(v.Critical, 0), High: max(v.High, 0), Medium: max(v.Medium, 0), Low: max(v.Low, 0)}
	}
	return out
}

// fence 令牌围栏：作业须仍在执行中、属于该节点且领取令牌一致。
func fence(cur JobState, runnerID, token string) error {
	if cur.Status != cc.JobRunning || cur.RunnerID != runnerID || cur.LeaseToken == "" || cur.LeaseToken != token {
		return ErrLeaseLost
	}
	return nil
}

func validateReport(req *cc.ReportRequest) error {
	if req.JobID == "" || req.LeaseToken == "" {
		return fmt.Errorf("%w: job_id and lease_token are required", ErrInvalidRequest)
	}
	if len(req.Chunks) > cc.MaxLogChunks {
		return fmt.Errorf("%w: too many log chunks", ErrInvalidRequest)
	}
	if len(req.Steps) > cc.MaxSteps {
		return fmt.Errorf("%w: too many steps", ErrInvalidRequest)
	}
	for i, c := range req.Chunks {
		if c.Seq <= 0 || len(c.Content) > cc.MaxLogChunkBytes || c.Step < 0 {
			return fmt.Errorf("%w: log chunk %d is invalid", ErrInvalidRequest, i)
		}
		if i > 0 && c.Seq != req.Chunks[i-1].Seq+1 {
			return fmt.Errorf("%w: log chunks are not contiguous", ErrInvalidRequest)
		}
	}
	return nil
}

func validateFinish(req *cc.FinishRequest) error {
	if req.JobID == "" || req.LeaseToken == "" {
		return fmt.Errorf("%w: job_id and lease_token are required", ErrInvalidRequest)
	}
	switch req.Outcome {
	case cc.OutcomeExited, cc.OutcomeCancelled, cc.OutcomeTimeout, cc.OutcomeError:
	default:
		return fmt.Errorf("%w: unknown outcome %q", ErrInvalidRequest, req.Outcome)
	}
	if req.FailureClass != "" && !cc.ValidFailureClass(req.FailureClass) {
		return fmt.Errorf("%w: unknown failure class", ErrInvalidRequest)
	}
	if len(req.Steps) > cc.MaxSteps || len(req.Outputs) > cc.MaxOutputs {
		return fmt.Errorf("%w: too many steps or outputs", ErrInvalidRequest)
	}
	for k, v := range req.Outputs {
		if !cc.ValidEnvName(k) && k != cc.OutputImage && k != cc.OutputImageDigest && k != cc.OutputVersion {
			return fmt.Errorf("%w: output name %q is invalid", ErrInvalidRequest, k)
		}
		if len(v) > cc.MaxOutputBytes {
			return fmt.Errorf("%w: output %q is too large", ErrInvalidRequest, k)
		}
	}
	return nil
}

func cleanSteps(in []cc.StepState) []cc.StepState {
	out := make([]cc.StepState, 0, len(in))
	for _, st := range in {
		st.Name = textx.TruncateRunes(textx.Clean(st.Name), 64)
		if st.Status < cc.StepPending || st.Status > cc.StepCancelled {
			st.Status = cc.StepPending
		}
		out = append(out, st)
	}
	return out
}

func cleanOutputs(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = textx.Clean(strings.TrimSpace(v))
	}
	return out
}

func anyStepStarted(steps []cc.StepState) bool {
	for _, st := range steps {
		if st.Status != cc.StepPending && st.Status != cc.StepSkipped {
			return true
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// 后台清理
// ---------------------------------------------------------------------------

// LeaseExpiredReason 租约到期时写入 cicd_run_job.error 的原因。
const LeaseExpiredReason = "执行节点失联：租约到期未续，作业可能仍在运行"

// sweepBatch 单轮清扫的作业数上限。
const sweepBatch = 200

// HousekeepOptions 后台清理参数。
type HousekeepOptions struct {
	// SweepGrace 进程启动后多久之内不做租约清扫（取一个租约：重启后给仍在跑的节点续租的时间）。
	SweepGrace time.Duration
	Clock      func() time.Time
}

// HousekeepUsecase 后台清理：租约清扫。
type HousekeepUsecase struct {
	repo      HousekeepRepo
	obs       Observer
	clock     func() time.Time
	sweepFrom time.Time
}

// NewHousekeepUsecase new a HousekeepUsecase.
func NewHousekeepUsecase(repo HousekeepRepo, obs Observer) *HousekeepUsecase {
	return &HousekeepUsecase{repo: repo, obs: obs, clock: time.Now}
}

// WithOptions 注入参数（装配阶段调用一次）。
func (uc *HousekeepUsecase) WithOptions(o HousekeepOptions) {
	uc.clock = time.Now
	if o.Clock != nil {
		uc.clock = o.Clock
	}
	uc.sweepFrom = time.Time{}
	if o.SweepGrace > 0 {
		uc.sweepFrom = uc.clock().Add(o.SweepGrace)
	}
}

// SweepLeases 把租约到期未续的作业置为结果未知并结算其运行，返回条数。
func (uc *HousekeepUsecase) SweepLeases(ctx context.Context) (int, error) {
	if uc.clock().Before(uc.sweepFrom) {
		return 0, nil
	}
	n, err := uc.repo.ExpireLeases(ctx, LeaseExpiredReason, sweepBatch)
	if n > 0 {
		uc.obs.AddJobs(ctx, EventLeaseExpired, n)
	}
	return n, err
}
