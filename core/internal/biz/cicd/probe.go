package biz

import (
	"context"
	"log/slog"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// ---------------------------------------------------------------------------
// 探针（§8.5）：选一条极小的流水线，按间隔以其负责人身份运行，先于用户发现平台问题（节点、镜像仓库、代码源）。
// 配置与最近结果存在 cicd_setting 的 probe 行；总览展示状态与近 24 小时成功率。模板自测也借用探针流水线绑定的示例应用。
// ---------------------------------------------------------------------------

// ProbeSettings 探针配置与最近一次结果（cicd_setting key = probe）。
type ProbeSettings struct {
	Enabled         bool       `json:"enabled"`
	PipelineID      string     `json:"pipeline_id,omitempty"`
	IntervalMinutes int32      `json:"interval_minutes,omitempty"`
	LastRunID       string     `json:"last_run_id,omitempty"`
	LastStatus      int32      `json:"last_status,omitempty"`
	LastTime        *time.Time `json:"last_time,omitempty"`
}

// ProbeStatus 探针的展示状态（总览 / 探针接口）。
type ProbeStatus struct {
	ProbeSettings
	PipelineName   string
	SuccessRate24h float64
}

// 探针间隔的取值范围（分钟）。
const (
	probeMinInterval = 5
	probeMaxInterval = 1440
)

// ProbeRepo 探针用到的统计。
type ProbeRepo interface {
	// PipelineRuns 某流水线自 since 起已结束的运行数与成功数。
	PipelineRuns(ctx context.Context, pipelineID string, since time.Time) (total, succeeded int64, err error)
}

// ProbeDeps 探针用例的依赖。
type ProbeDeps struct {
	Settings  SettingRepo
	Repo      ProbeRepo
	Pipelines *PipelineUsecase
	PipeRepo  PipelineRepo
	Runs      RunRepo
	Clock     Clock
	Log       *slog.Logger
}

// ProbeUsecase 探针的配置与后台循环。
type ProbeUsecase struct {
	d ProbeDeps
}

// NewProbeUsecase new a ProbeUsecase.
func NewProbeUsecase(d ProbeDeps) *ProbeUsecase {
	if d.Clock == nil {
		d.Clock = time.Now
	}
	if d.Log == nil {
		d.Log = slog.Default()
	}
	return &ProbeUsecase{d: d}
}

// Status 探针配置、流水线名与近 24 小时成功率。
func (uc *ProbeUsecase) Status(ctx context.Context) (*ProbeStatus, error) {
	p, err := uc.d.Settings.GetProbe(ctx)
	if err != nil {
		return nil, err
	}
	return uc.status(ctx, p)
}

func (uc *ProbeUsecase) status(ctx context.Context, p *ProbeSettings) (*ProbeStatus, error) {
	st := &ProbeStatus{ProbeSettings: *p}
	if p.PipelineID == "" {
		return st, nil
	}
	if pl, err := uc.d.PipeRepo.Get(ctx, p.PipelineID); err == nil {
		st.PipelineName = pl.Name
	}
	total, ok, err := uc.d.Repo.PipelineRuns(ctx, p.PipelineID, uc.d.Clock().Add(-24*time.Hour))
	if err != nil {
		return nil, err
	}
	if total > 0 {
		st.SuccessRate24h = float64(ok) / float64(total)
	}
	return st, nil
}

// Set 设置探针（管理端）：流水线须存在、启用、非发布流水线且绑定了应用（示例仓库）；间隔 5-1440 分钟（0 = 30）。
// 换流水线时清掉上次结果。
func (uc *ProbeUsecase) Set(ctx context.Context, userID string, enabled bool, pipelineID string, interval int32) (*ProbeStatus, error) {
	cur, err := uc.d.Settings.GetProbe(ctx)
	if err != nil {
		return nil, err
	}
	if interval == 0 {
		interval = 30
	}
	if interval < probeMinInterval || interval > probeMaxInterval {
		return nil, detail(ErrInputsInvalid, "interval_minutes must be between %d and %d", probeMinInterval, probeMaxInterval)
	}
	if enabled || pipelineID != "" {
		if !idgen.IsUUID(pipelineID) {
			return nil, detail(ErrInputsInvalid, "pipeline_id is required")
		}
		p, err := uc.d.PipeRepo.Get(ctx, pipelineID)
		if err != nil {
			return nil, err
		}
		switch {
		case p.IsRelease:
			return nil, detail(ErrInputsInvalid, "the probe cannot be a release pipeline")
		case !p.Enabled:
			return nil, ErrPipelineDisabled
		case p.AppID == "":
			return nil, detail(ErrInputsInvalid, "the probe pipeline must be bound to a sample application")
		}
	}
	next := &ProbeSettings{Enabled: enabled, PipelineID: pipelineID, IntervalMinutes: interval}
	if cur.PipelineID == pipelineID {
		next.LastRunID, next.LastStatus, next.LastTime = cur.LastRunID, cur.LastStatus, cur.LastTime
	}
	if err := uc.d.Settings.PutProbe(ctx, next, userID); err != nil {
		return nil, err
	}
	return uc.status(ctx, next)
}

// Tick 后台循环（30 秒一轮）：功能开关与探针都开着、到了间隔就以流水线负责人身份运行一次，并把最近一次运行的结果写回。
// 多实例会各自判断到期：先写回 last_time 再运行，重复触发的窗口只有一轮。
func (uc *ProbeUsecase) Tick(ctx context.Context) (int, error) {
	s, err := uc.d.Settings.Get(ctx)
	if err != nil {
		return 0, err
	}
	if !s.FeatureEnabled(cc.FeatureProbe) {
		return 0, nil
	}
	p, err := uc.d.Settings.GetProbe(ctx)
	if err != nil {
		return 0, err
	}
	if !p.Enabled || p.PipelineID == "" {
		return 0, nil
	}
	now := uc.d.Clock()
	changed := false
	// 上次运行的结果回填（运行结束后状态才确定）。
	if p.LastRunID != "" && (p.LastStatus == 0 || cc.RunActive(p.LastStatus)) {
		if run, err := uc.d.Runs.Get(ctx, p.LastRunID); err == nil && run.Status != p.LastStatus {
			p.LastStatus, changed = run.Status, true
		}
	}
	interval := time.Duration(max(p.IntervalMinutes, probeMinInterval)) * time.Minute
	due := p.LastTime == nil || !now.Before(p.LastTime.Add(interval))
	if !due {
		if changed {
			return 0, uc.d.Settings.PutProbe(ctx, p, "")
		}
		return 0, nil
	}
	t := now
	p.LastTime = &t
	if err := uc.d.Settings.PutProbe(ctx, p, ""); err != nil {
		return 0, err
	}
	pl, err := uc.d.PipeRepo.Get(ctx, p.PipelineID)
	if err != nil {
		uc.d.Log.WarnContext(ctx, "cicd: probe pipeline unavailable", "pipeline_id", p.PipelineID, "error", err)
		return 0, nil
	}
	if err := uc.d.Pipelines.canRunIn(ctx, pl.Owner, pl.ProjectID); err != nil {
		uc.d.Log.WarnContext(ctx, "cicd: probe owner cannot run", "pipeline_id", p.PipelineID, "error", err)
		return 0, nil
	}
	run, err := uc.d.Pipelines.Run(ctx, pl.Owner, pl.ID, "", nil)
	if err != nil {
		uc.d.Log.WarnContext(ctx, "cicd: probe run failed to start", "pipeline_id", p.PipelineID, "error", err)
		p.LastRunID, p.LastStatus = "", cc.RunFailed
	} else {
		p.LastRunID, p.LastStatus = run.ID, run.Status
	}
	return 1, uc.d.Settings.PutProbe(ctx, p, "")
}
