package biz

import (
	"context"
	"log/slog"
	"sort"
	"time"
)

// ChangeMarkUsecase 变更标注：把各来源（cicd 发布 / 回滚等）在时间窗内的变更合并成一条按时间倒序的列表，
// 叠加在告警时间线上辅助定位原因。只读；来源失败只记日志，不影响其它来源。
type ChangeMarkUsecase struct {
	sources []ChangeMarks
	log     *slog.Logger
}

// NewChangeMarkUsecase new a ChangeMarkUsecase（sources 由组合根装配，可为空）。
func NewChangeMarkUsecase(sources []ChangeMarks, log *slog.Logger) *ChangeMarkUsecase {
	if log == nil {
		log = slog.Default()
	}
	return &ChangeMarkUsecase{sources: sources, log: log}
}

// 时间窗与条数的上限。
const (
	changeMarkMaxWindow = 31 * 24 * time.Hour
	changeMarkMaxLimit  = 500
)

// List 时间窗 [from, to) 内的变更标注，新在前。
func (uc *ChangeMarkUsecase) List(ctx context.Context, from, to time.Time, limit int) ([]ChangeMark, error) {
	if !to.After(from) {
		return nil, detail(ErrTimeRangeInvalid, "to must be after from")
	}
	if to.Sub(from) > changeMarkMaxWindow {
		return nil, detail(ErrTimeRangeInvalid, "the window must not exceed 31 days")
	}
	if limit <= 0 || limit > changeMarkMaxLimit {
		limit = 100
	}
	var out []ChangeMark
	for _, src := range uc.sources {
		items, err := src.List(ctx, from, to, limit)
		if err != nil {
			uc.log.WarnContext(ctx, "monitor: change mark source failed", "error", err)
			continue
		}
		out = append(out, items...)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Time.After(out[j].Time) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}
