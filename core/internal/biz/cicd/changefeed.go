package biz

import (
	"context"
	"time"
)

// ChangeFeedRepo 变更事件源（给 monitor 的变更标注用）。
type ChangeFeedRepo interface {
	// ReleasesInWindow 时间窗内全部项目的发布（新在前）。
	ReleasesInWindow(ctx context.Context, from, to time.Time, limit int) ([]*Release, error)
}

// ChangeFeedUsecase 把发布 / 回滚作为变更事件对外提供（§9：监控告警时间线上的变更标注）。只读。
type ChangeFeedUsecase struct {
	repo     ChangeFeedRepo
	releases *ReleaseUsecase
}

// NewChangeFeedUsecase new a ChangeFeedUsecase.
func NewChangeFeedUsecase(repo ChangeFeedRepo, releases *ReleaseUsecase) *ChangeFeedUsecase {
	return &ChangeFeedUsecase{repo: repo, releases: releases}
}

// Window 时间窗内全部项目的发布（已填显示名）。有意不按调用人的项目范围过滤：变更标注是运维视角——告警时间线上要能看到
// 任何应用的发布 / 回滚；组合根适配器（cicd_adapters_monitor.go）只向 monitor 暴露应用 / 环境 / 版本名与链接，不含镜像等细节。
func (uc *ChangeFeedUsecase) Window(ctx context.Context, from, to time.Time, limit int) ([]*Release, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	items, err := uc.repo.ReleasesInWindow(ctx, from, to, limit)
	if err != nil {
		return nil, err
	}
	uc.releases.Fill(ctx, items)
	return items, nil
}
