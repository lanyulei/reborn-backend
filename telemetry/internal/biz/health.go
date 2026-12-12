package biz

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// HealthRepo 数据源健康状态的存取（data 层实现）。
type HealthRepo interface {
	// ListProbeIDs 需要探活的数据源：启用、未删除、不是外链型。
	ListProbeIDs(ctx context.Context) ([]string, error)
	// Save 写入（upsert）一个数据源的探活结果。
	Save(ctx context.Context, datasourceID string, status int32, errMsg string, latencyMs int32) error
}

const (
	// healthProbeTimeout 单个数据源探活的超时上限（取它与数据源超时的小者）。
	healthProbeTimeout = 10 * time.Second
	// healthConcurrency 一轮探活同时探几个数据源。
	healthConcurrency = 4
	// healthErrorMax 落库的失败原因长度上限（telemetry_datasource_health.error varchar(512)）。
	healthErrorMax = 500
)

// HealthUsecase 数据源探活：每轮对启用的数据源各做一次连接测试，把结果写进 telemetry_datasource_health。
type HealthUsecase struct {
	ds     DatasourceRepo
	health HealthRepo
	query  *QueryUsecase
	log    *slog.Logger
}

// NewHealthUsecase new a HealthUsecase.
func NewHealthUsecase(ds DatasourceRepo, health HealthRepo, query *QueryUsecase, logger *slog.Logger) *HealthUsecase {
	return &HealthUsecase{ds: ds, health: health, query: query, log: logger}
}

// Run 一轮探活（kit/loop 的循环体）。恒返回 0：按固定周期跑，不因为「处理了几个」而立即续跑。
// 单个数据源探活或落库失败只记日志，不影响其它数据源。
func (uc *HealthUsecase) Run(ctx context.Context) (int, error) {
	ids, err := uc.health.ListProbeIDs(ctx)
	if err != nil {
		return 0, err
	}
	sem := make(chan struct{}, healthConcurrency)
	var wg sync.WaitGroup
	for _, id := range ids {
		if ctx.Err() != nil {
			break
		}
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			uc.probeOne(ctx, id)
		}()
	}
	wg.Wait()
	return 0, ctx.Err()
}

func (uc *HealthUsecase) probeOne(ctx context.Context, id string) {
	t, err := uc.ds.Get(ctx, id)
	if err != nil {
		if !errors.Is(err, ErrDatasourceNotFound) {
			uc.log.WarnContext(ctx, "load datasource for health probe failed", "datasource", id, "error", err)
		}
		return
	}
	timeout := min(time.Duration(t.Spec.Connection.Timeout())*time.Millisecond, healthProbeTimeout)
	latency, err := uc.query.probe(ctx, t, timeout)
	if ctx.Err() != nil {
		return // 停机中：这次结果不可信，不落库
	}
	status, msg := tc.HealthOK, ""
	if err != nil {
		status, msg = tc.HealthFailed, "probe failed"
		var te *tc.Error
		if errors.As(err, &te) {
			msg = te.Message
		}
		msg, _ = truncateString(msg, healthErrorMax)
	}
	if err := uc.health.Save(ctx, id, status, msg, latency); err != nil {
		uc.log.WarnContext(ctx, "save datasource health failed", "datasource", id, "error", err)
	}
}
