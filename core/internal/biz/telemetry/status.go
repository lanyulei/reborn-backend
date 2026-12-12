package biz

import (
	"context"
	"sync"
	"time"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

const (
	// statusProbeTTL 数据面可达性探测结果的缓存时长；statusProbeTimeout 单次探测的时限。
	statusProbeTTL     = 10 * time.Second
	statusProbeTimeout = 2 * time.Second
)

// StatusUsecase 模块可用状态（任何登录用户可调）。
type StatusUsecase struct {
	plane       Plane
	datasources DatasourceRepo
	scopes      *ScopeCalculator
	settings    *SettingCache

	// probeMu 串行化探测（同一时刻至多一个在途）；mu 保护下面三个字段。
	probeMu  sync.Mutex
	mu       sync.Mutex
	probedAt time.Time
	probed   bool
	ok       bool
}

// NewStatusUsecase new a StatusUsecase.
func NewStatusUsecase(plane Plane, datasources DatasourceRepo, scopes *ScopeCalculator, settings *SettingCache) *StatusUsecase {
	return &StatusUsecase{plane: plane, datasources: datasources, scopes: scopes, settings: settings}
}

// Get 模块是否可用：Available = 数据面已配置且可达（探测结果缓存 statusProbeTTL，探测失败不报错、只是 false）；
// HasLog / HasTrace = 调用者是否有可查的日志 / 链路数据源（已启用、有数据范围；外链型数据源两边都算）；
// 另带前端要用的三项设置（读不到时给缺省值）。
//
// 本接口被其它模块的页面用来决定入口显隐，必须便宜：不逐个数据源去问数据面；数据面不可用时连库都不读
// （HasLog / HasTrace 为 false，前端此时本来就隐藏入口）。可用时读三次库：启用的数据源、调用者的角色、
// 这些角色的范围规则（有数据源并入容器平台范围时再加一次）。仓储故障仍返回 error。
func (uc *StatusUsecase) Get(ctx context.Context, userID string) (*Status, error) {
	st := &Status{Available: uc.available(ctx)}
	settings, err := uc.settings.Get(ctx)
	if err != nil {
		settings = tc.DefaultSettings()
	}
	st.DefaultRangeMinutes, st.ExportMaxRows, st.TailMaxMinutes = settings.DefaultRangeMinutes, settings.ExportMaxRows, settings.TailMaxMinutes
	if !st.Available {
		return st, nil
	}
	list, err := uc.datasources.ListEnabled(ctx, 0)
	if err != nil {
		return nil, err
	}
	visible, err := uc.scopes.Visible(ctx, userID, list)
	if err != nil {
		return nil, err
	}
	for _, ds := range visible {
		switch ds.Signal {
		case tc.SignalLog:
			st.HasLog = true
		case tc.SignalTrace:
			st.HasTrace = true
		case tc.SignalLink:
			st.HasLog, st.HasTrace = true, true
		}
	}
	return st, nil
}

// available 数据面是否已配置且可达。未配置不探测；探测结果缓存 statusProbeTTL。缓存过期时只有一个调用者去探测
// （至多等 statusProbeTimeout），其余的直接拿上一次的结果；进程启动后的第一次探测大家一起等结果。
func (uc *StatusUsecase) available(ctx context.Context) bool {
	if !uc.plane.Configured() {
		return false
	}
	ok, fresh, probed := uc.cached()
	if fresh {
		return ok
	}
	if probed {
		if !uc.probeMu.TryLock() {
			return ok
		}
	} else {
		uc.probeMu.Lock()
	}
	defer uc.probeMu.Unlock()
	if ok, fresh, _ = uc.cached(); fresh { // 等锁的时候别人已经探测完
		return ok
	}
	// 不继承调用者的取消：一个用户中途关页面不该让「不可达」被缓存 10 秒。
	pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), statusProbeTimeout)
	defer cancel()
	_, err := uc.plane.Status(pctx)
	uc.mu.Lock()
	defer uc.mu.Unlock()
	uc.ok, uc.probed, uc.probedAt = err == nil, true, time.Now()
	return uc.ok
}

// cached 上一次探测的结果、是否仍新鲜、是否探测过。
func (uc *StatusUsecase) cached() (ok, fresh, probed bool) {
	uc.mu.Lock()
	defer uc.mu.Unlock()
	return uc.ok, uc.probed && time.Since(uc.probedAt) < statusProbeTTL, uc.probed
}
