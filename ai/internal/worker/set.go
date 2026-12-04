// Package worker 把 biz 用例包成 kratos 托管的后台组件（kit/loop 循环）：
//   - catalog-refresh：按版本号刷新 core 的工具目录。
//
// 角色门控在 server 装配层（worker 角色才启动这些组件）。
package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/loop"

	"github.com/go-kratos/kratos/v3/transport"
	"github.com/google/wire"
)

// ProviderSet is worker providers.
var ProviderSet = wire.NewSet(NewSet)

// CatalogRefresher 工具目录的刷新（data/core 实现）。
type CatalogRefresher interface {
	Refresh(ctx context.Context) (changed bool, err error)
	RefreshInterval() time.Duration
}

// catalogInitialWait 启动时首次拉取工具目录的时限（拉不到不阻断启动：循环会继续重试）。
const catalogInitialWait = 5 * time.Second

// Set 全部后台组件。
type Set struct {
	servers []transport.Server
}

// Servers 以 transport.Server 形式返回各组件。
func (s *Set) Servers() []transport.Server { return s.servers }

// NewSet 装配后台组件。
func NewSet(core CatalogRefresher, logger *slog.Logger, rec loop.Recorder) *Set {
	s := &Set{}
	// 工具目录：启动时先拉一次（限时），之后按周期刷新。
	ictx, cancel := context.WithTimeout(context.Background(), catalogInitialWait)
	if _, err := core.Refresh(ictx); err != nil {
		logger.Warn("initial tool catalog fetch failed; will keep retrying", "error", err)
	}
	cancel()
	s.servers = append(s.servers, loop.New("catalog-refresh", core.RefreshInterval(), logger, rec, func(ctx context.Context) (int, error) {
		changed, err := core.Refresh(ctx)
		if changed {
			return 1, err
		}
		return 0, err
	}))
	return s
}
