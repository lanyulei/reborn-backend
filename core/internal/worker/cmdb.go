package worker

import (
	"context"
	"log/slog"
	"time"

	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	"github.com/lanyulei/reborn/backend/kit/loop"

	"github.com/go-kratos/kratos/v3/transport"
)

// cmdbContainerInterval 容器平台快照的检查周期：每轮只给上一份快照已超过同步周期的采集源生成新快照，
// 所以新建采集源后最多等这么久出第一份快照。
const cmdbContainerInterval = time.Minute

// cmdbContainerLock 快照生成的选主锁：多实例部署只有一个实例生成（生成本身幂等，选主只是省掉重复的集群查询）。
const cmdbContainerLock = "core:cmdb:container-snapshot"

// CmdbLoops 资源管理域后台循环。
type CmdbLoops struct {
	loops []*loop.Loop
}

// Servers 以 transport.Server 形式返回各循环，交给 kratos.App 托管。
func (l *CmdbLoops) Servers() []transport.Server {
	out := make([]transport.Server, 0, len(l.loops))
	for _, lp := range l.loops {
		out = append(out, lp)
	}
	return out
}

// NewCmdbLoops 构造资源管理域后台循环：容器平台采集源的快照生成。
func NewCmdbLoops(containers *bizcmdb.ContainerSyncUsecase, locker loop.Locker, logger *slog.Logger, rec loop.Recorder) *CmdbLoops {
	leader := loop.NewLeader(cmdbContainerLock, locker, logger)
	return &CmdbLoops{loops: []*loop.Loop{
		loop.New("cmdb-container-snapshot", cmdbContainerInterval, logger, rec, func(ctx context.Context) (int, error) {
			return leader.Run(ctx, containers.Run)
		}),
	}}
}
