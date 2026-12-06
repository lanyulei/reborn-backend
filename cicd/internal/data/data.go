// Package data 实现 biz 定义的仓储接口，是唯一允许 import 数据库驱动的层。与 core 同库（cicd_engine_role）。
// 只有 engine 角色连接数据库：runner 角色下不建连接池，本包的仓储也不会被调用。
package data

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/cicd/internal/biz"
	"github.com/lanyulei/reborn/backend/cicd/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/secretbox"

	"github.com/google/wire"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ProviderSet is data providers.
var ProviderSet = wire.NewSet(
	NewData,
	wire.Bind(new(biz.Pinger), new(*Data)),
	NewLocker, wire.Bind(new(loop.Locker), new(*locker)),
	NewSecretBox, wire.Bind(new(biz.SecretOpener), new(*SecretBox)),
	NewRunnerRepo, wire.Bind(new(biz.RunnerRepo), new(*runnerRepo)),
	NewBus, NewOutbox, NewPublishing,
	NewJobRepo,
	wire.Bind(new(biz.QueueRepo), new(*jobRepo)),
	wire.Bind(new(biz.MaterialRepo), new(*jobRepo)),
	wire.Bind(new(biz.ProgressRepo), new(*jobRepo)),
	wire.Bind(new(biz.HousekeepRepo), new(*jobRepo)),
	NewCacheRepo, wire.Bind(new(biz.CacheRepo), new(*cacheRepo)),
	NewArtifactRepo, wire.Bind(new(biz.ArtifactRepo), new(*artifactRepo)),
	NewCacheBlobStore,
	NewDebugRepo, wire.Bind(new(biz.DebugRepo), new(*debugRepo)),
)

// dataPingTimeout 启动连通性检查超时。
const dataPingTimeout = 3 * time.Second

// Data 持有共享连接池；runner 角色（未启用 engine）下 Pool 为 nil。
type Data struct {
	Pool *pgxpool.Pool
}

// NewData 构造连接池并 Ping 验证；未启用 engine 角色时不连接数据库。
func NewData(roles conf.Roles, c *conf.Data) (*Data, func(), error) {
	if !roles.Has(conf.RoleEngine) {
		return &Data{}, func() {}, nil
	}
	pool, err := dbx.NewPoolFromConf(c.GetDatabase(), dataPingTimeout)
	if err != nil {
		return nil, nil, err
	}
	return &Data{Pool: pool}, func() { pool.Close() }, nil
}

// Ping 健康检查（1s 超时）；未连接数据库时恒为健康。
func (d *Data) Ping() error {
	if d.Pool == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	return d.Pool.Ping(ctx)
}

// SecretBox 解密器 = kit/secretbox.Box（与 core 写路径同一实现）；引擎只 Open。
type SecretBox struct {
	box secretbox.Opener
}

// ErrMasterKeyUnavailable 主密钥未配置。
var ErrMasterKeyUnavailable = errors.New("credential master key unavailable")

// NewSecretBox 由配置构造（主密钥为空 → 解密失败，被领取的作业记为失败；不阻断启动）。
func NewSecretBox(c *conf.Notify, logger *slog.Logger) (*SecretBox, error) {
	box, err := secretbox.New(c.GetMaster().GetKey())
	if err != nil {
		return nil, err
	}
	if !box.Enabled() {
		logger.Warn("master key not configured; credential features disabled")
	}
	return &SecretBox{box: box}, nil
}

// Open 解密密文列；主密钥未配置返回 ErrMasterKeyUnavailable。明文不得写入日志与错误信息。
func (b *SecretBox) Open(ciphertext []byte) (string, error) {
	out, err := b.box.Open(ciphertext)
	if errors.Is(err, secretbox.ErrUnavailable) {
		return "", ErrMasterKeyUnavailable
	}
	return out, err
}

var (
	_ loop.Locker      = (*locker)(nil)
	_ biz.SecretOpener = (*SecretBox)(nil)
	_ biz.Pinger       = (*Data)(nil)
)

// locker PG advisory lock 分布式互斥。
type locker struct {
	data *Data
}

// NewLocker new a locker.
func NewLocker(data *Data) *locker { return &locker{data: data} }

// TryLock implements loop.Locker.
func (l *locker) TryLock(ctx context.Context, key string) (func(), bool, error) {
	return dbx.TryAdvisoryLock(ctx, l.data.Pool, key)
}
