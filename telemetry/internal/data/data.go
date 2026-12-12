// Package data 实现 biz 定义的仓储接口，是唯一允许 import 数据库驱动与 HTTP 客户端的层。与 core 同库：
// 只读 telemetry_datasource / telemetry_mask_rule，只写 telemetry_datasource_health（telemetry_plane_role）。
//
// 结构：本包持有连接池、选主锁、凭据解密、数据源 / 脱敏规则 / 健康状态的仓储，以及各适配器共用的出站工具
// （Client）；各后端的适配器在子包 <kind>/ 里，注册点在子包 adapters。
package data

import (
	"context"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/secretbox"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
	"github.com/lanyulei/reborn/backend/telemetry/internal/conf"

	"github.com/google/wire"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ProviderSet is data providers.
var ProviderSet = wire.NewSet(
	NewData, NewHealth,
	NewLocker, wire.Bind(new(loop.Locker), new(*locker)),
	NewSecretBox, wire.Bind(new(secretbox.Opener), new(*secretbox.Box)),
	NewDatasourceRepo, wire.Bind(new(biz.DatasourceRepo), new(*datasourceRepo)),
	NewMaskRuleRepo, wire.Bind(new(biz.MaskRuleRepo), new(*maskRuleRepo)),
	NewHealthRepo, wire.Bind(new(biz.HealthRepo), new(*healthRepo)),
	NewClient,
)

// dataPingTimeout 启动阶段连通性检查超时。
const dataPingTimeout = 3 * time.Second

// Data 持有共享连接池。
type Data struct {
	Pool *pgxpool.Pool
}

// NewData 构造连接池并 Ping 验证；cleanup 释放连接。
func NewData(c *conf.Data) (*Data, func(), error) {
	pool, err := dbx.NewPoolFromConf(c.GetDatabase(), dataPingTimeout)
	if err != nil {
		return nil, nil, err
	}
	return &Data{Pool: pool}, func() { pool.Close() }, nil
}

// Ping 数据库连通性（1s 超时）。
func (d *Data) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	return d.Pool.Ping(ctx)
}

// Health 探活数据源：数据库连通性（/healthz 的就绪探针）。
type Health struct {
	data *Data
}

// NewHealth new a Health.
func NewHealth(d *Data) *Health { return &Health{data: d} }

// Ping 数据库连通性。
func (h *Health) Ping(ctx context.Context) error { return h.data.Ping(ctx) }

// NewSecretBox 凭据解密器（kit/secretbox）：数据源的凭据由 core 用 notify.master.key 加密写入，本服务用同一把主密钥
// 解密后连接后端；数据面只 Open。未配置主密钥时构造成功、仅在这里告警一次——带凭据的数据源查不了，其余照常。
func NewSecretBox(c *conf.Notify, logger *slog.Logger) (*secretbox.Box, error) {
	box, err := secretbox.New(c.GetMaster().GetKey())
	if err != nil {
		return nil, err
	}
	if !box.Enabled() {
		logger.Warn("master key not configured; datasources that need credentials will be unreachable")
	}
	return box, nil
}

var _ loop.Locker = (*locker)(nil)

// locker PG advisory lock 分布式互斥（会话级锁绑定专用连接，连接断即失主）。
type locker struct {
	data *Data
}

// NewLocker new a locker.
func NewLocker(data *Data) *locker { return &locker{data: data} }

// TryLock implements loop.Locker.
func (l *locker) TryLock(ctx context.Context, key string) (func(), bool, error) {
	return dbx.TryAdvisoryLock(ctx, l.data.Pool, key)
}
