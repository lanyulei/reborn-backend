// Package data 实现 biz 定义的仓储接口，是唯一允许 import 数据库驱动与出站 I/O 的层。
// 与 core 同库：元数据只读，资源/关系/历史/任务/运行/暂存读写（cmdb_sync_role）。
package data

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/cmdb/internal/conf"
	"github.com/lanyulei/reborn/backend/cmdb/internal/data/collector"
	"github.com/lanyulei/reborn/backend/cmdb/internal/data/collector/plugincollector"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"
	"github.com/lanyulei/reborn/backend/kit/secretbox"

	"github.com/google/wire"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ProviderSet is data providers.
var ProviderSet = wire.NewSet(
	NewData, NewPublishing,
	NewSecretBox, wire.Bind(new(biz.CredentialOpener), new(*SecretBox)),
	NewMetaRepo, wire.Bind(new(biz.MetaRepo), new(*metaRepo)),
	NewSourceRepo, wire.Bind(new(biz.SourceRepo), new(*sourceRepo)),
	NewTaskRepo, wire.Bind(new(biz.TaskRepo), new(*taskRepo)),
	NewStagingRepo, wire.Bind(new(biz.StagingRepo), new(*stagingRepo)),
	NewReconcileRepo, wire.Bind(new(biz.ReconcileRepo), new(*reconcileRepo)),
	NewSchedulerRepo, wire.Bind(new(biz.SchedulerRepo), new(*schedulerRepo)),
	NewLocker, wire.Bind(new(loop.Locker), new(*locker)),
	wire.Bind(new(biz.Pinger), new(*Data)),
	NewNotifier, wire.Bind(new(biz.Notifier), new(*notifier)),
	NewMaintenanceRepo, wire.Bind(new(biz.MaintenanceRepo), new(*maintenanceRepo)), wire.Bind(new(biz.SyncRecordPurgeRepo), new(*maintenanceRepo)),
	NewWebhookRepo, wire.Bind(new(biz.WebhookRepo), new(*webhookRepo)),
	NewPushRepo, wire.Bind(new(biz.PushRepo), new(*pushRepo)),
	NewTableStatsRepo, wire.Bind(new(biz.TableStats), new(*tableStatsRepo)),
	collector.NewRegistry,
	NewPluginHost, NewPluginProvider,
)

// dataPingTimeout 启动连通性检查超时。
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

// collectorPluginDefaults 采集器插件的缺省上限（登记表里没有设置的项取这里的值）：一次调用要翻一页外部
// 系统的接口，比插件库的通用缺省值（10 秒、4MiB）宽——云接口慢一点、一页资源属性多一点都不该让整次采集失败。
var collectorPluginDefaults = pluginhost.Limits{CallTimeoutMS: 60_000, MaxResponseMB: 16}

// NewPluginHost 按配置构造采集器插件运行时（cmdb 分组）；未启用返回 nil。cleanup 停掉全部插件进程。
func NewPluginHost(c *kitconf.Plugin, d *Data, logger *slog.Logger) (*pluginhost.Host, func(), error) {
	return pluginhost.NewFromConf(c, pluginhost.GroupCMDB, "cmdb", collectorPluginDefaults, d.Pool, logger)
}

// NewPluginProvider 插件采集器；未启用插件运行时返回 nil（接口值为 nil，biz 据此不接入）。
func NewPluginProvider(host *pluginhost.Host, d *Data) biz.PluginProvider {
	if host == nil {
		return nil
	}
	return plugincollector.New(host, d.Pool)
}

// Ping 健康检查（1s 超时）。
func (d *Data) Ping() error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	return d.Pool.Ping(ctx)
}

// SecretBox 采集源凭据解密器 = kit/secretbox.Box（与 core 写路径同一实现）；数据面只 Open。
type SecretBox struct {
	box secretbox.Opener // 只读面：数据面只解密
}

// ErrMasterKeyUnavailable 主密钥未配置。
var ErrMasterKeyUnavailable = errors.New("credential master key unavailable")

// NewSecretBox 由配置构造（主密钥为空 → 带凭据的任务失败，不阻断启动）；进程内唯一构造点，未配置主密钥只在这里告警一次。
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

// Open implements biz.CredentialOpener.
func (b *SecretBox) Open(ciphertext []byte) (string, error) {
	out, err := b.box.Open(ciphertext)
	if errors.Is(err, secretbox.ErrUnavailable) {
		return "", ErrMasterKeyUnavailable
	}
	return out, err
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
