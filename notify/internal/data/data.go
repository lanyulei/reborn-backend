// Package data 实现 biz 定义的仓储/骨干接口，是唯一允许 import 数据库驱动的层。
// 与 core 同库：配置表只读（notify_core_role 写），运行表读写（notify_pipe_role）。
package data

import (
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"
	"github.com/lanyulei/reborn/backend/kit/secretbox"
	"github.com/lanyulei/reborn/backend/notify/internal/biz"
	"github.com/lanyulei/reborn/backend/notify/internal/conf"
	"github.com/lanyulei/reborn/backend/notify/internal/data/channel"

	"github.com/google/wire"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ProviderSet is data providers.
var ProviderSet = wire.NewSet(
	NewData,
	NewSecretBox, wire.Bind(new(secretbox.Opener), new(*secretbox.Box)),
	NewConfigRepo, wire.Bind(new(biz.ConfigRepo), new(*configRepo)),
	NewRateBucketRepo, wire.Bind(new(biz.RateBucketSyncer), new(*rateBucketRepo)), wire.Bind(new(biz.RateLimiter), new(*rateBucketRepo)),
	NewNatsBackbone, NewBackboneStatus, NewRelayer,
	NewEventRepo, NewEventSource,
	NewDispatchRepo, NewDispatchSource,
	NewAggRepo, wire.Bind(new(biz.AggRepo), new(*aggRepo)),
	NewDlqRepo, wire.Bind(new(biz.DlqRepo), new(*dlqRepo)),
	NewIngressRepo, wire.Bind(new(biz.IngressRepo), new(*ingressRepo)), wire.Bind(new(biz.ReplayStore), new(*ingressRepo)),
	NewMaintenanceRepo, wire.Bind(new(biz.MaintenanceRepo), new(*maintenanceRepo)),
	NewLocker, wire.Bind(new(biz.Locker), new(*locker)),
	NewHealthRepo, wire.Bind(new(biz.ChannelHealthRepo), new(*healthRepo)),
	wire.Bind(new(biz.BacklogRepo), new(*Data)),
	wire.Bind(new(biz.Pinger), new(*Data)),
	NewTelecomRepo, wire.Bind(new(biz.TelecomGuard), new(*telecomRepo)), wire.Bind(new(biz.ReceiptRepo), new(*telecomRepo)),
	channel.NewTelecomCallbackParser, wire.Bind(new(biz.ReceiptParser), new(channel.TelecomCallbackParser)),
	NewPluginHost, channel.NewPluginSender, NewPluginSyncer,
	channel.NewMux,
)

// channelPluginDefaults 渠道插件的缺省上限（登记表里没有设置的项取这里的值）。调用超时要比管道的单次
// 发送时限（pipeline.sender.send_timeout，缺省 3s）短：这样超时由插件运行库判定并计数，连续超时的进程
// 才会被当作卡死杀掉重来；否则每次都是调用方先到时限，卡死的插件永远不会被处理。
var channelPluginDefaults = pluginhost.Limits{CallTimeoutMS: 2500, MaxConcurrency: 32}

// NewPluginHost 按配置构造渠道插件运行时（notify 分组）；未启用返回 nil。cleanup 停掉全部插件进程。
func NewPluginHost(c *kitconf.Plugin, d *Data, logger *slog.Logger) (*pluginhost.Host, func(), error) {
	return pluginhost.NewFromConf(c, pluginhost.GroupNotify, "notify", channelPluginDefaults, d.Pool, logger)
}

// NewPluginSyncer 插件登记表的比对入口；未启用插件运行时返回 nil（接口值为 nil，装配层据此不起比对循环）。
func NewPluginSyncer(host *pluginhost.Host) biz.PluginSyncer {
	if host == nil {
		return nil
	}
	return host
}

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
	cleanup := func() { pool.Close() }
	return &Data{Pool: pool}, cleanup, nil
}
