package pluginhost

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/plugin"
)

// DefaultSyncInterval 与登记表比对的缺省周期。
const DefaultSyncInterval = 10 * time.Second

// closeTimeout 关闭管理器时等待在途调用与进程退出的时长，之后强杀。
const closeTimeout = 15 * time.Second

// SyncInterval 配置的比对周期；未设置取缺省值。
func SyncInterval(c *kitconf.Plugin) time.Duration {
	if d := c.GetSyncInterval().AsDuration(); d > 0 {
		return d
	}
	return DefaultSyncInterval
}

// 配置不满足安全基线时的启动错误：明确指出缺了什么、开发环境用哪个开关放行。
var (
	// ErrSignatureRequired 没有配置受信公钥，又没有显式允许不签名。
	ErrSignatureRequired = errors.New("pluginhost: plugin.trusted_keys is empty: configure the signing public keys, or set plugin.allow_unsigned: true (development only)")
	// ErrCgroupRequired 没有可用的 cgroup，又没有显式允许降级。
	ErrCgroupRequired = errors.New("pluginhost: cgroup isolation is unavailable: configure plugin.cgroup_parent (a delegated cgroup v2 directory with memory, cpu and pids enabled), or set plugin.allow_no_cgroup: true (development only)")
)

// NewFromConf 按配置为服务 service 构造分组 group 的 Host（连同它的 plugin.Manager）；cleanup 关闭管理器，
// 停掉全部插件进程。配置未启用时返回 (nil, 空 cleanup, nil)：调用方据此不接入插件。
//
// 安全基线是缺省要求，不满足就启动失败，而不是带着降级的运行时上线：必须配置受信公钥（只加载签名过的
// 插件包），必须有 cgroup（内核强制的资源上限）。两项各有一个显式的放行开关，只用于开发环境。
//
// defaults 是本分组的缺省上限（见 Options.Defaults）。
func NewFromConf(c *kitconf.Plugin, group, service string, defaults Limits, pool *pgxpool.Pool, logger *slog.Logger) (*Host, func(), error) {
	if !c.GetEnabled() {
		return nil, func() {}, nil
	}
	if c.GetWorkDir() == "" || c.GetSourceDir() == "" {
		return nil, nil, errors.New("pluginhost: plugin.work_dir and plugin.source_dir are required when plugin.enabled is true")
	}
	if info, err := os.Stat(c.GetSourceDir()); err != nil || !info.IsDir() {
		return nil, nil, fmt.Errorf("pluginhost: plugin.source_dir %q is not a directory", c.GetSourceDir())
	}
	keys := make([]ed25519.PublicKey, 0, len(c.GetTrustedKeys()))
	for i, s := range c.GetTrustedKeys() {
		raw, err := base64.StdEncoding.DecodeString(s)
		if err != nil || len(raw) != ed25519.PublicKeySize {
			return nil, nil, fmt.Errorf("pluginhost: plugin.trusted_keys[%d] is not a base64 ed25519 public key", i)
		}
		keys = append(keys, ed25519.PublicKey(raw))
	}
	if len(keys) == 0 && !c.GetAllowUnsigned() {
		return nil, nil, ErrSignatureRequired
	}
	if c.GetCgroupParent() == "" && !c.GetAllowNoCgroup() {
		return nil, nil, ErrCgroupRequired
	}
	instance := c.GetInstanceId()
	if instance == "" {
		hostname, err := os.Hostname()
		if err != nil {
			return nil, nil, fmt.Errorf("pluginhost: resolve hostname for instance id: %w", err)
		}
		instance = service + "@" + hostname
	}
	m, err := plugin.NewManager(plugin.Options{
		Dir: c.GetWorkDir(), Logger: logger, TrustedKeys: keys, MaxProcesses: int(c.GetMaxProcesses()),
		CgroupParent: c.GetCgroupParent(), RequireCgroup: !c.GetAllowNoCgroup(),
	})
	if err != nil {
		if !c.GetAllowNoCgroup() && c.GetCgroupParent() != "" {
			err = fmt.Errorf("%w (%v)", ErrCgroupRequired, err)
		}
		return nil, nil, err
	}
	cleanup := func() {
		ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
		defer cancel()
		if err := m.Close(ctx); err != nil {
			logger.Warn("plugin manager close failed", "error", err)
		}
	}
	h, err := New(Options{
		Group: group, InstanceID: instance, SourceDir: c.GetSourceDir(), Manager: m, Store: NewPGStore(pool),
		TrustedKeys: keys, Defaults: defaults, Logger: logger,
	})
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	attrs := []any{
		"plugin_group", group, "instance", instance, "isolation", m.Isolation(),
		"source_dir", c.GetSourceDir(), "signature_required", len(keys) > 0,
	}
	if len(keys) == 0 || m.Isolation() != plugin.IsolationCgroup {
		// 走了放行开关：每次启动都提醒一次，免得开发配置被带进生产。
		logger.Warn("plugin runtime enabled WITHOUT the full security baseline (development only)", attrs...)
	} else {
		logger.Info("plugin runtime enabled", attrs...)
	}
	return h, cleanup, nil
}
