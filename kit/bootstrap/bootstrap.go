// Package bootstrap 收纳各服务 main 里相同的启动步骤：配置加载（共享基线 + 服务配置 + 环境变量）。
// 仅 cmd 层 import。
package bootstrap

import (
	"context"
	_ "embed"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"

	"github.com/go-kratos/kratos/v3/config"
	"github.com/go-kratos/kratos/v3/config/env"
	"github.com/go-kratos/kratos/v3/config/file"
)

// EnvPrefix 环境变量前缀：REBORN_FOO_BAR 去掉前缀后作为 ${FOO_BAR} 占位符的取值。
const EnvPrefix = "REBORN"

// LegacyEnvPrefix 旧前缀（脚手架沿用的框架名，2026-12 起弃用）：过渡期仍被读取，新前缀优先；进程启动时对每个
// 仍以旧前缀设置的变量打一条 WARN。下一个大版本去掉。
const LegacyEnvPrefix = "KRATOS"

// sharedYAML 全部服务共用的配置基线（各服务必须一致的键只在这里写一次）。
//
//go:embed shared.yaml
var sharedYAML []byte

// Load 按「共享基线 → confPath（文件或目录）→ 环境变量（旧前缀 KRATOS_，再被新前缀 REBORN_ 覆盖）」的顺序合并
// 配置并解码到 out（服务的 conf.Bootstrap）。后面的源覆盖前面的同名键，嵌套段逐键合并。配置只在启动时读取一次。
func Load(confPath string, out any) error {
	warnLegacyEnv()
	c := config.New(config.WithSource(sharedSource{}, file.NewSource(confPath), env.NewSource(LegacyEnvPrefix), env.NewSource(EnvPrefix)))
	if err := c.Load(); err != nil {
		_ = c.Close()
		return fmt.Errorf("load config: %w", err)
	}
	if err := c.Scan(out); err != nil {
		_ = c.Close()
		return fmt.Errorf("scan config: %w", err)
	}
	// 成功后不 Close：Close 会让每个配置源的 watcher 各打一条带 error 字段的日志（"watcher's ctx
	// cancel"），出现在每次启动的开头容易被误读为故障；watcher 随进程退出即可。
	return nil
}

// LegacyEnv 当前进程环境里仍以旧前缀设置的变量名（排序）。
func LegacyEnv() []string {
	var names []string
	for _, kv := range os.Environ() {
		if name, _, ok := strings.Cut(kv, "="); ok && strings.HasPrefix(name, LegacyEnvPrefix+"_") {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

// warnLegacyEnv 旧前缀的变量每个打一条 WARN（给出新名字），值不进日志。
func warnLegacyEnv() {
	for _, name := range LegacyEnv() {
		slog.Warn("environment variable uses the deprecated prefix; rename it", "deprecated", name, "use", EnvPrefix+strings.TrimPrefix(name, LegacyEnvPrefix))
	}
}

// sharedSource 把内嵌的共享基线作为一个配置源。
type sharedSource struct{}

// Load implements config.Source.
func (sharedSource) Load() ([]*config.KeyValue, error) {
	return []*config.KeyValue{{Key: "shared.yaml", Format: "yaml", Value: sharedYAML}}, nil
}

// Watch implements config.Source：内嵌内容不会变化，Next 阻塞到 Stop。
func (sharedSource) Watch() (config.Watcher, error) {
	ctx, cancel := context.WithCancel(context.Background())
	return &staticWatcher{ctx: ctx, cancel: cancel}, nil
}

type staticWatcher struct {
	ctx    context.Context
	cancel context.CancelFunc
}

func (w *staticWatcher) Next() ([]*config.KeyValue, error) {
	<-w.ctx.Done()
	return nil, w.ctx.Err()
}

func (w *staticWatcher) Stop() error {
	w.cancel()
	return nil
}
