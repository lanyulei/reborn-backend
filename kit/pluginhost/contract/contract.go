// Package contract 是插件登记表（plugin_bundle / plugin_item / plugin_instance，迁移 0096 / 0097）在 core 控制面
// 与各宿主服务之间共享的纯数据契约：分组、jsonb 结构（Limits / ItemMeta）、插件清单（Manifest）、命名正则、
// 实例状态取值。只依赖标准库——不依赖数据库驱动、不依赖进程管理库（kit/plugin/host），所以 core 的 biz 层
// 可以 import（depguard 只允许 biz 引用本包，不允许引用 kit/pluginhost 根包与 kit/plugin）。
// 宿主侧的运行时（Host / Store / NewFromConf）在父包 kit/pluginhost。
package contract

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
)

// 分组（plugin_bundle.group_code）：决定由哪个服务加载、遵循哪套调用契约。
// 新增分组要同时改迁移里的 CHECK（ck_plugin_bundle_group）。
const (
	// GroupNotify 通知管道（backend/notify）的渠道插件。
	GroupNotify = "notify"
	// GroupCMDB 资源管理数据面（backend/cmdb）的采集器插件；调用契约见 kit/cmdbcontract 的 Plugin* 类型。
	GroupCMDB = "cmdb"
)

// Groups 全部分组（顺序即展示顺序）。
func Groups() []string { return []string{GroupNotify, GroupCMDB} }

// ValidGroup 报告 group 是否是已知分组。
func ValidGroup(group string) bool { return slices.Contains(Groups(), group) }

// 实例状态（plugin_instance.state）：前五个是 kit/plugin/host 的 Status.State（字面量必须一致，
// 由 kit/pluginhost 的守护测试比对），StateFailed 是登记表专有的「加载失败」。
const (
	StateRunning     = "running"
	StateStopped     = "stopped"
	StateBackoff     = "backoff"
	StateQuarantined = "quarantined"
	StateDisabled    = "disabled"
	StateFailed      = "failed"
)

var (
	// NamePattern 包名与插件名：小写字母开头，只含小写字母、数字、下划线，至多 64 个字符（与 kit/plugin 的命名规则一致）。
	NamePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)
	// FileNamePattern 可执行文件名：不含路径分隔符，不以点或连字符开头。
	FileNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	// SHA256Pattern 小写十六进制的 SHA-256。
	SHA256Pattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// ErrLimitsInvalid 上限取值越界。
var ErrLimitsInvalid = errors.New("pluginhost: invalid limits")

// Limits plugin_bundle.limits 的 jsonb 结构：资源与调用上限。零值字段表示取 kit/plugin/host 的缺省值。
type Limits struct {
	// MemoryMB 内存上限（MiB），16–65536；缺省 256。
	MemoryMB int64 `json:"memory_mb,omitempty"`
	// CPUs 可用 CPU 核数，0.05–64；缺省 1。
	CPUs float64 `json:"cpus,omitempty"`
	// PIDs 进程与线程总数上限，16–4096；缺省 128。仅 cgroup 隔离下生效。
	PIDs int `json:"pids,omitempty"`
	// MaxConcurrency 同时在途的调用数上限，1–1024；缺省 16。
	MaxConcurrency int `json:"max_concurrency,omitempty"`
	// CallTimeoutMS 单次调用的时长上限（毫秒），100–600000；缺省 10000。
	CallTimeoutMS int64 `json:"call_timeout_ms,omitempty"`
	// IdleTimeoutS 空闲多久后停掉进程（秒），0–86400；0 = 不因空闲而停。
	IdleTimeoutS int64 `json:"idle_timeout_s,omitempty"`
	// MaxResponseMB 单次响应体上限（MiB），1–64；缺省 4。
	MaxResponseMB int64 `json:"max_response_mb,omitempty"`
}

// Validate 校验各项取值在允许范围内（零值 = 取缺省，合法）。
func (l Limits) Validate() error {
	check := func(name string, v, lo, hi float64) error {
		if v != 0 && (v < lo || v > hi) {
			return fmt.Errorf("%w: %s must be between %v and %v", ErrLimitsInvalid, name, lo, hi)
		}
		return nil
	}
	return errors.Join(
		check("memory_mb", float64(l.MemoryMB), 16, 65536),
		check("cpus", l.CPUs, 0.05, 64),
		check("pids", float64(l.PIDs), 16, 4096),
		check("max_concurrency", float64(l.MaxConcurrency), 1, 1024),
		check("call_timeout_ms", float64(l.CallTimeoutMS), 100, 600000),
		check("idle_timeout_s", float64(l.IdleTimeoutS), 0, 86400),
		check("max_response_mb", float64(l.MaxResponseMB), 1, 64),
	)
}

// WithDefaults 返回把未设置（零值）的项补成 defaults 里对应值之后的上限。
func (l Limits) WithDefaults(defaults Limits) Limits {
	if l.MemoryMB == 0 {
		l.MemoryMB = defaults.MemoryMB
	}
	if l.CPUs == 0 {
		l.CPUs = defaults.CPUs
	}
	if l.PIDs == 0 {
		l.PIDs = defaults.PIDs
	}
	if l.MaxConcurrency == 0 {
		l.MaxConcurrency = defaults.MaxConcurrency
	}
	if l.CallTimeoutMS == 0 {
		l.CallTimeoutMS = defaults.CallTimeoutMS
	}
	if l.IdleTimeoutS == 0 {
		l.IdleTimeoutS = defaults.IdleTimeoutS
	}
	if l.MaxResponseMB == 0 {
		l.MaxResponseMB = defaults.MaxResponseMB
	}
	return l
}

// CallTimeout 单次调用的时长上限；未设置返回 0（取缺省）。
func (l Limits) CallTimeout() time.Duration { return time.Duration(l.CallTimeoutMS) * time.Millisecond }

// ItemMeta plugin_item.meta 的 jsonb 结构：随分组而定的插件元数据。
type ItemMeta struct {
	// Models 仅 cmdb 分组：该采集器写入的资源类型编码（至少一个）。数据面据此决定「本次没采到的
	// 类型也要做消失判定」的范围，与内置提供方的 cmdbcontract.ProviderModels 同义。
	Models []string `json:"models,omitempty"`
}

// 插件目录里的约定文件名：可执行文件 <文件名>，旁边可以有它的清单与签名。
const (
	// ManifestSuffix 清单文件的后缀：<文件名>.manifest.json，内容是 Manifest 的 JSON。
	// 由插件自己生成（用 -plugin-meta 参数执行插件程序即打印，见 kit/plugin.Serve）。
	ManifestSuffix = ".manifest.json"
	// SignatureSuffix 签名文件的后缀：<文件名>.sig，内容是 ed25519 签名的 base64。签名同时覆盖可执行文件
	// 与清单：对象是 plugin.SignedMessage(文件的 SHA-256, 清单的 Canonical())，改动任何一个都验不过。
	SignatureSuffix = ".sig"
	// ManifestMaxBytes 清单的字节上限。
	ManifestMaxBytes = 32 << 10
	// ManifestMaxPlugins 一个插件包里的插件数上限。
	ManifestMaxPlugins = 64
	// ManifestMaxModels 一个插件声明的资源类型数上限。
	ManifestMaxModels = 16
)

// ErrManifestInvalid 清单不合法。
var ErrManifestInvalid = errors.New("pluginhost: invalid manifest")

// Manifest 插件包的自描述（清单）：登记信息的唯一来源。它出现在三处，三处必须一致——
// 插件目录里的清单文件（登记前展示用）、登记表（plugin_bundle / plugin_item）、进程握手时的自报（最终依据）。
type Manifest struct {
	// Bundle 包名。
	Bundle string `json:"bundle"`
	// Group 分组。
	Group string `json:"group"`
	// Version 版本号，1–64 个字符。
	Version string `json:"version"`
	// Plugins 这个包提供的全部插件，至少一个。
	Plugins []ManifestPlugin `json:"plugins"`
}

// ManifestPlugin 清单里的一个插件。
type ManifestPlugin struct {
	// Name 插件名。
	Name string `json:"name"`
	// Title 展示名，可空，至多 64 个字符。
	Title string `json:"title,omitempty"`
	// Models 仅 cmdb 分组：该采集器写入的资源类型编码，至少一个；其余分组必须为空。
	Models []string `json:"models,omitempty"`
}

// DecodeManifest 解码并校验清单（拒绝尾随内容）。不认识的字段忽略而不是拒绝：以后清单加字段时，
// 新插件仍能被旧版本的宿主与控制面读懂；参与核对的只有 Diff 比较的那几项。
func DecodeManifest(raw []byte) (*Manifest, error) {
	if len(raw) > ManifestMaxBytes {
		return nil, fmt.Errorf("%w: larger than %d bytes", ErrManifestInvalid, ManifestMaxBytes)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	var m Manifest
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrManifestInvalid, err)
	}
	if dec.More() {
		return nil, fmt.Errorf("%w: trailing data", ErrManifestInvalid)
	}
	if err := m.Validate(); err != nil {
		return nil, err
	}
	return &m, nil
}

// Validate 校验清单各项。
func (m *Manifest) Validate() error {
	bad := func(format string, args ...any) error {
		return fmt.Errorf("%w: "+format, append([]any{ErrManifestInvalid}, args...)...)
	}
	switch {
	case !NamePattern.MatchString(m.Bundle):
		return bad("bundle name %q", m.Bundle)
	case !ValidGroup(m.Group):
		return bad("unknown group %q", m.Group)
	case m.Version == "" || len(m.Version) > 64 || strings.TrimSpace(m.Version) != m.Version:
		return bad("version must be 1-64 characters without surrounding spaces")
	case len(m.Plugins) == 0 || len(m.Plugins) > ManifestMaxPlugins:
		return bad("must declare 1-%d plugins", ManifestMaxPlugins)
	}
	seen := make(map[string]struct{}, len(m.Plugins))
	for _, p := range m.Plugins {
		if !NamePattern.MatchString(p.Name) {
			return bad("plugin name %q", p.Name)
		}
		if _, dup := seen[p.Name]; dup {
			return bad("duplicate plugin %q", p.Name)
		}
		seen[p.Name] = struct{}{}
		if len(p.Title) > 64 {
			return bad("title of %s is longer than 64 characters", p.Name)
		}
		switch {
		case m.Group != GroupCMDB && len(p.Models) > 0:
			return bad("plugin %s declares models, which only cmdb plugins may", p.Name)
		case m.Group == GroupCMDB && (len(p.Models) == 0 || len(p.Models) > ManifestMaxModels):
			return bad("cmdb plugin %s must declare 1-%d models", p.Name, ManifestMaxModels)
		}
		models := make(map[string]struct{}, len(p.Models))
		for _, code := range p.Models {
			if !NamePattern.MatchString(code) {
				return bad("model code %q of plugin %s", code, p.Name)
			}
			if _, dup := models[code]; dup {
				return bad("duplicate model %q of plugin %s", code, p.Name)
			}
			models[code] = struct{}{}
		}
	}
	return nil
}

// Canonical 返回清单的规范字节：签名覆盖的就是它（与可执行文件的摘要一起，见 kit/plugin.SignedMessage）。
// 只含平台用到的字段（包名、分组、版本、各插件的名称 / 展示名 / 资源类型），插件按名称、资源类型按编码排序，
// 所以同一份清单不论字段顺序、空白、有没有平台不认识的字段，规范字节都相同；
// 登记表里的信息与清单一致时，由登记表重建出来的清单也给出同样的字节。
func (m *Manifest) Canonical() []byte {
	type plugin struct {
		Name   string   `json:"name"`
		Title  string   `json:"title,omitempty"`
		Models []string `json:"models,omitempty"`
	}
	out := struct {
		Bundle  string   `json:"bundle"`
		Group   string   `json:"group"`
		Version string   `json:"version"`
		Plugins []plugin `json:"plugins"`
	}{Bundle: m.Bundle, Group: m.Group, Version: m.Version, Plugins: make([]plugin, 0, len(m.Plugins))}
	for _, p := range m.Plugins {
		models := slices.Clone(p.Models)
		slices.Sort(models)
		out.Plugins = append(out.Plugins, plugin{Name: p.Name, Title: p.Title, Models: models})
	}
	slices.SortFunc(out.Plugins, func(a, b plugin) int { return strings.Compare(a.Name, b.Name) })
	raw, err := json.Marshal(out)
	if err != nil {
		panic("pluginhost/contract: marshal canonical manifest: " + err.Error()) // 只有字符串字段，不会失败
	}
	return raw
}

// Diff 报告 m 与 other 在「规格」上的第一处不同（包名、分组、版本、插件名集合、各插件的资源类型集合），
// 相同返回空串。展示名不算规格。两边都不要求有序。
func (m *Manifest) Diff(other *Manifest) string {
	switch {
	case m.Bundle != other.Bundle:
		return fmt.Sprintf("bundle name: %q vs %q", m.Bundle, other.Bundle)
	case m.Group != other.Group:
		return fmt.Sprintf("group: %q vs %q", m.Group, other.Group)
	case m.Version != other.Version:
		return fmt.Sprintf("version: %q vs %q", m.Version, other.Version)
	}
	index := func(x *Manifest) (map[string][]string, []string) {
		out, names := make(map[string][]string, len(x.Plugins)), make([]string, 0, len(x.Plugins))
		for _, p := range x.Plugins {
			models := slices.Clone(p.Models)
			slices.Sort(models)
			out[p.Name] = models
			names = append(names, p.Name)
		}
		slices.Sort(names)
		return out, names
	}
	mine, mineNames := index(m)
	theirs, theirNames := index(other)
	if !slices.Equal(mineNames, theirNames) {
		return fmt.Sprintf("plugins: %v vs %v", mineNames, theirNames)
	}
	for _, name := range mineNames {
		if !slices.Equal(mine[name], theirs[name]) {
			return fmt.Sprintf("models of %s: %v vs %v", name, mine[name], theirs[name])
		}
	}
	return ""
}
