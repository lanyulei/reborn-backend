package plugin

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// Limits 一个插件包进程的资源上限。零值字段取缺省值。
type Limits struct {
	// MemoryBytes 内存上限，缺省 256MiB。超限的进程被杀死并计为一次崩溃。
	MemoryBytes int64
	// CPUs 可用的 CPU 核数（可为小数），缺省 1。
	CPUs float64
	// PIDs 进程与线程总数上限，缺省 128。只在 IsolationCgroup 下生效。
	PIDs int
}

// Spec 一个插件包：一个可执行文件，承载一个或多个插件，对应至多一个进程。
type Spec struct {
	// Name 包名，管理器内唯一。
	Name string
	// Version 版本号，只用于展示与日志。
	Version string
	// Path 可执行文件路径。Load 时复制进管理器的私有目录，之后原文件可以改动或删除。
	Path string
	// SHA256 可执行文件内容的 SHA-256（十六进制），必填；不符则拒绝加载。
	SHA256 string
	// Signature 对 SignedMessage(摘要, SignedContext) 的 ed25519 签名。管理器配置了 TrustedKeys 时必填。
	Signature []byte
	// SignedContext 与可执行文件一起被签名的附加内容（例如插件的清单）：签名因此同时保证这份内容没有被改动。
	// 为空时签名只覆盖可执行文件的摘要。
	SignedContext []byte
	// Plugins 这个包提供的插件名，至少一个，管理器内全局唯一。进程握手时报告的插件必须包含这里的每一个。
	Plugins []string
	// Env 额外传给插件进程的环境变量（"K=V"）。插件进程不继承宿主的环境变量。
	Env []string
	// Limits 资源上限。
	Limits Limits
	// MaxConcurrency 同时在途的调用数上限，缺省 16；超出的调用排队到其 ctx 结束。
	MaxConcurrency int
	// CallTimeout 单次调用的时长上限，缺省 10s。调用方的 ctx 更短时以它为准。
	CallTimeout time.Duration
	// StartTimeout 从拉起进程到握手完成的时长上限，缺省 10s。
	StartTimeout time.Duration
	// IdleTimeout 没有调用多久之后停掉进程；0 表示不因空闲而停。
	IdleTimeout time.Duration
	// Probe 为 true 时 Load 立即拉起进程并完成握手（含 Verify），成功才生效；失败则 Load 返回错误，
	// 不留下任何改动（已有的版本原样保留）。原本没有进程在跑的包，预检用的进程握手后即停掉。
	// 为 false 时新包与未运行的包只做准入，握手推迟到首次调用。
	Probe bool
	// Verify 非 nil 时在每次进程握手后调用，核对插件自报的内容；返回错误即握手失败（进程被杀掉，
	// 按启动失败处理）。必须很快返回且可并发调用。
	Verify func(Handshake) error
	// MaxRequestBytes / MaxResponseBytes 请求 / 响应体的字节上限，缺省各 4MiB。
	MaxRequestBytes  int64
	MaxResponseBytes int64
}

// Isolation 资源隔离的强度，见包注释。
type Isolation string

const (
	// IsolationCgroup 每个进程一个 cgroup v2 子组，由内核强制。
	IsolationCgroup Isolation = "cgroup"
	// IsolationWatchdog 周期采样、超限即杀，加上运行时环境变量的软约束。
	IsolationWatchdog Isolation = "watchdog"
)

// Options 管理器的配置。
type Options struct {
	// Dir 管理器独占的工作目录（必填）：存放校验过的可执行文件副本与各进程的运行目录。
	// 启动时清空其中的内容。路径要短：unix socket 路径有长度上限。
	Dir string
	// Logger 日志；nil 取 slog.Default()。插件进程的标准输出与标准错误也写到这里。
	Logger *slog.Logger
	// TrustedKeys 受信的 ed25519 公钥。非空时每个 Spec 都必须带有其中某一把公钥能验过的签名。
	TrustedKeys []ed25519.PublicKey
	// MaxProcesses 同时存活的插件进程数上限，缺省 32。满了先停掉空闲最久的；都在忙则调用失败（ErrUnavailable）。
	MaxProcesses int
	// CgroupParent 已委派给本进程的 cgroup v2 目录（仅 Linux），需启用 memory、cpu、pids 控制器。
	// 管理器在其下为每个插件进程建子组，启动时清理其中遗留的子组。空表示不用 cgroup。
	CgroupParent string
	// RequireCgroup 为 true 时，cgroup 不可用则 NewManager 失败，而不是降级为 IsolationWatchdog。
	RequireCgroup bool
	// SampleInterval 看门狗的采样周期（内存检查、空闲回收），缺省 500ms。
	SampleInterval time.Duration
}

const (
	defaultMemory         = 256 << 20
	defaultPIDs           = 128
	defaultConcurrency    = 16
	defaultCallTimeout    = 10 * time.Second
	defaultStartTimeout   = 10 * time.Second
	defaultMaxProcesses   = 32
	defaultSampleInterval = 500 * time.Millisecond
)

// normalize 校验并补齐缺省值，返回一份不与调用方共享切片的副本。
func (s Spec) normalize() (Spec, error) {
	if !namePattern.MatchString(s.Name) {
		return s, fmt.Errorf("plugin: invalid bundle name %q", s.Name)
	}
	if s.Path == "" {
		return s, errors.New("plugin: spec path is required")
	}
	if d, err := hex.DecodeString(s.SHA256); err != nil || len(d) != sha256.Size {
		return s, errors.New("plugin: spec sha256 must be 64 hex characters")
	}
	s.SHA256 = strings.ToLower(s.SHA256)
	if len(s.Plugins) == 0 {
		return s, errors.New("plugin: spec declares no plugins")
	}
	s.Plugins = slices.Clone(s.Plugins)
	slices.Sort(s.Plugins)
	for i, p := range s.Plugins {
		if !namePattern.MatchString(p) {
			return s, fmt.Errorf("plugin: invalid plugin name %q", p)
		}
		if i > 0 && s.Plugins[i-1] == p {
			return s, fmt.Errorf("plugin: duplicate plugin name %q", p)
		}
	}
	s.Env = slices.Clone(s.Env)
	for _, kv := range s.Env {
		k, _, ok := strings.Cut(kv, "=")
		if !ok || k == "" || strings.HasPrefix(k, envPrefix) || k == "GOMAXPROCS" || k == "GOMEMLIMIT" {
			return s, fmt.Errorf("plugin: env entry %q is malformed or reserved", k)
		}
	}
	s.Signature = slices.Clone(s.Signature)
	s.SignedContext = slices.Clone(s.SignedContext)
	if s.Limits.MemoryBytes <= 0 {
		s.Limits.MemoryBytes = defaultMemory
	}
	if s.Limits.CPUs <= 0 {
		s.Limits.CPUs = 1
	}
	if s.Limits.PIDs <= 0 {
		s.Limits.PIDs = defaultPIDs
	}
	if s.MaxConcurrency <= 0 {
		s.MaxConcurrency = defaultConcurrency
	}
	if s.CallTimeout <= 0 {
		s.CallTimeout = defaultCallTimeout
	}
	if s.StartTimeout <= 0 {
		s.StartTimeout = defaultStartTimeout
	}
	if s.MaxRequestBytes <= 0 {
		s.MaxRequestBytes = defaultMaxMessage
	}
	if s.MaxResponseBytes <= 0 {
		s.MaxResponseBytes = defaultMaxMessage
	}
	return s, nil
}

// install 把 spec 的可执行文件复制进 binDir 并核对摘要与签名，返回副本路径。之后只执行副本：
// 校验与执行针对的是同一份内容，原文件在校验之后被替换也无妨。
func install(binDir string, spec Spec, trusted []ed25519.PublicKey) (string, error) {
	src, err := os.Open(spec.Path)
	if err != nil {
		return "", fmt.Errorf("plugin: open binary: %w", err)
	}
	defer func() { _ = src.Close() }()
	tmp, err := os.CreateTemp(binDir, "incoming-")
	if err != nil {
		return "", fmt.Errorf("plugin: stage binary: %w", err)
	}
	keep := false
	defer func() {
		_ = tmp.Close()
		if !keep {
			_ = os.Remove(tmp.Name())
		}
	}()
	h := sha256.New()
	if _, err := io.Copy(io.MultiWriter(tmp, h), src); err != nil {
		return "", fmt.Errorf("plugin: stage binary: %w", err)
	}
	digest := h.Sum(nil)
	if hex.EncodeToString(digest) != spec.SHA256 {
		return "", fmt.Errorf("plugin: %s: sha256 mismatch", spec.Name)
	}
	message := SignedMessage(digest, spec.SignedContext)
	if len(trusted) > 0 && !slices.ContainsFunc(trusted, func(k ed25519.PublicKey) bool {
		return len(k) == ed25519.PublicKeySize && ed25519.Verify(k, message, spec.Signature)
	}) {
		return "", fmt.Errorf("plugin: %s: signature not verified by any trusted key", spec.Name)
	}
	if err := tmp.Chmod(0o500); err != nil {
		return "", fmt.Errorf("plugin: stage binary: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return "", fmt.Errorf("plugin: stage binary: %w", err)
	}
	// 文件名带包名与摘要：同一个包换版本时新旧副本并存，直到旧进程退出。
	dst := filepath.Join(binDir, spec.Name+"-"+spec.SHA256[:16])
	if err := os.Rename(tmp.Name(), dst); err != nil {
		return "", fmt.Errorf("plugin: stage binary: %w", err)
	}
	keep = true
	return dst, nil
}

// signedContextDomain 带附加内容的签名的域分隔前缀：这样的签名不会与「只签摘要」的签名互相通用。
const signedContextDomain = "reborn-plugin-signature-v2\x00"

// SignedMessage 返回签名实际覆盖的字节：digest 是可执行文件的 SHA-256（32 字节），context 是与它一起被签名的
// 附加内容。context 为空时就是 digest 本身；否则是 SHA-256(域前缀 ‖ digest ‖ SHA-256(context))。
// 签名的一方（发布工具）与验证的一方（管理器、宿主的扫描）都用它，保证算法一致。
func SignedMessage(digest, context []byte) []byte {
	if len(context) == 0 {
		return digest
	}
	inner := sha256.Sum256(context)
	h := sha256.New()
	h.Write([]byte(signedContextDomain))
	h.Write(digest)
	h.Write(inner[:])
	return h.Sum(nil)
}
