// Package runner 实现资源编排的执行节点：向引擎心跳、领取运行，在一次性的沙箱里调用执行器（OpenTofu）
// 做核对 / 计划 / 执行 / 状态同步，把日志（凭据已掩码）、资源级进度事件与结果上报给引擎。
//
// 执行节点不连接数据库、不持有主密钥；它与引擎之间只有 kit/provisioncontract 定义的 HTTP 协议。
// 与作业 / 持续交付的节点刻意分开（仓库 §4.5「可复用骨架，不能复用节点」）：这里的任务持有云写凭据与状态，
// 失联后绝不重派。结构上照着 job/internal/runner，协议、任务结构与失败语义各写各的。
//
// 安全模型：
//   - 执行器跑在沙箱里：缺省是按摘要固定镜像的一次性容器；直接以子进程运行要显式打开 AllowNoContainer（仅限开发）。
//   - 执行器的环境从零构造，不继承节点进程的环境（其中有接入令牌）。云凭据只经环境变量传入：容器方式下取值只在
//     容器运行时客户端进程的环境里，不进命令行、不落盘。
//   - 状态后端指向本机的转发口（每个运行一个，地址带 128 位随机路径）：执行器的配置里不出现接入令牌、领取令牌
//     与围栏令牌。读不到状态绝不当作空——只有引擎明确答复「从未写过」才告诉执行器没有状态。
//   - 输出在进入缓冲之前掩码；变更集里敏感标记的值、键名像凭据的值、任务里的凭据明文一律打码。
//
// 可靠性：
//   - 运行一旦开始就没有普通的取消。只在四种情况下向执行器发中断：引擎要求紧急停止、租约或围栏失效（409）、
//     距上次成功续租已过租约的 3/4（本机单调时钟计时）、超过运行时限。中断后等 StopGrace 让执行器收尾并写完状态，
//     到了才强制结束。
//   - 状态写不进引擎时，最终状态取自工作目录或转发口，上传为「未采纳状态」；上传也失败就挪进隔离目录。
//     最终状态绝不悄悄删除。
//   - 节点停止走排空：不再领取，等在途运行自行结束至多 DrainTimeout，之后才中断。
//
// 执行器相关的知识（命令行、JSON 格式、退出码、文件名）只在 tofu.go 一个文件里；其余部分只认契约里的结构。
package runner

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// 缺省值。
const (
	defaultCapacity          = 2
	defaultPollInterval      = 2 * time.Second
	defaultHeartbeatInterval = 10 * time.Second
	// defaultStopGrace 与引擎的 engine.stop_grace 缺省值一致（引擎的不得小于节点的）。
	defaultStopGrace = 5 * time.Minute
	// defaultDrainTimeout 按运行的最长时限取（设计文档 7.10：不为了升级中断执行中的运行）。
	defaultDrainTimeout     = 2 * time.Hour
	defaultExecutor         = "tofu"
	defaultContainerRuntime = "docker"
	defaultContainerNetwork = "bridge"
	defaultContainerMemory  = "2g"
	defaultContainerPids    = 512
	// devVersion 没有版本信息时上报的版本。
	devVersion = "dev"
)

// Config 执行节点的运行参数。零值字段取注明的缺省值；New 负责补缺省值并校验。
type Config struct {
	// EngineURL 引擎的执行节点协议地址（http / https）。必填。
	EngineURL string
	// Token 接入令牌（<节点 ID>.<密钥>）。必填。
	Token string
	// Capacity 可同时执行的运行数。缺省 2。
	Capacity int
	// WorkDir 工作目录：每次运行在其下建一个私有子目录，结束即删；隔离目录 quarantine 也在其下。必填。
	// 一个工作目录只能由一个节点进程使用。
	WorkDir string

	// ExecutorPath 执行器可执行文件：子进程方式下是本机路径或 PATH 里的名字，容器方式下是镜像里的路径。缺省 tofu。
	ExecutorPath string
	// ProviderMirror 执行器眼里的 provider 文件系统镜像目录（容器方式下是镜像里的路径）。设置后只从它安装
	// provider，不访问外网；留空 = 不写安装配置（只有内置 provider 可用，或由镜像自己的配置决定）。
	ProviderMirror string

	// AllowNoContainer 危险开关（仅限开发，缺省 false）：为 true 时不用容器，直接以子进程运行执行器——
	// 模板代码与 provider 以节点的系统用户身份运行，没有任何隔离。
	AllowNoContainer bool
	// ContainerRuntime 容器运行时的可执行文件（docker / podman / nerdctl）。缺省 docker。
	ContainerRuntime string
	// ContainerImage 执行镜像，必须按摘要固定（含 @sha256:）。容器方式必填。
	ContainerImage string
	// ContainerNetwork 容器的网络（--network）。缺省 bridge。须能访问云接口与 ProxyAdvertise。
	ContainerNetwork string
	// ContainerMemory 容器的内存上限（--memory）。缺省 2g。
	ContainerMemory string
	// ContainerPidsLimit 容器的进程数上限（--pids-limit）。缺省 512。
	ContainerPidsLimit int
	// ProxyListen 容器方式下状态转发口监听的本机 IP（如容器网桥的网关地址）；端口每个运行随机取。容器方式必填。
	// 子进程方式固定监听 127.0.0.1。
	ProxyListen string
	// ProxyAdvertise 容器里访问状态转发口用的主机名或 IP。缺省等于 ProxyListen；ProxyListen 是 0.0.0.0 / ::
	// 时必填。
	ProxyAdvertise string

	// CAFile 校验引擎 TLS 证书的 CA 文件（PEM）；留空用系统根证书。
	CAFile string
	// InsecureSkipVerify 跳过引擎 TLS 证书校验（仅限开发）。
	InsecureSkipVerify bool

	// PollInterval 没有任务时的领取轮询周期。缺省 2s。
	PollInterval time.Duration
	// HeartbeatInterval 心跳周期。缺省 10s。
	HeartbeatInterval time.Duration
	// StopGrace 向执行器发中断之后等它收尾（做完手头的资源、写完状态）的宽限期，到了才强制结束。缺省 5min。
	// 引擎的 engine.stop_grace 不得小于它。
	StopGrace time.Duration
	// DrainTimeout 节点停止时等在途运行自行结束的时长，之后才中断它们。缺省 2h。
	DrainTimeout time.Duration

	// Hostname 随心跳上报的主机名。缺省取系统主机名。
	Hostname string
}

// tuning 不对外的节奏参数（测试调小）。
type tuning struct {
	// finalizeSlack 中断在途运行、等完 StopGrace 之后再等它们收尾（交日志、报结束、上传未采纳状态）的时长；之后硬停止。
	finalizeSlack time.Duration
	// flushTimeout 运行结束后等日志与事件被引擎确认的时长上限。
	flushTimeout time.Duration
	// finishTimeout 结束请求的重试时长上限。
	finishTimeout time.Duration
	// pendingTimeout 未采纳状态上传的重试时长上限，之后挪进隔离目录。
	pendingTimeout time.Duration
	// retryBase / retryMax 重试退避的起点与上限。
	retryBase, retryMax time.Duration
	// stateAttempts 状态写入转发给引擎的尝试次数（执行器自己另有重试）。
	stateAttempts int
	// interruptRetry 容器尚未建好时重发中断的间隔。
	interruptRetry time.Duration
}

func defaultTuning() tuning {
	return tuning{
		finalizeSlack:  time.Minute,
		flushTimeout:   2 * time.Minute,
		finishTimeout:  10 * time.Minute,
		pendingTimeout: 5 * time.Minute,
		retryBase:      time.Second,
		retryMax:       15 * time.Second,
		stateAttempts:  3,
		interruptRetry: time.Second,
	}
}

// stopSlack 停机总时限在节点自己的停机编排之外的余量。
const stopSlack = 15 * time.Second

// StopTimeout 节点所在进程的停机总时限 = DrainTimeout + StopGrace + 收尾时长 + 余量：装配层据此设置进程的
// 停机时限（kit/bootstrap.Plan.StopTimeout），同进程的其它 Server 才不会先于节点关闭。Runner.Stop 的每一段都
// 自己计时，不看上层 ctx。
func (c Config) StopTimeout() time.Duration {
	n := c
	n.applyDefaults()
	return n.DrainTimeout + n.StopGrace + defaultTuning().finalizeSlack + stopSlack
}

func (c *Config) applyDefaults() {
	c.EngineURL = strings.TrimRight(strings.TrimSpace(c.EngineURL), "/")
	c.Token = strings.TrimSpace(c.Token)
	c.WorkDir = strings.TrimSpace(c.WorkDir)
	if c.Capacity <= 0 {
		c.Capacity = defaultCapacity
	}
	c.ExecutorPath = strOr(c.ExecutorPath, defaultExecutor)
	c.ProviderMirror = strings.TrimSpace(c.ProviderMirror)
	c.ContainerRuntime = strOr(c.ContainerRuntime, defaultContainerRuntime)
	c.ContainerImage = strings.TrimSpace(c.ContainerImage)
	c.ContainerNetwork = strOr(c.ContainerNetwork, defaultContainerNetwork)
	c.ContainerMemory = strOr(c.ContainerMemory, defaultContainerMemory)
	if c.ContainerPidsLimit <= 0 {
		c.ContainerPidsLimit = defaultContainerPids
	}
	c.ProxyListen = strings.TrimSpace(c.ProxyListen)
	c.ProxyAdvertise = strOr(c.ProxyAdvertise, c.ProxyListen)
	c.CAFile = strings.TrimSpace(c.CAFile)
	c.PollInterval = durOr(c.PollInterval, defaultPollInterval)
	c.HeartbeatInterval = durOr(c.HeartbeatInterval, defaultHeartbeatInterval)
	c.StopGrace = durOr(c.StopGrace, defaultStopGrace)
	c.DrainTimeout = durOr(c.DrainTimeout, defaultDrainTimeout)
	if c.Hostname = strings.TrimSpace(c.Hostname); c.Hostname == "" {
		c.Hostname, _ = os.Hostname() // 取不到就空着上报：主机名只用于展示
	}
}

func strOr(v, def string) string {
	if v = strings.TrimSpace(v); v == "" {
		return def
	}
	return v
}

func durOr(d, def time.Duration) time.Duration {
	if d <= 0 {
		return def
	}
	return d
}

// plaintextEngine 引擎地址是否是发往非本机的明文 http（配置已通过 validate）。
func (c *Config) plaintextEngine() bool {
	u, err := url.Parse(c.EngineURL)
	if err != nil || u.Scheme != "http" {
		return false
	}
	host := u.Hostname()
	if host == "localhost" {
		return false
	}
	ip := net.ParseIP(host)
	return ip == nil || !ip.IsLoopback()
}

// validate 校验已补缺省值的配置；错误信息不含接入令牌。
func (c *Config) validate() error {
	u, err := url.Parse(c.EngineURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("runner: engine url must be an http(s) URL like https://provision-engine.internal:8101")
	}
	if _, _, ok := provisioncontract.ParseRunnerToken(c.Token); !ok {
		return errors.New("runner: token is missing or malformed (expected <runner id>.<secret>)")
	}
	if c.WorkDir == "" {
		return errors.New("runner: work dir is required")
	}
	if c.WorkDir, err = filepath.Abs(c.WorkDir); err != nil {
		return fmt.Errorf("runner: resolve work dir: %w", err)
	}
	// 工作目录会进容器运行时的挂载参数（冒号、逗号是分隔符）与执行器的配置文件。
	if strings.ContainsAny(c.WorkDir, " \t\r\n\"'\\:,$%") {
		return errors.New("runner: work dir must not contain whitespace, quotes, backslashes, colons, commas, $ or %")
	}
	if c.ProviderMirror != "" && (!filepath.IsAbs(c.ProviderMirror) || strings.ContainsAny(c.ProviderMirror, "\r\n\"\\$%")) {
		return errors.New("runner: provider mirror must be an absolute path without quotes, backslashes, $ or %")
	}
	if c.AllowNoContainer {
		if _, err := exec.LookPath(c.ExecutorPath); err != nil {
			return fmt.Errorf("runner: executor %q not found: %w", c.ExecutorPath, err)
		}
		return nil
	}
	return c.validateContainer()
}

// validateContainer 容器方式的校验。
func (c *Config) validateContainer() error {
	if !pinnedImage(c.ContainerImage) {
		return errors.New("runner: container image must be pinned by digest (name@sha256:<64 hex>); " +
			"set allow_no_container only on a development machine without a container runtime")
	}
	if _, err := exec.LookPath(c.ContainerRuntime); err != nil {
		return fmt.Errorf("runner: container runtime %q not found: %w", c.ContainerRuntime, err)
	}
	ip := net.ParseIP(c.ProxyListen)
	if ip == nil {
		return errors.New("runner: proxy listen must be an IP address of this host that containers can reach (e.g. the bridge gateway)")
	}
	if ip.IsUnspecified() && c.ProxyAdvertise == c.ProxyListen {
		return errors.New("runner: proxy advertise is required when proxy listen is an unspecified address")
	}
	if strings.ContainsAny(c.ProxyAdvertise, " \t\r\n\"\\/@?#$%") {
		return errors.New("runner: proxy advertise must be a bare host name or IP address")
	}
	for name, v := range map[string]string{"container network": c.ContainerNetwork, "container memory": c.ContainerMemory, "executor path": c.ExecutorPath} {
		if strings.HasPrefix(v, "-") || strings.ContainsAny(v, " \t\r\n") {
			return fmt.Errorf("runner: %s must not start with '-' or contain whitespace", name)
		}
	}
	return nil
}

// pinnedImage 报告镜像引用是否按摘要固定：以 @sha256:<64 位十六进制> 结尾。
func pinnedImage(ref string) bool {
	name, digest, ok := strings.Cut(ref, "@sha256:")
	if !ok || name == "" || strings.HasPrefix(name, "-") || strings.ContainsAny(name, " \t\r\n") || len(digest) != 64 {
		return false
	}
	for _, c := range digest {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// StopTimeout 按配置算节点的停机总时限（缺省值补齐后的 Config.StopTimeout）；不校验配置。
func StopTimeout(cfg Config) time.Duration {
	cfg.applyDefaults()
	return cfg.StopTimeout()
}
