// Package runner 实现持续交付的执行节点：向引擎心跳、领取作业，在私有工作区里检出代码，并用 docker 执行器
// 顺序运行作业的步骤容器（每步一个容器、共享同一个工作区卷与作业私有网络），把输出（凭据已掩码）分块上报，
// 结束时上报步骤终态、输出与报告摘要。
//
// 执行节点不连接数据库、不持有主密钥，可以部署在隔离的网络区域；它与引擎之间只有 kit/cicdcontract 定义的 HTTP 协议。
//
// 安全模型：
//   - 任务里的凭据明文只在内存与容器环境变量之间传递，不落盘（脚本文件不含凭据）；输出在进入缓冲之前掩码；
//   - 步骤容器：--cap-drop ALL、--security-opt no-new-privileges、只挂工作区、不挂 docker socket、作业私有网络；
//   - 子进程的环境从零构造，不继承节点进程的环境（其中有接入令牌）。
//
// 可靠性：作业一旦开始就不因引擎不可达而放弃——日志块留在有界缓冲里，从引擎确认的序号之后重传；只有引擎明确答复
// 租约失效（409）才终止并丢弃作业。
//
// 日志约定（kit/cicdcontract 的 Log*）：每行以 UTC 时间戳开头（掩码之后加，容器输出跨块切开的行只加一次）；检出、
// 拉取镜像、启动服务、恢复 / 保存缓存等冗长阶段包在 ::group:: / ::endgroup:: 折叠段里，步骤输出本身不折叠。
//
// 依赖缓存（builtin/cache）：步骤时按键向引擎取归档解到工作树；未命中的键在全部步骤成功后打包（在工作区之外暂存）
// 上传。取不到、超配额等都是软失败，只记日志不让步骤失败。
package runner

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/cicd/internal/conf"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"

	"google.golang.org/protobuf/types/known/durationpb"
)

// conf.proto 注明的缺省值。
const (
	defaultCapacity          = 2
	defaultPollInterval      = 2 * time.Second
	defaultHeartbeatInterval = 10 * time.Second
	defaultCancelGrace       = 30 * time.Second
	defaultDrainTimeout      = 10 * time.Minute
	defaultFinalizeSlack     = 30 * time.Second
	stopSlack                = 15 * time.Second
	defaultImage             = "alpine:3.20"
	defaultGitImage          = "alpine/git:2.47.2"
	defaultHelperImage       = "busybox:1.37"
	defaultReportEvery       = 3 * time.Second
	defaultDebugRetention    = cc.DebugRetention
	// claimWaitSeconds 领取时愿意等待的长轮询秒数。
	claimWaitSeconds = cc.MaxClaimWaitSeconds
)

// AgentVersion 节点程序版本（main.Version），随心跳上报。
type AgentVersion string

// Config 执行节点的运行参数（已补缺省值并校验）。
type Config struct {
	EngineURL          string
	Token              string
	RunnerID           string // 由接入令牌解出：容器 / 网络打标签用，重启清理只认本节点的
	Capacity           int
	WorkDir            string
	Docker             string
	Git                string
	Labels             []string
	CAFile             string
	InsecureSkipVerify bool
	PollInterval       time.Duration
	HeartbeatInterval  time.Duration
	CancelGrace        time.Duration
	DrainTimeout       time.Duration
	DefaultImage       string
	PrivilegedBuild    bool
	NetworkMode        string
	// PullPolicy always | if-not-present。
	PullPolicy string
	// DebugRetention 失败作业（docker 执行器）的工作区保留多久供调试终端使用；0 = 不保留。
	DebugRetention time.Duration
	// Executor docker | kubernetes；Kube 为 kubernetes 执行器的参数（Executor 为 docker 时为 nil）。
	Executor      string
	Kube          *KubeConfig
	Version       string
	Hostname      string
	reportEvery   time.Duration
	finalizeSlack time.Duration
}

// KubeConfig kubernetes 执行器参数（conf.Runner.Kubernetes，已补缺省值）。
type KubeConfig struct {
	Namespace        string
	Kubeconfig       string
	ServiceAccount   string
	ImagePullSecrets []string
	NodeSelector     map[string]string
	GitImage         string
	HelperImage      string
}

// dnsLabelPattern 命名空间 / Secret 名等 DNS 标签。
var dnsLabelPattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

// newKubeConfig 读 kubernetes 执行器参数并校验。
func newKubeConfig(c *conf.Runner_Kubernetes) (*KubeConfig, error) {
	k := &KubeConfig{
		Namespace: strings.TrimSpace(c.GetNamespace()), Kubeconfig: strings.TrimSpace(c.GetKubeconfig()), ServiceAccount: strings.TrimSpace(c.GetServiceAccount()),
		GitImage: str(c.GetGitImage(), defaultGitImage), HelperImage: str(c.GetHelperImage(), defaultHelperImage), NodeSelector: map[string]string{},
	}
	if k.Namespace != "" && !dnsLabelPattern.MatchString(k.Namespace) {
		return nil, errors.New("runner.kubernetes.namespace must be a DNS label")
	}
	if k.ServiceAccount != "" && !dnsLabelPattern.MatchString(k.ServiceAccount) {
		return nil, errors.New("runner.kubernetes.service_account must be a DNS label")
	}
	for _, s := range c.GetImagePullSecrets() {
		if s = strings.TrimSpace(s); s != "" {
			if !dnsLabelPattern.MatchString(s) {
				return nil, fmt.Errorf("runner.kubernetes.image_pull_secrets: %q is not a DNS label", s)
			}
			k.ImagePullSecrets = append(k.ImagePullSecrets, s)
		}
	}
	for key, v := range c.GetNodeSelector() {
		if key = strings.TrimSpace(key); key == "" {
			return nil, errors.New("runner.kubernetes.node_selector has an empty key")
		}
		k.NodeSelector[key] = strings.TrimSpace(v)
	}
	if !cc.ValidImage(k.GitImage) || !cc.ValidImage(k.HelperImage) {
		return nil, errors.New("runner.kubernetes.git_image / helper_image must be valid image references")
	}
	return k, nil
}

func dur(d *durationpb.Duration, def time.Duration) time.Duration {
	if d == nil || d.AsDuration() <= 0 {
		return def
	}
	return d.AsDuration()
}

func str(v, def string) string {
	if v = strings.TrimSpace(v); v == "" {
		return def
	}
	return v
}

const devVersion = "dev"

func buildVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok || info.Main.Version == "" || info.Main.Version == "(devel)" {
		return devVersion
	}
	return info.Main.Version
}

// NewConfig 由配置构造并校验；错误信息不含接入令牌。
func NewConfig(c *conf.Runner, version AgentVersion) (*Config, error) {
	cfg := &Config{
		EngineURL:          strings.TrimRight(strings.TrimSpace(c.GetEngineUrl()), "/"),
		Token:              strings.TrimSpace(c.GetToken()),
		Capacity:           int(c.GetCapacity()),
		WorkDir:            strings.TrimSpace(c.GetWorkDir()),
		Docker:             str(c.GetDocker(), "docker"),
		Git:                str(c.GetGit(), "git"),
		CAFile:             strings.TrimSpace(c.GetCaFile()),
		InsecureSkipVerify: c.GetInsecureSkipVerify(),
		PollInterval:       dur(c.GetPollInterval(), defaultPollInterval),
		HeartbeatInterval:  dur(c.GetHeartbeatInterval(), defaultHeartbeatInterval),
		CancelGrace:        dur(c.GetCancelGrace(), defaultCancelGrace),
		DrainTimeout:       dur(c.GetDrainTimeout(), defaultDrainTimeout),
		DefaultImage:       str(c.GetDefaultImage(), defaultImage),
		PrivilegedBuild:    c.GetAllowPrivilegedBuild(),
		NetworkMode:        str(c.GetNetworkMode(), "bridge"),
		PullPolicy:         str(c.GetPullPolicy(), "always"),
		Executor:           str(c.GetExecutor(), cc.ExecutorNameDocker),
		DebugRetention:     defaultDebugRetention,
		Version:            string(version),
		reportEvery:        defaultReportEvery,
		finalizeSlack:      defaultFinalizeSlack,
	}
	for _, l := range c.GetLabels() {
		if l = strings.TrimSpace(l); l != "" {
			cfg.Labels = append(cfg.Labels, l)
		}
	}
	// 未配置取缺省；显式写 0（或负数）= 关闭保留。
	if c.DebugRetention != nil {
		cfg.DebugRetention = max(c.GetDebugRetention().AsDuration(), 0)
	}
	switch cfg.Executor {
	case cc.ExecutorNameDocker:
	case cc.ExecutorNameKubernetes:
		k, err := newKubeConfig(c.GetKubernetes())
		if err != nil {
			return nil, err
		}
		cfg.Kube = k
	default:
		return nil, errors.New("runner.executor must be docker or kubernetes")
	}
	if len(cfg.Labels) == 0 {
		cfg.Labels = []string{cfg.Executor}
	}
	if cfg.Capacity <= 0 {
		cfg.Capacity = defaultCapacity
	}
	if cfg.Version == "" {
		cfg.Version = buildVersion()
	}
	cfg.Hostname, _ = os.Hostname()
	if cfg.NetworkMode != "bridge" && cfg.NetworkMode != "host" {
		return nil, errors.New("runner.network_mode must be bridge or host")
	}
	if cfg.PullPolicy != "always" && cfg.PullPolicy != "if-not-present" {
		return nil, errors.New("runner.pull_policy must be always or if-not-present")
	}
	u, err := url.Parse(cfg.EngineURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("runner.engine_url must be an http(s) URL like https://cicd-engine.internal:8081")
	}
	runnerID, _, ok := cc.ParseRunnerToken(cfg.Token)
	if !ok {
		return nil, errors.New("runner.token is missing or malformed (export REBORN_CICD_RUNNER_TOKEN=<runner id>.<secret>)")
	}
	cfg.RunnerID = runnerID
	if cfg.WorkDir == "" {
		return nil, errors.New("runner.work_dir is required")
	}
	if cfg.WorkDir, err = filepath.Abs(cfg.WorkDir); err != nil {
		return nil, fmt.Errorf("resolve runner.work_dir: %w", err)
	}
	if strings.ContainsAny(cfg.WorkDir, " \t\r\n\"'\\:,") {
		return nil, errors.New("runner.work_dir must not contain whitespace, quotes, backslashes, colons or commas (it is passed to docker -v)")
	}
	return cfg, nil
}

// StopTimeout 进程的停机总时限 = drain_timeout + cancel_grace + 收尾 + 余量。
func (c *Config) StopTimeout() time.Duration {
	return c.DrainTimeout + c.CancelGrace + c.finalizeSlack + stopSlack
}
