package biz

import (
	"context"
	"errors"
	"net/url"
	"regexp"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	kc "github.com/lanyulei/reborn/backend/kit/k8scontract"
)

// 集群终端：在集群列表上打开一个带 kubectl 的终端。数据面在目标集群里临时起一个工具容器组并进入；容器里的
// kubectl 用「会话令牌」访问本服务的集群代理入口（与限时 kubeconfig 同一条路径），所以每条命令都按发起人
// 当时的角色判定、照常审计，需审批的集群上照常拒绝变更。
//
// 会话令牌与限时 kubeconfig 的令牌同表（kind = 2），区别只在生命周期：它只在对应的终端会话进行期间有效
// （校验时按会话记录判定，见 data 层的 Lookup），不计入每用户的令牌数上限，不出现在令牌列表里。

const (
	maxShellImageLen     = 255
	maxShellServerURLLen = 512
)

// shellImagePattern 镜像引用：仓库地址[:端口]/路径[:标签][@摘要]。只做字符层面的约束——它会原样进入集群里的
// Pod 清单，真正能不能拉到由集群说了算。
var shellImagePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._/:@-]*$`)

// shellPullSecretPattern Secret 名称（DNS 子域名）。
var shellPullSecretPattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9.-]{0,251}[a-z0-9])?$`)

// normalizeShell 规整并校验集群上的终端设置。三项都可空。
func (in *ClusterInput) normalizeShell() error {
	in.ShellImage = strings.TrimSpace(in.ShellImage)
	in.ShellPullSecret = strings.TrimSpace(in.ShellPullSecret)
	in.ShellServerURL = strings.TrimRight(strings.TrimSpace(in.ShellServerURL), "/")
	if in.ShellImage != "" && (len(in.ShellImage) > maxShellImageLen || !shellImagePattern.MatchString(in.ShellImage)) {
		return detail(ErrClusterInvalid, "terminal image: not a valid image reference")
	}
	if in.ShellPullSecret != "" && !shellPullSecretPattern.MatchString(in.ShellPullSecret) {
		return detail(ErrClusterInvalid, "terminal image pull secret: not a valid secret name")
	}
	if in.ShellServerURL != "" {
		if len(in.ShellServerURL) > maxShellServerURLLen {
			return detail(ErrClusterInvalid, "terminal platform address: too long")
		}
		if err := checkShellServerURL(in.ShellServerURL); err != nil {
			return detail(ErrClusterInvalid, "terminal platform address: %s", err)
		}
	}
	return nil
}

// checkShellServerURL 平台访问地址：http / https，只有协议、主机与可选的路径前缀。它只写进工具容器里的
// kubeconfig（由集群里的容器去访问），本服务与数据面都不会向它发起请求，所以不做 SSRF 层面的限制。
func checkShellServerURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" {
		return errors.New("not a valid URL")
	}
	switch {
	case u.Scheme != "http" && u.Scheme != "https":
		// http 也接受：kubectl 不在明文 HTTP 上发送凭据，这时由工具容器里的本地转发带上令牌（见数据面的
		// clustershell.go）。令牌在容器组与平台之间是明文——与只有 HTTP 的平台上其余流量相同，生产建议 https。
		return errors.New("only http and https are allowed")
	case u.User != nil:
		return errors.New("must not embed credentials")
	case u.RawQuery != "" || u.Fragment != "" || u.ForceQuery:
		return errors.New("must not contain a query or fragment")
	}
	return nil
}

// shellIssuer 集群终端的启动参数来源（GovernanceUsecase 实现，装配期注入 PlaneUsecase）。
type shellIssuer interface {
	// shellServer 该集群的工具容器访问平台用的地址（不含集群路径）；没有配置返回 ErrShellUnconfigured。
	shellServer(c *Cluster) (string, error)
	// issueShell 签发会话令牌并给出启动参数。
	issueShell(ctx context.Context, id kc.Identity, c *Cluster) (*kc.ClusterShell, error)
	// revokeShell 作废一枚会话令牌（建连失败时：会话没有建立，令牌不该留着）。
	revokeShell(ctx context.Context, tokenID string)
}

// shellServer implements shellIssuer.
func (uc *GovernanceUsecase) shellServer(c *Cluster) (string, error) {
	server := c.ShellServerURL
	if server == "" {
		server = strings.TrimRight(strings.TrimSpace(uc.opts.ServerURL), "/")
	}
	if server == "" {
		return "", ErrShellUnconfigured
	}
	return server, nil
}

// issueShell implements shellIssuer.
func (uc *GovernanceUsecase) issueShell(ctx context.Context, id kc.Identity, c *Cluster) (*kc.ClusterShell, error) {
	server, err := uc.shellServer(c)
	if err != nil {
		return nil, err
	}
	tokenID, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	secret, hash, err := kc.NewToken(tokenID)
	if err != nil {
		return nil, err
	}
	now := uc.now()
	t := &KubeToken{
		ID: tokenID, UserID: id.UserID, Username: id.Username, ClusterID: c.ID, ClusterName: c.Name, Note: "cluster terminal",
		Kind: kc.KubeTokenTerminal, CreateTime: now, ExpireTime: now.Add(kc.ExecMaxDuration + kc.ShellTokenGrace),
	}
	if err := uc.tokens.CreateSession(ctx, t, hash); err != nil {
		return nil, err
	}
	image := c.ShellImage
	if image == "" {
		image = strings.TrimSpace(uc.opts.ShellImage)
	}
	if image == "" {
		image = kc.DefaultShellImage
	}
	return &kc.ClusterShell{
		Image: image, PullSecret: c.ShellPullSecret, Server: server + KubeProxyPath(c.ID), CACert: uc.opts.CACert,
		TokenID: tokenID, Token: secret, ClusterName: c.Name,
	}, nil
}

// revokeShell implements shellIssuer。尽力而为：失败时令牌仍然用不了（没有进行中的会话记录）。
func (uc *GovernanceUsecase) revokeShell(ctx context.Context, tokenID string) {
	_ = uc.tokens.RevokeSession(context.WithoutCancel(ctx), tokenID)
	uc.forget(tokenID)
}

// OpenClusterTerminal 签发一次性的集群终端票据。sessionID 非空 = 接回已有会话。
// 这里确认：集群启用且允许终端、调用者在该集群上有数据范围、工具容器访问平台的地址已配置。接口权限
// （「集群终端」）由接口授权把关——它是单独的接口，不随容器终端的权限连带得到。
func (uc *PlaneUsecase) OpenClusterTerminal(ctx context.Context, caller Caller, clusterID, sessionID string, cols, rows uint16) (string, error) {
	c, err := uc.clusters.Get(ctx, clusterID)
	if err != nil {
		return "", err
	}
	switch {
	case !c.Enabled:
		return "", ErrClusterNotFound
	case c.ExecDisabled:
		return "", ErrExecDisabled
	}
	if _, err := uc.identity(ctx, caller, clusterID); err != nil {
		return "", err
	}
	if uc.shell == nil {
		return "", ErrShellUnconfigured
	}
	if sessionID == "" {
		if _, err := uc.shell.shellServer(c); err != nil {
			return "", err
		}
	}
	ticket, hash, err := kc.NewTicket()
	if err != nil {
		return "", err
	}
	// 落点（命名空间、容器组）由数据面决定，票据里不带；镜像、地址与令牌在建连时现取，也不进票据表。
	params := kc.ExecParams{Kind: kc.ExecKindCluster, SessionID: sessionID, Cols: cols, Rows: rows}
	if err := uc.tickets.Create(ctx, hash, ExecTicket{UserID: caller.UserID, ClusterID: clusterID, Params: params}, kc.ExecTicketTTL); err != nil {
		return "", err
	}
	return ticket, nil
}

// prepareShell 新建集群终端会话时取启动参数（含刚签发的会话令牌）。接回已有会话不需要：容器组与令牌都还在。
func (uc *PlaneUsecase) prepareShell(ctx context.Context, id kc.Identity, clusterID string, params *kc.ExecParams) error {
	params.Shell = nil
	if params.Kind != kc.ExecKindCluster {
		return nil
	}
	// 落点由数据面决定：票据里出现的位置一律清掉（核销出的参数理应没有，这里不依赖这一点）。
	params.Namespace, params.Pod, params.Container, params.DebugImage = "", "", "", ""
	if params.SessionID != "" {
		return nil
	}
	if uc.shell == nil {
		return ErrShellUnconfigured
	}
	c, err := uc.clusters.Get(ctx, clusterID)
	if err != nil {
		return err
	}
	spec, err := uc.shell.issueShell(ctx, id, c)
	if err != nil {
		return err
	}
	params.Shell = spec
	return nil
}
