package kube

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"

	"github.com/lanyulei/reborn/backend/k8s/internal/biz"
	"github.com/lanyulei/reborn/backend/k8s/internal/podguard"
	"github.com/lanyulei/reborn/backend/kit/k8scontract"
)

// 工作负载守卫（配置 plane.workload_guard）：开启后，非集群管理员经平台创建 / 更新 Pod 及带 Pod 模板的工作负载
// 时，Pod 规格里不得出现能接管节点的字段（判定见 internal/podguard）。两条写入路径各有一个入口：
//
//   - 清单应用（单对象、多文档 YAML、已批准变更的执行）：userClients.prepare → guardObject；
//   - 限时 kubeconfig 透传：KubeHandler → guardProxied。
//
// 缺省关闭：两个入口第一步就返回，不读请求体、不查授权，行为与没有这个功能时完全一致。
// 集群管理员 = 平台超级管理员，或在该集群持有「集群管理员」档位授权的角色；他们不受守卫约束。
// 这是平台侧的补充，不替代集群侧的 Pod Security Admission：不经平台的请求、别的字段都不在它的视野里。

// maxGuardBody 透传路径上为检查而读入内存的请求体上限（API Server 自身的请求体上限缺省约 3MiB）。
const maxGuardBody = 8 << 20

// ParseWorkloadGuard 解析配置值：空串 / off = 关闭，enforce = 开启；其它取值返回错误。
func ParseWorkloadGuard(mode string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", "off":
		return false, nil
	case "enforce":
		return true, nil
	}
	return false, fmt.Errorf("plane.workload_guard must be \"off\" or \"enforce\", got %q", mode)
}

// clusterAdmin 报告用户在本集群是不是集群管理员档位（或平台超级管理员）。授权读不出来时返回错误（调用方拒绝）。
func (c *conn) clusterAdmin(ctx context.Context, id biz.Identity) (bool, error) {
	if id.IsAdmin {
		return true, nil
	}
	if c.m.scopes == nil || c.cluster == nil {
		return false, nil
	}
	scopes, err := c.m.scopes.Scopes(ctx, c.cluster.ID)
	if err != nil {
		return false, err
	}
	for _, s := range scopes {
		if s.Level == k8scontract.LevelClusterAdmin && slices.Contains(id.RoleIDs, s.RoleID) {
			return true, nil
		}
	}
	return false, nil
}

func guardDenied(kind string, hits []podguard.Violation) error {
	return biz.ErrForbidden("workload guard: this %s is rejected because it sets %s; only cluster administrators may create such workloads",
		kind, podguard.Describe(hits))
}

// guardObject 清单应用路径：obj 是将要创建 / 更新的完整对象。命中且用户不是集群管理员时返回 403。
func (c *conn) guardObject(ctx context.Context, id biz.Identity, ref k8scontract.Ref, kind string, obj map[string]any) error {
	if !c.m.opts.WorkloadGuard {
		return nil
	}
	hits := podguard.Check(ref.Group, ref.Resource, obj)
	if len(hits) == 0 {
		return nil
	}
	admin, err := c.clusterAdmin(ctx, id)
	if err != nil {
		return err
	}
	if admin {
		return nil
	}
	return guardDenied(kind, hits)
}

// guardProxied 透传路径：对守卫范围内资源的 POST / PUT / PATCH（不含子资源——status、scale 等写不了 Pod 规格，
// 临时容器另有规则）读入请求体检查，通过后把请求体放回。命中、或请求体无法可靠解析（见
// podguard.ErrUnverifiable：放行就等于换一种编码即可绕过）且用户不是集群管理员时返回 403；请求体超过上限返回 413。
// 集群管理员的请求不读请求体、原样流过。
func (c *conn) guardProxied(r *http.Request, id biz.Identity) error {
	if !c.m.opts.WorkloadGuard {
		return nil
	}
	if r.Method != http.MethodPost && r.Method != http.MethodPut && r.Method != http.MethodPatch {
		return nil
	}
	t := k8scontract.ParseKubePath(r.URL.Path)
	if !t.Resourceful || t.Subresource != "" || !podguard.Guarded(t.Group, t.Resource) {
		return nil
	}
	admin, err := c.clusterAdmin(r.Context(), id)
	if err != nil {
		return err
	}
	if admin {
		return nil
	}
	var body []byte
	if r.Body != nil {
		if body, err = io.ReadAll(io.LimitReader(r.Body, maxGuardBody+1)); err != nil {
			return biz.ErrInvalid("cannot read request body")
		}
		if len(body) > maxGuardBody {
			return biz.NewError(http.StatusRequestEntityTooLarge, k8scontract.ReasonInvalidArgument,
				"workload guard: request body is larger than %dMiB", maxGuardBody>>20)
		}
		_ = r.Body.Close()
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	r.TransferEncoding = nil
	hits, err := podguard.CheckRequest(t.Group, t.Resource, r.Method, r.Header.Get("Content-Type"), r.Header.Get("Content-Encoding"), body)
	switch {
	case errors.Is(err, podguard.ErrUnverifiable):
		return biz.ErrForbidden("workload guard: this request to %s cannot be verified (%s); send JSON or YAML, or ask a cluster administrator",
			t.Resource, strings.TrimPrefix(err.Error(), podguard.ErrUnverifiable.Error()+": "))
	case err != nil:
		return err
	case len(hits) > 0:
		return guardDenied(t.Resource, hits)
	}
	return nil
}

// helmGuard Helm 安装 / 升级路径：守卫开启且用户不是集群管理员时返回一个后渲染器，由 Helm 在提交前把渲染出的
// 清单交给它检查；否则返回 nil（不挂后渲染器，行为不变）。
// 局限：Helm v3 不把 hook（helm.sh/hook 标注的对象）交给后渲染器，回滚重放的是旧版本的清单——这两处不在
// 守卫范围内，由集群侧的 Pod Security Admission 兜底。
func (c *conn) helmGuard(ctx context.Context, id biz.Identity) (*helmGuardRenderer, error) {
	if !c.m.opts.WorkloadGuard {
		return nil, nil
	}
	admin, err := c.clusterAdmin(ctx, id)
	if err != nil || admin {
		return nil, err
	}
	return &helmGuardRenderer{}, nil
}

// helmGuardRenderer implements helm 的 postrender.PostRenderer：只检查、不改写清单。
type helmGuardRenderer struct {
	// denied 守卫拒绝的原因（Helm 会把后渲染器的错误包一层；调用方据此还原成 403）。
	denied error
}

// Run implements postrender.PostRenderer.
func (g *helmGuardRenderer) Run(rendered *bytes.Buffer) (*bytes.Buffer, error) {
	hits, err := podguard.CheckManifest(rendered.Bytes())
	switch {
	case err != nil:
		g.denied = biz.ErrForbidden("workload guard: the rendered chart cannot be verified; ask a cluster administrator")
	case len(hits) > 0:
		g.denied = guardDenied("chart", hits)
	default:
		return rendered, nil
	}
	return nil, g.denied
}
