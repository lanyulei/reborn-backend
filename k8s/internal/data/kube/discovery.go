package kube

import (
	"context"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/k8s/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/k8scontract"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
)

// discoveryTTL 资源目录的缓存时长。
const discoveryTTL = 5 * time.Minute

type discoveryCache struct {
	mu     sync.Mutex
	items  []k8scontract.APIResource
	byGVR  map[k8scontract.GVR]k8scontract.APIResource
	byKind map[string]k8scontract.APIResource // 键：apiVersion + "/" + kind
	expire time.Time
	// loaded 最近一次实际读取目录的时间：强制刷新的最小间隔以它为准。
	loaded time.Time
	// flight 进行中的那一次发现（单飞）：非 nil 时别的请求等它结束，不再各自发起。结束时关闭并置回 nil。
	flight chan struct{}
	// retryAt / lastErr 最近一次发现失败后的退避：到点之前不再发起，有旧目录用旧目录，没有就返回 lastErr。
	retryAt time.Time
	lastErr error
}

// discoveryRetryBackoff 发现失败后的退避时长：API Server 的发现接口变慢 / 不可用期间，不让每个请求都各等一次
// 30 秒超时。
const discoveryRetryBackoff = 30 * time.Second

// discoveryMinRefresh 强制刷新的最小间隔。任何用户都能触发刷新（refresh=true，或请求一个不存在的资源类型），
// 而刷新是用平台凭据做全量发现：不限速就是一个放大器。间隔内的刷新请求直接用现有目录。
const discoveryMinRefresh = 5 * time.Second

// discoveryTimeout 一次资源发现的整体超时（发现接口不接受 context）。
const discoveryTimeout = 30 * time.Second

// apiResources 集群的资源类型目录（平台身份读取：目录本身不含业务数据，对所有接入用户一致）。
//
// 发现是网络调用（不接受 context，最长 discoveryTimeout），不在持锁状态下做：同一时刻只有一次在途（单飞，
// 在独立协程里跑，挂连接的生命周期，不随发起它的请求取消），锁只保护字段读写。目录过期但还有旧目录时直接返回旧目录、后台刷新；
// 没有目录或调用方要求刷新（请求了目录里没有的类型）时等这一次结束。失败后退避 discoveryRetryBackoff。
func (c *conn) apiResources(ctx context.Context, refresh bool) (*discoveryCache, error) {
	d := c.disco
	for {
		d.mu.Lock()
		now := time.Now()
		has := d.items != nil
		if has && (!refresh && now.Before(d.expire) || refresh && now.Sub(d.loaded) < discoveryMinRefresh) {
			d.mu.Unlock()
			return d, nil
		}
		if now.Before(d.retryAt) { // 刚失败过：沿用旧目录，没有就返回那次的错误
			err := d.lastErr
			d.mu.Unlock()
			if has {
				return d, nil
			}
			return nil, err
		}
		if d.flight == nil {
			d.flight = make(chan struct{})
			go c.refreshCatalog(d, d.flight)
		}
		flight := d.flight
		d.mu.Unlock()
		if has && !refresh {
			return d, nil
		}
		select {
		case <-flight:
		case <-ctx.Done():
			return nil, mapError(ctx.Err())
		}
	}
}

// refreshCatalog 做一次发现并写回缓存；结束时（成功、失败、panic）都清掉 flight 并唤醒等待者。
func (c *conn) refreshCatalog(d *discoveryCache, flight chan struct{}) {
	var (
		items  []k8scontract.APIResource
		byGVR  map[k8scontract.GVR]k8scontract.APIResource
		byKind map[string]k8scontract.APIResource
		err    error
	)
	defer func() {
		if r := recover(); r != nil {
			err = biz.NewError(http.StatusBadGateway, k8scontract.ReasonUpstream, "resource discovery failed unexpectedly")
		}
		now := time.Now()
		d.mu.Lock()
		if err != nil {
			d.retryAt, d.lastErr = now.Add(discoveryRetryBackoff), err
		} else {
			d.items, d.byGVR, d.byKind, d.expire, d.loaded = items, byGVR, byKind, now.Add(discoveryTTL), now
			d.retryAt, d.lastErr = time.Time{}, nil
		}
		d.flight = nil
		d.mu.Unlock()
		close(flight)
	}()
	items, byGVR, byKind, err = c.loadCatalog(c.ctx) // 连接的生命周期：断开时取消
}

// loadCatalog 读取并整理资源目录（不碰缓存、不持锁）。
func (c *conn) loadCatalog(ctx context.Context) ([]k8scontract.APIResource, map[k8scontract.GVR]k8scontract.APIResource, map[string]k8scontract.APIResource, error) {
	_, lists, err := c.platDisco.ServerGroupsAndResources()
	if err != nil && (len(lists) == 0 || !discovery.IsGroupDiscoveryFailedError(err)) {
		return nil, nil, nil, mapError(err)
	}
	crdGroups := map[string]struct{}{}
	// 只取元数据：CRD 的名称恒为 <复数名>.<组>，不必为了读 spec.group 把每个 CRD 的完整 schema 拉回来。
	cctx, cancel := context.WithTimeout(ctx, discoveryTimeout)
	crds, cerr := c.platMeta.Resource(schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}).
		List(cctx, metav1.ListOptions{})
	cancel()
	if cerr == nil {
		for i := range crds.Items {
			if _, g, ok := strings.Cut(crds.Items[i].Name, "."); ok {
				crdGroups[g] = struct{}{}
			}
		}
	}
	// 每个 group/resource 只保留一个版本：缓存清单里的版本优先，否则取目录里先出现的（首选版本在前）。
	type key struct{ group, resource string }
	picked := map[key]k8scontract.APIResource{}
	var order []key
	for _, l := range lists {
		gv, perr := schema.ParseGroupVersion(l.GroupVersion)
		if perr != nil {
			continue
		}
		for _, r := range l.APIResources {
			if strings.Contains(r.Name, "/") { // 子资源
				continue
			}
			item := k8scontract.APIResource{
				Group: gv.Group, Version: gv.Version, Resource: r.Name, Kind: r.Kind, Namespaced: r.Namespaced,
				Verbs: slices.Clone([]string(r.Verbs)), ShortNames: slices.Clone(r.ShortNames),
			}
			item.Cached = k8scontract.Cached(k8scontract.GVR{Group: item.Group, Version: item.Version, Resource: item.Resource})
			_, item.CRD = crdGroups[gv.Group]
			k := key{gv.Group, r.Name}
			if cur, ok := picked[k]; ok {
				if !cur.Cached && item.Cached {
					picked[k] = item
				}
				continue
			}
			picked[k] = item
			order = append(order, k)
		}
	}
	items := make([]k8scontract.APIResource, 0, len(order))
	byGVR := map[k8scontract.GVR]k8scontract.APIResource{}
	byKind := map[string]k8scontract.APIResource{}
	// byGVR / byKind 收录全部版本：用户可以用非首选版本的 YAML。
	for _, l := range lists {
		gv, perr := schema.ParseGroupVersion(l.GroupVersion)
		if perr != nil {
			continue
		}
		for _, r := range l.APIResources {
			if strings.Contains(r.Name, "/") {
				continue
			}
			item := k8scontract.APIResource{Group: gv.Group, Version: gv.Version, Resource: r.Name, Kind: r.Kind, Namespaced: r.Namespaced, Verbs: []string(r.Verbs)}
			byGVR[k8scontract.GVR{Group: gv.Group, Version: gv.Version, Resource: r.Name}] = item
			if _, ok := byKind[l.GroupVersion+"/"+r.Kind]; !ok {
				byKind[l.GroupVersion+"/"+r.Kind] = item
			}
		}
	}
	for _, k := range order {
		items = append(items, picked[k])
	}
	sort.SliceStable(items, func(i, j int) bool {
		if items[i].Group != items[j].Group {
			return items[i].Group < items[j].Group
		}
		return items[i].Resource < items[j].Resource
	})
	return items, byGVR, byKind, nil
}

// resolve 查出某个资源类型的目录项（是否区分命名空间、Kind）；目录里没有时刷新一次再查（新装的 CRD）。
func (c *conn) resolve(ctx context.Context, gvr k8scontract.GVR) (k8scontract.APIResource, error) {
	if gvr.Version == "" || gvr.Resource == "" {
		return k8scontract.APIResource{}, biz.ErrInvalid("version and resource are required")
	}
	for _, refresh := range []bool{false, true} {
		d, err := c.apiResources(ctx, refresh)
		if err != nil {
			return k8scontract.APIResource{}, err
		}
		d.mu.Lock()
		r, ok := d.byGVR[gvr]
		d.mu.Unlock()
		if ok {
			return r, nil
		}
	}
	return k8scontract.APIResource{}, biz.ErrNotFound("resource type %s/%s %s does not exist in this cluster", gvr.Group, gvr.Version, gvr.Resource)
}

// resolveKind 由 apiVersion + kind 查出资源类型（多文档 YAML）。
func (c *conn) resolveKind(ctx context.Context, apiVersion, kind string) (k8scontract.APIResource, error) {
	for _, refresh := range []bool{false, true} {
		d, err := c.apiResources(ctx, refresh)
		if err != nil {
			return k8scontract.APIResource{}, err
		}
		d.mu.Lock()
		r, ok := d.byKind[apiVersion+"/"+kind]
		d.mu.Unlock()
		if ok {
			return r, nil
		}
	}
	return k8scontract.APIResource{}, biz.ErrNotFound("kind %s (%s) does not exist in this cluster", kind, apiVersion)
}

func toSchema(g k8scontract.GVR) schema.GroupVersionResource {
	return schema.GroupVersionResource{Group: g.Group, Version: g.Version, Resource: g.Resource}
}
