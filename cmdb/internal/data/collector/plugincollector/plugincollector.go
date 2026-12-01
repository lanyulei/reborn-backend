// Package plugincollector 以 kit/pluginhost 实现 biz.PluginProvider：采集源的 provider 不是内置提供方时，
// 调用 cmdb 分组里同名的插件完成采集。调用契约见 kit/cmdbcontract 的 Plugin* 类型。
package plugincollector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/plugin"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"
)

// maxPages 单次采集的页数上限：防止插件的游标永不结束。5000 条一页，足够千万级资源。
const maxPages = 10000

// Provider 插件采集器。三个函数字段是它对外部的全部依赖（插件调用、登记表比对、登记表查询），
// New 把它们接到 pluginhost.Host 与连接池上。
type Provider struct {
	call   func(ctx context.Context, name, method string, req []byte) ([]byte, error)
	sync   func(ctx context.Context) (int, error)
	models func(ctx context.Context, provider string) ([]string, error)
	loaded func() []string
}

// New new a Provider.
func New(host *pluginhost.Host, pool *pgxpool.Pool) *Provider {
	return &Provider{
		call:   host.Call,
		sync:   host.Sync,
		loaded: host.Loaded,
		models: func(ctx context.Context, provider string) ([]string, error) {
			return registeredModels(ctx, pool, provider)
		},
	}
}

var _ biz.PluginProvider = (*Provider)(nil)

// Sync implements biz.PluginProvider.
func (p *Provider) Sync(ctx context.Context) (int, error) { return p.sync(ctx) }

// Loaded implements biz.PluginProvider.
func (p *Provider) Loaded() []string { return p.loaded() }

// Models implements biz.PluginProvider.
func (p *Provider) Models(ctx context.Context, provider string) ([]string, error) {
	return p.models(ctx, provider)
}

// registeredModels 读登记表里插件 provider 的 meta.models；未登记返回空切片。
func registeredModels(ctx context.Context, pool *pgxpool.Pool, provider string) ([]string, error) {
	var raw []byte
	err := pool.QueryRow(ctx, `SELECT meta FROM plugin_item WHERE name = $1 AND group_code = $2`, provider, pluginhost.GroupCMDB).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var meta pluginhost.ItemMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return nil, fmt.Errorf("decode plugin meta of %s: %w", provider, err)
	}
	return meta.Models, nil
}

// Discover implements biz.PluginProvider：逐页调用插件，把资源写入 sink。任何一页失败即整体失败
// （调用方据此不进入对账）。插件返回的资源类型必须在它登记的 models 之内。
func (p *Provider) Discover(ctx context.Context, src *biz.Source, credential string, sink biz.Sink) error {
	models, err := p.Models(ctx, src.Provider)
	if err != nil {
		return err
	}
	if len(models) == 0 {
		return fmt.Errorf("%w: %s is not a registered cmdb plugin", biz.ErrProviderUnknown, src.Provider)
	}
	// 凭据随每次调用传给插件：声明为敏感值，插件若把它打到输出里或带进错误信息，宿主会替换成星号
	// （错误信息会落进运行记录）。只挡得住原样输出。
	ctx = plugin.WithSecrets(ctx, credential)
	req := cmdbcontract.PluginDiscoverRequest{
		SourceID: src.ID, SourceName: src.Name, Env: src.Env, Config: src.Config, Credential: credential,
	}
	synced := false
	for range maxPages {
		body, err := json.Marshal(req)
		if err != nil {
			return err
		}
		out, err := p.call(ctx, src.Provider, cmdbcontract.PluginMethodDiscover, body)
		if errors.Is(err, plugin.ErrNotFound) && !synced {
			// 登记表里有、本实例还没加载（刚登记，或进程刚启动还没比对过）：立即比对一次再试。
			synced = true
			if _, serr := p.sync(ctx); serr == nil {
				out, err = p.call(ctx, src.Provider, cmdbcontract.PluginMethodDiscover, body)
			}
		}
		if errors.Is(err, plugin.ErrNotFound) {
			return fmt.Errorf("%w: plugin %s is not loaded on this instance", biz.ErrProviderUnknown, src.Provider)
		}
		if err != nil {
			return err
		}
		var resp cmdbcontract.PluginDiscoverResponse
		if err := json.Unmarshal(out, &resp); err != nil {
			return fmt.Errorf("plugin %s returned a malformed response: %w", src.Provider, err)
		}
		if len(resp.Resources) > cmdbcontract.PluginPageMaxResources {
			return fmt.Errorf("plugin %s returned %d resources in one page (limit %d)", src.Provider, len(resp.Resources), cmdbcontract.PluginPageMaxResources)
		}
		for i := range resp.Resources {
			r := &resp.Resources[i]
			if !slices.Contains(models, r.ModelCode) {
				return fmt.Errorf("plugin %s returned a resource of model %q, which it is not registered for", src.Provider, r.ModelCode)
			}
			if err := r.Validate(); err != nil {
				return fmt.Errorf("plugin %s returned an invalid resource: %w", src.Provider, err)
			}
			if err := sink.Put(ctx, &biz.Resource{
				ModelCode: r.ModelCode, ExternalID: r.ExternalID, Name: r.Name, Attrs: r.Attrs, Relations: r.Relations,
			}); err != nil {
				return err
			}
		}
		if resp.NextCursor == "" {
			return nil
		}
		if resp.NextCursor == req.Cursor {
			return fmt.Errorf("plugin %s returned the same cursor twice: no progress", src.Provider)
		}
		req.Cursor = resp.NextCursor
	}
	return fmt.Errorf("plugin %s did not finish within %d pages", src.Provider, maxPages)
}
