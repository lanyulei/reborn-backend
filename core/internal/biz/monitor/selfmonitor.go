package biz

import (
	"context"
	"net/url"
	"strings"

	"github.com/lanyulei/reborn/backend/core/internal/conf"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
)

// SelfMonitorDatasourceID 内置自监控数据源的固定主键：INSERT ... ON CONFLICT (id) DO NOTHING 按它幂等，
// 已存在（含被用户删过、软删行还在）时永不改写。用户删除后想找回：页面上手工建一条指向同一 Prometheus
// 的数据源即可（预置规则的数据源范围是「全部启用」，不挑数据源）。
const SelfMonitorDatasourceID = "144fad68-7d21-46c5-a022-d30d3be1d173"

// selfMonitorDatasourceName 内置数据源名称（monitor_datasource.name 未删除行内唯一）。
const selfMonitorDatasourceName = "Reborn 自监控"

// SelfMonitorUsecase 部署内置自监控数据源的确保：monitor.self_datasource_url 非空时，后台循环按固定
// 主键幂等登记 observability 自带的 Prometheus，让「监控 → 告警 → 通知」链路零外部数据源即可体验。
// 地址来自部署配置（运维可控），不经用户保存数据源的出站地址校验；评估引擎每次建连时仍按自己的
// 出站策略检查（收紧生产出站时须放行该地址）。
type SelfMonitorUsecase struct {
	repo DatasourceRepo
	url  string
}

// NewSelfMonitorUsecase 构造确保用例；地址已配置但不是合法 http(s) 地址时返回错误（启动即失败，
// 提示修正配置），留空 = 功能关闭。
func NewSelfMonitorUsecase(repo DatasourceRepo, c *conf.Monitor) (*SelfMonitorUsecase, error) {
	raw := strings.TrimSpace(c.GetSelfDatasourceUrl())
	if raw == "" {
		return &SelfMonitorUsecase{repo: repo}, nil
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return nil, detail(ErrDatasourceInvalid, "monitor.self_datasource_url must be an http(s) address, got %q", raw)
	}
	return &SelfMonitorUsecase{repo: repo, url: raw}, nil
}

// Run 确保内置自监控数据源存在。多实例安全：固定主键 + ON CONFLICT DO NOTHING，重复执行互不冲突；
// 名称被用户自建的同名数据源占用时按已存在跳过（不报错，返回 0）。
func (uc *SelfMonitorUsecase) Run(ctx context.Context) (int, error) {
	if uc.url == "" {
		return 0, nil
	}
	d := &Datasource{
		ID:       SelfMonitorDatasourceID,
		Name:     selfMonitorDatasourceName,
		Type:     mc.DatasourceTypePrometheus,
		URL:      uc.url,
		AuthType: mc.AuthNone,
		// TimeoutMS / Enabled 与页面新建数据源的缺省一致。
		TimeoutMS: 10000,
		Enabled:   true,
		Description: "部署内置：observability 自带的 Prometheus（本机自监控）。改地址或删除请在本页操作；" +
			"删除后不会再自动重建，需要时手工新建一条指向同一地址的数据源即可。",
	}
	created, err := uc.repo.EnsureSelfMonitor(ctx, d)
	if err != nil {
		return 0, err
	}
	if !created {
		return 0, nil
	}
	return 1, nil
}
