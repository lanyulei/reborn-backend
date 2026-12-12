// Package data 日志链路域仓储实现（pgx + PostgreSQL，手写参数化 SQL）。
//
// 表的读写分工（迁移 0160 的 GRANT）：配置表由 core 读写；telemetry_datasource_health 由数据面写、core 只读
// （删除数据源时顺手清理）；telemetry_query_audit 由 core 追加并维护分区。
//
// 凭据两列（secret / headers_secret）只写不读：除 DatasourceRepo.Secrets（原样读出密文——编辑时逐个沿用没改的
// 请求头值；core 不解密，解密只在数据面）外，任何查询都不得选出这两列。时间列一律用数据库 now()。
//
// 每个仓储一个文件。
package data

import (
	"errors"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	"github.com/lanyulei/reborn/backend/kit/secretbox"

	"github.com/google/wire"
)

// ProviderSet is 日志链路域 data providers。
var ProviderSet = wire.NewSet(
	NewDatasourceRepo, wire.Bind(new(biz.DatasourceRepo), new(*datasourceRepo)),
	NewScopeRuleRepo, wire.Bind(new(biz.ScopeRuleRepo), new(*scopeRuleRepo)),
	NewLinkRuleRepo, wire.Bind(new(biz.LinkRuleRepo), new(*linkRuleRepo)),
	NewMaskRuleRepo, wire.Bind(new(biz.MaskRuleRepo), new(*maskRuleRepo)),
	NewSavedQueryRepo, wire.Bind(new(biz.SavedQueryRepo), new(*savedQueryRepo)),
	NewSettingRepo, wire.Bind(new(biz.SettingRepo), new(*settingRepo)),
	NewAuditRepo, wire.Bind(new(biz.AuditRepo), new(*auditRepo)),
	NewSecretSealer, wire.Bind(new(biz.SecretSealer), new(*SecretSealer)),
)

// SecretSealer 凭据加密（kit/secretbox）。只暴露 Seal：core 不解密数据源凭据。
type SecretSealer struct {
	box secretbox.Sealer
}

// NewSecretSealer 由顶层 data 包构造的加密器（只写面）包装。
func NewSecretSealer(box secretbox.Sealer) *SecretSealer { return &SecretSealer{box: box} }

// Seal implements biz.SecretSealer.
func (s *SecretSealer) Seal(plain string) ([]byte, error) {
	out, err := s.box.Seal(plain)
	if errors.Is(err, secretbox.ErrUnavailable) {
		return nil, biz.ErrSecretUnavailable
	}
	return out, err
}
