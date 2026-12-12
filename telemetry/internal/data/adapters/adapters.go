// Package adapters 是适配器的注册点：全部后端适配器在这里登记进 biz.Registry，别处不登记。
//
// 加一个适配器的步骤：
//  1. 在 internal/data/<kind>/ 新建包（如 internal/data/elasticsearch），实现 biz.LogAdapter 或 biz.TraceAdapter
//     （接口上的注释写明了范围注入、Std 填充与错误约定），出站一律用 *data.Client；
//  2. 在下面的 NewRegistry 里加一行 RegisterLog / RegisterTrace；
//  3. 完。数据面的能力状态（GET /internal/telemetry/v1/status）会自动带上这个类型，core 据此放开对应的数据源。
//
// 单独成包是因为适配器子包要 import internal/data（用 Client），注册点放在 data 包里会成环。
package adapters

import (
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data/clickhouse"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data/elasticsearch"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data/jaeger"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data/loki"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data/tempo"

	"github.com/google/wire"
)

// ProviderSet is adapter providers.
var ProviderSet = wire.NewSet(NewRegistry)

// NewRegistry 登记全部适配器。类型不对、重复登记会 panic（启动失败）。
func NewRegistry(client *data.Client) *biz.Registry {
	r := biz.NewRegistry()
	r.RegisterLog(tc.KindElasticsearch, elasticsearch.New(client))
	r.RegisterLog(tc.KindClickHouse, clickhouse.New(client))
	r.RegisterLog(tc.KindLoki, loki.New(client))
	r.RegisterTrace(tc.KindJaeger, jaeger.New(client))
	r.RegisterTrace(tc.KindTempo, tempo.New(client))
	// 在这里加一行，例如：
	//	r.RegisterLog(tc.KindElasticsearch, elasticsearch.New(client))
	//	r.RegisterTrace(tc.KindJaeger, jaeger.New(client))
	return r
}
