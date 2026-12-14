package biz

import (
	"context"
	"slices"
	"strings"
	"time"

	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	bizcost "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
)

// costCILookup 把账单里的资源标识对到 CMDB 资源（按 external_id，不分模型；平台后台处理，不做数据范围过滤）。
type costCILookup struct{ index bizcmdb.ExternalIndex }

// NewCostCILookup 构造 CMDB 资源查找适配器。
func NewCostCILookup(index bizcmdb.ExternalIndex) bizcost.CILookup { return costCILookup{index: index} }

// ByExternalIDs implements bizcost.CILookup：同一标识对上多个资源时取最早创建的那个（查询已按创建时间排序）。
func (l costCILookup) ByExternalIDs(ctx context.Context, ids []string) (map[string]bizcost.CIRef, error) {
	cis, err := l.index.ByExternalIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	out := make(map[string]bizcost.CIRef, len(cis))
	for _, c := range cis {
		if _, dup := out[c.ExternalID]; dup {
			continue
		}
		out[c.ExternalID] = bizcost.CIRef{ID: c.ID, Model: c.ModelCode, Env: c.Env, Owner: c.Owner, Tags: c.Tags}
	}
	return out, nil
}

// costCloudAssets 把 CMDB 的云上资源遍历对接成成本域的 CloudAssets（到期与闲置识别用；后台处理，不做数据范围过滤）。
type costCloudAssets struct{ index bizcmdb.CloudAssetIndex }

// NewCostCloudAssets 构造云上资源遍历适配器。
func NewCostCloudAssets(index bizcmdb.CloudAssetIndex) bizcost.CloudAssets {
	return costCloudAssets{index: index}
}

// List implements bizcost.CloudAssets.
func (a costCloudAssets) List(ctx context.Context, afterID string, limit int) ([]bizcost.CloudAsset, error) {
	list, err := a.index.ListCloudAssets(ctx, bizcost.AdvisorModels, afterID, limit)
	if err != nil {
		return nil, err
	}
	out := make([]bizcost.CloudAsset, len(list))
	for i, c := range list {
		out[i] = bizcost.CloudAsset{
			CIID: c.ID, Model: c.ModelCode, Name: c.Name, ExternalID: c.ExternalID, Env: c.Env, Owner: c.Owner,
			Provider: c.Provider, Region: c.Region, State: c.State, ChargeType: c.ChargeType,
			ExpireAt: parseAttrTime(c.ExpireAt), Synced: c.Synced, IPs: splitIPs(c.PrivateIP, c.PublicIP),
		}
	}
	return out, nil
}

// splitIPs 把属性里的 IP 原文拆成清单：采集器写单个地址，人工录入可能用逗号、分号、空格或 JSON 数组写多个。
func splitIPs(fields ...string) []string {
	var out []string
	for _, f := range fields {
		for _, ip := range strings.FieldsFunc(f, func(r rune) bool {
			return r == ',' || r == ';' || r == ' ' || r == '[' || r == ']' || r == '"' || r == '\'' || r == '\n' || r == '\t'
		}) {
			if ip != "" && !slices.Contains(out, ip) {
				out = append(out, ip)
			}
		}
	}
	return out
}

// attrTimeLayouts 资源属性里时间的写法：采集器写 RFC3339；人工录入的可能只有日期或不带时区（按北京时间解释）。
var attrTimeLayouts = []string{time.RFC3339, "2006-01-02T15:04:05", time.DateTime, "2006-01-02 15:04", time.DateOnly}

var attrTimeZone = time.FixedZone("CST", 8*3600)

// parseAttrTime 解析资源属性里的时间；认不出来返回零值（当作没有）。
func parseAttrTime(s string) time.Time {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}
	}
	for _, layout := range attrTimeLayouts {
		if t, err := time.ParseInLocation(layout, s, attrTimeZone); err == nil && t.Year() > 1970 {
			return t
		}
	}
	return time.Time{}
}
