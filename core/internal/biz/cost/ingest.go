package biz

import (
	"context"
	"errors"
	"slices"
)

// ciLookupChunk 一次按资源标识查 CMDB 的条数。
const ciLookupChunk = 1000

// Ingestor 账单入库的公共一步（接口拉取与文件导入共用）：给账单里的资源关联 CMDB 资源、按当前规则集算出归属，
// 再交给仓储整天替换。
type Ingestor struct {
	bills BillRepo
	alloc AllocRepo
	cis   CILookup
}

// NewIngestor new an Ingestor.
func NewIngestor(bills BillRepo, alloc AllocRepo, cis CILookup) *Ingestor {
	return &Ingestor{bills: bills, alloc: alloc, cis: cis}
}

// storeAttempts 规则集在入库途中变化时至多重来的次数。
const storeAttempts = 3

// Store 入库这些计费日的账单（一个事务，整天替换）。规则集在途中变了（ErrStaleRules）就取新快照重算归属再来；
// 连着几次都撞上（有人在连续改规则）把错误交给调用方按暂时性失败处理。
func (in *Ingestor) Store(ctx context.Context, a *Account, bills []*DayBill) error {
	var dims []*ResourceDim
	for _, b := range bills {
		dims = append(dims, b.Resources...)
	}
	if err := attachCIs(ctx, in.cis, dims); err != nil {
		return err
	}
	var err error
	for range storeAttempts {
		var (
			version int64
			rules   []*AllocRule
		)
		if version, rules, err = in.alloc.Snapshot(ctx); err != nil {
			return err
		}
		NewRuleSet(version, rules).Apply(a.ID, dims)
		if err = in.bills.ReplaceDays(ctx, a, bills, version); !errors.Is(err, ErrStaleRules) {
			return err
		}
	}
	return err
}

// attachCIs 按资源标识批量查 CMDB，把关联填到 dims 上（没有资源标识的、没查到的保持 nil）。
func attachCIs(ctx context.Context, cis CILookup, dims []*ResourceDim) error {
	ids := make([]string, 0, len(dims))
	for _, d := range dims {
		d.CI = nil
		if d.ResourceID != "" {
			ids = append(ids, d.ResourceID)
		}
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	refs := make(map[string]CIRef, len(ids))
	for chunk := range slices.Chunk(ids, ciLookupChunk) {
		found, err := cis.ByExternalIDs(ctx, chunk)
		if err != nil {
			return err
		}
		for k, v := range found {
			refs[k] = v
		}
	}
	for _, d := range dims {
		if ref, ok := refs[d.ResourceID]; ok && d.ResourceID != "" {
			d.CI = &ref
		}
	}
	return nil
}
