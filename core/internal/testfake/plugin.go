package testfake

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/plugin"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/operator"
)

// 编译期断言锁住 biz 契约。
var _ biz.BundleRepo = (*PluginStore)(nil)

// PluginStore 是插件包仓储（biz.BundleRepo）的内存实现，承载用例断言所需的语义：
// 包名、摘要与插件名全局唯一、改动先取当前行再整体落回、revision / restart_seq 只按改动
// 标记 +1、删除级联清实例状态、操作记录随改动一起落（改动失败不留记录）。发现结果与宿主
// 心跳由测试预置（SetDiscoveries / SetHosts），只放「在线」的行。
// 并发安全（整个改动在一把锁内完成，对应 data 层的行锁 + 事务）。
type PluginStore struct {
	mu          sync.Mutex
	bundles     map[string]*biz.Bundle
	instances   map[string][]*biz.Instance // bundleID → 实例状态
	seq         int64                      // 创建顺序（列表按创建时间倒序）
	order       map[string]int64
	audits      []*biz.Audit // 按写入顺序
	discoveries []*biz.DiscoveryRecord
	hosts       []*biz.Host
}

// NewPluginStore new a PluginStore.
func NewPluginStore() *PluginStore {
	return &PluginStore{
		bundles:   make(map[string]*biz.Bundle),
		instances: make(map[string][]*biz.Instance),
		order:     make(map[string]int64),
	}
}

// clonePluginBundle 深拷贝插件包 DO（签名、插件清单及其资源类型为引用类型）。
func clonePluginBundle(b *biz.Bundle) *biz.Bundle {
	cp := *b
	cp.Signature = slices.Clone(b.Signature)
	cp.Items = make([]biz.Item, 0, len(b.Items))
	for i := range b.Items {
		item := b.Items[i]
		item.Meta.Models = slices.Clone(item.Meta.Models)
		cp.Items = append(cp.Items, item)
	}
	return &cp
}

// normalizeItems 补齐插件的所属包与分组，并按插件名升序（对齐 data 层的读出顺序）。
func normalizeItems(b *biz.Bundle) {
	for i := range b.Items {
		b.Items[i].BundleID, b.Items[i].Group = b.ID, b.Group
	}
	slices.SortFunc(b.Items, func(x, y biz.Item) int { return cmp.Compare(x.Name, y.Name) })
}

// itemOwnedByOther 报告 items 里是否有插件名已被别的插件包占用。
func (s *PluginStore) itemOwnedByOther(bundleID string, items []biz.Item) bool {
	for _, other := range s.bundles {
		if other.ID == bundleID {
			continue
		}
		for i := range other.Items {
			for j := range items {
				if other.Items[i].Name == items[j].Name {
					return true
				}
			}
		}
	}
	return false
}

// summarize 按实例状态算在线实例汇总（未过期的实例数 / 其中异常的个数；状态为 disabled 的
// 实例规格版本落后不算异常，口径同 biz.Instance.Failed）。
func (s *PluginStore) summarize(b *biz.Bundle) {
	b.InstanceTotal, b.InstanceFailed = 0, 0
	for _, inst := range s.instances[b.ID] {
		if inst.Stale {
			continue
		}
		b.InstanceTotal++
		cp := *inst
		cp.InSync = cp.Revision == b.Revision
		if cp.Failed() {
			b.InstanceFailed++
		}
	}
}

// SetInstances 预置某插件包在各宿主实例上的状态；InSync 不取入参，读出时按当前 revision 算。
func (s *PluginStore) SetInstances(bundleID string, instances ...*biz.Instance) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.instances[bundleID] = instances
}

// digestOwnedByOther 报告摘要是否已登记在别的插件包下。
func (s *PluginStore) digestOwnedByOther(bundleID, sha256 string) bool {
	for _, other := range s.bundles {
		if other.ID != bundleID && other.SHA256 == sha256 {
			return true
		}
	}
	return false
}

// record 追加一条操作记录（entry 为 nil 不记）；摘要经 JSON 往返，与 data 层读出的形态一致。
func (s *PluginStore) record(ctx context.Context, bundle *biz.Bundle, entry *biz.AuditEntry) {
	if entry == nil {
		return
	}
	detail := map[string]any{}
	if raw, err := json.Marshal(entry.Detail); err == nil {
		_ = json.Unmarshal(raw, &detail)
	}
	s.audits = append(s.audits, &biz.Audit{
		ID:         fmt.Sprintf("018f3e1a-0000-7000-8000-%012x", len(s.audits)+1),
		BundleID:   bundle.ID,
		Group:      bundle.Group,
		BundleName: bundle.Name,
		Action:     entry.Action,
		Detail:     detail,
		OperatorID: operator.FromContext(ctx),
		CreateTime: time.Now().UTC(),
	})
}

// SetDiscoveries 预置在线的发现结果（已按分组 / 文件名 / 摘要聚合）。
func (s *PluginStore) SetDiscoveries(records ...*biz.DiscoveryRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.discoveries = records
}

// SetHosts 预置宿主实例心跳；Stale 取入参。
func (s *PluginStore) SetHosts(hosts ...*biz.Host) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hosts = hosts
}

// Audits 返回全部操作记录的副本（按写入顺序）。
func (s *PluginStore) Audits() []*biz.Audit {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*biz.Audit, 0, len(s.audits))
	for _, a := range s.audits {
		cp := *a
		out = append(out, &cp)
	}
	return out
}

// CreateBundle implements biz.BundleWriter：冲突的判定顺序同 data 层（包名 → 摘要 → 插件名）。
func (s *PluginStore) CreateBundle(ctx context.Context, bundle *biz.Bundle, audit *biz.AuditEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, other := range s.bundles {
		if other.Name == bundle.Name {
			return biz.ErrBundleNameExists
		}
	}
	if s.digestOwnedByOther(bundle.ID, bundle.SHA256) {
		return biz.ErrBundleDigestExists
	}
	if s.itemOwnedByOther(bundle.ID, bundle.Items) {
		return biz.ErrItemNameExists
	}
	stored := clonePluginBundle(bundle)
	normalizeItems(stored)
	stored.Revision, stored.RestartSeq = 1, 0
	stored.CreateTime = time.Now().UTC()
	stored.UpdateTime = stored.CreateTime
	s.bundles[stored.ID] = stored
	s.seq++
	s.order[stored.ID] = s.seq
	s.record(ctx, stored, audit)
	return nil
}

// MutateBundle implements biz.BundleWriter。
func (s *PluginStore) MutateBundle(ctx context.Context, id string, mutate func(ctx context.Context, current *biz.Bundle) (*biz.BundleMutation, error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	stored, ok := s.bundles[id]
	if !ok {
		return biz.ErrBundleNotFound
	}
	m, err := mutate(ctx, clonePluginBundle(stored))
	if err != nil {
		return err
	}
	if m.Skip {
		return nil
	}
	if s.digestOwnedByOther(id, m.Next.SHA256) {
		return biz.ErrBundleDigestExists
	}
	if m.ReplaceItems && s.itemOwnedByOther(id, m.Next.Items) {
		return biz.ErrItemNameExists
	}
	stored.Version, stored.FileName, stored.SHA256 = m.Next.Version, m.Next.FileName, m.Next.SHA256
	stored.Signature = slices.Clone(m.Next.Signature)
	stored.Limits, stored.Enabled, stored.Remark = m.Next.Limits, m.Next.Enabled, m.Next.Remark
	if m.ReplaceItems {
		stored.Items = clonePluginBundle(m.Next).Items
		normalizeItems(stored)
	}
	if m.BumpRevision {
		stored.Revision++
	}
	if m.BumpRestart {
		stored.RestartSeq++
	}
	stored.UpdateTime = time.Now().UTC()
	s.record(ctx, stored, m.Audit)
	return nil
}

// DeleteBundle implements biz.BundleWriter。
func (s *PluginStore) DeleteBundle(ctx context.Context, id string, guard func(ctx context.Context, current *biz.Bundle) (*biz.AuditEntry, error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	stored, ok := s.bundles[id]
	if !ok {
		return biz.ErrBundleNotFound
	}
	audit, err := guard(ctx, clonePluginBundle(stored))
	if err != nil {
		return err
	}
	delete(s.bundles, id)
	delete(s.instances, id)
	delete(s.order, id)
	s.record(ctx, stored, audit)
	return nil
}

// GetBundle implements biz.BundleReader（不含实例汇总，同 data 层）。
func (s *PluginStore) GetBundle(_ context.Context, id string) (*biz.Bundle, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	stored, ok := s.bundles[id]
	if !ok {
		return nil, biz.ErrBundleNotFound
	}
	return clonePluginBundle(stored), nil
}

// ListBundles implements biz.BundleReader：按创建顺序倒序，带实例汇总。
func (s *PluginStore) ListBundles(_ context.Context, filter biz.BundleFilter, page, pageSize int64) ([]*biz.Bundle, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var matched []*biz.Bundle
	for _, b := range s.bundles {
		if filter.Group != "" && b.Group != filter.Group {
			continue
		}
		if filter.Keyword != "" && !strings.Contains(b.Name, filter.Keyword) && !strings.Contains(b.Remark, filter.Keyword) {
			continue
		}
		cp := clonePluginBundle(b)
		s.summarize(cp)
		matched = append(matched, cp)
	}
	slices.SortFunc(matched, func(x, y *biz.Bundle) int { return cmp.Compare(s.order[y.ID], s.order[x.ID]) })
	total := int64(len(matched))
	start := (page - 1) * pageSize
	if start >= total {
		return nil, total, nil
	}
	return matched[start:min(start+pageSize, total)], total, nil
}

// FindItem implements biz.BundleReader。
func (s *PluginStore) FindItem(_ context.Context, group, name string) (*biz.Item, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, b := range s.bundles {
		if b.Group != group {
			continue
		}
		for i := range b.Items {
			if b.Items[i].Name == name {
				item := b.Items[i]
				item.Meta.Models = slices.Clone(item.Meta.Models)
				return &item, nil
			}
		}
	}
	return nil, nil
}

// ListItems implements biz.BundleReader：某分组下的全部插件 + 所属包的启用状态，按插件名升序。
func (s *PluginStore) ListItems(_ context.Context, group string) ([]*biz.ItemInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*biz.ItemInfo
	for _, b := range s.bundles {
		if b.Group != group {
			continue
		}
		for i := range b.Items {
			item := b.Items[i]
			item.Meta.Models = slices.Clone(item.Meta.Models)
			out = append(out, &biz.ItemInfo{Item: item, BundleEnabled: b.Enabled})
		}
	}
	slices.SortFunc(out, func(x, y *biz.ItemInfo) int { return cmp.Compare(x.Name, y.Name) })
	return out, nil
}

// ListInstances implements biz.InstanceReader：按 instance_id 升序，InSync 按当前 revision 算。
func (s *PluginStore) ListInstances(_ context.Context, bundleID string) ([]*biz.Instance, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	stored, ok := s.bundles[bundleID]
	if !ok {
		return nil, nil
	}
	out := make([]*biz.Instance, 0, len(s.instances[bundleID]))
	for _, inst := range s.instances[bundleID] {
		cp := *inst
		cp.InSync = cp.Revision == stored.Revision
		out = append(out, &cp)
	}
	slices.SortFunc(out, func(x, y *biz.Instance) int { return cmp.Compare(x.InstanceID, y.InstanceID) })
	return out, nil
}

// cloneDiscovery 深拷贝发现结果（清单、签名、实例清单为引用类型）。
func cloneDiscovery(rec *biz.DiscoveryRecord) *biz.DiscoveryRecord {
	cp := *rec
	cp.Manifest = slices.Clone(rec.Manifest)
	cp.Signature = slices.Clone(rec.Signature)
	cp.InstanceIDs = slices.Clone(rec.InstanceIDs)
	return &cp
}

// ListDiscoveries implements biz.DiscoveryReader：按分组、文件名、摘要升序。
func (s *PluginStore) ListDiscoveries(_ context.Context, group string) ([]*biz.DiscoveryRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*biz.DiscoveryRecord
	for _, rec := range s.discoveries {
		if group == "" || rec.Group == group {
			out = append(out, cloneDiscovery(rec))
		}
	}
	slices.SortFunc(out, func(x, y *biz.DiscoveryRecord) int {
		return cmp.Or(cmp.Compare(x.Group, y.Group), cmp.Compare(x.FileName, y.FileName), cmp.Compare(x.SHA256, y.SHA256))
	})
	return out[:min(len(out), biz.MaxListRows)], nil
}

// GetDiscovery implements biz.DiscoveryReader。
func (s *PluginStore) GetDiscovery(_ context.Context, group, fileName, sha256 string) (*biz.DiscoveryRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, rec := range s.discoveries {
		if rec.Group == group && rec.FileName == fileName && rec.SHA256 == sha256 {
			return cloneDiscovery(rec), nil
		}
	}
	return nil, nil
}

// LiveHostTotals implements biz.DiscoveryReader：只数未过期的宿主实例。
func (s *PluginStore) LiveHostTotals(context.Context) (map[string]int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	totals := make(map[string]int64)
	for _, h := range s.hosts {
		if !h.Stale {
			totals[h.Group]++
		}
	}
	return totals, nil
}

// FindBundles implements biz.DiscoveryReader：按包名升序。
func (s *PluginStore) FindBundles(_ context.Context, sha256s, names []string) ([]*biz.Bundle, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*biz.Bundle
	for _, b := range s.bundles {
		if slices.Contains(sha256s, b.SHA256) || slices.Contains(names, b.Name) {
			out = append(out, clonePluginBundle(b))
		}
	}
	slices.SortFunc(out, func(x, y *biz.Bundle) int { return cmp.Compare(x.Name, y.Name) })
	return out, nil
}

// ListHosts implements biz.HostReader：按分组、实例标识升序。
func (s *PluginStore) ListHosts(_ context.Context, group string) ([]*biz.Host, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*biz.Host
	for _, h := range s.hosts {
		if group == "" || h.Group == group {
			cp := *h
			out = append(out, &cp)
		}
	}
	slices.SortFunc(out, func(x, y *biz.Host) int {
		return cmp.Or(cmp.Compare(x.Group, y.Group), cmp.Compare(x.InstanceID, y.InstanceID))
	})
	return out[:min(len(out), biz.MaxListRows)], nil
}

// PreviousDigests implements biz.DiscoveryReader：升级记录里的 from_sha256。
func (s *PluginStore) PreviousDigests(_ context.Context, bundleIDs []string) (map[string][]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string][]string)
	for _, a := range s.audits {
		if sha, ok := a.Detail["from_sha256"].(string); ok && a.Action == "upgrade" && slices.Contains(bundleIDs, a.BundleID) {
			out[a.BundleID] = append(out[a.BundleID], sha)
		}
	}
	return out, nil
}

// ListAudits implements biz.AuditReader：按写入顺序倒序分页。
func (s *PluginStore) ListAudits(_ context.Context, filter biz.AuditFilter, page, pageSize int64) ([]*biz.Audit, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var matched []*biz.Audit
	for _, a := range slices.Backward(s.audits) {
		if filter.BundleID == "" || a.BundleID == filter.BundleID {
			cp := *a
			matched = append(matched, &cp)
		}
	}
	total := int64(len(matched))
	start := (page - 1) * pageSize
	if start >= total {
		return nil, total, nil
	}
	return matched[start:min(start+pageSize, total)], total, nil
}
