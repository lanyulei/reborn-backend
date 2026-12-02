// Package biz 是插件域（plugin）的业务核心：插件包登记（kit/plugin 的管理面）。
// core 只维护「期望状态」（plugin_bundle / plugin_item），各宿主服务按分组比对并把
// 「实际状态」写回 plugin_instance；数据契约（分组、命名、限额、元数据）见 kit/pluginhost。
package biz

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	pluginv1 "github.com/lanyulei/reborn/backend/core/api/plugin/v1"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
	"github.com/lanyulei/reborn/backend/kit/plugin"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"

	"github.com/go-kratos/kratos/v3/errors"
)

const (
	// maxBundleItems 一个插件包至多承载的插件数。
	maxBundleItems = 64
	// maxItemModels cmdb 插件至多声明的资源类型数。
	maxItemModels = 16
	// maxVersionLen / maxTitleLen / maxRemarkLen 与表列宽（varchar）同口径，按字符计。
	maxVersionLen = 64
	maxTitleLen   = 64
	maxRemarkLen  = 255
)

// Item 插件包提供的一个插件：业务侧按插件名引用（如采集源的提供方）。
type Item struct {
	Name     string
	BundleID string
	Group    string
	Title    string
	// Meta 随分组而定的元数据（cmdb = 该采集器写入的资源类型编码）。
	Meta pluginhost.ItemMeta
}

// ItemInfo 一个已登记的插件连同其所属插件包的启用状态（供业务域列出可选的插件）。
type ItemInfo struct {
	Item
	// BundleEnabled 所属插件包是否启用。
	BundleEnabled bool
}

// Bundle 插件包领域模型（DO）：一个可执行文件，承载一个或多个插件。
// Revision / Enabled / RestartSeq 是三个互相独立的变更计数，宿主各自比对。
type Bundle struct {
	ID        string
	Group     string
	Name      string
	Version   string
	FileName  string
	SHA256    string
	Signature []byte // 空 = 未签名
	Items     []Item // 按插件名升序
	Limits    pluginhost.Limits
	Enabled   bool
	// Revision 规格版本：规格字段每次变更 +1。
	Revision int64
	// RestartSeq 重启序号：每请求一次重启 +1。
	RestartSeq int64
	Remark     string
	CreateTime time.Time
	UpdateTime time.Time
	// InstanceTotal 在线实例数（最近 2 分钟内上报过）；InstanceFailed 其中异常的个数
	// （状态为 failed / quarantined，或已加载的规格版本与 Revision 不一致——状态为
	// disabled 的除外，见 Instance.Failed）。
	InstanceTotal  int64
	InstanceFailed int64
}

// Instance 插件包在某个宿主实例上的实际状态（宿主每轮比对后上报）。
type Instance struct {
	InstanceID  string
	Revision    int64 // 已成功加载的规格版本；0 = 尚未成功加载过
	Version     string
	State       string
	Isolation   string
	PID         int32
	Starts      int32
	MemoryBytes int64
	LastError   string
	ReportTime  time.Time
	// Stale 超过 2 分钟未上报（按数据库时钟判定）。
	Stale bool
	// InSync 已加载的规格版本与插件包当前的 Revision 一致。
	InSync bool
}

// Failed 报告该实例是否异常：加载失败、被隔离，或规格版本落后。状态为 disabled 的实例
// 规格版本落后不算异常：停用的插件包宿主不再加载，它已加载的版本自然停在旧值（或 0）。
func (i *Instance) Failed() bool {
	if i.State == pluginhost.StateFailed || i.State == plugin.StateQuarantined {
		return true
	}
	return !i.InSync && i.State != plugin.StateDisabled
}

// BundleFilter 插件包列表过滤条件；空串表示不过滤。
type BundleFilter struct {
	Group   string
	Keyword string // 模糊匹配包名与备注
}

// BundleUpdate 插件包更新：指针 / 切片指针为 nil 表示不改。分组与包名不可改。
// 接口（UpdateBundle）只会带 Limits 与 Remark；Version / FileName / SHA256 / Signature / Items
// 只由 RegisterDiscovery 的升级路径在内部填写（取自宿主发现的文件）。
type BundleUpdate struct {
	Version  *string
	FileName *string
	SHA256   *string
	// Signature 非 nil 时替换签名；指向空切片 = 清除签名。
	Signature *[]byte
	// Items 非 nil 时整组替换插件清单。
	Items  *[]Item
	Limits *pluginhost.Limits
	Remark *string
}

// BundleMutation 是用例层对「锁定的当前行」算出的改动，由仓储在同一事务内落库。
type BundleMutation struct {
	// Next 改动后的插件包：仓储写回 Version / FileName / SHA256 / Signature / Limits /
	// Enabled / Remark（ID、分组、包名与两个计数不取自此处）。
	Next *Bundle
	// ReplaceItems 为 true 时以 Next.Items 整组替换插件清单。
	ReplaceItems bool
	// BumpRevision 规格字段实际变化：revision +1。
	BumpRevision bool
	// BumpRestart 请求重启：restart_seq +1。
	BumpRestart bool
	// Audit 与改动同一事务写入的操作记录；nil = 这次没有值得记录的变化，不写。
	Audit *AuditEntry
	// Skip 为 true 时仓储什么都不写（连 update_time 也不刷新）：登记一份已经登记过的文件时用。
	Skip bool
}

// 插件域哨兵错误：reason 与 api/plugin/v1 的 ErrorReason 枚举对齐。带细节的错误
// 由 invalidf / inUseError 以同一 code + reason 重新构造（errors.Is 仍与哨兵相等），
// 细节才能进到接口响应的 message 里。
var (
	// ErrBundleNotFound 目标插件包不存在。
	ErrBundleNotFound = errors.NotFound(pluginv1.ErrorReason_PLUGIN_BUNDLE_NOT_FOUND.String(), "plugin bundle not found")
	// ErrBundleNameExists 包名已被占用（全局唯一）。
	ErrBundleNameExists = errors.Conflict(pluginv1.ErrorReason_PLUGIN_BUNDLE_NAME_EXISTS.String(), "plugin bundle name already exists")
	// ErrItemNameExists 插件名已被另一个插件包占用（全局唯一）。
	ErrItemNameExists = errors.Conflict(pluginv1.ErrorReason_PLUGIN_ITEM_NAME_EXISTS.String(), "plugin name already owned by another bundle")
	// ErrBundleInvalid 插件包不合法：未知分组、格式错误、插件清单为空或重名、与内置实现重名、限额越界等。
	ErrBundleInvalid = errors.BadRequest(pluginv1.ErrorReason_PLUGIN_BUNDLE_INVALID.String(), "invalid plugin bundle")
	// ErrBundleInUse 插件仍被业务数据引用，拒绝删除插件包或从包里移除该插件。
	ErrBundleInUse = errors.Conflict(pluginv1.ErrorReason_PLUGIN_BUNDLE_IN_USE.String(), "plugin is still in use")
	// ErrBundleDisabled 插件包已停用，无法重启。
	ErrBundleDisabled = errors.Conflict(pluginv1.ErrorReason_PLUGIN_BUNDLE_DISABLED.String(), "plugin bundle is disabled")
	// ErrDiscoveryNotFound 没有在线的宿主实例上报过这份文件（分组 + 文件名 + 摘要）。
	ErrDiscoveryNotFound = errors.NotFound(pluginv1.ErrorReason_PLUGIN_DISCOVERY_NOT_FOUND.String(), "plugin file not found on any live host")
	// ErrBundleDigestExists 这份可执行文件（同一摘要）已登记在另一个插件包下。
	ErrBundleDigestExists = errors.Conflict(pluginv1.ErrorReason_PLUGIN_BUNDLE_DIGEST_EXISTS.String(), "this binary is already registered as another bundle")
)

// invalidf 构造带细节的 ErrBundleInvalid。
func invalidf(format string, args ...any) error {
	return errors.BadRequest(ErrBundleInvalid.Reason, fmt.Sprintf(format, args...))
}

// inUseError 构造带插件名的 ErrBundleInUse。
func inUseError(names []string) error {
	return errors.Conflict(ErrBundleInUse.Reason, "plugins still in use: "+strings.Join(names, ", "))
}

// UsageChecker 报告某分组下哪些插件名仍被业务数据引用，以及哪些名字被该分组的内置实现占用。
type UsageChecker interface {
	Group() string
	// Reserved 报告 name 是否与该分组的内置实现重名（如 cmdb 的 aliyun）。
	Reserved(name string) bool
	// InUse 返回 names 中仍被引用的那些（去重、升序）。
	InUse(ctx context.Context, names []string) ([]string, error)
}

// BundleReader 插件包只读仓储。
type BundleReader interface {
	// GetBundle 按 ID 查询插件包（含插件清单，不含实例汇总）；不存在返回 ErrBundleNotFound。
	GetBundle(ctx context.Context, id string) (*Bundle, error)
	// ListBundles 分页查询插件包（含插件清单与在线实例汇总）；page 从 1 起，
	// pageSize 上限 100，按创建时间倒序。
	ListBundles(ctx context.Context, filter BundleFilter, page, pageSize int64) ([]*Bundle, int64, error)
	// FindItem 按分组与插件名查找已登记的插件；不存在返回 (nil, nil)。
	FindItem(ctx context.Context, group, name string) (*Item, error)
	// ListItems 一条查询列出某分组下已登记的全部插件及其所属插件包的启用状态，按插件名升序。
	ListItems(ctx context.Context, group string) ([]*ItemInfo, error)
}

// InstanceReader 实例状态只读仓储。
type InstanceReader interface {
	// ListInstances 返回某插件包在各宿主实例上的状态（按 instance_id 升序）；
	// Stale 与 InSync 由数据库侧算好（数据库时钟、当前 revision）。
	ListInstances(ctx context.Context, bundleID string) ([]*Instance, error)
}

// BundleWriter 插件包写仓储。
type BundleWriter interface {
	// CreateBundle 登记插件包及其插件，并写入操作记录 audit（同一事务）；包名重复返回
	// ErrBundleNameExists，同一摘要已登记在别的包下返回 ErrBundleDigestExists，插件名已被
	// 别的包占用返回 ErrItemNameExists。
	CreateBundle(ctx context.Context, bundle *Bundle, audit *AuditEntry) error
	// MutateBundle 在一个事务里锁住目标行及其插件行（FOR UPDATE），把当前插件包（含插件清单）
	// 交给 mutate，再把它算出的改动与操作记录落库；update_time / update_user 恒刷新（改动标了
	// Skip 则什么都不写）。不存在返回 ErrBundleNotFound；mutate 返回的错误原样透传并回滚；
	// 新摘要已登记在别的包下返回 ErrBundleDigestExists；替换插件清单时插件名被别的包占用
	// 返回 ErrItemNameExists。
	MutateBundle(ctx context.Context, id string, mutate func(ctx context.Context, current *Bundle) (*BundleMutation, error)) error
	// DeleteBundle 在一个事务里锁住目标行及其插件行，guard 放行后硬删（插件与实例状态级联）
	// 并写入 guard 给出的操作记录；不存在返回 ErrBundleNotFound，guard 返回的错误原样透传。
	// 插件行的锁先于 guard：与「新建引用该插件的业务数据」（对插件行加共享锁）互斥，
	// 引用检查与删除之间不会再插进新的引用。
	DeleteBundle(ctx context.Context, id string, guard func(ctx context.Context, current *Bundle) (*AuditEntry, error)) error
}

// BundleRepo 插件包仓储接口，由 data 层实现（依赖倒置）。
type BundleRepo interface {
	BundleReader
	InstanceReader
	BundleWriter
	DiscoveryReader
	HostReader
	AuditReader
}

// BundleUsecase 插件包用例：承载规格校验、revision 递增判定、内置重名与引用检查。
type BundleUsecase struct {
	repo     BundleRepo
	checkers map[string][]UsageChecker // 分组 → 该分组的引用检查器
}

// NewBundleUsecase new a BundleUsecase.
func NewBundleUsecase(repo BundleRepo, checkers []UsageChecker) *BundleUsecase {
	byGroup := make(map[string][]UsageChecker, len(checkers))
	for _, c := range checkers {
		byGroup[c.Group()] = append(byGroup[c.Group()], c)
	}
	return &BundleUsecase{repo: repo, checkers: byGroup}
}

// itemNames 返回插件名（升序）。
func itemNames(items []Item) []string {
	names := make([]string, 0, len(items))
	for i := range items {
		names = append(names, items[i].Name)
	}
	slices.Sort(names)
	return names
}

// validateItems 校验插件清单：1–64 个、命名合法且不重复、展示名不超长；cmdb 分组每个
// 插件至少声明一个资源类型编码（至多 16 个，命名规则同插件名），其余分组不得声明。
func validateItems(group string, items []Item) error {
	if len(items) == 0 || len(items) > maxBundleItems {
		return invalidf("items must contain 1-%d plugins, got %d", maxBundleItems, len(items))
	}
	seen := make(map[string]struct{}, len(items))
	for i := range items {
		item := &items[i]
		if !pluginhost.NamePattern.MatchString(item.Name) {
			return invalidf("bad plugin name %q", item.Name)
		}
		if _, dup := seen[item.Name]; dup {
			return invalidf("duplicate plugin name %q", item.Name)
		}
		seen[item.Name] = struct{}{}
		if utf8.RuneCountInString(item.Title) > maxTitleLen {
			return invalidf("title of plugin %q exceeds %d chars", item.Name, maxTitleLen)
		}
		models := item.Meta.Models
		if group != pluginhost.GroupCMDB {
			if len(models) > 0 {
				return invalidf("plugin %q: models is only allowed in group %s", item.Name, pluginhost.GroupCMDB)
			}
			continue
		}
		if len(models) == 0 || len(models) > maxItemModels {
			return invalidf("plugin %q must list 1-%d models, got %d", item.Name, maxItemModels, len(models))
		}
		for _, model := range models {
			// 资源类型编码与包名 / 插件名同一命名规则。
			if !pluginhost.NamePattern.MatchString(model) {
				return invalidf("plugin %q: bad model code %q", item.Name, model)
			}
		}
	}
	return nil
}

// validateBundle 校验插件包整体（创建与更新后的结果共用）。SHA256 须已转小写。
func validateBundle(b *Bundle) error {
	if !pluginhost.ValidGroup(b.Group) {
		return invalidf("unknown group %q", b.Group)
	}
	if !pluginhost.NamePattern.MatchString(b.Name) {
		return invalidf("bad bundle name %q", b.Name)
	}
	if n := utf8.RuneCountInString(b.Version); n == 0 || n > maxVersionLen {
		return invalidf("version must be 1-%d chars", maxVersionLen)
	}
	if !pluginhost.FileNamePattern.MatchString(b.FileName) {
		return invalidf("bad file_name %q", b.FileName)
	}
	if !pluginhost.SHA256Pattern.MatchString(b.SHA256) {
		return invalidf("sha256 must be 64 hex chars")
	}
	if n := len(b.Signature); n != 0 && n != ed25519.SignatureSize {
		return invalidf("signature must be exactly %d bytes, got %d", ed25519.SignatureSize, n)
	}
	if utf8.RuneCountInString(b.Remark) > maxRemarkLen {
		return invalidf("remark exceeds %d chars", maxRemarkLen)
	}
	if err := b.Limits.Validate(); err != nil {
		return invalidf("%v", err)
	}
	return validateItems(b.Group, b.Items)
}

// checkReserved 拒绝与该分组内置实现重名的插件名。
func (uc *BundleUsecase) checkReserved(group string, items []Item) error {
	for _, c := range uc.checkers[group] {
		for i := range items {
			if c.Reserved(items[i].Name) {
				return invalidf("plugin name %q is reserved by a built-in of group %s", items[i].Name, group)
			}
		}
	}
	return nil
}

// checkUnused 这些插件名仍被业务数据引用时返回带名字的 ErrBundleInUse。
func (uc *BundleUsecase) checkUnused(ctx context.Context, group string, names []string) error {
	if len(names) == 0 {
		return nil
	}
	var used []string
	for _, c := range uc.checkers[group] {
		got, err := c.InUse(ctx, names)
		if err != nil {
			return fmt.Errorf("check plugin usage: %w", err)
		}
		used = append(used, got...)
	}
	if len(used) == 0 {
		return nil
	}
	slices.Sort(used)
	return inUseError(slices.Compact(used))
}

// load 读出插件包并按实例状态补上在线实例汇总。
func (uc *BundleUsecase) load(ctx context.Context, id string) (*Bundle, []*Instance, error) {
	bundle, err := uc.repo.GetBundle(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	instances, err := uc.repo.ListInstances(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	for _, inst := range instances {
		if inst.Stale {
			continue
		}
		bundle.InstanceTotal++
		if inst.Failed() {
			bundle.InstanceFailed++
		}
	}
	return bundle, instances, nil
}

// Create 登记插件包：校验规格、拒绝与内置实现重名的插件名、生成 ID；返回落库后的权威行。
// 不对接口开放（没有手工录入的入口）：只由 RegisterDiscovery 以宿主发现的文件为来源调用。
func (uc *BundleUsecase) Create(ctx context.Context, bundle *Bundle) (*Bundle, error) {
	bundle.SHA256 = strings.ToLower(bundle.SHA256)
	if err := validateBundle(bundle); err != nil {
		return nil, err
	}
	if err := uc.checkReserved(bundle.Group, bundle.Items); err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	bundle.ID = id
	if err := uc.repo.CreateBundle(ctx, bundle, createAudit(bundle)); err != nil {
		return nil, err
	}
	out, _, err := uc.load(ctx, id)
	return out, err
}

// applyUpdate 把更新套到当前行的副本上，返回改动后的插件包与「是否替换插件清单」。
func applyUpdate(current *Bundle, upd BundleUpdate) (*Bundle, bool) {
	next := *current
	if upd.Version != nil {
		next.Version = *upd.Version
	}
	if upd.FileName != nil {
		next.FileName = *upd.FileName
	}
	if upd.SHA256 != nil {
		next.SHA256 = strings.ToLower(*upd.SHA256)
	}
	if upd.Signature != nil {
		next.Signature = slices.Clone(*upd.Signature)
	}
	if upd.Limits != nil {
		next.Limits = *upd.Limits
	}
	if upd.Remark != nil {
		next.Remark = *upd.Remark
	}
	if upd.Items != nil {
		next.Items = slices.Clone(*upd.Items)
	}
	return &next, upd.Items != nil
}

// specChanged 报告规格字段（版本 / 文件名 / 摘要 / 签名 / 插件名集合 / 限额）是否变化；
// 备注、启停、插件的展示名与元数据不算规格。
func specChanged(current, next *Bundle) bool {
	return current.Version != next.Version ||
		current.FileName != next.FileName ||
		current.SHA256 != next.SHA256 ||
		!bytes.Equal(current.Signature, next.Signature) ||
		current.Limits != next.Limits ||
		!slices.Equal(itemNames(current.Items), itemNames(next.Items))
}

// removedNames 返回 current 有而 next 没有的插件名（升序）。
func removedNames(current, next []Item) []string {
	keep := make(map[string]struct{}, len(next))
	for i := range next {
		keep[next[i].Name] = struct{}{}
	}
	var removed []string
	for _, name := range itemNames(current) {
		if _, ok := keep[name]; !ok {
			removed = append(removed, name)
		}
	}
	return removed
}

// Update 更新插件包：只改传入的字段；规格字段实际变化时 revision +1。替换插件清单时
// 拒绝与内置实现重名的插件名，被移除的插件仍被引用返回 ErrBundleInUse。
// 不存在返回 ErrBundleNotFound；返回更新后的权威行。
// 经接口进来的更新只带限额与备注（见 BundleUpdate）。
func (uc *BundleUsecase) Update(ctx context.Context, id string, upd BundleUpdate) (*Bundle, error) {
	if err := uc.mutateUpdate(ctx, id, upd, false); err != nil {
		return nil, err
	}
	out, _, err := uc.load(ctx, id)
	return out, err
}

// mutateUpdate 是 Update 与 RegisterDiscovery（升级）共用的改动路径：校验、内置重名与引用
// 检查、revision 递增判定、操作记录都在锁定的当前行上算。skipUnchanged 为 true 且什么都
// 没变时不落库（登记一份已经登记过的文件）；否则即使没变也刷新 update_time，只是不记操作记录。
func (uc *BundleUsecase) mutateUpdate(ctx context.Context, id string, upd BundleUpdate, skipUnchanged bool) error {
	return uc.mutateUpdateGuarded(ctx, id, upd, skipUnchanged, nil)
}

// mutateUpdateGuarded 同 mutateUpdate，但先用 guard 对着锁住的当前行做一次校验（guard 可为 nil）：依赖
// 当前内容的前置条件（如「同版本号不能换内容」）放在这里判，而不是对着事务外读到的快照判。
func (uc *BundleUsecase) mutateUpdateGuarded(ctx context.Context, id string, upd BundleUpdate, skipUnchanged bool, guard func(current *Bundle) error) error {
	return uc.repo.MutateBundle(ctx, id, func(ctx context.Context, current *Bundle) (*BundleMutation, error) {
		if guard != nil {
			if err := guard(current); err != nil {
				return nil, err
			}
		}
		next, replaceItems := applyUpdate(current, upd)
		if err := validateBundle(next); err != nil {
			return nil, err
		}
		if replaceItems {
			if err := uc.checkReserved(next.Group, next.Items); err != nil {
				return nil, err
			}
			if err := uc.checkUnused(ctx, next.Group, removedNames(current.Items, next.Items)); err != nil {
				return nil, err
			}
		}
		changed := changedFields(current, next)
		if skipUnchanged && len(changed) == 0 {
			return &BundleMutation{Next: current, Skip: true}, nil
		}
		return &BundleMutation{
			Next:         next,
			ReplaceItems: replaceItems,
			BumpRevision: specChanged(current, next),
			Audit:        updateAudit(current, next, changed),
		}, nil
	})
}

// SetEnabled 启停插件包（不改 revision）；不存在返回 ErrBundleNotFound。
func (uc *BundleUsecase) SetEnabled(ctx context.Context, id string, enabled bool) (*Bundle, error) {
	err := uc.repo.MutateBundle(ctx, id, func(_ context.Context, current *Bundle) (*BundleMutation, error) {
		next := *current
		next.Enabled = enabled
		return &BundleMutation{Next: &next, Audit: enableAudit(current.Enabled, enabled)}, nil
	})
	if err != nil {
		return nil, err
	}
	out, _, err := uc.load(ctx, id)
	return out, err
}

// Restart 请求重启：restart_seq +1；已停用返回 ErrBundleDisabled，不存在返回 ErrBundleNotFound。
func (uc *BundleUsecase) Restart(ctx context.Context, id string) (*Bundle, error) {
	err := uc.repo.MutateBundle(ctx, id, func(_ context.Context, current *Bundle) (*BundleMutation, error) {
		if !current.Enabled {
			return nil, ErrBundleDisabled
		}
		return &BundleMutation{Next: current, BumpRestart: true, Audit: &AuditEntry{Action: AuditRestart}}, nil
	})
	if err != nil {
		return nil, err
	}
	out, _, err := uc.load(ctx, id)
	return out, err
}

// Delete 删除插件包（插件与实例状态级联）；其插件仍被业务数据引用返回 ErrBundleInUse，
// 不存在返回 ErrBundleNotFound。
func (uc *BundleUsecase) Delete(ctx context.Context, id string) error {
	return uc.repo.DeleteBundle(ctx, id, func(ctx context.Context, current *Bundle) (*AuditEntry, error) {
		if err := uc.checkUnused(ctx, current.Group, itemNames(current.Items)); err != nil {
			return nil, err
		}
		return &AuditEntry{Action: AuditDelete}, nil
	})
}

// Get 查询插件包详情：包（含插件清单与在线实例汇总）+ 各宿主实例上报的状态。
func (uc *BundleUsecase) Get(ctx context.Context, id string) (*Bundle, []*Instance, error) {
	return uc.load(ctx, id)
}

// List 分页查询插件包；分组过滤须是已知分组，分页参数先规整再委托仓储。
func (uc *BundleUsecase) List(ctx context.Context, filter BundleFilter, page, pageSize int64) ([]*Bundle, int64, error) {
	if filter.Group != "" && !pluginhost.ValidGroup(filter.Group) {
		return nil, 0, invalidf("unknown group %q", filter.Group)
	}
	page, pageSize = paging.Normalize(page, pageSize)
	return uc.repo.ListBundles(ctx, filter, page, pageSize)
}

// FindItem 按分组与插件名查找已登记的插件；不存在返回 (nil, nil)。
func (uc *BundleUsecase) FindItem(ctx context.Context, group, name string) (*Item, error) {
	return uc.repo.FindItem(ctx, group, name)
}

// ListItems 列出某分组下已登记的全部插件及其所属插件包的启用状态（按插件名升序）；
// 分组须是已知分组。
func (uc *BundleUsecase) ListItems(ctx context.Context, group string) ([]*ItemInfo, error) {
	if !pluginhost.ValidGroup(group) {
		return nil, invalidf("unknown group %q", group)
	}
	return uc.repo.ListItems(ctx, group)
}
