package biz

import (
	"bytes"
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

// 操作记录的动作（audit_event.action，module = plugin）。
const (
	// AuditCreate 登记了插件包。
	AuditCreate = "create"
	// AuditUpgrade 换了可执行文件（摘要或文件名变了）。
	AuditUpgrade = "upgrade"
	// AuditUpdate 改了其余信息（版本号 / 签名 / 插件清单 / 限额 / 备注）。
	AuditUpdate = "update"
	// AuditEnable 启用。
	AuditEnable = "enable"
	// AuditDisable 停用。
	AuditDisable = "disable"
	// AuditRestart 请求重启。
	AuditRestart = "restart"
	// AuditDelete 删除。
	AuditDelete = "delete"
)

// AuditObjectBundle 操作记录的对象类型：插件包（对象标识是包的 ID，scope 是所属分组）。
const AuditObjectBundle = "bundle"

// auditModule 插件管理在统一变更记录（audit_event）里的模块声明。
var auditModule = auditevent.MustModule("plugin", "插件管理",
	[]auditevent.Object{{Type: AuditObjectBundle, Name: "插件包"}},
	[]auditevent.Action{
		{Code: AuditCreate, Name: "登记"},
		{Code: AuditUpgrade, Name: "升级"},
		{Code: AuditUpdate, Name: "修改"},
		{Code: AuditEnable, Name: "启用"},
		{Code: AuditDisable, Name: "停用"},
		{Code: AuditRestart, Name: "重启"},
		{Code: AuditDelete, Name: "删除"},
	})

// AuditModule 插件管理的变更记录模块声明（组合根据此登记进审计中心）。
func AuditModule() auditevent.Module { return auditModule }

// AuditDetail 操作记录的变更摘要（audit_event.detail 的 jsonb 结构）；随动作只填其中一部分，
// 全空即 {}。
type AuditDetail struct {
	// Version / SHA256 / FileName 变更后的版本号、摘要、文件名（create / upgrade）。
	Version  string `json:"version,omitempty"`
	SHA256   string `json:"sha256,omitempty"`
	FileName string `json:"file_name,omitempty"`
	// FromVersion / FromSHA256 / FromFileName 变更前的值（upgrade）。
	FromVersion  string `json:"from_version,omitempty"`
	FromSHA256   string `json:"from_sha256,omitempty"`
	FromFileName string `json:"from_file_name,omitempty"`
	// Plugins 变更后的插件名，升序（create / upgrade）。
	Plugins []string `json:"plugins,omitempty"`
	// Changed 变了哪些字段（update）。
	Changed []string `json:"changed,omitempty"`
}

// AuditEntry 一次变更要留下的操作记录：动作与摘要由用例层在锁定的当前行上决定，
// 仓储在同一事务内落库（记录标识、操作者、时间由仓储补齐）。
type AuditEntry struct {
	Action string
	Detail AuditDetail
}

// Audit 一条已落库的操作记录。
type Audit struct {
	ID         string
	BundleID   string
	Group      string
	BundleName string
	Action     string
	// Detail 变更摘要（jsonb 解码后的对象，结构见 AuditDetail）。
	Detail map[string]any
	// OperatorID 操作者（用户 ID）；内部任务为空。OperatorName 其显示名，查不到为空。
	OperatorID   string
	OperatorName string
	CreateTime   time.Time
}

// AuditFilter 操作记录过滤条件；空串表示不过滤。
type AuditFilter struct {
	BundleID string
}

// AuditReader 操作记录只读仓储。
type AuditReader interface {
	// ListAudits 分页查询操作记录，按发生时间倒序（同一时刻按记录标识倒序）；
	// page 从 1 起，pageSize 上限 100。
	ListAudits(ctx context.Context, filter AuditFilter, page, pageSize int64) ([]*Audit, int64, error)
}

// createAudit 登记插件包的操作记录。
func createAudit(b *Bundle) *AuditEntry {
	return &AuditEntry{Action: AuditCreate, Detail: AuditDetail{
		Version: b.Version, SHA256: b.SHA256, FileName: b.FileName, Plugins: itemNames(b.Items),
	}}
}

// enableAudit 启停的操作记录；状态没变返回 nil（不记）。
func enableAudit(was, now bool) *AuditEntry {
	switch {
	case was == now:
		return nil
	case now:
		return &AuditEntry{Action: AuditEnable}
	default:
		return &AuditEntry{Action: AuditDisable}
	}
}

// itemsEqual 报告两份插件清单是否完全相同（插件名、展示名、资源类型；与顺序无关）。
func itemsEqual(a, b []Item) bool {
	if len(a) != len(b) {
		return false
	}
	byName := func(x, y Item) int { return cmp.Compare(x.Name, y.Name) }
	a, b = slices.Clone(a), slices.Clone(b)
	slices.SortFunc(a, byName)
	slices.SortFunc(b, byName)
	for i := range a {
		if a[i].Name != b[i].Name || a[i].Title != b[i].Title || !slices.Equal(a[i].Meta.Models, b[i].Meta.Models) {
			return false
		}
	}
	return true
}

// changedFields 返回 Update 实际改动了的字段名（接口字段名，固定顺序）；什么都没变返回空。
func changedFields(current, next *Bundle) []string {
	var changed []string
	add := func(differs bool, name string) {
		if differs {
			changed = append(changed, name)
		}
	}
	add(current.Version != next.Version, "version")
	add(current.FileName != next.FileName, "file_name")
	add(current.SHA256 != next.SHA256, "sha256")
	add(!bytes.Equal(current.Signature, next.Signature), "signature")
	add(!itemsEqual(current.Items, next.Items), "items")
	add(current.Limits != next.Limits, "limits")
	add(current.Remark != next.Remark, "remark")
	return changed
}

// updateAudit 更新的操作记录：换了可执行文件（摘要或文件名变了）记 upgrade，带前后的版本 /
// 摘要 / 文件名与新的插件名；其余变化记 update，带变了哪些字段；什么都没变返回 nil（不记）。
func updateAudit(current, next *Bundle, changed []string) *AuditEntry {
	switch {
	case len(changed) == 0:
		return nil
	case current.SHA256 != next.SHA256 || current.FileName != next.FileName:
		return &AuditEntry{Action: AuditUpgrade, Detail: AuditDetail{
			Version: next.Version, SHA256: next.SHA256, FileName: next.FileName,
			FromVersion: current.Version, FromSHA256: current.SHA256, FromFileName: current.FileName,
			Plugins: itemNames(next.Items),
		}}
	default:
		return &AuditEntry{Action: AuditUpdate, Detail: AuditDetail{Changed: changed}}
	}
}

// ListAudits 分页查询操作记录；bundleID 非空时只看该插件包的（须是合法 UUID）。
func (uc *BundleUsecase) ListAudits(ctx context.Context, filter AuditFilter, page, pageSize int64) ([]*Audit, int64, error) {
	if filter.BundleID != "" && !idgen.IsUUIDFold(filter.BundleID) {
		return nil, 0, invalidf("bundle_id must be a uuid")
	}
	page, pageSize = paging.Normalize(page, pageSize)
	return uc.repo.ListAudits(ctx, filter, page, pageSize)
}
