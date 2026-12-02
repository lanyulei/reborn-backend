package biz

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/pluginhost"

	"github.com/go-kratos/kratos/v3/errors"
)

// MaxListRows 不分页的列表（已发现的文件、宿主实例）至多返回的行数。
const MaxListRows = 500

// DiscoveryStatus 已发现的文件与登记表的关系。
type DiscoveryStatus string

const (
	// DiscoveryNew 未登记：没有插件包用这份文件，也没有同名插件包。
	DiscoveryNew DiscoveryStatus = "new"
	// DiscoveryRegistered 已登记：有插件包登记的正是这份文件（摘要相同）。
	DiscoveryRegistered DiscoveryStatus = "registered"
	// DiscoveryUpgrade 可升级：同一分组下有同名插件包，但登记的是另一份文件。
	DiscoveryUpgrade DiscoveryStatus = "upgrade"
	// DiscoveryPrevious 旧版本：同名插件包登记的是另一份文件，而这份是它升级之前用过的。登记它就是回退。
	DiscoveryPrevious DiscoveryStatus = "previous"
	// DiscoveryInvalid 不可登记，原因见 Discovery.Problem。
	DiscoveryInvalid DiscoveryStatus = "invalid"
)

// DiscoveryRecord 仓储按（分组、文件名、摘要）聚合在线上报行的结果（事实，未经解读）。
type DiscoveryRecord struct {
	Group     string
	FileName  string
	SHA256    string
	SizeBytes int64
	// Manifest 清单的 JSON 原文；仅当每一行都有清单且全部相同时非空。
	Manifest []byte
	// ManifestError 第一条非空的清单错误（按实例标识升序）；没有为空。
	ManifestError string
	// ManifestDiffers 各实例读到的清单不一致（含有的实例有、有的没有）。
	ManifestDiffers bool
	// Signature 签名；仅当 Signed 时非空。Signed = 每一行都有签名且逐字节相同。
	Signature []byte
	Signed    bool
	// SignatureVerified 每一行的签名都通过了所在实例受信公钥的验证。
	SignatureVerified bool
	// InstanceIDs 持有这份文件的在线宿主实例，升序。
	InstanceIDs []string
}

// Discovery 一份已发现的文件：聚合结果 + 清单解读 + 与登记表的关系。
type Discovery struct {
	Group     string
	FileName  string
	SHA256    string
	SizeBytes int64
	// Manifest 清单；各实例一致且解码通过时非 nil（分组不符时也保留，便于展示）。
	Manifest *pluginhost.Manifest
	// Problem 不可登记的原因；可登记时为空。
	Problem           string
	Signed            bool
	SignatureVerified bool
	// Signature 签名；未签名为空。
	Signature   []byte
	InstanceIDs []string
	// HostTotal 该分组在线的宿主实例总数。
	HostTotal int64
	Status    DiscoveryStatus
	// BundleID / CurrentVersion / CurrentSHA256 对应的插件包（仅已登记 / 可升级）。
	BundleID       string
	CurrentVersion string
	CurrentSHA256  string
}

// Host 插件宿主实例的心跳（宿主每轮比对时上报）。
type Host struct {
	InstanceID        string
	Group             string
	Isolation         string
	SignatureRequired bool
	Conflict          bool
	StartTime         time.Time
	ReportTime        time.Time
	// Stale 超过 2 分钟未上报（按数据库时钟判定）。
	Stale bool
}

// DiscoveryRegistration 登记一份已发现文件的入参：Group + FileName + SHA256 指定文件；
// Limits / Enabled / Remark 只在新建插件包时生效。
type DiscoveryRegistration struct {
	Group    string
	FileName string
	SHA256   string
	Limits   pluginhost.Limits
	Enabled  bool
	Remark   string
}

// DiscoveryReader 宿主上报的发现结果的只读仓储。「在线」一律指最近 2 分钟内上报过（数据库时钟）。
type DiscoveryReader interface {
	// ListDiscoveries 按（分组、文件名、摘要）聚合在线的发现行；group 为空 = 全部分组。
	// 按分组、文件名、摘要升序，至多 MaxListRows 条。
	ListDiscoveries(ctx context.Context, group string) ([]*DiscoveryRecord, error)
	// GetDiscovery 取恰好这一份文件的聚合结果；没有在线实例上报过返回 (nil, nil)。
	GetDiscovery(ctx context.Context, group, fileName, sha256 string) (*DiscoveryRecord, error)
	// LiveHostTotals 各分组在线的宿主实例数（分组 → 个数）。
	LiveHostTotals(ctx context.Context) (map[string]int64, error)
	// FindBundles 一条查询取回摘要在 sha256s 里或包名在 names 里的插件包（不含插件清单与实例汇总）。
	FindBundles(ctx context.Context, sha256s, names []string) ([]*Bundle, error)
	// PreviousDigests 各插件包升级之前用过的摘要（取自操作记录）：插件包 ID → 摘要列表。
	PreviousDigests(ctx context.Context, bundleIDs []string) (map[string][]string, error)
}

// HostReader 宿主实例心跳的只读仓储。
type HostReader interface {
	// ListHosts 返回宿主实例（含已下线的，Stale 由数据库侧算好）；group 为空 = 全部分组。
	// 按分组、实例标识升序，至多 MaxListRows 条。
	ListHosts(ctx context.Context, group string) ([]*Host, error)
}

// 清单问题的固定措辞（其余问题直接取宿主上报的错误或解码错误）。
const (
	problemManifestDiffers = "manifest differs between instances"
	problemManifestMissing = "manifest is missing"
)

// interpret 解读聚合结果：解码清单并给出第一个适用的问题——宿主上报的清单错误、各实例清单
// 不一致、清单缺失、清单不合法、清单的分组与发现它的分组不符。
func interpret(rec *DiscoveryRecord) *Discovery {
	d := &Discovery{
		Group:             rec.Group,
		FileName:          rec.FileName,
		SHA256:            rec.SHA256,
		SizeBytes:         rec.SizeBytes,
		Signed:            rec.Signed,
		SignatureVerified: rec.SignatureVerified,
		InstanceIDs:       rec.InstanceIDs,
	}
	if rec.Signed {
		d.Signature = rec.Signature
	}
	switch {
	case rec.ManifestError != "":
		d.Problem = rec.ManifestError
	case rec.ManifestDiffers:
		d.Problem = problemManifestDiffers
	case len(rec.Manifest) == 0:
		d.Problem = problemManifestMissing
	default:
		manifest, err := pluginhost.DecodeManifest(rec.Manifest)
		if err != nil {
			d.Problem = err.Error()
			break
		}
		d.Manifest = manifest
		if manifest.Group != rec.Group {
			d.Problem = "manifest is for group " + manifest.Group
		}
	}
	return d
}

// classify 给出与登记表的关系：有问题 → 不可登记；有插件包登记了同一摘要 → 已登记；
// 同一分组下有同名插件包 → 可升级；否则未登记。bundles 是按摘要 / 包名取回的候选。
func classify(d *Discovery, bundles []*Bundle) {
	if d.Problem != "" {
		d.Status = DiscoveryInvalid
		return
	}
	d.Status = DiscoveryNew
	var match *Bundle
	for _, b := range bundles {
		if b.SHA256 == d.SHA256 {
			d.Status, match = DiscoveryRegistered, b
			break
		}
		if b.Name == d.Manifest.Bundle && b.Group == d.Group {
			d.Status, match = DiscoveryUpgrade, b
		}
	}
	// 同名插件包、同一个版本号，内容却不同：不是升级。要么文件被改动过，要么发布时忘了改版本号——
	// 两种情况都不能当成新版本登记。
	if d.Status == DiscoveryUpgrade && match.Version == d.Manifest.Version {
		d.Status, d.Problem = DiscoveryInvalid, sameVersionProblem(match)
	}
	if match != nil {
		d.BundleID, d.CurrentVersion, d.CurrentSHA256 = match.ID, match.Version, match.SHA256
	}
	// 同名插件包已经登记在别的分组：不是「未登记」——登记必然冲突（包名全局唯一），列表里就说清楚。
	if d.Status == DiscoveryNew {
		for _, b := range bundles {
			if b.Name == d.Manifest.Bundle && b.Group != d.Group {
				d.Status, d.Problem = DiscoveryInvalid, fmt.Sprintf("bundle name %q is already registered in group %s", b.Name, b.Group)
				return
			}
		}
	}
}

// sameVersionProblem 「版本号相同、内容不同」的说明。
func sameVersionProblem(registered *Bundle) string {
	return fmt.Sprintf("content differs from the registered file of the same version %s (registered sha256 %s): the file was modified, or a new build was published without changing its version",
		registered.Version, registered.SHA256)
}

// ListDiscoveries 列出各宿主实例发现的文件及其与登记表的关系；分组过滤须是已知分组。
// 三条查询：聚合发现行、各分组在线实例数、按摘要 / 包名取候选插件包。
func (uc *BundleUsecase) ListDiscoveries(ctx context.Context, group string) ([]*Discovery, error) {
	if group != "" && !pluginhost.ValidGroup(group) {
		return nil, invalidf("unknown group %q", group)
	}
	records, err := uc.repo.ListDiscoveries(ctx, group)
	if err != nil {
		return nil, err
	}
	if len(records) == 0 {
		return nil, nil
	}
	totals, err := uc.repo.LiveHostTotals(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]*Discovery, 0, len(records))
	var sha256s, names []string
	for _, rec := range records {
		d := interpret(rec)
		d.HostTotal = totals[d.Group]
		if d.Problem == "" {
			sha256s = append(sha256s, d.SHA256)
			names = append(names, d.Manifest.Bundle)
		}
		out = append(out, d)
	}
	var bundles []*Bundle
	if len(sha256s) > 0 {
		if bundles, err = uc.repo.FindBundles(ctx, sha256s, names); err != nil {
			return nil, err
		}
	}
	var upgrading []string
	for _, d := range out {
		classify(d, bundles)
		if d.Status == DiscoveryUpgrade && !slices.Contains(upgrading, d.BundleID) {
			upgrading = append(upgrading, d.BundleID)
		}
	}
	// 「可升级」里把旧版本分出来：升级之后旧文件多半还留在插件目录里，不能一直当成待处理的新版本。
	if len(upgrading) > 0 {
		previous, err := uc.repo.PreviousDigests(ctx, upgrading)
		if err != nil {
			return nil, err
		}
		for _, d := range out {
			if d.Status == DiscoveryUpgrade && slices.Contains(previous[d.BundleID], d.SHA256) {
				d.Status = DiscoveryPrevious
			}
		}
	}
	return out, nil
}

// itemsFromManifest 把清单里的插件转成插件清单。
func itemsFromManifest(m *pluginhost.Manifest) []Item {
	items := make([]Item, 0, len(m.Plugins))
	for _, p := range m.Plugins {
		items = append(items, Item{Name: p.Name, Title: p.Title, Meta: pluginhost.ItemMeta{Models: p.Models}})
	}
	return items
}

// RegisterDiscovery 登记一份已发现的文件，登记信息全部取自它的清单：
// 同名插件包不存在 → 新建（与 Create 同一条校验路径）；同一分组下已存在 → 升级为这份文件
// （与 Update 同一条路径：版本 / 文件名 / 摘要 / 签名 / 插件清单，未签名则清除签名；限额、
// 备注、启停不动），已是这份文件则什么都不写；同名包在别的分组 → ErrBundleNameExists。
// 没有在线实例上报过这份文件返回 ErrDiscoveryNotFound，文件不可登记返回 ErrBundleInvalid。
// 返回插件包与「是否新建」。
func (uc *BundleUsecase) RegisterDiscovery(ctx context.Context, in DiscoveryRegistration) (*Bundle, bool, error) {
	in.SHA256 = strings.ToLower(in.SHA256)
	switch {
	case !pluginhost.ValidGroup(in.Group):
		return nil, false, invalidf("unknown group %q", in.Group)
	case !pluginhost.FileNamePattern.MatchString(in.FileName):
		return nil, false, invalidf("bad file_name %q", in.FileName)
	case !pluginhost.SHA256Pattern.MatchString(in.SHA256):
		return nil, false, invalidf("sha256 must be 64 hex chars")
	}
	rec, err := uc.repo.GetDiscovery(ctx, in.Group, in.FileName, in.SHA256)
	if err != nil {
		return nil, false, err
	}
	if rec == nil {
		return nil, false, ErrDiscoveryNotFound
	}
	d := interpret(rec)
	if d.Problem != "" {
		return nil, false, invalidf("file %s cannot be registered: %s", in.FileName, d.Problem)
	}
	manifest := d.Manifest
	candidates, err := uc.repo.FindBundles(ctx, nil, []string{manifest.Bundle})
	if err != nil {
		return nil, false, err
	}
	var existing *Bundle
	for _, b := range candidates {
		if b.Name == manifest.Bundle {
			existing = b
		}
	}
	items := itemsFromManifest(manifest)
	if existing == nil {
		out, err := uc.Create(ctx, &Bundle{
			Group:     in.Group,
			Name:      manifest.Bundle,
			Version:   manifest.Version,
			FileName:  in.FileName,
			SHA256:    in.SHA256,
			Signature: d.Signature,
			Items:     items,
			Limits:    in.Limits,
			Enabled:   in.Enabled,
			Remark:    in.Remark,
		})
		return out, err == nil, err
	}
	if existing.Group != in.Group {
		return nil, false, errors.Conflict(ErrBundleNameExists.Reason,
			fmt.Sprintf("bundle name %q is already registered in group %s", existing.Name, existing.Group))
	}
	signature := d.Signature
	if signature == nil {
		signature = []byte{}
	}
	upd := BundleUpdate{
		Version:   &manifest.Version,
		FileName:  &in.FileName,
		SHA256:    &in.SHA256,
		Signature: &signature,
		Items:     &items,
	}
	// 「同版本号、内容不同」「登记过签名的包换成没签名的文件」这两项要对着锁住的当前行判（上面读到的
	// existing 是没加锁的快照：两台宿主同时登记两份不同内容、同一个版本号的文件时，各自都看不到对方）。
	guard := func(current *Bundle) error {
		if current.Group != in.Group {
			return errors.Conflict(ErrBundleNameExists.Reason, fmt.Sprintf("bundle name %q is already registered in group %s", current.Name, current.Group))
		}
		if current.SHA256 != in.SHA256 && current.Version == manifest.Version {
			return invalidf("file %s cannot be registered: %s", in.FileName, sameVersionProblem(current))
		}
		// 升级时若某台宿主漏放了签名文件，发现记录里就没有签名：不能就此把已登记的签名清掉——要求签名
		// 的实例会从此全部拒绝加载这个包。要么补上签名文件再登记，要么由维护者明确地编辑签名。
		if len(current.Signature) > 0 && len(signature) == 0 && current.SHA256 != in.SHA256 {
			return invalidf("file %s cannot be registered: the registered bundle is signed but this file has no signature; add the signature file (or edit the bundle's signature explicitly)", in.FileName)
		}
		return nil
	}
	if err := uc.mutateUpdateGuarded(ctx, existing.ID, upd, true, guard); err != nil {
		return nil, false, err
	}
	out, _, err := uc.load(ctx, existing.ID)
	return out, false, err
}

// ListHosts 列出插件宿主实例的心跳；分组过滤须是已知分组。
func (uc *BundleUsecase) ListHosts(ctx context.Context, group string) ([]*Host, error) {
	if group != "" && !pluginhost.ValidGroup(group) {
		return nil, invalidf("unknown group %q", group)
	}
	return uc.repo.ListHosts(ctx, group)
}
