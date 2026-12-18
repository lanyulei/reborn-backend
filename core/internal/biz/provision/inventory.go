package biz

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// uniqueTruncate 名称不超过 max 个字符时原样返回；超长时截断并接上 seed 的短摘要：截断之后仍然唯一，且每次生成的
// 名字相同（否则每轮快照都会改名）。
func uniqueTruncate(name string, max int, seed string) string {
	if utf8.RuneCountInString(name) <= max {
		return name
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(seed)) // hash.Hash 的 Write 不返回错误
	const suffix = 9             // "~" + 8 位十六进制
	return string([]rune(name)[:max-suffix]) + fmt.Sprintf("~%08x", h.Sum32())
}

// inventorySourceName 云账号的兜底采集源的名称。云账号名本身最长 64 个字符，加上前缀会超过采集源名称的上限；
// 前 55 个字符相同的超长账号名截断后靠摘要区分，不会共用一个采集源。
func inventorySourceName(a *Account) string {
	return uniqueTruncate(inventorySourcePrefix+a.Name, inventorySourceNameMax, a.ID)
}

// inventoryName 登记兜底写进资源管理的展示名：「栈名/栈内地址」。资源管理要求同一模型下名称唯一，而不同的栈里
// 常有同样的地址（各有一个 x_vm.web），只用地址会撞名、后写的那条被跳过。
func inventoryName(r *AccountResource) string {
	return uniqueTruncate(r.StackName+"/"+r.Address, inventoryNameMax, r.StackID+"/"+r.Address)
}

// 与资源管理的三处对接（设计 7.5、7.8），都只写平台自己的记录，不碰云上的资源：
//
//  1. 登记兜底（InventoryUsecase）：云账号没有关联云采集源时，栈管着的资源在资源管理里没有登记。资源编排为这样的
//     账号建一个自己的推送型采集源，每次执行改动过云上资源之后把账号下全部栈的资源清单写成一份快照。
//  2. 疑似孤儿（OrphanScanUsecase）：云采集把云上标签带回来之后，带着栈标签却不在任何栈的状态里的资源登记为
//     疑似孤儿——只凭标签，只提示、不锁定栈。
//  3. 属性变化触发核对（CIChangeConsumer）：云采集对账改了受管资源的属性时请求一次只读核对。

// InventoryResource 写进推送型采集源的一个资源。
type InventoryResource struct {
	// ModelCode 资源管理的模型；ExternalID 云上标识；Name 展示名（栈里的资源地址）。
	ModelCode, ExternalID, Name string
	// Provider 云厂商（资源管理 provider 字段的取值）；Region 地域。
	Provider, Region string
}

// ManagedInventory 登记兜底用到的资源管理能力（组合根以 cmdb 域适配）；nil = 不做登记兜底。
type ManagedInventory interface {
	// EnsureSource 找到名为 name 的推送型采集源，没有就建一个（登记 models 这些资源类型）。返回采集源标识。
	EnsureSource(ctx context.Context, name string, models []string) (string, error)
	// Push 写入一份快照：full 为真 = 采集源此刻的全部资源（没列出的按消失处理）；否则只更新 / 新建列出的。
	// authoritative 是全量快照的权威范围（资源管理的模型编码）：声明这份快照对这些模型是权威的，包括结果为空——
	// 资源管理对它们即使一条都没有也做消失判定（不声明时空快照、某一类清零都受空集保护，不起作用）。增量时被忽略。
	Push(ctx context.Context, sourceID string, resources []InventoryResource, full bool, authoritative []string) error
}

// TaggedResource 资源管理里一个带栈标签的云资源。
type TaggedResource struct {
	// CIID 资源管理里的资源标识（翻页游标）；StackID 栈标签的取值（来自云上，未经核对）。
	CIID, ModelCode, Name, ExternalID, StackID string
}

// InventoryIndex 对资源管理登记的只读查询（组合根以 cmdb 域适配）；nil = 不查（栈资源不显示登记情况、不扫孤儿）。
type InventoryIndex interface {
	// Registered 这些云上标识里哪些在资源管理里有登记：云上标识 → 资源标识（同一标识多条登记取任一）。
	Registered(ctx context.Context, externalIDs []string) (map[string]string, error)
	// StackTagged 某个采集源采到的、带栈标签的在用资源；after 为上一页最后一条的 CIID（空 = 从头），按它升序。
	StackTagged(ctx context.Context, sourceID, after string, limit int) ([]TaggedResource, error)
}

// AccountResource 云账号下某个栈状态里的一个资源。
type AccountResource struct {
	StackID, StackName, Region, Address, Type, ExternalID string
}

// DirtyAccount 领到的待写清单的云账号，带着领取时读到的脏标记。
type DirtyAccount struct {
	*Account
	// DirtyTime 领取时账号上的脏标记时间：写完清单后只有标记仍是这个值才清掉（见 InventoryDone）。
	DirtyTime time.Time
}

// AccountInventoryRepo 云账号一侧为登记兜底与孤儿扫描服务的读写。
type AccountInventoryRepo interface {
	// MarkDirty 记下「这个云账号的资源清单要重新写进推送型采集源」：无条件把标记写成数据库此刻的时间——已有标记
	// 时也要刷新，否则「清单读完之后、标记清掉之前」落账的变化会随那次清掉一起丢。只对没有关联云采集源的账号生效。
	// 账号行正被登记兜底循环锁着时，本语句等它提交（它持锁期间只读本域的表、往资源管理写一份快照，都是库内操作）。
	MarkDirty(ctx context.Context, tx txrun.Tx, accountID string) error
	// ClaimDirty 领取一个待写清单的云账号并对账号行加排它锁（跳过被锁的与 exclude 里的）；没有返回 nil。
	ClaimDirty(ctx context.Context, tx txrun.Tx, exclude []string) (*DirtyAccount, error)
	// InventoryDone 清单已写入：记下采集源（sourceID 为空 = 不动），并且只在脏标记仍等于领取时读到的 claimed 时
	// 清掉它——期间又被标脏的留着，下一轮再写。返回标记是否清掉了。
	InventoryDone(ctx context.Context, tx txrun.Tx, accountID, sourceID string, claimed time.Time) (bool, error)
	// ClaimOrphanScan 领取一个关联了云采集源、距上次扫描超过 interval 的云账号，并把扫描时间置为现在
	// （一条语句，跳过被锁的）；没有返回 nil。
	ClaimOrphanScan(ctx context.Context, tx txrun.Tx, interval time.Duration) (*Account, error)
	// Resources 账号下未删除的栈的状态里、类型在 types 之内且有云上标识的资源，按（栈、地址）升序从
	// （afterStack, afterAddress）之后取至多 limit 条。
	Resources(ctx context.Context, accountID string, types []string, afterStack, afterAddress string, limit int) ([]AccountResource, error)
	// Owned 这些云上标识里，哪些在账号下某个未删除的栈的状态里。
	Owned(ctx context.Context, accountID string, externalIDs []string) (map[string]struct{}, error)
	// OrphanStacks 账号下还有「资源管理发现的待处理孤儿项」的栈。
	OrphanStacks(ctx context.Context, accountID string) ([]string, error)
}

// EventGate 事件总线的消费门闩（data 层实现）：处理器在业务事务里先过门闩，重复投递按成功处理。
type EventGate interface {
	Consume(ctx context.Context, tx txrun.Tx, consumer, eventID string) (bool, error)
}

// ---------------------------------------------------------------------------
// 资源类型 → 资源管理的模型
// ---------------------------------------------------------------------------

// inventoryModels 登记兜底认识的资源类型（OpenTofu provider 的资源类型名）对应的资源管理模型。只列云上标识
// （状态里的 id 属性）就是云厂商实例 ID 的类型；不在表里的资源不登记。
var inventoryModels = map[string]string{
	"alicloud_instance": cmdbcontract.ModelCloudHost, "tencentcloud_instance": cmdbcontract.ModelCloudHost,
	"huaweicloud_compute_instance": cmdbcontract.ModelCloudHost, "aws_instance": cmdbcontract.ModelCloudHost,

	"alicloud_db_instance": cmdbcontract.ModelCloudDatabase, "tencentcloud_mysql_instance": cmdbcontract.ModelCloudDatabase,
	"tencentcloud_postgresql_instance": cmdbcontract.ModelCloudDatabase, "huaweicloud_rds_instance": cmdbcontract.ModelCloudDatabase,
	"aws_db_instance": cmdbcontract.ModelCloudDatabase,

	"alicloud_disk": cmdbcontract.ModelCloudDisk, "alicloud_ecs_disk": cmdbcontract.ModelCloudDisk,
	"tencentcloud_cbs_storage": cmdbcontract.ModelCloudDisk, "huaweicloud_evs_volume": cmdbcontract.ModelCloudDisk,
	"aws_ebs_volume": cmdbcontract.ModelCloudDisk,

	"alicloud_vpc": cmdbcontract.ModelCloudVPC, "tencentcloud_vpc": cmdbcontract.ModelCloudVPC,
	"huaweicloud_vpc": cmdbcontract.ModelCloudVPC, "aws_vpc": cmdbcontract.ModelCloudVPC,

	"alicloud_vswitch": cmdbcontract.ModelCloudSubnet, "tencentcloud_subnet": cmdbcontract.ModelCloudSubnet,
	"huaweicloud_vpc_subnet": cmdbcontract.ModelCloudSubnet, "aws_subnet": cmdbcontract.ModelCloudSubnet,

	"alicloud_eip": cmdbcontract.ModelCloudEIP, "alicloud_eip_address": cmdbcontract.ModelCloudEIP,
	"tencentcloud_eip": cmdbcontract.ModelCloudEIP, "huaweicloud_vpc_eip": cmdbcontract.ModelCloudEIP,
	"aws_eip": cmdbcontract.ModelCloudEIP,

	"alicloud_security_group": cmdbcontract.ModelCloudSecurityGroup, "tencentcloud_security_group": cmdbcontract.ModelCloudSecurityGroup,
	"huaweicloud_networking_secgroup": cmdbcontract.ModelCloudSecurityGroup, "aws_security_group": cmdbcontract.ModelCloudSecurityGroup,
}

// inventoryModelList 推送型采集源登记的资源类型（固定七类，顺序即展示顺序）。
func inventoryModelList() []string {
	return []string{
		cmdbcontract.ModelCloudHost, cmdbcontract.ModelCloudDatabase, cmdbcontract.ModelCloudDisk, cmdbcontract.ModelCloudVPC,
		cmdbcontract.ModelCloudSubnet, cmdbcontract.ModelCloudEIP, cmdbcontract.ModelCloudSecurityGroup,
	}
}

// inventoryTypes 登记兜底认识的全部资源类型（升序）。
func inventoryTypes() []string {
	return slices.Sorted(maps.Keys(inventoryModels))
}

// InventoryTypes 登记兜底认识的全部资源类型：云上标识（状态里的 id 属性）就是云厂商实例 ID 的那些。受管判定
// （StackRepo.OwnerOf 带采集源时）只认这些类型——别的类型的 id 可以由人取名（桶名、自定义名称），不能拿来与
// 资源管理里的云上标识对号。返回新切片。
func InventoryTypes() []string { return inventoryTypes() }

// inventoryProvider 资源类型所属的云厂商（资源管理 provider 字段的取值）。
func inventoryProvider(resourceType string) string {
	switch {
	case strings.HasPrefix(resourceType, "alicloud_"):
		return "aliyun"
	case strings.HasPrefix(resourceType, "tencentcloud_"):
		return "tencent"
	case strings.HasPrefix(resourceType, "huaweicloud_"):
		return "huawei"
	case strings.HasPrefix(resourceType, "aws_"):
		return "aws"
	}
	return "other"
}

// ---------------------------------------------------------------------------
// 登记兜底
// ---------------------------------------------------------------------------

const (
	// inventoryPage 读栈资源的一页；inventoryFullMax 一份快照至多的资源数（与推送型采集源的上限一致，超了数据面整份
	// 拒收）。账号下的资源装不进一份全量时改为增量写入（不做消失判定），每份 inventoryMergeBatch 条。
	inventoryPage       = 2000
	inventoryFullMax    = cmdbcontract.PushMaxResources
	inventoryMergeBatch = 5000
	// inventoryNameMax 资源展示名的长度上限（资源管理的名称列宽）。
	inventoryNameMax = 128
	// inventorySourcePrefix 推送型采集源的名称前缀，后接云账号名；inventorySourceNameMax 采集源名称的长度上限
	// （接口校验与列宽都是 64，超了数据库直接拒收）。
	inventorySourcePrefix  = "资源编排 · "
	inventorySourceNameMax = 64
)

// InventoryUsecase 登记兜底循环：把没有关联云采集源的云账号下、全部栈状态里的资源写进它的推送型采集源。
//
// 多实例：领取时对云账号行加排它锁并跳过被锁的，同一个账号同一时刻只有一个实例在写；采集源在账号行锁内建出并
// 记在账号上，不会建出两个。快照写入与清掉标记不在同一事务（快照表归资源管理）：写入后提交失败只会再写一遍
// 同样的快照，全量快照是幂等的。
//
// 脏标记不丢更新：落账一次执行时无条件把标记刷成当时的时间（MarkDirty），本循环写完清单后只在标记仍是领取时
// 读到的那个值时才清掉（InventoryDone）。持有账号行锁期间，落账事务里的 MarkDirty 会等本事务提交——期间只读
// 本域的栈资源、往资源管理的快照表插一行（进程内的库操作，不出站），时长以毫秒到秒计，可以接受。
//
// 全量快照总是带权威范围（inventoryModelList 的全部模型）：清单是从栈状态算出来的，为空就是真的没有了。资源
// 管理对不带声明的空快照、某一类清零都不做消失判定（空集保护，防凭据失效时整批退役）；带了声明才会让已销毁的
// 资源走消失 → 宽限期 → 退役的流程。账号下的资源清空之后（整栈销毁）因此也写一份空的权威全量快照——前提是
// 账号已有兜底采集源；从未建过采集源的账号不为此建一个。
//
// 残余缺口：资源多到装不进一份全量的账号走增量写入，增量不做消失判定，其中已销毁的资源不会自动退役（由资源
// 管理的陈旧标记体现，需人工退役）。
type InventoryUsecase struct {
	k *Kernel
}

// NewInventoryUsecase new an InventoryUsecase.
func NewInventoryUsecase(k *Kernel) *InventoryUsecase { return &InventoryUsecase{k: k} }

// enabled 登记兜底是否开着（接了资源管理且没有被配置关掉）。
func (k *Kernel) inventoryFallback() bool { return k.Managed != nil && !k.Config.InventoryOff }

// Run 处理一批待写清单的云账号，返回处理的账号数。
func (uc *InventoryUsecase) Run(ctx context.Context) (int, error) {
	if !uc.k.inventoryFallback() {
		return 0, nil
	}
	return drain(ctx, uc.k, "provision-inventory",
		func(ctx context.Context, tx txrun.Tx, exclude []string) (*DirtyAccount, error) {
			return uc.k.Inventories.ClaimDirty(ctx, tx, exclude)
		},
		func(a *DirtyAccount) string { return a.ID },
		uc.pushOne)
}

// pushOne 在云账号行锁内把它的资源清单写进推送型采集源。
func (uc *InventoryUsecase) pushOne(ctx context.Context, tx txrun.Tx, a *DirtyAccount) error {
	sourceID := a.ManagedSourceID
	if sourceID != "" && uc.k.Inventory != nil {
		// 采集源可能被人删了：没了就重建。
		ok, err := uc.k.Inventory.SourceExists(ctx, sourceID)
		if err != nil {
			return err
		}
		if !ok {
			sourceID = ""
		}
	}
	had := sourceID != ""
	var (
		all        []InventoryResource
		full       = true
		stack, adr string
		types      = inventoryTypes()
	)
	// write 把攒下的资源写出去：全量是一份（带权威范围）；增量按 inventoryMergeBatch 分份，单份不超过全量上限。
	// 采集源到第一次真有东西要写时才建：账号下没有可登记的资源就不建；已有采集源而清单为空时写一份空的权威
	// 全量快照（此前登记的资源由此走消失流程），增量的空尾批不写。
	write := func() error {
		if len(all) == 0 && (!full || sourceID == "") {
			return nil
		}
		if sourceID == "" {
			var err error
			if sourceID, err = uc.k.Managed.EnsureSource(ctx, inventorySourceName(a.Account), inventoryModelList()); err != nil {
				return fmt.Errorf("ensure inventory source of account %s: %w", a.ID, err)
			}
		}
		if full {
			return uc.k.Managed.Push(ctx, sourceID, all, true, inventoryModelList())
		}
		for len(all) > 0 {
			n := min(len(all), inventoryMergeBatch)
			if err := uc.k.Managed.Push(ctx, sourceID, all[:n], false, nil); err != nil {
				return err
			}
			all = all[n:]
		}
		return nil
	}
	for {
		page, err := uc.k.Inventories.Resources(ctx, a.ID, types, stack, adr, inventoryPage)
		if err != nil {
			return err
		}
		for i := range page {
			r := &page[i]
			all = append(all, InventoryResource{
				ModelCode: inventoryModels[r.Type], ExternalID: r.ExternalID, Name: inventoryName(r),
				Provider: inventoryProvider(r.Type), Region: r.Region,
			})
		}
		if len(page) > 0 {
			stack, adr = page[len(page)-1].StackID, page[len(page)-1].Address
		}
		if len(page) < inventoryPage {
			break
		}
		// 后面还有资源：已经攒到一份全量的上限就装不下了，改为增量（不做消失判定）；攒够一批就先写出去。
		if full && len(all) >= inventoryFullMax {
			full = false
		}
		if !full && len(all) >= inventoryMergeBatch {
			if err := write(); err != nil {
				return err
			}
			all = all[:0]
		}
	}
	// 最后一批读完才知道超过上限的（恰好差最后不满的一页）也走增量。
	if len(all) > inventoryFullMax {
		full = false
	}
	if err := write(); err != nil {
		return err
	}
	if had && full && len(all) == 0 {
		uc.k.Log.InfoContext(ctx, "provision-inventory: the account has no registrable resources left; "+
			"an empty authoritative snapshot was written so that resources registered earlier go through the disappearance flow",
			"account", a.ID, "source", sourceID)
	}
	cleared, err := uc.k.Inventories.InventoryDone(ctx, tx, a.ID, sourceID, a.DirtyTime)
	if err == nil && !cleared {
		uc.k.Log.DebugContext(ctx, "provision-inventory: account marked dirty again while pushing, will push again", "account", a.ID)
	}
	return err
}

// ---------------------------------------------------------------------------
// 按栈标签发现疑似孤儿
// ---------------------------------------------------------------------------

const (
	// orphanScanInterval 一个云账号两次孤儿扫描的最小间隔；orphanScanAccounts 一轮至多扫描的账号数。
	orphanScanInterval = 30 * time.Minute
	orphanScanAccounts = 10
	// orphanScanPage 读带栈标签资源的一页；orphanScanMaxPages 一次扫描至多读的页数（读满即本次不做清理）。
	orphanScanPage     = 500
	orphanScanMaxPages = 40
	// orphanMaxPerStack 一次扫描里一个栈至多登记的疑似孤儿数。
	orphanMaxPerStack = 200
	// fpOrphanTag 按标签发现的孤儿项去重键的前缀（接在 fpOrphan 之后，再接云上标识）。
	fpOrphanTag = "tag:"
)

// OrphanScanUsecase 按栈标签发现疑似孤儿资源（设计 7.5）：资源管理的云采集采到的资源带着某个栈的标签，却不在
// 这个云账号任何栈的状态里。只凭标签判断不了它是不是平台创建的（标签可以被人手工打上），所以一律登记为疑似，
// 只提示、不锁定栈、不发通知；之后它进了状态（被导入、或那次执行的状态补写回来）或从云上消失，下一次扫描把这条
// 记录置为已消失。
//
// 多实例：领取账号与推进扫描时间是一条语句，两个实例不会同时扫同一个账号；登记与清理在各栈的行锁内，去重靠
// 漂移项的部分唯一索引。扫描中途失败不回退扫描时间——它是周期性的全量扫描，下个周期重来。
type OrphanScanUsecase struct {
	k *Kernel
}

// NewOrphanScanUsecase new an OrphanScanUsecase.
func NewOrphanScanUsecase(k *Kernel) *OrphanScanUsecase { return &OrphanScanUsecase{k: k} }

// Run 扫描一批到期的云账号，返回扫描的账号数。
func (uc *OrphanScanUsecase) Run(ctx context.Context) (int, error) {
	if uc.k.Index == nil {
		return 0, nil
	}
	n := 0
	for ; n < orphanScanAccounts; n++ {
		var acct *Account
		err := uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) (err error) {
			acct, err = uc.k.Inventories.ClaimOrphanScan(ctx, tx, orphanScanInterval)
			return err
		})
		if err != nil {
			return n, err
		}
		if acct == nil {
			break
		}
		if err := uc.scan(ctx, acct); err != nil {
			uc.k.Log.ErrorContext(ctx, "provision-orphan-scan: account scan failed, will retry next period", "account", acct.ID, "error", err)
		}
	}
	return n, nil
}

// scan 扫描一个云账号：读出带栈标签的资源，去掉在状态里的，其余按标签上的栈登记；读完整了才清理不再出现的。
func (uc *OrphanScanUsecase) scan(ctx context.Context, a *Account) error {
	found := map[string][]TaggedResource{}
	complete, after := false, ""
	for range orphanScanMaxPages {
		page, err := uc.k.Index.StackTagged(ctx, a.CmdbSourceID, after, orphanScanPage)
		if err != nil {
			return err
		}
		ids := make([]string, 0, len(page))
		for i := range page {
			if idgen.IsUUID(page[i].StackID) {
				ids = append(ids, page[i].ExternalID)
			}
		}
		owned, err := uc.k.Inventories.Owned(ctx, a.ID, ids)
		if err != nil {
			return err
		}
		for i := range page {
			r := page[i]
			if _, ok := owned[r.ExternalID]; ok || !idgen.IsUUID(r.StackID) {
				continue
			}
			if len(found[r.StackID]) < orphanMaxPerStack {
				found[r.StackID] = append(found[r.StackID], r)
			}
		}
		if len(page) < orphanScanPage {
			complete = true
			break
		}
		after = page[len(page)-1].CIID
	}
	if !complete {
		uc.k.Log.WarnContext(ctx, "provision-orphan-scan: too many tagged resources, stale items are not cleared this round", "account", a.ID)
	}
	stacks := map[string]struct{}{}
	for id := range found {
		stacks[id] = struct{}{}
	}
	if complete {
		// 之前登记过、这次已不再出现的也要过一遍（清理）。
		had, err := uc.k.Inventories.OrphanStacks(ctx, a.ID)
		if err != nil {
			return err
		}
		for _, id := range had {
			stacks[id] = struct{}{}
		}
	}
	for id := range stacks {
		if err := uc.reconcile(ctx, a, id, found[id], complete); err != nil && !kerrIs(err, ErrNotFound) {
			return err
		}
	}
	return nil
}

// reconcile 在栈行锁内登记这次发现的疑似孤儿，并（扫描完整时）把这次没再出现的置为已消失。栈不存在、不属于
// 这个云账号（标签是别处抄来的）或正有运行在途（刚创建的资源状态还没写回）时跳过登记。
func (uc *OrphanScanUsecase) reconcile(ctx context.Context, a *Account, stackID string, items []TaggedResource, complete bool) error {
	return uc.k.inStackTx(ctx, stackID, func(ctx context.Context, tx txrun.Tx, _ *Control, s *Stack) error {
		if s.AccountID != a.ID {
			return nil
		}
		keep := make([]string, 0, len(items))
		if s.ActiveRunID == "" && len(items) > 0 {
			// 锁内再核一次：扫描期间它们可能已经进了状态。
			ids := make([]string, len(items))
			for i := range items {
				ids[i] = items[i].ExternalID
			}
			owned, err := uc.k.Inventories.Owned(ctx, a.ID, ids)
			if err != nil {
				return err
			}
			seen := make([]DriftSeen, 0, len(items))
			for i := range items {
				r := &items[i]
				if _, ok := owned[r.ExternalID]; ok {
					continue
				}
				detail, err := json.Marshal(map[string]string{"ci_id": r.CIID, "name": r.Name, "model": r.ModelCode, "found_by": "stack_tag"})
				if err != nil {
					return err
				}
				fp := fpOrphan + fpOrphanTag + r.ExternalID
				keep = append(keep, fp)
				seen = append(seen, DriftSeen{
					Kind: pc.DriftOrphan, Source: pc.DriftFromCMDB, Certainty: pc.CertaintySuspected, Fingerprint: fp,
					ResourceType: r.ModelCode, ExternalID: r.ExternalID, Detail: detail,
				})
			}
			if _, err := uc.k.Drifts.Upsert(ctx, tx, s.ID, "", seen); err != nil {
				return err
			}
		} else if s.ActiveRunID != "" {
			// 有运行在途：这一轮既不登记也不清理。
			return nil
		}
		if !complete {
			return nil
		}
		_, err := uc.k.Drifts.Close(ctx, tx, s.ID, DriftSelect{
			Kinds: []string{pc.DriftOrphan}, Sources: []string{pc.DriftFromCMDB}, ExceptFingerprints: keep,
		}, DriftClose{Status: pc.DriftCleared})
		return err
	})
}

// ---------------------------------------------------------------------------
// 资源管理里受管资源的属性变化 → 请求只读核对
// ---------------------------------------------------------------------------

// CIChangeConsumerName 事件总线上 reborn.core.cmdb.ci.synced 的消费者名。
const CIChangeConsumerName = "core-provision-ci-changed"

// CIChangeConsumer 资源管理的云采集对账改了某个同步资源的属性时，若它在某个栈的状态里，请求对那个栈做一次只读
// 核对（设计 7.4：带外变更可能先被云采集看到）。只是唤醒：真正有没有差异由核对给出；请求是幂等的（已有请求时
// 保留较早的），核对循环按 Config.CheckMaxQueued 限量提交。
type CIChangeConsumer struct {
	k    *Kernel
	gate EventGate
}

// NewCIChangeConsumer new a CIChangeConsumer.
func NewCIChangeConsumer(k *Kernel, gate EventGate) *CIChangeConsumer {
	return &CIChangeConsumer{k: k, gate: gate}
}

// Handle implements eventbus.Handler。
func (c *CIChangeConsumer) Handle(ctx context.Context, ev *eventbus.Event) error {
	var p events.CmdbCISynced
	if err := json.Unmarshal(ev.Payload, &p); err != nil {
		return fmt.Errorf("%w: cmdb ci synced payload: %v", eventbus.ErrDrop, err)
	}
	if p.ExternalID == "" {
		return nil
	}
	// 说不出采集源的事件对不上云账号（OwnerOf 不带采集源时不限账号），不据此唤醒核对。
	if !idgen.IsUUID(p.SourceID) {
		return nil
	}
	stackID, _, err := c.k.Stacks.OwnerOf(ctx, p.ExternalID, p.SourceID)
	if err != nil || stackID == "" {
		return err
	}
	return c.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		fresh, err := c.gate.Consume(ctx, tx, CIChangeConsumerName, ev.ID)
		if err != nil || !fresh {
			return err
		}
		return c.k.Stacks.RequestCheck(ctx, tx, stackID, checkCauseCMDB)
	})
}
