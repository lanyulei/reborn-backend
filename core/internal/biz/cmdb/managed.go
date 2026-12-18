package biz

import (
	"context"
	"strings"
)

// ManagedRef 资源由资源编排的哪个栈管理（受管标记）。
type ManagedRef struct {
	// StackID / StackName 所属的栈；调用者看不到这个栈时为空（只知道「受管」，不透露是哪个栈）。
	StackID, StackName string
	// Address 资源在栈里的地址（如 alicloud_instance.web[0]）；看不到栈时为空。
	Address string
}

// ManagedLookup 资源编排的受管标记（组合根以 provision 域适配）。资源管理不存这份标记：归属以栈的状态为准，
// 每次按外部标识现查，不会出现第二个事实源。
type ManagedLookup interface {
	// ManagedBy 外部标识为 externalID 的云资源属于哪个栈；不受管返回 nil。sourceID 是采集它的采集源（用于区分
	// 不同云账号下恰好相同的标识）；userID 非空时按该用户能否看到这个栈决定返回的内容，空 = 只问是否受管。
	ManagedBy(ctx context.Context, userID, externalID, sourceID string) (*ManagedRef, error)
}

// syncSourcePrefix 同步托管资源的来源前缀（source = sync:<采集源 ID>）。
const syncSourcePrefix = "sync:"

// ManagedBy 资源是否由资源编排的某个栈管理。只有云采集托管的资源（有外部标识）才可能受管；没有接资源编排、
// 人工维护的资源返回 nil。
func (uc *CIUsecase) ManagedBy(ctx context.Context, userID string, ci *CI) (*ManagedRef, error) {
	if uc.managed == nil || ci.ExternalID == "" || !strings.HasPrefix(ci.Source, syncSourcePrefix) {
		return nil, nil
	}
	return uc.managed.ManagedBy(ctx, userID, ci.ExternalID, strings.TrimPrefix(ci.Source, syncSourcePrefix))
}

// checkManaged 受管资源不在这里删除，也不在这里手工退役：它在云上还在，由栈管着；要下线走资源编排的变更（改配置或销毁），
// 云上删掉之后云采集会把这条登记退役。退役时连同被级联的下游逐个检查。否则登记没了而资源还在，下一次同步又会把它建回来。
func (uc *CIUsecase) checkManaged(ctx context.Context, ci *CI) error {
	ref, err := uc.ManagedBy(ctx, "", ci)
	if err != nil {
		return err
	}
	if ref != nil {
		return detail(ErrCIInUse, "the resource %q is managed by a provisioning stack; remove or retire it through the stack instead", ci.Name)
	}
	return nil
}

// rejectManagedEdit 受管资源由栈声明的内容（名称、同步只读字段）不接受人工修改：要改就改栈的配置并执行，
// 之后云采集把新值带回来。环境、负责人、标签与人工维护的字段不在此列。不受管返回 nil。
func (uc *CIUsecase) rejectManagedEdit(ctx context.Context, ci *CI) error {
	ref, err := uc.ManagedBy(ctx, "", ci)
	if err != nil {
		return err
	}
	if ref != nil {
		return detail(ErrCIInvalid, "the resource is managed by a provisioning stack; its name and synced fields are changed through the stack")
	}
	return nil
}
