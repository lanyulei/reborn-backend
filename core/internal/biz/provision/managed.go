package biz

import (
	"context"

	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// ManagedResource 一个云上资源的受管标记：它在哪个栈的状态里。
type ManagedResource struct {
	// StackID / StackName / Address 所属的栈与资源在栈里的地址；询问者看不到这个栈时三项都为空。
	StackID, StackName, Address string
}

// ManagedUsecase 受管标记的查询（给资源管理用，设计 7.8）：资源编排不往资源管理里写任何东西，资源管理按外部标识
// 来问「这个资源归哪个栈管」。只读，不依赖状态机内核。
type ManagedUsecase struct {
	stacks   StackRepo
	projects ProjectScope
}

// NewManagedUsecase new a ManagedUsecase.
func NewManagedUsecase(stacks StackRepo, projects ProjectScope) *ManagedUsecase {
	return &ManagedUsecase{stacks: stacks, projects: projects}
}

// Find 云上标识为 externalID 的资源是否受管；不受管返回 nil。sourceID 是资源管理里采集它的采集源（可空）。
// userID 非空时按该用户的数据范围决定是否给出栈的标识与名称（看不到的栈只告知「受管」）；空 = 只问是否受管。
func (uc *ManagedUsecase) Find(ctx context.Context, userID, externalID, sourceID string) (*ManagedResource, error) {
	if sourceID != "" && !idgen.IsUUID(sourceID) {
		sourceID = ""
	}
	stackID, address, err := uc.stacks.OwnerOf(ctx, externalID, sourceID)
	if err != nil || stackID == "" {
		return nil, err
	}
	if userID == "" {
		return &ManagedResource{}, nil
	}
	s, err := uc.stacks.Get(ctx, stackID)
	if kerrIs(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	sc, err := uc.projects.Resolve(ctx, userID)
	if err != nil {
		return nil, err
	}
	if !sc.reads(s.ProjectID) {
		return &ManagedResource{}, nil
	}
	return &ManagedResource{StackID: s.ID, StackName: s.Name, Address: address}, nil
}
