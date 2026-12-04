package biz

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/lanyulei/reborn/backend/core/internal/pkg/opcode"
)

// OperationRecord 权限码字典的一行（system_operation）。
type OperationRecord struct {
	Code       string
	FullMethod string
	Title      string
	// Kind 0=可授权 1=免登录 2=自助。
	Kind int32
}

// 字典里 Kind 的取值。
const (
	OperationKindAuthorizable int32 = 0
	OperationKindAnonymous    int32 = 1
	OperationKindSelfService  int32 = 2
)

// OperationDictionary 权限码字典与授权表的对账查询（data 实现）。
type OperationDictionary interface {
	// SyncOperations 把字典整表对齐成 records（多的删、少的补、变的改）。
	SyncOperations(ctx context.Context, records []OperationRecord) error
	// OrphanOperationCodes 授权表里不在 known 内的权限码（去重、排序、封顶）。
	OrphanOperationCodes(ctx context.Context, known []string) ([]string, error)
}

// OperationRegistryUsecase 启动期把 proto 注册表（internal/pkg/opcode）对齐到字典表，并把授权表里的孤儿码
// 写进日志：rpc 被删掉或权限码被改掉之后，仍挂在角色上的旧码不再悄无声息。
type OperationRegistryUsecase struct {
	dict OperationDictionary
	log  *slog.Logger
}

// NewOperationRegistryUsecase new an OperationRegistryUsecase.
func NewOperationRegistryUsecase(dict OperationDictionary, logger *slog.Logger) *OperationRegistryUsecase {
	return &OperationRegistryUsecase{dict: dict, log: logger}
}

// maxOrphanLogged 孤儿码最多记多少个进日志。
const maxOrphanLogged = 50

// Reconcile 对齐字典并报告孤儿码。字典写失败返回错误（启动中止：表结构没跟上迁移）；孤儿码只告警。
func (uc *OperationRegistryUsecase) Reconcile(ctx context.Context) error {
	entries := opcode.All()
	records := make([]OperationRecord, 0, len(entries))
	known := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.Code == "" {
			continue
		}
		kind := OperationKindAuthorizable
		switch {
		case e.Anonymous:
			kind = OperationKindAnonymous
		case e.SelfService:
			kind = OperationKindSelfService
		}
		records = append(records, OperationRecord{Code: e.Code, FullMethod: e.Name, Title: e.Title, Kind: kind})
		known = append(known, e.Code)
	}
	if err := uc.dict.SyncOperations(ctx, records); err != nil {
		return fmt.Errorf("sync operation dictionary: %w", err)
	}
	orphans, err := uc.dict.OrphanOperationCodes(ctx, known)
	if err != nil {
		return fmt.Errorf("check orphan permission codes: %w", err)
	}
	if len(orphans) > 0 {
		shown := orphans
		if len(shown) > maxOrphanLogged {
			shown = shown[:maxOrphanLogged]
		}
		uc.log.WarnContext(ctx, "role permissions reference operation codes that no rpc declares any more; they grant nothing and can be removed from the roles",
			"count", len(orphans), "codes", shown)
	}
	return nil
}
