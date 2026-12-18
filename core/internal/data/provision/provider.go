// Package data 资源编排域（provision）控制面的仓储实现（pgx + PostgreSQL，手写参数化 SQL）。
//
// 表（迁移 0184）与引擎（backend/provision）共用，写入分工见迁移文件头。本包遵守 core 的数据库角色授权：
//   - provision_run 只建单（queued），之后只改撤销、紧急停止与落账这几列；
//   - provision_state_version / provision_pending_state 的内容列不读（无权也不需要），只读元数据；
//   - 云凭据与敏感变量的密文列只写不读（没有任何 SELECT 选出它们；沿用密文在 SQL 内部完成）。
//
// 约定：
//   - 只读方法经 basedata.QueryerFrom 取连接：ctx 带事务句柄时在事务里读，否则走连接池；
//   - 写方法只用调用方给的 txrun.Tx，事务边界在用例层；
//   - 时间判定（过期、冷静期、围栏等待期、在线窗口）一律在 SQL 里用 now()；
//   - 队列领取（未落账的运行、可派发的计划、过期的计划与许可）锁的是**栈行**（FOR UPDATE OF s SKIP LOCKED）：
//     栈行是该栈全部状态机写入的串行化点，领取与人工操作因此不会以相反顺序加锁。
package data

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/secretbox"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/google/wire"
	"github.com/jackc/pgx/v5"
)

// ProviderSet is 资源编排域 data providers。
var ProviderSet = wire.NewSet(
	NewAccountRepo, wire.Bind(new(biz.AccountRepo), new(*accountRepo)), wire.Bind(new(biz.AccountInventoryRepo), new(*accountRepo)),
	NewTemplateRepo, wire.Bind(new(biz.TemplateRepo), new(*templateRepo)),
	NewTemplateVersionRepo, wire.Bind(new(biz.TemplateVersionRepo), new(*templateVersionRepo)),
	NewStackRepo, wire.Bind(new(biz.StackRepo), new(*stackRepo)),
	NewRevisionRepo, wire.Bind(new(biz.RevisionRepo), new(*revisionRepo)),
	NewReferenceRepo, wire.Bind(new(biz.ReferenceRepo), new(*referenceRepo)),
	NewStateRepo, wire.Bind(new(biz.StateRepo), new(*stateRepo)),
	NewRunRepo, wire.Bind(new(biz.RunRepo), new(*runRepo)), wire.Bind(new(biz.RunLogRepo), new(*runRepo)),
	NewPlanRepo, wire.Bind(new(biz.PlanRepo), new(*planRepo)),
	NewApprovalRepo, wire.Bind(new(biz.ApprovalRepo), new(*approvalRepo)),
	NewPermitRepo, wire.Bind(new(biz.PermitRepo), new(*permitRepo)),
	NewControlRepo, wire.Bind(new(biz.ControlRepo), new(*controlRepo)),
	NewPendingStateRepo, wire.Bind(new(biz.PendingStateRepo), new(*pendingStateRepo)),
	NewStateRestoreRepo, wire.Bind(new(biz.StateRestoreRepo), new(*stateRestoreRepo)),
	NewRunnerRepo, wire.Bind(new(biz.RunnerRepo), new(*runnerRepo)),
	NewDriftRepo, wire.Bind(new(biz.DriftRepo), new(*driftRepo)),
	NewResolutionRepo, wire.Bind(new(biz.ResolutionRepo), new(*resolutionRepo)),
	NewWaiverRepo, wire.Bind(new(biz.WaiverRepo), new(*waiverRepo)),
	NewAuditEventRepo, wire.Bind(new(biz.AuditEventRepo), new(*auditEventRepo)),
	NewStateOpRepo, wire.Bind(new(biz.StateOpRepo), new(*stateOpRepo)),
	NewTransferRepo, wire.Bind(new(biz.TransferRepo), new(*transferRepo)),
	NewExportCounter, wire.Bind(new(biz.ExportCounter), new(*exportCounter)),
	NewSealer, wire.Bind(new(biz.Sealer), new(*Sealer)),
)

// Sealer 云凭据与敏感变量的加密（kit/secretbox 的只写面）：core 不解密它们。
type Sealer struct {
	box secretbox.Sealer
}

// NewSealer 由顶层 data 包构造的加密器的只写面包装。
func NewSealer(box *secretbox.Box) *Sealer { return &Sealer{box: box} }

// Seal implements biz.Sealer.
func (s *Sealer) Seal(plaintext string) ([]byte, error) {
	out, err := s.box.Seal(plaintext)
	if errors.Is(err, secretbox.ErrUnavailable) {
		return nil, biz.ErrSecretUnavailable
	}
	return out, err
}

// sqlArgs 动态语句的实参收集：add 登记一个实参并返回其占位符。
type sqlArgs struct {
	args []any
}

func (a *sqlArgs) add(v any) string {
	a.args = append(a.args, v)
	return "$" + strconv.Itoa(len(a.args))
}

// lockVersion 行锁一行配置并校验乐观锁版本（table 为代码内常量）。
func lockVersion(ctx context.Context, tx txrun.Tx, table, id string, expect int32) error {
	var version int32
	err := tx.QueryRow(ctx, "SELECT version FROM "+table+" WHERE id = $1 AND delete_time IS NULL FOR UPDATE", id).Scan(&version)
	if errors.Is(err, pgx.ErrNoRows) {
		return biz.ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("lock %s: %w", table, err)
	}
	if version != expect {
		return biz.ErrVersionConflict
	}
	return nil
}

// lockAlive 对一行未删除的配置加锁（mode 为 "FOR UPDATE" / "FOR SHARE"，代码内常量）；不存在返回 pgx.ErrNoRows。
func lockAlive(ctx context.Context, tx txrun.Tx, table, id, mode string) error {
	var locked string
	return tx.QueryRow(ctx, "SELECT id::text FROM "+table+" WHERE id = $1 AND delete_time IS NULL "+mode, id).Scan(&locked)
}

// stackUsing 是否还有未删除的栈引用着这行配置（col 为代码内常量）。调用方已持有该行的排它锁：建栈对它加共享锁，
// 两者互斥，判定之后不会再冒出新的栈。
func stackUsing(ctx context.Context, tx txrun.Tx, col, id string) (bool, error) {
	var used bool
	err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM provision_stack WHERE "+col+" = $1 AND delete_time IS NULL)", id).Scan(&used)
	return used, err
}

// uuids 作为 `<> ALL($n::uuid[])` 的实参：nil 换成空数组（NULL 数组会让整个条件为 NULL，一行也领不到）。
func uuids(ids []string) []string {
	if ids == nil {
		return []string{}
	}
	return ids
}

// queryer 本次读取应使用的连接。
func queryer(ctx context.Context, d *basedata.Data) basedata.Queryer {
	return basedata.QueryerFrom(ctx, d.Pool)
}
