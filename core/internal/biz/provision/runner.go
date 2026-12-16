package biz

import (
	"context"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// RunnerUsecase 执行节点登记用例。接入令牌明文只在创建 / 重置时返回一次，库里只存摘要。
// 与作业、持续交付的节点各管各的（AGENTS.md §4.5）：这里只有登记表，不共用它们的协议与进程。
type RunnerUsecase struct {
	k *Kernel
}

// NewRunnerUsecase new a RunnerUsecase.
func NewRunnerUsecase(k *Kernel) *RunnerUsecase { return &RunnerUsecase{k: k} }

// List 分页查询执行节点。
func (uc *RunnerUsecase) List(ctx context.Context, keyword string, page, pageSize int64) ([]*Runner, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	return uc.k.Runners.List(ctx, strings.TrimSpace(keyword), page, pageSize)
}

// Get 查看执行节点。
func (uc *RunnerUsecase) Get(ctx context.Context, id string) (*Runner, error) {
	return uc.k.Runners.Get(ctx, id)
}

func normalizeRunner(in *RunnerInput) error {
	in.Name = strings.TrimSpace(in.Name)
	in.Description = strings.TrimSpace(in.Description)
	if in.Name == "" {
		return detail(ErrInvalid, "name must not be blank")
	}
	return nil
}

func runnerSnapshot(r *Runner) map[string]any {
	return map[string]any{"name": r.Name, "enabled": r.Enabled, "description": r.Description}
}

// Create 登记执行节点，返回节点与接入令牌明文。
func (uc *RunnerUsecase) Create(ctx context.Context, userID string, in RunnerInput) (*Runner, string, error) {
	if err := normalizeRunner(&in); err != nil {
		return nil, "", err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, "", err
	}
	token, hash, err := pc.NewRunnerToken(id)
	if err != nil {
		return nil, "", err
	}
	r := &Runner{ID: id, Name: in.Name, Enabled: in.Enabled, Description: in.Description}
	err = uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		if err := uc.k.Runners.Create(ctx, tx, r, hash, userID); err != nil {
			return err
		}
		d, _ := auditevent.Diff(nil, runnerSnapshot(r))
		return uc.k.record(ctx, tx, auditevent.Entry{ObjectType: objRunner, ObjectID: id, ObjectName: r.Name, Action: actCreate, Detail: d})
	})
	if err != nil {
		return nil, "", err
	}
	created, err := uc.k.Runners.Get(ctx, id)
	return created, token, err
}

// Update 编辑执行节点（整体替换）。
func (uc *RunnerUsecase) Update(ctx context.Context, userID, id string, in RunnerInput, version int32) (*Runner, error) {
	if err := normalizeRunner(&in); err != nil {
		return nil, err
	}
	r := &Runner{ID: id, Name: in.Name, Enabled: in.Enabled, Description: in.Description}
	err := uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		before, err := uc.k.Runners.Get(ctx, id)
		if err != nil {
			return err
		}
		if err := uc.k.Runners.Update(ctx, tx, r, version, userID); err != nil {
			return err
		}
		d, changed := auditevent.Diff(runnerSnapshot(before), runnerSnapshot(r))
		if !changed {
			return nil
		}
		return uc.k.record(ctx, tx, auditevent.Entry{ObjectType: objRunner, ObjectID: id, ObjectName: r.Name, Action: actUpdate, Detail: d})
	})
	if err != nil {
		return nil, err
	}
	return uc.k.Runners.Get(ctx, id)
}

// ResetToken 重置接入令牌：旧令牌立即失效，返回新令牌明文。
func (uc *RunnerUsecase) ResetToken(ctx context.Context, userID, id string) (string, error) {
	token, hash, err := pc.NewRunnerToken(id)
	if err != nil {
		return "", err
	}
	err = uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		before, err := uc.k.Runners.Get(ctx, id)
		if err != nil {
			return err
		}
		if err := uc.k.Runners.SetToken(ctx, tx, id, hash, userID); err != nil {
			return err
		}
		return uc.k.record(ctx, tx, auditevent.Entry{ObjectType: objRunner, ObjectID: id, ObjectName: before.Name, Action: actResetToken})
	})
	if err != nil {
		return "", err
	}
	return token, nil
}

// Delete 删除执行节点：令牌随即失效。
func (uc *RunnerUsecase) Delete(ctx context.Context, userID, id string) error {
	return uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		before, err := uc.k.Runners.Get(ctx, id)
		if err != nil {
			return err
		}
		if err := uc.k.Runners.Delete(ctx, tx, id, userID); err != nil {
			return err
		}
		return uc.k.record(ctx, tx, auditevent.Entry{ObjectType: objRunner, ObjectID: id, ObjectName: before.Name, Action: actDelete})
	})
}
