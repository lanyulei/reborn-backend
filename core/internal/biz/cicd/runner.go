package biz

import (
	"context"
	"slices"
	"strings"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

// RunnerUsecase 执行节点用例。接入令牌明文只在创建 / 重置时返回一次，库里只存摘要。
type RunnerUsecase struct {
	repo     RunnerRepo
	projects ProjectRepo
}

// NewRunnerUsecase new a RunnerUsecase.
func NewRunnerUsecase(repo RunnerRepo, projects ProjectRepo) *RunnerUsecase {
	return &RunnerUsecase{repo: repo, projects: projects}
}

// List 分页查询执行节点。
func (uc *RunnerUsecase) List(ctx context.Context, filter RunnerFilter, page, pageSize int64) ([]*Runner, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	filter.Keyword = strings.TrimSpace(filter.Keyword)
	items, total, err := uc.repo.List(ctx, filter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	uc.fill(ctx, items)
	return items, total, nil
}

func (uc *RunnerUsecase) fill(ctx context.Context, items []*Runner) {
	var ids []string
	for _, r := range items {
		if r.ProjectID != "" {
			ids = append(ids, r.ProjectID)
		}
	}
	if len(ids) == 0 {
		return
	}
	names, err := uc.projects.Names(ctx, ids)
	if err != nil {
		return
	}
	for _, r := range items {
		r.ProjectName = names[r.ProjectID]
	}
}

// Zones 已登记的区域名。
func (uc *RunnerUsecase) Zones(ctx context.Context) ([]string, error) { return uc.repo.Zones(ctx) }

func (uc *RunnerUsecase) normalize(ctx context.Context, in *RunnerInput) error {
	in.Name = strings.TrimSpace(in.Name)
	in.Zone = strings.TrimSpace(in.Zone)
	in.Description = strings.TrimSpace(in.Description)
	in.ProjectID = strings.TrimSpace(in.ProjectID)
	switch {
	case in.Name == "":
		return detail(ErrRunnerInvalid, "name must not be blank")
	case !cc.ValidZone(in.Zone):
		return detail(ErrRunnerInvalid, "invalid zone name")
	case len(in.Labels) > 20:
		return detail(ErrRunnerInvalid, "at most 20 labels")
	}
	labels := make([]string, 0, len(in.Labels))
	for _, l := range in.Labels {
		l = strings.ToLower(strings.TrimSpace(l))
		if l == "" {
			continue
		}
		if !cc.ValidLabel(l) {
			return detail(ErrRunnerInvalid, "label %q is invalid", l)
		}
		labels = append(labels, l)
	}
	slices.Sort(labels)
	in.Labels = slices.Compact(labels)
	if in.ProjectID != "" {
		if !idgen.IsUUID(in.ProjectID) {
			return detail(ErrRunnerInvalid, "invalid project")
		}
		if _, err := uc.projects.Get(ctx, in.ProjectID); err != nil {
			if errorsIs(err, ErrProjectNotFound) {
				return detail(ErrRunnerInvalid, "project does not exist")
			}
			return err
		}
	}
	return nil
}

// Create 登记执行节点，返回节点与接入令牌明文。
func (uc *RunnerUsecase) Create(ctx context.Context, userID string, in RunnerInput) (*Runner, string, error) {
	if err := uc.normalize(ctx, &in); err != nil {
		return nil, "", err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, "", err
	}
	token, hash, err := cc.NewRunnerToken(id)
	if err != nil {
		return nil, "", err
	}
	r := &Runner{ID: id, Name: in.Name, Zone: in.Zone, Labels: in.Labels, ProjectID: in.ProjectID, Enabled: in.Enabled, Maintenance: in.Maintenance, Description: in.Description}
	if err := uc.repo.Create(ctx, r, hash, userID); err != nil {
		return nil, "", err
	}
	created, err := uc.repo.Get(ctx, id)
	if err != nil {
		return nil, "", err
	}
	uc.fill(ctx, []*Runner{created})
	return created, token, nil
}

// Update 编辑执行节点（整体替换）。
func (uc *RunnerUsecase) Update(ctx context.Context, userID, id string, in RunnerInput, version int32) (*Runner, error) {
	if err := uc.normalize(ctx, &in); err != nil {
		return nil, err
	}
	r := &Runner{ID: id, Name: in.Name, Zone: in.Zone, Labels: in.Labels, ProjectID: in.ProjectID, Enabled: in.Enabled, Maintenance: in.Maintenance, Description: in.Description}
	if err := uc.repo.Update(ctx, r, version, userID); err != nil {
		return nil, err
	}
	updated, err := uc.repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	uc.fill(ctx, []*Runner{updated})
	return updated, nil
}

// ResetToken 重置接入令牌：旧令牌立即失效，返回新令牌明文。
func (uc *RunnerUsecase) ResetToken(ctx context.Context, userID, id string) (string, error) {
	token, hash, err := cc.NewRunnerToken(id)
	if err != nil {
		return "", err
	}
	if err := uc.repo.SetToken(ctx, id, hash, userID); err != nil {
		return "", err
	}
	return token, nil
}

// Delete 删除执行节点：令牌随即失效。
func (uc *RunnerUsecase) Delete(ctx context.Context, userID, id string) error {
	return uc.repo.Delete(ctx, id, userID)
}
