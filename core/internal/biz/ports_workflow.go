package biz

import (
	"context"

	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// WorkflowPort 流程域对其它域的唯一端口：可发起的流程定义（列表与按标识精确查询）、发起实例。
// incident / monitor / job 的窄接口由它的一行转发满足——此前三家各自「按关键字搜一页再精确匹配」取名称。
type WorkflowPort struct {
	Defs    *bizworkflow.DefinitionUsecase
	Runtime *bizworkflow.RuntimeUsecase
}

// StartableDefinitions 启用且已发布的流程定义（至多 monitorListCap 个，按流程域的列表顺序）。
func (p *WorkflowPort) StartableDefinitions(ctx context.Context) ([]*bizworkflow.Definition, error) {
	enabled, published := bizworkflow.DefinitionEnabled, true
	return monitorPages(func(page, pageSize int64) ([]*bizworkflow.Definition, int64, error) {
		return p.Defs.List(ctx, bizworkflow.DefinitionFilter{Status: &enabled, Published: &published}, page, pageSize)
	})
}

// Definition 按标识精确取流程定义：不存在返回 (nil, nil)；存在时由调用方看 Definition.Startable()。
func (p *WorkflowPort) Definition(ctx context.Context, key string) (*bizworkflow.Definition, error) {
	if key == "" {
		return nil, nil
	}
	d, err := p.Defs.GetByKey(ctx, key)
	if kerrors.Is(err, bizworkflow.ErrDefinitionNotFound) {
		return nil, nil
	}
	return d, err
}

// Start 发起流程，返回实例 ID；流程域的业务错误原样返回。
func (p *WorkflowPort) Start(ctx context.Context, in bizworkflow.StartParams) (string, error) {
	inst, err := p.Runtime.Start(ctx, in)
	if err != nil {
		return "", err
	}
	return inst.ID, nil
}
