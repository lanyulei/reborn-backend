package biz

import (
	"context"
	"errors"

	bizk8s "github.com/lanyulei/reborn/backend/core/internal/biz/k8s"
	bizticket "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"

	"github.com/google/wire"
)

// TicketPortSet 工单端口及其直接满足的窄接口（容器平台把执行结果写回工单、判断谁能看审批工单）。
var TicketPortSet = wire.NewSet(
	wire.Struct(new(TicketPort), "*"),
	wire.Bind(new(bizk8s.TicketNotes), new(*TicketPort)),
	wire.Bind(new(bizk8s.TicketViewers), new(*TicketPort)),
)

// TicketPort 工单域对其它域的唯一端口：替别的系统提单（文本怎么填进表单的规则在工单域 CreateWithText）、
// 以某人的身份读工单 / 模板、评论、撤销流程。incident / monitor / k8s 的窄接口由它、或它的一行转发满足。
type TicketPort struct {
	Catalog *bizticket.CatalogUsecase
	// Reader 模板的只读仓储：不带「以谁的身份」的模板读取（系统代填前校验模板）。
	Reader  bizticket.CatalogReader
	Tickets *bizticket.Usecase
	Access  *bizticket.Access
	Runtime *bizworkflow.RuntimeUsecase
}

var (
	_ bizk8s.TicketNotes   = (*TicketPort)(nil)
	_ bizk8s.TicketViewers = (*TicketPort)(nil)
)

// EnabledTemplates 启用的工单模板，按服务目录的顺序（CategoryName 已填）。
func (p *TicketPort) EnabledTemplates(ctx context.Context) ([]*bizticket.Template, error) {
	categories, err := p.Catalog.List(ctx, true)
	if err != nil {
		return nil, err
	}
	out := make([]*bizticket.Template, 0, 32)
	for _, c := range categories {
		for _, t := range c.Templates {
			tpl := *t
			tpl.CategoryName = c.Name
			out = append(out, &tpl)
		}
	}
	return out, nil
}

// EnabledTemplate 以 userID 的身份读模板：存在且启用返回它，否则返回 (nil, nil)。工单域对无权读完整目录的人把
// 已停用的模板当作不存在；有权的人读得到已停用的，这里再按状态挡一次。
func (p *TicketPort) EnabledTemplate(ctx context.Context, templateID, userID string) (*bizticket.Template, error) {
	t, _, err := p.Catalog.GetTemplate(ctx, templateID, userID)
	if errors.Is(err, bizticket.ErrTemplateNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if t.Status != bizticket.TemplateEnabled {
		return nil, nil
	}
	return t, nil
}

// View 以 userID 的身份读工单；不存在或他无权查看返回 (nil, nil)。
func (p *TicketPort) View(ctx context.Context, ticketID, userID string) (*bizticket.Ticket, error) {
	d, err := p.Tickets.Get(ctx, ticketID, userID)
	if errors.Is(err, bizticket.ErrTicketNotFound) || errors.Is(err, bizticket.ErrTicketForbidden) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return d.Ticket, nil
}

// Comment 以 userID 的名义在工单上追加一条评论（userID 须能查看该工单）。
func (p *TicketPort) Comment(ctx context.Context, ticketID, userID, content string) error {
	_, _, err := p.Tickets.AddComment(ctx, ticketID, userID, content, "")
	return err
}

// CanViewTicket userID 能否查看工单：提单人、流程参与者，或持有工单管理视图的人；工单不存在为 false。
func (p *TicketPort) CanViewTicket(ctx context.Context, userID, ticketID string) (bool, error) {
	ok, err := p.Access.CanViewInstance(ctx, userID, ticketID)
	if errors.Is(err, bizticket.ErrTicketNotFound) {
		return false, nil
	}
	return ok, err
}

// CancelFlow 以 userID 的名义撤销工单的流程实例（工单状态由监听器同事务同步）；工单还没有流程实例时返回
// bizworkflow.ErrInstanceNotFound。
func (p *TicketPort) CancelFlow(ctx context.Context, ticketID, userID, reason string) error {
	d, err := p.Tickets.Get(ctx, ticketID, userID)
	if err != nil {
		return err
	}
	if d.Ticket.InstanceID == "" {
		return bizworkflow.ErrInstanceNotFound
	}
	return p.Runtime.Cancel(ctx, d.Ticket.InstanceID, userID, reason)
}
