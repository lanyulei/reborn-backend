package biz

import (
	"context"
	"errors"

	bizk8s "github.com/lanyulei/reborn/backend/core/internal/biz/k8s"
	bizticket "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
	"github.com/lanyulei/reborn/backend/kit/txrun"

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
	// Ticket 工单的只读仓储：不带「以谁的身份」的工单读取（别的域在自己的事务里加锁补查自己挂上的工单的流程结论）。
	Ticket  bizticket.TicketReader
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

// Outcome 工单流程的结论（不带「以谁的身份」：供别的域在自己的记录挂上工单之后补查，错过了监听器那一次时
// 走的路）：finished 为流程是否已结束；已结束时 Outcome.Status 为终态（工单状态与实例终态同值），以「已完成」
// 结束的在同一 tx 里补查一次审批证据。放行与否仍只问 Outcome.Granted。
//
// 在调用方的事务 tx 内读、并对工单行加共享锁（TicketReader.LockTx）：流程监听器的事务先按工单没找到对方的记录
// （还没挂上）、再提交；若这里用普通读，就会在它提交前读到旧状态「处理中」而两头落空。加锁读等它提交后再读
// 到终态，调用方随后在同一 tx 里按终态落账。
func (p *TicketPort) Outcome(ctx context.Context, tx txrun.Tx, ticketID string) (bizworkflow.Outcome, bool, error) {
	t, err := p.Ticket.LockTx(ctx, tx, ticketID)
	if err != nil {
		return bizworkflow.Outcome{}, false, err
	}
	if t.Status == bizticket.StatusProcessing {
		return bizworkflow.Outcome{}, false, nil
	}
	out := bizworkflow.Outcome{Status: t.Status}
	if out.Completed() {
		ev, err := p.Runtime.ApprovalEvidenceOf(ctx, tx, bizticket.BusinessType, ticketID, t.Creator)
		if err != nil {
			return bizworkflow.Outcome{}, false, err
		}
		out.Approval = &ev
	}
	return out, true, nil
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
