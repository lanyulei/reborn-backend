package biz

import (
	"context"
	"slices"

	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	bizticket "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
)

// ---------------------------------------------------------------------------
// 工单：一行转发到 TicketPort
// ---------------------------------------------------------------------------

type monitorTickets struct {
	port *TicketPort
}

// NewMonitorTickets 构造监控域的工单适配器：模板目录与工单的创建 / 查看 / 评论都是一行转发到 TicketPort。
func NewMonitorTickets(port *TicketPort) bizmonitor.Tickets {
	return monitorTickets{port: port}
}

// Templates implements bizmonitor.Tickets：启用的模板，按服务目录的顺序，至多 500 个。
func (m monitorTickets) Templates(ctx context.Context) ([]bizmonitor.TicketTemplate, error) {
	templates, err := m.port.EnabledTemplates(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]bizmonitor.TicketTemplate, 0, min(len(templates), monitorListCap))
	for _, t := range templates[:min(len(templates), monitorListCap)] {
		out = append(out, bizmonitor.TicketTemplate{ID: t.ID, Name: t.Name, CategoryName: t.CategoryName})
	}
	return out, nil
}

// Template implements bizmonitor.Tickets.
func (m monitorTickets) Template(ctx context.Context, templateID, userID string) (*bizmonitor.TicketTemplate, error) {
	t, err := m.port.EnabledTemplate(ctx, templateID, userID)
	if err != nil || t == nil {
		return nil, err
	}
	return &bizmonitor.TicketTemplate{ID: t.ID, Name: t.Name, CategoryName: t.CategoryName}, nil
}

func monitorTicketInfo(t *bizticket.Ticket) *bizmonitor.TicketInfo {
	return &bizmonitor.TicketInfo{ID: t.ID, Number: t.Number, Title: t.Title, Status: t.Status, Creator: t.Creator}
}

// Create implements bizmonitor.Tickets.
func (m monitorTickets) Create(ctx context.Context, p bizmonitor.TicketCreate) (*bizmonitor.TicketInfo, error) {
	t, err := m.port.Tickets.Create(ctx, bizticket.CreateParams{
		TemplateID: p.TemplateID, Title: p.Title, Priority: p.Priority, Data: p.Data, Creator: p.Creator, CreatorDept: p.CreatorDept,
		RequestID: p.RequestID, ResourceIDs: p.ResourceIDs,
	})
	if err != nil {
		return nil, err
	}
	return monitorTicketInfo(t), nil
}

// View implements bizmonitor.Tickets.
func (m monitorTickets) View(ctx context.Context, ticketID, userID string) (*bizmonitor.TicketInfo, error) {
	t, err := m.port.View(ctx, ticketID, userID)
	if err != nil || t == nil {
		return nil, err
	}
	return monitorTicketInfo(t), nil
}

// Comment implements bizmonitor.Tickets。工单评论没有幂等键：先看该用户是否已经发过一条内容相同的
// 评论，有就不再追加——监控域在「评论已发出、落账前进程退出」之后重做时不会多出一条。
func (m monitorTickets) Comment(ctx context.Context, ticketID, userID, content string) error {
	existing, _, err := m.port.Tickets.Comments(ctx, ticketID, userID)
	if err != nil {
		return err
	}
	if slices.ContainsFunc(existing, func(c *bizticket.Comment) bool { return c.UserID == userID && c.Content == content }) {
		return nil
	}
	return m.port.Comment(ctx, ticketID, userID, content)
}
