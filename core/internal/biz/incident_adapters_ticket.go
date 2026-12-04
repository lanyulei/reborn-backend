package biz

import (
	"context"

	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizticket "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
)

// ---------------------------------------------------------------------------
// ticket：一行转发到 TicketPort（说明文字怎么填进表单的规则在工单域）
// ---------------------------------------------------------------------------

type incidentTickets struct {
	port *TicketPort
}

// NewIncidentTickets 构造工单适配器。
func NewIncidentTickets(port *TicketPort) bizincident.Tickets { return incidentTickets{port: port} }

func (t incidentTickets) Templates(ctx context.Context) ([]bizincident.Named, error) {
	templates, err := t.port.EnabledTemplates(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]bizincident.Named, 0, len(templates))
	for _, tpl := range templates {
		out = append(out, bizincident.Named{ID: tpl.ID, Name: tpl.CategoryName + " / " + tpl.Name})
	}
	return out, nil
}

func (t incidentTickets) Template(ctx context.Context, templateID, userID string) (*bizincident.Named, error) {
	tpl, err := t.port.EnabledTemplate(ctx, templateID, userID)
	if err != nil || tpl == nil {
		return nil, err
	}
	return &bizincident.Named{ID: tpl.ID, Name: tpl.Name}, nil
}

func ticketInfoOf(tk *bizticket.Ticket) *bizincident.TicketInfo {
	return &bizincident.TicketInfo{ID: tk.ID, Number: tk.Number, Title: tk.Title, Status: tk.Status, Creator: tk.Creator, Finished: tk.Status != bizticket.StatusProcessing}
}

// Create implements bizincident.Tickets：说明填进模板里第一个文本类说明字段（没有就不填）。
func (t incidentTickets) Create(ctx context.Context, p bizincident.TicketCreate) (*bizincident.TicketInfo, error) {
	tk, err := t.port.Tickets.CreateWithText(ctx, bizticket.CreateParams{
		TemplateID: p.TemplateID, Title: p.Title, Priority: p.Priority, Creator: p.Creator, CreatorDept: p.CreatorDept,
		RequestID: p.RequestID, ResourceIDs: p.ResourceIDs,
	}, nil, p.Description)
	if err != nil {
		return nil, err
	}
	return ticketInfoOf(tk), nil
}

func (t incidentTickets) View(ctx context.Context, ticketID, userID string) (*bizincident.TicketInfo, error) {
	tk, err := t.port.View(ctx, ticketID, userID)
	if err != nil || tk == nil {
		return nil, err
	}
	return ticketInfoOf(tk), nil
}

func (t incidentTickets) Comment(ctx context.Context, ticketID, userID, content string) error {
	return t.port.Comment(ctx, ticketID, userID, content)
}
