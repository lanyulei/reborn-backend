package biz

import (
	"context"
	"errors"
	"slices"
	"strings"

	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizticket "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/formschema"
)

// ---------------------------------------------------------------------------
// ticket
// ---------------------------------------------------------------------------

type incidentTickets struct {
	catalog *bizticket.CatalogUsecase
	tickets *bizticket.Usecase
}

// NewIncidentTickets 构造工单适配器。
func NewIncidentTickets(catalog *bizticket.CatalogUsecase, tickets *bizticket.Usecase) bizincident.Tickets {
	return incidentTickets{catalog: catalog, tickets: tickets}
}

func (t incidentTickets) Templates(ctx context.Context) ([]bizincident.Named, error) {
	categories, err := t.catalog.List(ctx, true)
	if err != nil {
		return nil, err
	}
	var out []bizincident.Named
	for _, c := range categories {
		for _, tpl := range c.Templates {
			out = append(out, bizincident.Named{ID: tpl.ID, Name: c.Name + " / " + tpl.Name})
		}
	}
	return out, nil
}

func (t incidentTickets) Template(ctx context.Context, templateID, userID string) (*bizincident.Named, error) {
	tpl, _, err := t.catalog.GetTemplate(ctx, templateID, userID)
	if errors.Is(err, bizticket.ErrTemplateNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if tpl.Status != bizticket.TemplateEnabled {
		return nil, nil
	}
	return &bizincident.Named{ID: tpl.ID, Name: tpl.Name}, nil
}

// descriptionFields 用来承载故障说明的表单字段编码（文本类型）。
var descriptionFields = []string{"description", "desc", "content", "detail", "details", "remark", "summary", "reason"}

func ticketInfoOf(tk *bizticket.Ticket) *bizincident.TicketInfo {
	return &bizincident.TicketInfo{ID: tk.ID, Number: tk.Number, Title: tk.Title, Status: tk.Status, Creator: tk.Creator, Finished: tk.Status != bizticket.StatusProcessing}
}

// Create implements bizincident.Tickets：说明填进模板里第一个文本类说明字段（没有就不填）。
func (t incidentTickets) Create(ctx context.Context, p bizincident.TicketCreate) (*bizincident.TicketInfo, error) {
	tpl, _, err := t.catalog.GetTemplate(ctx, p.TemplateID, p.Creator)
	if err != nil {
		return nil, err
	}
	data := map[string]any{}
	if p.Description != "" {
		for _, f := range tpl.Form {
			if (f.Type == formschema.TypeString || f.Type == formschema.TypeText) && slices.Contains(descriptionFields, strings.ToLower(f.Code)) {
				limit := 255
				if f.Type == formschema.TypeText {
					limit = 4000
				}
				if f.Rule.MaxLen != nil && *f.Rule.MaxLen > 1 && int(*f.Rule.MaxLen) < limit {
					limit = int(*f.Rule.MaxLen)
				}
				v := p.Description
				if f.Type == formschema.TypeString {
					v = strings.Join(strings.Fields(v), " ")
				}
				if r := []rune(v); len(r) > limit {
					v = string(r[:limit-1]) + "…"
				}
				data[f.Code] = v
				break
			}
		}
	}
	tk, err := t.tickets.Create(ctx, bizticket.CreateParams{
		TemplateID: p.TemplateID, Title: p.Title, Priority: p.Priority, Data: data, Creator: p.Creator, CreatorDept: p.CreatorDept,
		RequestID: p.RequestID, ResourceIDs: p.ResourceIDs,
	})
	if err != nil {
		return nil, err
	}
	return ticketInfoOf(tk), nil
}

func (t incidentTickets) View(ctx context.Context, ticketID, userID string) (*bizincident.TicketInfo, error) {
	d, err := t.tickets.Get(ctx, ticketID, userID)
	if errors.Is(err, bizticket.ErrTicketNotFound) || errors.Is(err, bizticket.ErrTicketForbidden) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return ticketInfoOf(d.Ticket), nil
}

func (t incidentTickets) Comment(ctx context.Context, ticketID, userID, content string) error {
	_, _, err := t.tickets.AddComment(ctx, ticketID, userID, content, "")
	return err
}
