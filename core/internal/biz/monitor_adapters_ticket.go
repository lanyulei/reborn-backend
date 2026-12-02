package biz

import (
	"context"
	"errors"
	"slices"

	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	bizticket "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
)

// ---------------------------------------------------------------------------
// 工单
// ---------------------------------------------------------------------------

type monitorTicketCatalog struct {
	catalog *bizticket.CatalogUsecase
}

// NewMonitorTicketCatalog 构造监控域的工单模板目录适配器。
func NewMonitorTicketCatalog(catalog *bizticket.CatalogUsecase) bizmonitor.TicketCatalog {
	return monitorTicketCatalog{catalog: catalog}
}

// Templates implements bizmonitor.TicketCatalog：启用的模板，按服务目录的顺序。
func (m monitorTicketCatalog) Templates(ctx context.Context) ([]bizmonitor.TicketTemplate, error) {
	categories, err := m.catalog.List(ctx, true)
	if err != nil {
		return nil, err
	}
	out := make([]bizmonitor.TicketTemplate, 0, 32)
	for _, c := range categories {
		for _, t := range c.Templates {
			if len(out) >= monitorListCap {
				return out, nil
			}
			out = append(out, bizmonitor.TicketTemplate{ID: t.ID, Name: t.Name, CategoryName: c.Name})
		}
	}
	return out, nil
}

// Template implements bizmonitor.TicketCatalog：按 userID 的身份读模板（工单域对无权读完整目录的人把已停用
// 的模板当作不存在；有权的人读得到已停用的，这里再按状态挡一次）。
func (m monitorTicketCatalog) Template(ctx context.Context, templateID, userID string) (*bizmonitor.TicketTemplate, error) {
	t, _, err := m.catalog.GetTemplate(ctx, templateID, userID)
	if errors.Is(err, bizticket.ErrTemplateNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if t.Status != bizticket.TemplateEnabled {
		return nil, nil
	}
	return &bizmonitor.TicketTemplate{ID: t.ID, Name: t.Name, CategoryName: t.CategoryName}, nil
}

type monitorTicketDesk struct {
	tickets *bizticket.Usecase
}

// NewMonitorTicketDesk 构造监控域的工单适配器。
func NewMonitorTicketDesk(tickets *bizticket.Usecase) bizmonitor.TicketDesk {
	return monitorTicketDesk{tickets: tickets}
}

func monitorTicketInfo(t *bizticket.Ticket) *bizmonitor.TicketInfo {
	return &bizmonitor.TicketInfo{ID: t.ID, Number: t.Number, Title: t.Title, Status: t.Status, Creator: t.Creator}
}

// Create implements bizmonitor.TicketDesk.
func (m monitorTicketDesk) Create(ctx context.Context, p bizmonitor.TicketCreate) (*bizmonitor.TicketInfo, error) {
	t, err := m.tickets.Create(ctx, bizticket.CreateParams{
		TemplateID: p.TemplateID, Title: p.Title, Priority: p.Priority, Data: p.Data, Creator: p.Creator, CreatorDept: p.CreatorDept,
		RequestID: p.RequestID, ResourceIDs: p.ResourceIDs,
	})
	if err != nil {
		return nil, err
	}
	return monitorTicketInfo(t), nil
}

// View implements bizmonitor.TicketDesk：工单域自己判定查看权限（提单人、流程参与者或有管理视图权限）。
func (m monitorTicketDesk) View(ctx context.Context, ticketID, userID string) (*bizmonitor.TicketInfo, error) {
	d, err := m.tickets.Get(ctx, ticketID, userID)
	if errors.Is(err, bizticket.ErrTicketNotFound) || errors.Is(err, bizticket.ErrTicketForbidden) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return monitorTicketInfo(d.Ticket), nil
}

// Comment implements bizmonitor.TicketDesk。工单评论没有幂等键：先看该用户是否已经发过一条内容相同的
// 评论，有就不再追加——监控域在「评论已发出、落账前进程退出」之后重做时不会多出一条。
func (m monitorTicketDesk) Comment(ctx context.Context, ticketID, userID, content string) error {
	existing, _, err := m.tickets.Comments(ctx, ticketID, userID)
	if err != nil {
		return err
	}
	if slices.ContainsFunc(existing, func(c *bizticket.Comment) bool { return c.UserID == userID && c.Content == content }) {
		return nil
	}
	_, _, err = m.tickets.AddComment(ctx, ticketID, userID, content, "")
	return err
}
