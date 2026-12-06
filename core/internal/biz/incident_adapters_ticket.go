package biz

import (
	"context"
	"errors"

	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizticket "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"

	kerrors "github.com/go-kratos/kratos/v3/errors"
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

// Create implements bizincident.Tickets：说明填进模板里第一个文本类说明字段（没有就不填）。提单前先核对模板能否
// 由只会填说明的系统代填（与容器平台 CheckTemplate 同一口径）：否则工单域在表单校验才报「必填字段未填」，故障
// 处置人看不出是模板选错了。
func (t incidentTickets) Create(ctx context.Context, p bizincident.TicketCreate) (*bizincident.TicketInfo, error) {
	tpl, err := t.port.Reader.GetTemplate(ctx, p.TemplateID)
	if err != nil {
		if errors.Is(err, bizticket.ErrTemplateNotFound) {
			return nil, incidentTemplateUnavailable("the ticket template does not exist")
		}
		return nil, err
	}
	if problem := incidentTemplateProblem(tpl, len(p.ResourceIDs) > 0); problem != "" {
		return nil, incidentTemplateUnavailable(problem)
	}
	tk, err := t.port.Tickets.CreateWithText(ctx, bizticket.CreateParams{
		TemplateID: p.TemplateID, Title: p.Title, Priority: p.Priority, Creator: p.Creator, CreatorDept: p.CreatorDept,
		RequestID: p.RequestID, ResourceIDs: p.ResourceIDs,
	}, nil, p.Description)
	if err != nil {
		return nil, err
	}
	return ticketInfoOf(tk), nil
}

// incidentTemplateProblem 报告模板能不能由故障域代为提单：故障域只会填表单里的说明字段（DescriptionField），所以
// 每个必填字段都须是它；withResources 为这次会带上受影响的资源（模板要求关联资源时以此满足）。满足返回空串。
func incidentTemplateProblem(tpl *bizticket.Template, withResources bool) string {
	var codes []string
	if code := bizticket.DescriptionField(tpl.Form); code != "" {
		codes = []string{code}
	}
	if withResources && tpl.CILink == bizticket.CILinkRequired {
		cp := *tpl
		cp.CILink = bizticket.CILinkOptional
		tpl = &cp
	}
	return bizticket.CheckTextFillable(tpl, codes)
}

// incidentTemplateUnavailable 模板不能由故障域代填（故障域的「参数无效」错误，带原因）。
func incidentTemplateUnavailable(msg string) error {
	return kerrors.New(int(bizincident.ErrInvalid.Code), bizincident.ErrInvalid.Reason, "ticket template is not available: "+msg)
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
