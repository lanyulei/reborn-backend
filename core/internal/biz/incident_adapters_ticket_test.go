package biz

import (
	"context"
	"errors"
	"strings"
	"testing"

	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizticket "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/formschema"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// incidentCatalogReader 模板只读仓储的桩：只有 GetTemplate。
type incidentCatalogReader struct {
	bizticket.CatalogReader
	tpl *bizticket.Template
	err error
}

func (r incidentCatalogReader) GetTemplate(context.Context, string) (*bizticket.Template, error) {
	return r.tpl, r.err
}

// 故障域代提单只会填说明字段：模板里别的必填字段、要求关联资源而故障没带资源、已停用、不存在，都在提单前
// 以故障域的「参数无效」报出原因（与容器平台 CheckTemplate 同一口径），不走到工单域才报必填未填。
func TestIncidentTicketsCreateChecksTemplateFillable(t *testing.T) {
	t.Parallel()
	desc := bizticket.FormField{Code: "description", Name: "说明", Type: formschema.TypeText, Required: true}
	enabled := func(ciLink int32, form ...bizticket.FormField) *bizticket.Template {
		return &bizticket.Template{Status: bizticket.TemplateEnabled, CILink: ciLink, Form: form}
	}
	cases := []struct {
		name          string
		tpl           *bizticket.Template
		withResources bool
		wantProblem   string // 空 = 可代填
	}{
		{"只有说明必填：可代填", enabled(bizticket.CILinkNone, desc), false, ""},
		{"没有说明字段、也没有必填项：可代填（说明不填）", enabled(bizticket.CILinkNone, bizticket.FormField{Code: "note", Name: "备注", Type: formschema.TypeText}), false, ""},
		{"必填的非文本字段：不可代填", enabled(bizticket.CILinkNone, desc, bizticket.FormField{Code: "contact", Name: "对接人", Type: formschema.TypeUser, Required: true}), false, "对接人"},
		{"必填的文本字段但不是说明字段：不可代填", enabled(bizticket.CILinkNone, desc, bizticket.FormField{Code: "env", Name: "环境", Type: formschema.TypeString, Required: true}), false, "环境"},
		{"要求关联资源而故障没带资源：不可代填", enabled(bizticket.CILinkRequired, desc), false, "CMDB"},
		{"要求关联资源且故障带了资源：可代填", enabled(bizticket.CILinkRequired, desc), true, ""},
		{"已停用：不可代填", &bizticket.Template{Status: bizticket.TemplateDisabled, Form: []bizticket.FormField{desc}}, false, "disabled"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := incidentTemplateProblem(tc.tpl, tc.withResources)
			if (got == "") != (tc.wantProblem == "") || !strings.Contains(got, tc.wantProblem) {
				t.Fatalf("incidentTemplateProblem() = %q, want problem containing %q", got, tc.wantProblem)
			}
			if tc.wantProblem == "" {
				return
			}
			// 经适配器提单：在读模板之后、调用工单用例之前就拦下（工单用例未装配，走到那里会 panic）。
			tickets := NewIncidentTickets(&TicketPort{Reader: incidentCatalogReader{tpl: tc.tpl}})
			var resources []string
			if tc.withResources {
				resources = []string{"ci-1"}
			}
			_, err := tickets.Create(context.Background(), bizincident.TicketCreate{TemplateID: "tpl-1", Title: "t", Creator: "alice", Description: "d", ResourceIDs: resources})
			if !kerrors.Is(err, bizincident.ErrInvalid) || !strings.Contains(err.Error(), tc.wantProblem) {
				t.Fatalf("Create() error = %v, want incident ErrInvalid mentioning %q", err, tc.wantProblem)
			}
		})
	}

	tickets := NewIncidentTickets(&TicketPort{Reader: incidentCatalogReader{err: bizticket.ErrTemplateNotFound}})
	if _, err := tickets.Create(context.Background(), bizincident.TicketCreate{TemplateID: "missing"}); !kerrors.Is(err, bizincident.ErrInvalid) || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("Create(missing template) error = %v, want incident ErrInvalid", err)
	}
	boom := errors.New("boom")
	tickets = NewIncidentTickets(&TicketPort{Reader: incidentCatalogReader{err: boom}})
	if _, err := tickets.Create(context.Background(), bizincident.TicketCreate{TemplateID: "tpl-1"}); !errors.Is(err, boom) {
		t.Fatalf("Create(reader error) error = %v, want the reader error passed through", err)
	}
}
