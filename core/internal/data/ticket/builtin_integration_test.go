//go:build integration

package data

import (
	"context"
	"testing"

	topbiz "github.com/lanyulei/reborn/backend/core/internal/biz"
	bizk8s "github.com/lanyulei/reborn/backend/core/internal/biz/k8s"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/formschema"

	"github.com/go-kratos/kratos/v3/errors"
)

// 内置标记（本版本不预置任何内置分类 / 模板，标记由测试自己打上）：带标记的分类、模板可以修改，模板可以
// 停用再启用，都不能删除；接口创建的一律不带标记、照常能删。另：必填字段不在容器平台约定里的模板不能用于
// 变更审批，只含约定字段的可以，并且能由平台代提。
func TestIntegration_BuiltinMarker(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	cat, err := e.catalog.CreateCategory(ctx, &biz.Category{Name: "容器平台"})
	if err != nil {
		t.Fatalf("CreateCategory() error = %v", err)
	}
	text := func(code, name string) biz.FormField {
		return biz.FormField{Code: code, Name: name, Type: formschema.TypeString, Rule: formschema.Rule{}}
	}
	marked, err := e.catalog.CreateTemplate(ctx, &biz.Template{
		CategoryID: cat.ID, Name: "K8s 变更审批", WorkflowKey: flowKey, NumberPrefix: "KCHANGE", Status: biz.TemplateEnabled,
		Form: []biz.FormField{
			text("summary", "一句话说明"), text("cluster", "集群"), text("namespace", "命名空间"), text("target", "目标对象"),
			text("detail", "详细内容"), text("link", "变更单链接"), text("reason", "申请理由"),
		},
	})
	if err != nil {
		t.Fatalf("CreateTemplate() error = %v", err)
	}
	if cat.Builtin || marked.Builtin {
		t.Fatal("data created through the API is marked built-in")
	}
	for _, q := range []string{
		`UPDATE ticket_category SET builtin = true WHERE id = '` + cat.ID + `'`,
		`UPDATE ticket_template SET builtin = true WHERE id = '` + marked.ID + `'`,
	} {
		if _, err := e.d.Pool.Exec(ctx, q); err != nil {
			t.Fatalf("mark as built-in: %v", err)
		}
	}

	// 只含约定字段的模板：能用于变更审批，并且能由平台代提（只填它认识的字段）。
	changes := topbiz.NewK8sChangeTickets(&topbiz.TicketPort{Reader: NewCatalogRepo(e.d), Tickets: e.uc, Runtime: e.rt})
	if err := changes.CheckTemplate(ctx, marked.ID); err != nil {
		t.Fatalf("the template is not usable by the container platform: %v", err)
	}
	ticketID, _, finished, status, err := changes.Create(ctx, bizk8s.ChangeTicket{
		TemplateID: marked.ID, Creator: uInit, Title: "扩容 nginx", RequestID: "marker-" + marked.ID,
		Fields: map[string]string{
			"summary": "扩容 nginx", "cluster": "prod", "namespace": "default", "target": "Deployment/default/nginx",
			"detail": "副本数 2 → 4", "link": "https://example.invalid/change/1", "reason": "流量上涨",
		},
	})
	if err != nil || ticketID == "" || finished || status != biz.StatusProcessing {
		t.Fatalf("created by the platform = %q, finished %v, status %d, err %v; want a ticket waiting for approval", ticketID, finished, status, err)
	}

	// 带内置标记的分类、模板不能删除；可以修改，模板可以停用再启用。
	if err := e.catalog.DeleteCategory(ctx, cat.ID); !errors.Is(err, biz.ErrCategoryBuiltin) {
		t.Fatalf("DeleteCategory(built-in) error = %v, want ErrCategoryBuiltin", err)
	}
	if err := e.catalog.UpdateCategory(ctx, &biz.Category{ID: cat.ID, Name: cat.Name, Description: "改一下说明", Sort: cat.Sort}); err != nil {
		t.Fatalf("UpdateCategory(built-in) error = %v", err)
	}
	if err := e.catalog.DeleteTemplate(ctx, marked.ID); !errors.Is(err, biz.ErrTemplateBuiltin) {
		t.Fatalf("DeleteTemplate(built-in) error = %v, want ErrTemplateBuiltin", err)
	}
	tpl, _, err := e.catalog.GetTemplate(ctx, marked.ID, uSuper)
	if err != nil {
		t.Fatal(err)
	}
	if !tpl.Builtin {
		t.Fatal("the marked template is not reported as built-in")
	}
	tpl.Status = biz.TemplateDisabled
	if err := e.catalog.UpdateTemplate(ctx, tpl); err != nil {
		t.Fatalf("disable a built-in template: %v", err)
	}
	tpl.Status = biz.TemplateEnabled
	if err := e.catalog.UpdateTemplate(ctx, tpl); err != nil {
		t.Fatalf("re-enable a built-in template: %v", err)
	}

	// 对照：自建的模板照常能删；必填字段不在容器平台约定里的模板不能用于审批。
	mine, err := e.catalog.CreateTemplate(ctx, &biz.Template{
		CategoryID: cat.ID, Name: "自建的审批模板", WorkflowKey: flowKey, NumberPrefix: "MINE", Status: biz.TemplateEnabled,
		Form: []biz.FormField{{Code: "whatever", Name: "必填项", Type: formschema.TypeString, Required: true, Rule: formschema.Rule{}}},
	})
	if err != nil {
		t.Fatalf("CreateTemplate() error = %v", err)
	}
	if mine.Builtin {
		t.Fatal("a template created through the API is marked built-in")
	}
	if err := changes.CheckTemplate(ctx, mine.ID); !errors.Is(err, bizk8s.ErrChangeTemplate) {
		t.Fatalf("CheckTemplate(a required field the platform cannot fill) error = %v, want ErrChangeTemplate", err)
	}
	if err := e.catalog.DeleteTemplate(ctx, mine.ID); err != nil {
		t.Fatalf("DeleteTemplate(user-created) error = %v", err)
	}
}
