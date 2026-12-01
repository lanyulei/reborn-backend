package biz

import (
	"errors"
	"testing"

	"github.com/lanyulei/reborn/backend/core/internal/pkg/formschema"
)

// 自动动作的配置校验：没有动作时清成零值；绑定角色须引用一个来源为角色的平台数据字段，给谁绑定须是人员字段。
func TestValidateCompleteAction(t *testing.T) {
	t.Parallel()
	form := []FormField{
		{Code: "roles", Name: "角色", Type: formschema.TypeRef, Source: SourceRole, Multiple: true},
		{Code: "host", Name: "主机", Type: formschema.TypeRef, Source: SourceCI},
		{Code: "who", Name: "使用人", Type: formschema.TypeUser},
		{Code: "reason", Name: "原因", Type: formschema.TypeString},
	}
	for name, c := range map[string]struct {
		in   CompleteAction
		want CompleteAction
		bad  bool
	}{
		"none":                 {CompleteAction{RoleField: "roles"}, CompleteAction{}, false},
		"bind to the creator":  {CompleteAction{Kind: ActionBindRole, RoleField: " roles "}, CompleteAction{Kind: ActionBindRole, RoleField: "roles"}, false},
		"bind to a form user":  {CompleteAction{Kind: ActionBindRole, RoleField: "roles", UserField: "who"}, CompleteAction{Kind: ActionBindRole, RoleField: "roles", UserField: "who"}, false},
		"unknown kind":         {CompleteAction{Kind: "run_job"}, CompleteAction{}, true},
		"no role field":        {CompleteAction{Kind: ActionBindRole}, CompleteAction{}, true},
		"missing role field":   {CompleteAction{Kind: ActionBindRole, RoleField: "nope"}, CompleteAction{}, true},
		"not a role field":     {CompleteAction{Kind: ActionBindRole, RoleField: "host"}, CompleteAction{}, true},
		"user field not users": {CompleteAction{Kind: ActionBindRole, RoleField: "roles", UserField: "reason"}, CompleteAction{}, true},
	} {
		tpl := &Template{Form: form, CompleteAction: c.in}
		err := validateCompleteAction(tpl)
		if c.bad {
			if !errors.Is(err, ErrTemplateInvalid) {
				t.Errorf("%s: error = %v, want ErrTemplateInvalid", name, err)
			}
			continue
		}
		if err != nil || tpl.CompleteAction != c.want {
			t.Errorf("%s: action = %+v, err %v; want %+v", name, tpl.CompleteAction, err, c.want)
		}
	}
}

// 启用的模板配了自动绑定角色：角色字段必须圈定可选的角色；停用的模板不要求。
func TestValidateCompleteAction_RoleWhitelist(t *testing.T) {
	t.Parallel()
	tpl := func(status int32, items []string) *Template {
		return &Template{
			Status:         status,
			CompleteAction: CompleteAction{Kind: ActionBindRole, RoleField: "roles"},
			Form:           []FormField{{Code: "roles", Name: "角色", Type: formschema.TypeRef, Source: SourceRole, RefItems: items}},
		}
	}
	if err := validateCompleteAction(tpl(TemplateEnabled, nil)); !errors.Is(err, ErrTemplateInvalid) {
		t.Fatalf("enabled without a whitelist: error = %v, want ErrTemplateInvalid", err)
	}
	if err := validateCompleteAction(tpl(TemplateDisabled, nil)); err != nil {
		t.Fatalf("disabled without a whitelist: error = %v", err)
	}
	if err := validateCompleteAction(tpl(TemplateEnabled, []string{"018f3e1a-0e10-7000-8000-000000000001"})); err != nil {
		t.Fatalf("enabled with a whitelist: error = %v", err)
	}
}
