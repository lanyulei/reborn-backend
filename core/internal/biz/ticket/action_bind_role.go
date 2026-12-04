package biz

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/lanyulei/reborn/backend/core/internal/pkg/formschema"
)

// RoleBinder 给用户追加一个角色（system 域实现）：已绑定则不动（幂等）；用户或角色不存在返回 404 类错误。
type RoleBinder interface {
	AddRole(ctx context.Context, userID, roleID string) error
}

// bindRoleHandler 内置动作「绑定角色」：给表单里选的人（没有配置人员字段则是提单人）绑定表单里选的角色。
type bindRoleHandler struct {
	roles RoleBinder
	refs  RefSources
	dir   Directory
}

// NewBindRoleHandler 构造「绑定角色」动作：roles 做绑定，refs 里的角色来源用来在执行前复核角色，dir 取人的
// 显示名写评论。
func NewBindRoleHandler(roles RoleBinder, refs RefSources, dir Directory) ActionHandler {
	return bindRoleHandler{roles: roles, refs: refs, dir: dir}
}

// Validate implements ActionHandler：角色字段须是来源为角色的平台数据字段，人员字段（可选）须是人员字段；
// 启用的模板还须圈定可选的角色（否则任何启用的角色都能通过这张工单申请到）。
func (bindRoleHandler) Validate(t *Template) (string, error) {
	a := &t.CompleteAction
	field := func(code string) *FormField {
		i := slices.IndexFunc(t.Form, func(f FormField) bool { return f.Code == code })
		if i < 0 {
			return nil
		}
		return &t.Form[i]
	}
	f := field(a.RoleField)
	if f == nil || f.Type != formschema.TypeRef || f.Source != SourceRole {
		return "binding roles after approval needs a form field whose data source is roles", nil
	}
	if a.UserField != "" {
		if u := field(a.UserField); u == nil || u.Type != formschema.TypeUser {
			return "the field that says who gets the roles must be a user field", nil
		}
	}
	if t.Status == TemplateEnabled && len(f.RefItems) == 0 {
		return "binding roles after approval requires the role field to be limited to specific roles; choose them before enabling the template", nil
	}
	return "", nil
}

// Strict implements ActionHandler：绑定角色就是给人授权，必须有发起人以外的人点过同意。
func (bindRoleHandler) Strict() bool { return true }

// Execute implements ActionHandler：逐个追加，已绑定的不动。
func (h bindRoleHandler) Execute(ctx context.Context, t *Ticket) (string, error) {
	if h.roles == nil {
		return "", detail(ErrFormInvalid, "binding roles is not available")
	}
	a := t.CompleteAction
	roles, _ := refValues(t.Data[a.RoleField])
	users := []string{t.Creator}
	if a.UserField != "" {
		users, _ = refValues(t.Data[a.UserField])
	}
	if len(roles) == 0 || len(users) == 0 {
		return "", detail(ErrFormInvalid, "the ticket names no role or no user to bind")
	}
	if err := h.recheckRoles(ctx, t, roles); err != nil {
		return "", err
	}
	for _, userID := range users {
		for _, roleID := range roles {
			if err := h.roles.AddRole(ctx, userID, roleID); err != nil {
				return "", err
			}
		}
	}
	// 说明里用名称：角色取提单时的快照，人取当前的显示名（取不到就用标识）。
	names := map[string]string{}
	if h.dir != nil {
		var err error
		if names, err = h.dir.UserNames(ctx, users); err != nil {
			return "", err
		}
	}
	return fmt.Sprintf("审批通过，已为 %s 绑定角色：%s", labelOf(users, names), labelOf(roles, t.RefLabels)), nil
}

// recheckRoles 执行前按工单上的表单快照再核一遍要绑定的角色：角色字段须圈定了可选角色，每个角色都在
// 圈定之内、且此刻仍存在并启用。提单与改表单时已经校验过，但流程可能走了很久——期间角色被停用、
// 删除的不应该再绑上去。不满足返回 4xx 类错误（不重试，落为失败等人处理）。
func (h bindRoleHandler) recheckRoles(ctx context.Context, t *Ticket, roles []string) error {
	i := slices.IndexFunc(t.Form, func(f FormField) bool {
		return f.Code == t.CompleteAction.RoleField && f.Type == formschema.TypeRef && f.Source == SourceRole
	})
	src := h.refs[SourceRole]
	if i < 0 || src == nil {
		return detail(ErrFormInvalid, "the role field of the ticket is not available")
	}
	field := &t.Form[i]
	if len(field.RefItems) == 0 {
		return detail(ErrFormInvalid, "the role field of the ticket is not limited to specific roles")
	}
	valid, err := src.Resolve(ctx, t.Creator, field, roles)
	if err != nil {
		return err
	}
	for _, id := range roles {
		if !slices.ContainsFunc(valid, func(o RefOption) bool { return strings.EqualFold(o.Value, id) }) {
			return detail(ErrFormInvalid, "a role on the ticket is no longer available (disabled, deleted or outside the allowed roles)")
		}
	}
	return nil
}
