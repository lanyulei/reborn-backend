package biz

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/lanyulei/reborn/backend/core/internal/pkg/formschema"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// CITransitioner 把一个资源切到目标状态（cmdb 域实现）。已经处于目标状态的不动（幂等）；资源不存在返回 404 类
// 错误，状态机不允许的流转返回 4xx 类错误（都不重试）。返回资源的类型编码，供处理器核对是否在字段限定的类型里。
type CITransitioner interface {
	TransitionCI(ctx context.Context, actorUserID, source, id, to string) (modelCode string, err error)
}

// cmdbTransitionHandler 内置动作「变更资源状态」：把表单里选的资源（平台数据字段，来源为资源）切到模板上配置的
// 目标状态。典型用法：资源下线审批通过后自动退役、上线申请通过后把「规划中」切到「在用」。
type cmdbTransitionHandler struct {
	cis CITransitioner
}

// NewCmdbTransitionHandler 构造「变更资源状态」动作。
func NewCmdbTransitionHandler(cis CITransitioner) ActionHandler {
	return cmdbTransitionHandler{cis: cis}
}

// transitionTargets 可配置的目标状态：资源状态机里能作为去向的状态（planning 只能是起点）。
var transitionTargets = []string{cmdbcontract.CIStatusActive, cmdbcontract.CIStatusMaintenance, cmdbcontract.CIStatusRetired}

// Validate implements ActionHandler：资源字段须是来源为资源的平台数据字段，目标状态须是状态机里能作为去向的状态。
func (cmdbTransitionHandler) Validate(t *Template) (string, error) {
	a := &t.CompleteAction
	i := slices.IndexFunc(t.Form, func(f FormField) bool { return f.Code == a.CIField })
	if i < 0 || t.Form[i].Type != formschema.TypeRef || t.Form[i].Source != SourceCI {
		return "changing resource status after approval needs a form field whose data source is resources", nil
	}
	a.TargetStatus = strings.ToLower(a.TargetStatus)
	if !slices.Contains(transitionTargets, a.TargetStatus) {
		return "the target resource status must be one of " + strings.Join(transitionTargets, ", "), nil
	}
	return "", nil
}

// Strict implements ActionHandler：改资源状态（尤其是退役）是审批的结论，必须有发起人以外的人点过同意。
func (cmdbTransitionHandler) Strict() bool { return true }

// Execute implements ActionHandler：逐个切换，已经处于目标状态的不动；任一资源不存在、类型不在字段限定之内或
// 当前状态不允许切到目标状态，整条动作失败（不重试，落为失败等人处理），已经切过的保持已切状态——重做时
// 它们按幂等跳过。
func (h cmdbTransitionHandler) Execute(ctx context.Context, t *Ticket) (string, error) {
	if h.cis == nil {
		return "", detail(ErrFormInvalid, "changing resource status is not available")
	}
	a := t.CompleteAction
	ids, _ := refValues(t.Data[a.CIField])
	if len(ids) == 0 {
		return "", detail(ErrFormInvalid, "the ticket names no resource to change")
	}
	i := slices.IndexFunc(t.Form, func(f FormField) bool {
		return f.Code == a.CIField && f.Type == formschema.TypeRef && f.Source == SourceCI
	})
	if i < 0 {
		return "", detail(ErrFormInvalid, "the resource field of the ticket is not available")
	}
	if !slices.Contains(transitionTargets, a.TargetStatus) {
		return "", detail(ErrFormInvalid, "the target resource status of the ticket is not valid")
	}
	allowed := t.Form[i].RefModels
	source := "ticket"
	if t.Number != "" {
		source = "ticket:" + t.Number
	}
	for _, id := range ids {
		model, err := h.cis.TransitionCI(ctx, t.Creator, source, id, a.TargetStatus)
		if err != nil {
			return "", err
		}
		if len(allowed) > 0 && !slices.Contains(allowed, model) {
			return "", detail(ErrFormInvalid, "a resource on the ticket is outside the resource types allowed by the form field")
		}
	}
	return fmt.Sprintf("审批通过，已将资源 %s 的状态改为「%s」", labelOf(ids, t.RefLabels), statusLabel(a.TargetStatus)), nil
}

// statusLabel 资源状态的中文名（系统评论用）。
func statusLabel(status string) string {
	switch status {
	case cmdbcontract.CIStatusPlanning:
		return "规划中"
	case cmdbcontract.CIStatusActive:
		return "在用"
	case cmdbcontract.CIStatusMaintenance:
		return "维护中"
	case cmdbcontract.CIStatusRetired:
		return "已退役"
	}
	return status
}
