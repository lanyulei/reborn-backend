package biz

import (
	"context"
	"slices"
	"strings"

	bizcicd "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizjob "github.com/lanyulei/reborn/backend/core/internal/biz/job"
	bizk8s "github.com/lanyulei/reborn/backend/core/internal/biz/k8s"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
)

// ---------------------------------------------------------------------------
// 变更来源：job / workflow / k8s
// ---------------------------------------------------------------------------

type incidentJobChanges struct {
	execs *bizjob.ExecutionUsecase
}

func (s incidentJobChanges) Domain() string { return "job" }

func (s incidentJobChanges) Changes(ctx context.Context, q bizincident.ChangeQuery) ([]*bizincident.ChangeItem, string, error) {
	if len(q.CIIDs) == 0 {
		return nil, "", nil
	}
	items, _, err := s.execs.List(ctx, bizjob.ExecutionFilter{CIIDs: q.CIIDs[:min(len(q.CIIDs), 100)], StartTime: &q.From, EndTime: &q.To}, 1, int64(min(q.Limit, 100)))
	if err != nil {
		return nil, "", err
	}
	out := make([]*bizincident.ChangeItem, 0, len(items))
	for _, e := range items {
		name := e.TemplateName
		if name == "" {
			name = "快速执行"
		}
		out = append(out, &bizincident.ChangeItem{Domain: "job", Kind: "execution", RefID: e.ID, Summary: "作业执行：" + name, Time: e.CreateTime, OperatorID: e.Creator, URL: "/job/execution/" + e.ID})
	}
	return out, "", nil
}

type incidentWorkflowChanges struct {
	runtime *bizworkflow.RuntimeUsecase
}

func (s incidentWorkflowChanges) Domain() string { return "workflow" }

func (s incidentWorkflowChanges) Changes(ctx context.Context, q bizincident.ChangeQuery) ([]*bizincident.ChangeItem, string, error) {
	ids := append(slices.Clone(q.CIIDs[:min(len(q.CIIDs), 100)]), q.IncidentID)
	items, _, _, err := s.runtime.ListInstances(ctx, bizworkflow.InstanceFilter{BusinessIDs: ids, StartAfter: &q.From, StartBefore: &q.To}, 1, int64(min(q.Limit, 100)))
	if err != nil {
		return nil, "", err
	}
	out := make([]*bizincident.ChangeItem, 0, len(items))
	for _, it := range items {
		if it.BusinessType == bizincident.BusinessType {
			continue // 本故障自己发起的流程不算变更
		}
		ci := ""
		if slices.Contains(q.CIIDs, it.BusinessID) {
			ci = it.BusinessID
		}
		out = append(out, &bizincident.ChangeItem{Domain: "workflow", Kind: "instance", RefID: it.ID, Summary: "流程：" + it.Title, Time: it.StartTime, OperatorID: it.Initiator, CIID: ci, URL: "/workflow/instance/" + it.ID})
	}
	return out, "", nil
}

type incidentK8sChanges struct {
	changes bizk8s.ChangeReader
}

func (s incidentK8sChanges) Domain() string { return "k8s" }

// Changes implements bizincident.ChangeSource：k8s 变更与 CMDB 资源无映射，只按时间窗粗筛并说明。
func (s incidentK8sChanges) Changes(ctx context.Context, q bizincident.ChangeQuery) ([]*bizincident.ChangeItem, string, error) {
	items, _, err := s.changes.List(ctx, bizk8s.ChangeFilter{Start: &q.From, End: &q.To}, 1, int64(min(q.Limit, 50)))
	if err != nil {
		return nil, "", err
	}
	out := make([]*bizincident.ChangeItem, 0, len(items))
	for _, c := range items {
		target := strings.TrimSpace(c.ResKind + " " + c.Name)
		if c.Namespace != "" {
			target = c.ResKind + " " + c.Namespace + "/" + c.Name
		}
		out = append(out, &bizincident.ChangeItem{Domain: "k8s", Kind: "change", RefID: c.ID, Summary: c.ClusterName + " " + target + "：" + c.Summary, Time: c.CreateTime, OperatorID: c.RequesterID, URL: "/k8s/change?id=" + c.ID})
	}
	note := ""
	if len(out) > 0 {
		note = "容器平台变更未与资源关联，只按时间窗筛选"
	}
	return out, note, nil
}

// NewIncidentChangeSources 装配各域的变更来源。
func NewIncidentChangeSources(execs *bizjob.ExecutionUsecase, runtime *bizworkflow.RuntimeUsecase, changes bizk8s.ChangeReader, apps bizcicd.ApplicationRepo, releases *bizcicd.ReleaseUsecase) bizincident.ChangeSources {
	return bizincident.ChangeSources{incidentJobChanges{execs: execs}, incidentWorkflowChanges{runtime: runtime}, incidentK8sChanges{changes: changes}, incidentCicdChanges{apps: apps, releases: releases}}
}
