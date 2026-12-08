package testfake

import (
	"context"
	"slices"
	"sort"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/job"
	jc "github.com/lanyulei/reborn/backend/kit/jobcontract"
)

// ---------------------------------------------------------------------------
// 执行记录
// ---------------------------------------------------------------------------

type jobExecutionView struct{ s *JobStore }

// Executions 执行记录仓储视图。
func (s *JobStore) Executions() interface {
	biz.ExecutionReader
	biz.ExecutionLogReader
	biz.ExecutionWriter
} {
	return jobExecutionView{s}
}

func (v jobExecutionView) CreateTx(_ context.Context, _ biz.Tx, items []biz.NewExecution) (string, bool, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	head := items[0].Execution
	for _, other := range v.s.executions {
		if head.RequestID != "" && other.Creator == head.Creator && other.RequestID == head.RequestID {
			return other.ID, false, nil
		}
	}
	if head.Exclusive {
		for _, other := range v.s.executions {
			if other.TemplateID == head.TemplateID && other.Exclusive && jc.Active(other.Status) {
				return "", false, biz.ErrExecutionConflict
			}
		}
	}
	for _, it := range items {
		row := *it.Execution
		row.CreateTime, row.HostTotal = v.s.now(), int32(len(it.Hosts)) //nolint:gosec // 测试数据，主机数有界
		v.s.seq++
		row.CreateTime = row.CreateTime.Add(time.Duration(v.s.seq) * time.Microsecond)
		v.s.executions[row.ID] = &row
		v.s.payloads[row.ID] = it.Payload
		for i, h := range it.Hosts {
			v.s.hosts[row.ID] = append(v.s.hosts[row.ID], &biz.ExecutionHost{
				Seq: int32(i + 1), CIID: h.CIID, Name: h.Name, Env: h.Env, Address: h.Address, Port: row.Spec.Options.Port,
			})
		}
	}
	return head.ID, true, nil
}

func (v jobExecutionView) inScope(e *biz.Execution, businessID string) bool {
	return e.ID == businessID || (e.GroupID != "" && e.GroupID == businessID)
}

func (v jobExecutionView) SetApprovalTx(_ context.Context, _ biz.Tx, businessID, instanceID string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	for _, e := range v.s.executions {
		if v.inScope(e, businessID) {
			e.ApprovalInstanceID = instanceID
		}
	}
	return nil
}

func (v jobExecutionView) ResolveApprovalTx(_ context.Context, _ biz.Tx, businessID string, approved bool, reason string) (int64, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	var n int64
	for _, e := range v.s.executions {
		if !v.inScope(e, businessID) || e.Status != jc.StatusPending {
			continue
		}
		n++
		if approved {
			e.Status = jc.StatusQueued
			continue
		}
		now := v.s.now()
		e.Status, e.FinishTime, e.Error = jc.StatusRejected, &now, reason
	}
	return n, nil
}

func (v jobExecutionView) List(_ context.Context, f biz.ExecutionFilter, page, pageSize int64) ([]*biz.Execution, int64, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	var items []*biz.Execution
	for _, e := range v.s.executions {
		switch {
		case f.TemplateID != "" && f.TemplateID != e.TemplateID,
			len(f.Statuses) > 0 && !slices.Contains(f.Statuses, e.Status),
			f.Creator != "" && f.Creator != e.Creator,
			!jobContains(f.Keyword, e.TemplateName),
			f.StartTime != nil && e.CreateTime.Before(*f.StartTime),
			f.EndTime != nil && !e.CreateTime.Before(*f.EndTime),
			len(f.Kinds) > 0 && !slices.Contains(f.Kinds, e.Kind),
			len(f.Triggers) > 0 && !slices.Contains(f.Triggers, e.Trigger),
			f.GroupID != "" && f.GroupID != e.GroupID,
			f.TriggerRef != "" && f.TriggerRef != e.TriggerRef,
			f.CIID != "" && !slices.ContainsFunc(v.s.hosts[e.ID], func(h *biz.ExecutionHost) bool { return h.CIID == f.CIID }):
			continue
		}
		c := *e
		items = append(items, &c)
	}
	sort.Slice(items, func(i, j int) bool { return items[i].CreateTime.After(items[j].CreateTime) })
	out, total := jobPage(items, page, pageSize)
	return out, total, nil
}

func (v jobExecutionView) Get(_ context.Context, id string) (*biz.Execution, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	e := v.s.executions[id]
	if e == nil {
		return nil, biz.ErrExecutionNotFound
	}
	c := *e
	return &c, nil
}

func (v jobExecutionView) GetHead(ctx context.Context, id string) (*biz.Execution, error) {
	return v.Get(ctx, id)
}

func (v jobExecutionView) ListHosts(_ context.Context, id string, f biz.ExecutionHostFilter, page, pageSize int64) ([]*biz.ExecutionHost, int64, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	var items []*biz.ExecutionHost
	for _, h := range v.s.hosts[id] {
		if (len(f.Statuses) == 0 || slices.Contains(f.Statuses, h.Status)) && jobContains(f.Keyword, h.Name, h.Address) {
			c := *h
			items = append(items, &c)
		}
	}
	out, total := jobPage(items, page, pageSize)
	return out, total, nil
}

func (v jobExecutionView) ReadLog(_ context.Context, id string, afterSeq int64, maxBytes int) (string, int64, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	var b strings.Builder
	var last int64
	for i, chunk := range v.s.logs[id] {
		seq := int64(i + 1)
		if seq <= afterSeq || chunk == "" {
			continue
		}
		if b.Len() >= maxBytes {
			break
		}
		b.WriteString(chunk)
		last = seq
	}
	return b.String(), last, nil
}

func (v jobExecutionView) Cancel(_ context.Context, id, actor string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	e := v.s.executions[id]
	switch {
	case e == nil:
		return biz.ErrExecutionNotFound
	case e.Status == jc.StatusPending:
		now := v.s.now()
		for _, other := range v.s.executions {
			if other.Status == jc.StatusPending && (other.ID == e.ID || (e.GroupID != "" && other.GroupID == e.GroupID)) {
				other.Status, other.CancelRequested, other.CancelUser, other.FinishTime = jc.StatusCanceled, true, actor, &now
			}
		}
	case e.Status == jc.StatusQueued:
		now := v.s.now()
		e.Status, e.CancelRequested, e.CancelUser, e.FinishTime = jc.StatusCanceled, true, actor, &now
	case (e.Status == jc.StatusRunning || e.Status == jc.StatusUnknown) && !e.CancelRequested:
		e.CancelRequested, e.CancelUser = true, actor
	case e.Status == jc.StatusRunning || e.Status == jc.StatusUnknown:
	default:
		return biz.ErrExecutionFinished
	}
	return nil
}

// ---------------------------------------------------------------------------
// 执行节点
// ---------------------------------------------------------------------------

type jobRunnerView struct{ s *JobStore }

// Runners 执行节点仓储视图。
func (s *JobStore) Runners() interface {
	biz.RunnerReader
	biz.RunnerWriter
	biz.RunnerTokens
} {
	return jobRunnerView{s}
}

func (v jobRunnerView) List(_ context.Context, keyword string, page, pageSize int64) ([]*biz.Runner, int64, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	var items []*biz.Runner
	for _, r := range v.s.runners {
		if jobContains(keyword, r.Name, r.Zone, r.Hostname) {
			c := r.Runner
			items = append(items, &c)
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID > items[j].ID })
	out, total := jobPage(items, page, pageSize)
	return out, total, nil
}

func (v jobRunnerView) Get(_ context.Context, id string) (*biz.Runner, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	r := v.s.runners[id]
	if r == nil {
		return nil, biz.ErrRunnerNotFound
	}
	c := r.Runner
	return &c, nil
}

func (v jobRunnerView) Zones(context.Context) ([]string, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	zones := []string{}
	for _, r := range v.s.runners {
		if r.Zone != "" && !slices.Contains(zones, r.Zone) {
			zones = append(zones, r.Zone)
		}
	}
	sort.Strings(zones)
	return zones, nil
}

func (v jobRunnerView) nameTaken(name, exceptID string) bool {
	for _, r := range v.s.runners {
		if r.Name == name && r.ID != exceptID {
			return true
		}
	}
	return false
}

func (v jobRunnerView) Create(_ context.Context, r *biz.Runner, tokenHash []byte, _ string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if v.nameTaken(r.Name, "") {
		return biz.ErrRunnerNameExists
	}
	row := &jobRunner{Runner: *r, tokenHash: tokenHash}
	row.Version, row.CreateTime, row.UpdateTime = 1, v.s.now(), v.s.now()
	v.s.runners[r.ID] = row
	return nil
}

func (v jobRunnerView) Update(_ context.Context, r *biz.Runner, expectVersion int32, _ string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	cur := v.s.runners[r.ID]
	switch {
	case cur == nil:
		return biz.ErrRunnerNotFound
	case cur.Version != expectVersion:
		return biz.ErrVersionConflict
	case v.nameTaken(r.Name, r.ID):
		return biz.ErrRunnerNameExists
	}
	cur.Name, cur.Zone, cur.Enabled, cur.Description = r.Name, r.Zone, r.Enabled, r.Description
	cur.Version, cur.UpdateTime = expectVersion+1, v.s.now()
	return nil
}

func (v jobRunnerView) Delete(_ context.Context, id, _ string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if v.s.runners[id] == nil {
		return biz.ErrRunnerNotFound
	}
	delete(v.s.runners, id)
	return nil
}

func (v jobRunnerView) SetToken(_ context.Context, id string, tokenHash []byte, _ string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	r := v.s.runners[id]
	if r == nil {
		return biz.ErrRunnerNotFound
	}
	r.tokenHash = tokenHash
	r.Version++
	return nil
}

func (v jobRunnerView) Names(_ context.Context, ids []string) (map[string]string, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	out := map[string]string{}
	for _, id := range ids {
		if r := v.s.runners[id]; r != nil {
			out[id] = r.Name
		}
	}
	return out, nil
}

// Payload 返回执行固化的文件内容，供测试断言。
func (s *JobStore) Payload(executionID string) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.payloads[executionID])
}
