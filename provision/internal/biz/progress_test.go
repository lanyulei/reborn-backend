package biz_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
	"github.com/lanyulei/reborn/backend/provision/internal/biztest"
)

func (e *env) report(task *provisioncontract.Task, chunks []provisioncontract.LogChunk, events []provisioncontract.ProgressEvent) *provisioncontract.ReportResponse {
	e.t.Helper()
	resp, err := e.uc.Report(ctx, e.runner, &provisioncontract.ReportRequest{RunID: task.RunID, LeaseToken: task.LeaseToken, Chunks: chunks, Events: events})
	if err != nil {
		e.t.Fatalf("report: %v", err)
	}
	return resp
}

func chunk(seq int64, content string) provisioncontract.LogChunk {
	return provisioncontract.LogChunk{Seq: seq, Content: content}
}

func event(seq int64) provisioncontract.ProgressEvent {
	return provisioncontract.ProgressEvent{Seq: seq, Address: addr("a"), Action: provisioncontract.ActionCreate, Phase: provisioncontract.PhaseStart}
}

func TestReportDedupesAndStopsAtGaps(t *testing.T) {
	e := newEnv(t)
	task := e.claim(e.queue(1, provisioncontract.RunCheck))

	resp := e.report(task, []provisioncontract.LogChunk{chunk(1, "one"), chunk(2, "two\x00")}, []provisioncontract.ProgressEvent{event(1)})
	if resp.AckSeq != 2 || resp.AckEventSeq != 1 || resp.Stop {
		t.Fatalf("first report = %+v", resp)
	}
	// 重传 1、2（内容不同也不得覆盖），新块 3，然后是空洞（5）：5 及其后不收。
	resp = e.report(task,
		[]provisioncontract.LogChunk{chunk(1, "CHANGED"), chunk(2, "CHANGED"), chunk(3, "three"), chunk(5, "five"), chunk(4, "late")},
		[]provisioncontract.ProgressEvent{event(1), event(2), event(4)})
	if resp.AckSeq != 3 || resp.AckEventSeq != 2 {
		t.Fatalf("second report = %+v", resp)
	}
	run := e.store.Run(task.RunID)
	if len(run.Logs) != 3 || run.Logs[1] != "one" || run.Logs[2] != "two" || run.Logs[3] != "three" {
		t.Fatalf("logs = %v", run.Logs)
	}
	if len(run.Events) != 2 || run.LogSeq != 3 || run.EventSeq != 2 || run.LogBytes != int64(len("onetwothree")) {
		t.Fatalf("run = seq %d events %d bytes %d", run.LogSeq, len(run.Events), run.LogBytes)
	}
	// 空上报只续租。
	e.store.Advance(30 * time.Second)
	e.report(task, nil, nil)
	run, stack := e.store.Run(task.RunID), e.store.Stack(stackID)
	if want := e.store.Now().Add(time.Minute); !run.LeaseUntil.Equal(want) || !stack.LockUntil.Equal(want) {
		t.Fatalf("lease %v / lock %v, want both renewed to %v", run.LeaseUntil, stack.LockUntil, want)
	}
}

func TestReportCaps(t *testing.T) {
	e := newEnv(t)
	task := e.claim(e.queue(1, provisioncontract.RunCheck))
	many := make([]provisioncontract.LogChunk, provisioncontract.MaxLogChunks+1)
	events := make([]provisioncontract.ProgressEvent, provisioncontract.MaxEvents+1)
	for name, req := range map[string]*provisioncontract.ReportRequest{
		"too many chunks": {RunID: task.RunID, LeaseToken: task.LeaseToken, Chunks: many},
		"chunk too large": {RunID: task.RunID, LeaseToken: task.LeaseToken, Chunks: []provisioncontract.LogChunk{chunk(1, strings.Repeat("x", provisioncontract.MaxLogChunkBytes+1))}},
		"too many events": {RunID: task.RunID, LeaseToken: task.LeaseToken, Events: events},
		"bad run id":      {RunID: "nope", LeaseToken: task.LeaseToken},
		"no lease token":  {RunID: task.RunID},
		"long lease":      {RunID: task.RunID, LeaseToken: strings.Repeat("a", 65)},
	} {
		if _, err := e.uc.Report(ctx, e.runner, req); !errors.Is(err, biz.ErrInvalidRequest) {
			t.Errorf("%s: err = %v, want invalid request", name, err)
		}
	}
	if run := e.store.Run(task.RunID); run.LogSeq != 0 || len(run.Logs) != 0 {
		t.Fatalf("a rejected report must not write anything: %+v", run.Logs)
	}
}

func TestReportTruncatesAtLogLimit(t *testing.T) {
	e := newEnv(t)
	task := e.claim(e.queue(1, provisioncontract.RunCheck))
	e.store.UpdateRun(task.RunID, func(r *biztest.RunRow) { r.LogBytes = provisioncontract.MaxLogBytes - 4 })

	resp := e.report(task, []provisioncontract.LogChunk{chunk(1, "abcd"), chunk(2, "e"), chunk(3, "")}, nil)
	run := e.store.Run(task.RunID)
	if resp.AckSeq != 3 || !run.LogTruncated || run.LogBytes != provisioncontract.MaxLogBytes || len(run.Logs) != 1 {
		t.Fatalf("ack %d truncated %v bytes %d chunks %d", resp.AckSeq, run.LogTruncated, run.LogBytes, len(run.Logs))
	}
	// 截断之后内容全部丢弃，序号照常确认；指标只记一次。
	resp = e.report(task, []provisioncontract.LogChunk{chunk(4, "x")}, nil)
	if resp.AckSeq != 4 || len(e.store.Run(task.RunID).Logs) != 1 || e.obs.Runs(biz.EventLogTruncated) != 1 {
		t.Fatalf("after truncation: ack %d, truncated events %d", resp.AckSeq, e.obs.Runs(biz.EventLogTruncated))
	}
}

func TestReportTrimsEvents(t *testing.T) {
	e := newEnv(t)
	task := e.claim(e.queue(1, provisioncontract.RunCheck))
	e.report(task, nil, []provisioncontract.ProgressEvent{{
		Seq: 1, Address: strings.Repeat("a", 600), Action: strings.Repeat("b", 40), Phase: "start\x00",
		Message: strings.Repeat("错", provisioncontract.MaxErrorLen+10), ElapsedMillis: -5,
	}})
	ev := e.store.Run(task.RunID).Events[0]
	if len(ev.Address) != 512 || len(ev.Action) != 16 || ev.Phase != "start" || len([]rune(ev.Message)) != provisioncontract.MaxErrorLen || ev.ElapsedMillis != 0 {
		t.Fatalf("event = %d %d %q %d %d", len(ev.Address), len(ev.Action), ev.Phase, len([]rune(ev.Message)), ev.ElapsedMillis)
	}
}

func TestReportStopAndLeaseChecks(t *testing.T) {
	e := newEnv(t)
	task := e.claim(e.queue(1, provisioncontract.RunCheck))
	e.store.UpdateRun(task.RunID, func(r *biztest.RunRow) { r.StopRequested = true })
	if resp := e.report(task, nil, nil); !resp.Stop {
		t.Fatal("stop request not relayed")
	}

	other := &biz.Runner{ID: runner2ID, Enabled: true}
	for name, call := range map[string]func() error{
		"wrong token": func() error {
			_, err := e.uc.Report(ctx, e.runner, &provisioncontract.ReportRequest{RunID: task.RunID, LeaseToken: "deadbeef"})
			return err
		},
		"another runner": func() error {
			_, err := e.uc.Report(ctx, other, &provisioncontract.ReportRequest{RunID: task.RunID, LeaseToken: task.LeaseToken})
			return err
		},
		"unknown run": func() error {
			_, err := e.uc.Report(ctx, e.runner, &provisioncontract.ReportRequest{RunID: runID(4242), LeaseToken: task.LeaseToken})
			return err
		},
	} {
		if err := call(); !errors.Is(err, biz.ErrLeaseLost) {
			t.Errorf("%s: err = %v, want lease lost", name, err)
		}
	}
	e.finish(task, provisioncontract.OutcomeOK)
	if _, err := e.uc.Report(ctx, e.runner, &provisioncontract.ReportRequest{RunID: task.RunID, LeaseToken: task.LeaseToken}); !errors.Is(err, biz.ErrLeaseLost) {
		t.Fatalf("report after finish: %v", err)
	}
	e.store.SetErr(errors.New("db down"))
	_, err := e.uc.Report(ctx, e.runner, &provisioncontract.ReportRequest{RunID: task.RunID, LeaseToken: task.LeaseToken})
	if err == nil || errors.Is(err, biz.ErrLeaseLost) {
		t.Fatalf("a store failure must not look like a lost lease: %v", err)
	}
}

func TestFinishStatusMapping(t *testing.T) {
	cases := []struct {
		kind, outcome, want string
	}{
		{provisioncontract.RunCheck, provisioncontract.OutcomeOK, provisioncontract.RunSucceeded},
		{provisioncontract.RunPlan, provisioncontract.OutcomeNoChanges, provisioncontract.RunSucceeded},
		{provisioncontract.RunPlan, provisioncontract.OutcomeDrifted, provisioncontract.RunSucceeded},
		{provisioncontract.RunCheck, provisioncontract.OutcomeDrifted, provisioncontract.RunSucceeded},
		{provisioncontract.RunApply, provisioncontract.OutcomeDrifted, provisioncontract.RunFailed},
		{provisioncontract.RunSync, provisioncontract.OutcomeDrifted, provisioncontract.RunFailed},
		{provisioncontract.RunApply, provisioncontract.OutcomeOK, provisioncontract.RunSucceeded},
		{provisioncontract.RunApply, provisioncontract.OutcomeStale, provisioncontract.RunFailed},
		{provisioncontract.RunPlan, provisioncontract.OutcomeRejected, provisioncontract.RunFailed},
		{provisioncontract.RunApply, provisioncontract.OutcomeErrored, provisioncontract.RunFailed},
		{provisioncontract.RunApply, provisioncontract.OutcomeInterrupted, provisioncontract.RunFailed},
		{provisioncontract.RunCheck, provisioncontract.OutcomeError, provisioncontract.RunFailed},
	}
	for _, tc := range cases {
		e := newEnv(t)
		id := e.queue(1, tc.kind)
		if tc.kind == provisioncontract.RunApply {
			e.addPlan(id, changeSet())
		}
		task := e.claim(id)
		err := e.uc.Finish(ctx, e.runner, &provisioncontract.FinishRequest{
			RunID: task.RunID, LeaseToken: task.LeaseToken, Outcome: tc.outcome, Applied: true,
			Error: "boom\x00", Drift: changeSet(addr("z"), provisioncontract.ActionUpdate, addr("b"), provisioncontract.ActionDelete),
			Result: provisioncontract.RunResult{
				Counts:     provisioncontract.Counts{Create: 1},
				Failures:   []provisioncontract.ResourceFailure{{Address: addr("a"), Message: "bad\x00"}},
				Violations: []string{strings.Repeat("v", provisioncontract.MaxErrorLen+5)},
			},
		})
		if err != nil {
			t.Fatalf("%s/%s: %v", tc.kind, tc.outcome, err)
		}
		run, stack := e.store.Run(id), e.store.Stack(stackID)
		if run.Status != tc.want || run.Outcome != tc.outcome || run.Error != "boom" || run.Finished.IsZero() {
			t.Errorf("%s/%s: run = %s %s %q", tc.kind, tc.outcome, run.Status, run.Outcome, run.Error)
		}
		// applied 只对执行类有意义。
		if run.Applied != (tc.kind == provisioncontract.RunApply) {
			t.Errorf("%s/%s: applied = %v", tc.kind, tc.outcome, run.Applied)
		}
		if stack.LockRunID != "" || stack.LockToken != 1 {
			t.Errorf("%s/%s: stack lock not released (or fence token changed): %+v", tc.kind, tc.outcome, stack)
		}
		var res provisioncontract.RunResult
		if err := json.Unmarshal(run.Result, &res); err != nil || res.Failures[0].Message != "bad" || len(res.Violations[0]) != provisioncontract.MaxErrorLen || res.Counts.Create != 1 {
			t.Errorf("%s/%s: result = %s", tc.kind, tc.outcome, run.Result)
		}
		var drift provisioncontract.ChangeSet
		if err := json.Unmarshal(run.Drift, &drift); err != nil || len(drift.Resources) != 2 || drift.Resources[0].Address != addr("b") {
			t.Errorf("%s/%s: drift must be stored normalized: %s", tc.kind, tc.outcome, run.Drift)
		}
		wantEvent := biz.EventFailed
		if tc.want == provisioncontract.RunSucceeded {
			wantEvent = biz.EventSucceeded
		}
		if e.obs.Runs(wantEvent) != 1 {
			t.Errorf("%s/%s: %s not counted", tc.kind, tc.outcome, wantEvent)
		}
	}
}

func TestFinishIsIdempotent(t *testing.T) {
	e := newEnv(t)
	task := e.claim(e.queue(1, provisioncontract.RunCheck))
	req := &provisioncontract.FinishRequest{RunID: task.RunID, LeaseToken: task.LeaseToken, Outcome: provisioncontract.OutcomeOK}
	if err := e.uc.Finish(ctx, e.runner, req); err != nil {
		t.Fatal(err)
	}
	finished := e.store.Run(task.RunID).Finished
	e.store.Advance(time.Minute)
	// 重复的结束请求（哪怕结束方式不同）是空操作：不改判、不改时间、不重复计数。
	again := *req
	again.Outcome = provisioncontract.OutcomeErrored
	if err := e.uc.Finish(ctx, e.runner, &again); err != nil {
		t.Fatalf("repeated finish: %v", err)
	}
	run := e.store.Run(task.RunID)
	if run.Status != provisioncontract.RunSucceeded || run.Outcome != provisioncontract.OutcomeOK || !run.Finished.Equal(finished) {
		t.Fatalf("repeated finish changed the run: %+v", run)
	}
	if e.obs.Runs(biz.EventSucceeded) != 1 || e.obs.Runs(biz.EventFailed) != 0 {
		t.Fatal("repeated finish counted again")
	}
	// 别的令牌 / 别的节点不行。
	bad := *req
	bad.LeaseToken = "deadbeef"
	if err := e.uc.Finish(ctx, e.runner, &bad); !errors.Is(err, biz.ErrLeaseLost) {
		t.Fatalf("finish with another token: %v", err)
	}
	if err := e.uc.Finish(ctx, &biz.Runner{ID: runner2ID}, req); !errors.Is(err, biz.ErrLeaseLost) {
		t.Fatalf("finish by another runner: %v", err)
	}
}

func TestFinishRejectedAfterLeaseExpired(t *testing.T) {
	e := newEnv(t)
	task := e.claim(e.queue(1, provisioncontract.RunCheck))
	e.store.Advance(2 * time.Minute)
	if n, err := e.house.SweepLeases(ctx); err != nil || n != 1 {
		t.Fatalf("sweep = %d, %v", n, err)
	}
	err := e.uc.Finish(ctx, e.runner, &provisioncontract.FinishRequest{RunID: task.RunID, LeaseToken: task.LeaseToken, Outcome: provisioncontract.OutcomeOK})
	if !errors.Is(err, biz.ErrLeaseLost) {
		t.Fatalf("finish after the sweep: %v, want lease lost", err)
	}
	if run := e.store.Run(task.RunID); run.Status != provisioncontract.RunUnknown || run.Outcome != "" {
		t.Fatalf("an unknown run must never be re-judged by a late finish: %s %s", run.Status, run.Outcome)
	}
	// 从未被领取的运行（令牌为空）。
	queued := e.queue(2, provisioncontract.RunCheck)
	if err := e.uc.Finish(ctx, e.runner, &provisioncontract.FinishRequest{RunID: queued, LeaseToken: "x", Outcome: provisioncontract.OutcomeOK}); !errors.Is(err, biz.ErrLeaseLost) {
		t.Fatalf("finish of a queued run: %v", err)
	}
}

// planFinish 一份合法的计划类结束请求。
func planFinish(task *provisioncontract.Task) *provisioncontract.FinishRequest {
	cs := changeSet(addr("b"), provisioncontract.ActionCreate, addr("a"), provisioncontract.ActionDelete)
	cs.Resources[0].After = json.RawMessage(`{ "z": 1, "a": 1.50 }`)
	norm := changeSet(addr("b"), provisioncontract.ActionCreate, addr("a"), provisioncontract.ActionDelete)
	norm.Resources[0].After = json.RawMessage(`{ "z": 1, "a": 1.50 }`)
	_ = norm.Normalize()
	digest, _ := norm.Digest()
	file := []byte("plan-file-bytes\x00\xff")
	return &provisioncontract.FinishRequest{
		RunID: task.RunID, LeaseToken: task.LeaseToken, Outcome: provisioncontract.OutcomeOK,
		ChangeSet: cs, ChangeSetDigest: digest, PlanFile: file, PlanFileSHA256: sha(file),
	}
}

func TestFinishPlanProduct(t *testing.T) {
	e := newEnv(t)
	task := e.claim(e.queue(1, provisioncontract.RunPlan))
	req := planFinish(task)
	if err := e.uc.Finish(ctx, e.runner, req); err != nil {
		t.Fatal(err)
	}
	run := e.store.Run(task.RunID)
	if run.Status != provisioncontract.RunSucceeded || run.Digest != req.ChangeSetDigest {
		t.Fatalf("run = %s digest %q", run.Status, run.Digest)
	}
	// 落库的是规范形式（按地址升序、属性键有序紧凑、数字保持原文）。
	if want := `{"resources":[{"address":"terraform_data.a","type":"terraform_data","provider":"terraform.io/builtin/terraform","action":"delete"},{"address":"terraform_data.b","type":"terraform_data","provider":"terraform.io/builtin/terraform","action":"create","after":{"a":1.50,"z":1}}]}`; string(run.ChangeSet) != want {
		t.Fatalf("stored change set:\n%s\nwant\n%s", run.ChangeSet, want)
	}
	blob := e.store.PlanFile(task.RunID)
	if blob == nil || blob.SHA256 != req.PlanFileSHA256 || blob.Size != int64(len(req.PlanFile)) {
		t.Fatalf("plan file blob = %+v", blob)
	}
	if strings.Contains(string(blob.Content), "plan-file-bytes") {
		t.Fatal("plan file stored in plaintext")
	}
	raw, err := biz.OpenForTest(e.cipher, blob, provisioncontract.MaxPlanFileBytes)
	if err != nil || string(raw) != string(req.PlanFile) {
		t.Fatalf("plan file round trip: %q %v", raw, err)
	}
}

func TestFinishPlanProductRejected(t *testing.T) {
	cases := map[string]func(r *provisioncontract.FinishRequest){
		"no change set":   func(r *provisioncontract.FinishRequest) { r.ChangeSet = nil },
		"digest mismatch": func(r *provisioncontract.FinishRequest) { r.ChangeSetDigest = sha([]byte("x")) },
		"invalid action":  func(r *provisioncontract.FinishRequest) { r.ChangeSet.Resources[0].Action = "explode" },
		"duplicate address": func(r *provisioncontract.FinishRequest) {
			r.ChangeSet.Resources[1].Address = r.ChangeSet.Resources[0].Address
		},
		"attributes not json": func(r *provisioncontract.FinishRequest) { r.ChangeSet.Resources[0].After = json.RawMessage(`{`) },
		"NUL in attributes": func(r *provisioncontract.FinishRequest) {
			r.ChangeSet.Resources[0].After = json.RawMessage(`{"a":"x\u0000y"}`)
		},
		"no plan file":           func(r *provisioncontract.FinishRequest) { r.PlanFile = nil },
		"plan file sha mismatch": func(r *provisioncontract.FinishRequest) { r.PlanFileSHA256 = sha([]byte("x")) },
		"unknown outcome":        func(r *provisioncontract.FinishRequest) { r.Outcome = "maybe" },
		"invalid drift":          func(r *provisioncontract.FinishRequest) { r.Drift = changeSet(addr("a"), "explode") },
	}
	for name, mut := range cases {
		e := newEnv(t)
		task := e.claim(e.queue(1, provisioncontract.RunPlan))
		req := planFinish(task)
		mut(req)
		if err := e.uc.Finish(ctx, e.runner, req); !errors.Is(err, biz.ErrInvalidRequest) {
			t.Errorf("%s: err = %v, want invalid request", name, err)
		}
		run := e.store.Run(task.RunID)
		if run.Status != provisioncontract.RunRunning || e.store.PlanFile(task.RunID) != nil || e.store.Stack(stackID).LockRunID != task.RunID {
			t.Errorf("%s: a rejected finish must leave the run running and locked: %s", name, run.Status)
		}
	}
}

func TestFinishPlanWithoutProductWhenNotOK(t *testing.T) {
	e := newEnv(t)
	task := e.claim(e.queue(1, provisioncontract.RunPlan))
	// 无变更 / 漂移的计划类运行没有计划文件；带了也不存。
	req := planFinish(task)
	req.Outcome = provisioncontract.OutcomeNoChanges
	if err := e.uc.Finish(ctx, e.runner, req); err != nil {
		t.Fatal(err)
	}
	if run := e.store.Run(task.RunID); run.ChangeSet != nil || run.Digest != "" || e.store.PlanFile(task.RunID) != nil {
		t.Fatalf("plan product stored for a no_changes run: %s", run.ChangeSet)
	}
}

func TestHasNULEscape(t *testing.T) {
	for raw, want := range map[string]bool{
		`{"a":"x"}`:          false,
		`{"a":"\u0000"}`:     true,
		`{"a":"x\u0000y"}`:   true,
		`{"a":"\\u0000"}`:    false, // 字面的反斜杠 + u0000
		`{"a":"\\\u0000"}`:   true,
		`{"a":"\u00001"}`:    true,
		`{"a":"\u0001\n\""}`: false,
		`{"\u0000":1}`:       true,
		`{"a":"trailing\\"}`: false,
		`{"a":"\u000"}`:      false,
	} {
		if got := biz.HasNULEscapeForTest([]byte(raw)); got != want {
			t.Errorf("%s: %v, want %v", raw, got, want)
		}
	}
}

// TestCleanResultKeepsPhase3Fields 结果摘要重建时不丢三期字段：诊断（限条数、清洗、级别归一）、迁出的资源数、
// 状态存疑标记原样透传。
func TestCleanResultKeepsPhase3Fields(t *testing.T) {
	in := provisioncontract.RunResult{Detached: 3, StateAtRisk: true}
	for i := 0; i < provisioncontract.MaxDiagnostics+5; i++ {
		in.Diagnostics = append(in.Diagnostics, provisioncontract.Diagnostic{
			Severity: "warning", Summary: "s\x00ummary", Detail: strings.Repeat("d", provisioncontract.MaxErrorLen+10),
			File: "main.tf", Line: 3, Column: -1,
		})
	}
	in.Diagnostics[1].Severity = "fatal"
	out := biz.CleanResultForTest(in)
	if out.Detached != 3 || !out.StateAtRisk {
		t.Fatalf("detached / state_at_risk lost: %+v", out)
	}
	if len(out.Diagnostics) != provisioncontract.MaxDiagnostics {
		t.Fatalf("diagnostics = %d, want the cap %d", len(out.Diagnostics), provisioncontract.MaxDiagnostics)
	}
	d := out.Diagnostics[0]
	if d.Severity != "warning" || strings.ContainsRune(d.Summary, 0) || d.File != "main.tf" || d.Line != 3 || d.Column != 0 {
		t.Fatalf("diagnostic not cleaned: %+v", d)
	}
	if n := len([]rune(d.Detail)); n > provisioncontract.MaxErrorLen {
		t.Fatalf("detail not clipped: %d runes", n)
	}
	if out.Diagnostics[1].Severity != "error" {
		t.Fatalf("an unknown severity must be treated as error, got %q", out.Diagnostics[1].Severity)
	}
	if got := biz.CleanResultForTest(provisioncontract.RunResult{}); got.StateAtRisk || got.Detached != 0 || got.Diagnostics != nil {
		t.Fatalf("zero result must stay zero: %+v", got)
	}
	raw, err := json.Marshal(out)
	if err != nil || !strings.Contains(string(raw), `"state_at_risk":true`) {
		t.Fatalf("state_at_risk must reach the stored result: %s %v", raw, err)
	}
}
