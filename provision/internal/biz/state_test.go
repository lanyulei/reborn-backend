package biz_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
	"github.com/lanyulei/reborn/backend/provision/internal/biztest"
)

// applyTask 排一条执行类运行（计划的变更集由 pairs 给出）并领取。
func (e *env) applyTask(n int, pairs ...string) *provisioncontract.Task {
	e.t.Helper()
	id := e.queue(n, provisioncontract.RunApply)
	e.addPlan(id, changeSet(pairs...))
	return e.claim(id)
}

func (e *env) write(task *provisioncontract.Task, raw []byte) error {
	return e.states.Write(ctx, e.runner, ref(task), raw)
}

func (e *env) mustWrite(task *provisioncontract.Task, raw []byte) {
	e.t.Helper()
	if err := e.write(task, raw); err != nil {
		e.t.Fatalf("state write: %v", err)
	}
}

func (e *env) read(task *provisioncontract.Task) ([]byte, bool, error) {
	return e.states.Read(ctx, e.runner, ref(task))
}

func TestStateReadEmptyOnlyAtSerialZero(t *testing.T) {
	e := newEnv(t)
	task := e.applyTask(1, addr("a"), provisioncontract.ActionCreate)
	raw, empty, err := e.read(task)
	if err != nil || !empty || raw != nil {
		t.Fatalf("fresh stack: %q %v %v, want empty", raw, empty, err)
	}
	if e.obs.Calls("state_read/empty") != 1 {
		t.Fatal("state_read/empty not recorded")
	}
	want := stateJSON(lineage, 1, "a")
	e.mustWrite(task, want)
	raw, empty, err = e.read(task)
	if err != nil || empty || !bytes.Equal(raw, want) {
		t.Fatalf("read back: empty=%v err=%v", empty, err)
	}
}

// 读不到绝不当空：栈有状态而读不出来时，一律是错误（节点收到 500），绝不能应答「没有状态」。
func TestStateReadNeverTreatsFailureAsEmpty(t *testing.T) {
	cases := map[string]func(e *env){
		"version row missing": func(e *env) { e.store.DropVersion(stackID, 1) },
		"ciphertext corrupt": func(e *env) {
			e.store.CorruptVersion(stackID, 1, func(v *biztest.VersionRow) { v.Content[len(v.Content)-1] ^= 0xff })
		},
		"ciphertext truncated": func(e *env) {
			e.store.CorruptVersion(stackID, 1, func(v *biztest.VersionRow) { v.Content = v.Content[:len(v.Content)/2] })
		},
		"content empty": func(e *env) {
			e.store.CorruptVersion(stackID, 1, func(v *biztest.VersionRow) { v.Content = nil })
		},
		"digest mismatch": func(e *env) {
			e.store.CorruptVersion(stackID, 1, func(v *biztest.VersionRow) { v.SHA256 = sha([]byte("other")) })
		},
		"not gzip": func(e *env) {
			sealed := e.seal("plain, not gzip")
			e.store.CorruptVersion(stackID, 1, func(v *biztest.VersionRow) { v.Content = sealed })
		},
		"store failure": func(e *env) { e.store.SetErr(errors.New("db down")) },
	}
	for name, corrupt := range cases {
		e := newEnv(t)
		e.writeState(1, 1, "a")
		task := e.claim(e.queue(2, provisioncontract.RunCheck))
		corrupt(e)
		raw, empty, err := e.read(task)
		if err == nil || empty || raw != nil {
			t.Errorf("%s: read = %q empty=%v err=%v; want an error, never empty", name, raw, empty, err)
		}
		for _, mapped := range []error{biz.ErrLeaseLost, biz.ErrStateRejected, biz.ErrInvalidRequest, biz.ErrStateConflict, biz.ErrUnauthorized} {
			if errors.Is(err, mapped) {
				t.Errorf("%s: err = %v must stay an engine failure (500)", name, err)
			}
		}
	}
}

func TestStateAccessRequiresLock(t *testing.T) {
	type setup func(e *env, task *provisioncontract.Task) (*biz.Runner, biz.StateRef)
	same := func(e *env, task *provisioncontract.Task) (*biz.Runner, biz.StateRef) { return e.runner, ref(task) }
	cases := map[string]setup{
		"stale fence token": func(e *env, task *provisioncontract.Task) (*biz.Runner, biz.StateRef) {
			r := ref(task)
			r.Fence--
			return e.runner, r
		},
		"future fence token": func(e *env, task *provisioncontract.Task) (*biz.Runner, biz.StateRef) {
			r := ref(task)
			r.Fence++
			return e.runner, r
		},
		"wrong lease token": func(e *env, task *provisioncontract.Task) (*biz.Runner, biz.StateRef) {
			r := ref(task)
			r.LeaseToken = "deadbeef"
			return e.runner, r
		},
		"another runner": func(_ *env, task *provisioncontract.Task) (*biz.Runner, biz.StateRef) {
			return &biz.Runner{ID: runner2ID, Enabled: true}, ref(task)
		},
		"unknown run": func(e *env, task *provisioncontract.Task) (*biz.Runner, biz.StateRef) {
			r := ref(task)
			r.RunID = runID(4242)
			return e.runner, r
		},
		"lock lease expired": func(e *env, task *provisioncontract.Task) (*biz.Runner, biz.StateRef) {
			e.store.Advance(61 * time.Second)
			return same(e, task)
		},
		"run swept to unknown": func(e *env, task *provisioncontract.Task) (*biz.Runner, biz.StateRef) {
			e.store.Advance(2 * time.Minute)
			if _, err := e.house.SweepLeases(ctx); err != nil {
				e.t.Fatal(err)
			}
			return same(e, task)
		},
		"run finished": func(e *env, task *provisioncontract.Task) (*biz.Runner, biz.StateRef) {
			e.finish(task, provisioncontract.OutcomeErrored)
			return same(e, task)
		},
		"lock taken over": func(e *env, task *provisioncontract.Task) (*biz.Runner, biz.StateRef) {
			e.store.UpdateStack(stackID, func(st *biztest.StackRow) { st.LockRunID, st.LockToken = runID(77), st.LockToken+1 })
			return same(e, task)
		},
	}
	for name, mk := range cases {
		e := newEnv(t)
		// 先让另一次运行拿过一回锁：本次的围栏令牌是 2，过期的那个是 1。
		e.finish(e.claim(e.queue(60, provisioncontract.RunCheck)), provisioncontract.OutcomeOK)
		task := e.applyTask(1, addr("a"), provisioncontract.ActionCreate)
		if task.FenceToken != 2 {
			t.Fatalf("fence token = %d, want 2 (incremented on every lock)", task.FenceToken)
		}
		r, sr := mk(e, task)
		if _, _, err := e.states.Read(ctx, r, sr); !errors.Is(err, biz.ErrLeaseLost) {
			t.Errorf("%s: read err = %v, want lease lost", name, err)
		}
		if err := e.states.Write(ctx, r, sr, stateJSON(lineage, 1, "a")); !errors.Is(err, biz.ErrLeaseLost) {
			t.Errorf("%s: write err = %v, want lease lost", name, err)
		}
		if st := e.store.Stack(stackID); st.StateSerial != 0 {
			t.Errorf("%s: state written without the lock", name)
		}
	}
	// 头的形态不对是 400。
	e := newEnv(t)
	task := e.applyTask(1)
	for name, sr := range map[string]biz.StateRef{
		"no fence": {RunID: task.RunID, LeaseToken: task.LeaseToken},
		"bad run":  {RunID: "x", LeaseToken: task.LeaseToken, Fence: 1},
		"no lease": {RunID: task.RunID, Fence: 1},
	} {
		if _, _, err := e.states.Read(ctx, e.runner, sr); !errors.Is(err, biz.ErrInvalidRequest) {
			t.Errorf("%s: err = %v, want invalid request", name, err)
		}
	}
}

func TestStateWriteAppendsVersions(t *testing.T) {
	e := newEnv(t)
	task := e.applyTask(1, addr("a"), provisioncontract.ActionCreate, addr("b"), provisioncontract.ActionCreate)

	// 执行到一半的快照（只建出 a）也满足资源集合规则。
	first := stateJSON(lineage, 1, "a")
	e.mustWrite(task, first)
	st := e.store.Stack(stackID)
	if st.StateSerial != 1 || st.Lineage != lineage || st.ResourceCount != 1 {
		t.Fatalf("stack after first write = %+v", st)
	}
	v := e.store.VersionRow(stackID, 1)
	if v == nil || v.RunID != task.RunID || v.ExecutorSerial != 1 || v.SHA256 != sha(first) || v.Size != int64(len(first)) {
		t.Fatalf("version 1 = %+v", v)
	}
	if bytes.Contains(v.Content, []byte("terraform_data")) {
		t.Fatal("state stored in plaintext")
	}
	// 输出值：敏感的不存值。
	if want := `{"secret":{"sensitive":true},"vpc_id":{"value":"vpc-1"}}`; string(v.Outputs) != want {
		t.Fatalf("outputs = %s, want %s", v.Outputs, want)
	}

	// 同一内容重写：幂等，不追加版本。
	e.mustWrite(task, first)
	if got := e.store.Stack(stackID).StateSerial; got != 1 {
		t.Fatalf("identical rewrite appended a version: serial %d", got)
	}

	second := stateJSON(lineage, 2, "a", "b")
	e.mustWrite(task, second)
	st = e.store.Stack(stackID)
	if st.StateSerial != 2 || st.ResourceCount != 2 {
		t.Fatalf("stack after second write = %+v", st)
	}
	res := e.store.Resources(stackID)
	if len(res) != 2 || res[0].Address != addr("a") || res[1].Address != addr("b") ||
		res[0].Type != "terraform_data" || res[0].Provider != "terraform.io/builtin/terraform" || res[0].ExternalID != "id-a" {
		t.Fatalf("stack resources = %+v", res)
	}
	// 旧版本仍在（只追加）。
	if e.store.VersionRow(stackID, 1) == nil {
		t.Fatal("version 1 was overwritten")
	}
	if e.obs.Runs(biz.EventStateWritten) != 2 {
		t.Fatalf("state_written = %d", e.obs.Runs(biz.EventStateWritten))
	}
}

// 状态写入的每一条 422。
func TestStateWriteRejections(t *testing.T) {
	type tc struct {
		name string
		// seed 先写入的资源（空 = 新栈）；kind 本次运行的类型；plan 计划的变更集；raw 要写的内容。
		seed   []string
		kind   string
		plan   []string
		raw    func() []byte
		reason string
	}
	otherLineage := "00000000-1111-2222-3333-444444444444"
	cases := []tc{
		{name: "plan run writes state", kind: provisioncontract.RunPlan, raw: func() []byte { return stateJSON(lineage, 1) }, reason: "must not write state"},
		{name: "check run writes state", kind: provisioncontract.RunCheck, raw: func() []byte { return stateJSON(lineage, 1) }, reason: "must not write state"},
		{name: "empty body", kind: provisioncontract.RunApply, raw: func() []byte { return nil }, reason: "empty state"},
		{name: "not json", kind: provisioncontract.RunApply, raw: func() []byte { return []byte("not json") }},
		{name: "wrong state version", kind: provisioncontract.RunApply, raw: func() []byte {
			return []byte(`{"version":3,"serial":1,"lineage":"` + lineage + `","resources":[]}`)
		}},
		{name: "no lineage", kind: provisioncontract.RunApply, raw: func() []byte { return []byte(`{"version":4,"serial":1,"lineage":"","resources":[]}`) }},
		{name: "lineage differs", seed: []string{"a"}, kind: provisioncontract.RunApply, raw: func() []byte { return stateJSON(otherLineage, 9, "a") }, reason: "lineage"},
		{name: "serial not greater", seed: []string{"a"}, kind: provisioncontract.RunSync, raw: func() []byte {
			return bytes.Replace(stateJSON(lineage, 1, "a"), []byte("vpc-1"), []byte("vpc-X"), 1)
		}, reason: "serial"},
		{name: "serial lower", seed: []string{"a"}, kind: provisioncontract.RunSync, raw: func() []byte { return stateJSON(lineage, 0, "a") }, reason: "serial"},
		{
			name: "resource appears outside the plan", kind: provisioncontract.RunApply, plan: []string{addr("a"), provisioncontract.ActionCreate},
			raw: func() []byte { return stateJSON(lineage, 1, "a", "ghost") }, reason: `"terraform_data.ghost" appeared`,
		},
		{
			name: "resource vanishes outside the plan", seed: []string{"a", "b"}, kind: provisioncontract.RunApply,
			plan: []string{addr("a"), provisioncontract.ActionUpdate}, raw: func() []byte { return stateJSON(lineage, 2, "a") },
			reason: `"terraform_data.b" vanished`,
		},
		{
			name: "update is not a licence to vanish", seed: []string{"a"}, kind: provisioncontract.RunApply,
			plan: []string{addr("a"), provisioncontract.ActionUpdate}, raw: func() []byte { return stateJSON(lineage, 2) },
			reason: "vanished",
		},
		{
			name: "sync must not add resources", seed: []string{"a"}, kind: provisioncontract.RunSync,
			raw: func() []byte { return stateJSON(lineage, 2, "a", "b") }, reason: "appeared",
		},
		{
			name: "apply with an empty plan on a fresh stack", kind: provisioncontract.RunApply,
			raw: func() []byte { return stateJSON(lineage, 1, "a") }, reason: "appeared",
		},
	}
	for _, c := range cases {
		e := newEnv(t)
		if len(c.seed) > 0 {
			e.writeState(50, 1, c.seed...)
		}
		before := e.store.Stack(stackID)
		id := e.queue(1, c.kind)
		if c.kind == provisioncontract.RunApply {
			e.addPlan(id, changeSet(c.plan...))
		}
		task := e.claim(id)
		err := e.write(task, c.raw())
		if !errors.Is(err, biz.ErrStateRejected) {
			t.Errorf("%s: err = %v, want state rejected", c.name, err)
			continue
		}
		if c.reason != "" && !strings.Contains(err.Error(), c.reason) {
			t.Errorf("%s: reason %q does not mention %q", c.name, err, c.reason)
		}
		after := e.store.Stack(stackID)
		if after.StateSerial != before.StateSerial || after.Lineage != before.Lineage || after.ResourceCount != before.ResourceCount {
			t.Errorf("%s: a rejected write changed the stack: %+v -> %+v", c.name, before, after)
		}
		if e.obs.Runs(biz.EventStateRejected) != 1 {
			t.Errorf("%s: state_rejected not counted", c.name)
		}
	}
}

func TestStateWriteAllowedDeltas(t *testing.T) {
	// 执行类：计划里销毁 / 替换的可以消失，新建 / 替换的可以出现。
	e := newEnv(t)
	e.writeState(50, 1, "keep", "gone", "swap")
	task := e.applyTask(1, addr("gone"), provisioncontract.ActionDelete, addr("swap"), provisioncontract.ActionReplace, addr("new"), provisioncontract.ActionCreate)
	e.mustWrite(task, stateJSON(lineage, 2, "keep"))                // 先销毁完
	e.mustWrite(task, stateJSON(lineage, 3, "keep", "swap", "new")) // 再建出来
	e.finish(task, provisioncontract.OutcomeOK)

	// 状态跟随实际：资源可以消失。
	sync := e.claim(e.queue(2, provisioncontract.RunSync))
	e.mustWrite(sync, stateJSON(lineage, 4, "keep"))
	if st := e.store.Stack(stackID); st.StateSerial != 4 || st.ResourceCount != 1 {
		t.Fatalf("stack = %+v", st)
	}
}

func TestStateWriteBaseUnreadableIsEngineError(t *testing.T) {
	e := newEnv(t)
	e.writeState(50, 1, "a")
	task := e.applyTask(1, addr("b"), provisioncontract.ActionCreate)
	e.mustWrite(task, stateJSON(lineage, 2, "a", "b"))
	// 基线版本（序号 1）读不出来：无从核对资源集合，是引擎故障而不是放行，也不是 422。
	e.store.DropVersion(stackID, 1)
	err := e.write(task, stateJSON(lineage, 3, "a", "b"))
	if err == nil || errors.Is(err, biz.ErrStateRejected) || errors.Is(err, biz.ErrLeaseLost) {
		t.Fatalf("write with an unreadable base version: %v", err)
	}
	if got := e.store.Stack(stackID).StateSerial; got != 2 {
		t.Fatalf("serial = %d", got)
	}

	// 当前版本读不到：同理。
	e2 := newEnv(t)
	e2.writeState(50, 1, "a")
	sync := e2.claim(e2.queue(1, provisioncontract.RunSync))
	e2.store.DropVersion(stackID, 1)
	if err := e2.write(sync, stateJSON(lineage, 2, "a")); err == nil || errors.Is(err, biz.ErrStateRejected) {
		t.Fatalf("write with the current version missing: %v", err)
	}
}

func TestStateWriteTooLarge(t *testing.T) {
	e := newEnv(t)
	task := e.applyTask(1)
	big := make([]byte, provisioncontract.MaxStateBytes+1)
	if err := e.write(task, big); !errors.Is(err, biz.ErrStateRejected) {
		t.Fatalf("oversized state: %v", err)
	}
}

// conflictStore 在 Commit 之前让另一个写入先落地，模拟两个请求在事务外各自通过了核对。
type conflictStore struct {
	*biztest.Store
	before func()
}

func (c *conflictStore) Commit(cx context.Context, sc biz.StateCommit) error {
	if c.before != nil {
		f := c.before
		c.before = nil
		f()
	}
	return c.Store.Commit(cx, sc)
}

func TestStateWriteConflictIsRetryable(t *testing.T) {
	e := newEnv(t)
	cs := &conflictStore{Store: e.store}
	states := biz.NewStateUsecase(cs, e.store, e.store, e.cipher, e.obs, discardLogger())
	task := e.applyTask(1, addr("a"), provisioncontract.ActionCreate, addr("b"), provisioncontract.ActionCreate)
	cs.before = func() { e.mustWrite(task, stateJSON(lineage, 1, "a")) }

	err := states.Write(ctx, e.runner, ref(task), stateJSON(lineage, 2, "a", "b"))
	if !errors.Is(err, biz.ErrStateConflict) {
		t.Fatalf("racing write: %v, want conflict", err)
	}
	// 重试（重新读现状）即成功。
	if err := states.Write(ctx, e.runner, ref(task), stateJSON(lineage, 2, "a", "b")); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if got := e.store.Stack(stackID).StateSerial; got != 2 {
		t.Fatalf("serial = %d", got)
	}
}

func (e *env) savePending(task *provisioncontract.Task, raw []byte) error {
	return e.states.SavePending(ctx, e.runner, ref(task), raw)
}

func TestSavePending(t *testing.T) {
	e := newEnv(t)
	task := e.applyTask(1, addr("a"), provisioncontract.ActionCreate)
	// 租约已失效、运行已被判为结果未知：正是需要它的时候。
	e.store.Advance(2 * time.Minute)
	if _, err := e.house.SweepLeases(ctx); err != nil {
		t.Fatal(err)
	}
	raw := stateJSON(lineage, 5, "a", "ghost")
	if err := e.savePending(task, raw); err != nil {
		t.Fatalf("save pending: %v", err)
	}
	if err := e.savePending(task, raw); err != nil { // 重复上传同一内容
		t.Fatalf("repeated save: %v", err)
	}
	rows := e.store.PendingRows()
	if len(rows) != 1 {
		t.Fatalf("pending rows = %d, want 1 (idempotent on run + sha)", len(rows))
	}
	p := rows[0]
	if p.Status != provisioncontract.PendingStateOpen || p.StackID != stackID || p.RunID != task.RunID || p.SHA256 != sha(raw) ||
		p.Lineage != lineage || p.ExecutorSerial != 5 || p.ResourceCount != 2 || p.Size != int64(len(raw)) || p.Reason == "" {
		t.Fatalf("pending = %+v", p.PendingState)
	}
	if bytes.Contains(p.Content, []byte("terraform_data")) {
		t.Fatal("pending state stored in plaintext")
	}
	// 入库不动栈。
	if st := e.store.Stack(stackID); st.StateSerial != 0 {
		t.Fatal("saving a pending state must not write state")
	}
	// 另一份内容是另一行。
	if err := e.savePending(task, stateJSON(lineage, 6, "a")); err != nil {
		t.Fatal(err)
	}
	// 解析不了的也收下，原因里写明。
	if err := e.savePending(task, []byte("garbage")); err != nil {
		t.Fatalf("unparsable pending state must still be kept: %v", err)
	}
	rows = e.store.PendingRows()
	if len(rows) != 3 || !strings.Contains(rows[2].Reason, "无法解析") || rows[2].Lineage != "" {
		t.Fatalf("rows = %d, last reason %q", len(rows), rows[len(rows)-1].Reason)
	}
	if e.obs.Runs(biz.EventPendingSaved) != 4 {
		t.Fatalf("pending_saved = %d", e.obs.Runs(biz.EventPendingSaved))
	}
}

func TestSavePendingRefusals(t *testing.T) {
	e := newEnv(t)
	task := e.applyTask(1)
	raw := stateJSON(lineage, 1)
	queued := e.queue(2, provisioncontract.RunCheck)

	lost := map[string]func() error{
		"wrong token": func() error {
			return e.states.SavePending(ctx, e.runner, biz.StateRef{RunID: task.RunID, LeaseToken: "deadbeef"}, raw)
		},
		"another runner": func() error { return e.states.SavePending(ctx, &biz.Runner{ID: runner2ID}, ref(task), raw) },
		"unknown run": func() error {
			return e.states.SavePending(ctx, e.runner, biz.StateRef{RunID: runID(4242), LeaseToken: task.LeaseToken}, raw)
		},
		"never claimed": func() error {
			return e.states.SavePending(ctx, e.runner, biz.StateRef{RunID: queued, LeaseToken: task.LeaseToken}, raw)
		},
	}
	for name, call := range lost {
		if err := call(); !errors.Is(err, biz.ErrLeaseLost) {
			t.Errorf("%s: err = %v, want lease lost", name, err)
		}
	}
	for name, body := range map[string][]byte{"empty": nil, "too large": make([]byte, provisioncontract.MaxStateBytes+1)} {
		if err := e.savePending(task, body); !errors.Is(err, biz.ErrInvalidRequest) {
			t.Errorf("%s: err = %v, want invalid request", name, err)
		}
	}
	// 接收期过后不再收。
	e.store.Advance(25 * time.Hour)
	if err := e.savePending(task, raw); !errors.Is(err, biz.ErrLeaseLost) {
		t.Fatalf("after the window: %v", err)
	}
	if len(e.store.PendingRows()) != 0 {
		t.Fatal("refused uploads must not be stored")
	}
}

// pendingEnv 一份已批准采纳的未采纳状态：栈已有序号 1 的状态（资源 a），运行失联后节点上传了 raw。
func pendingEnv(t *testing.T, raw []byte) (*env, string) {
	t.Helper()
	e := newEnv(t)
	e.writeState(50, 1, "a")
	task := e.applyTask(1, addr("b"), provisioncontract.ActionCreate)
	e.store.Advance(2 * time.Minute)
	if _, err := e.house.SweepLeases(ctx); err != nil {
		t.Fatal(err)
	}
	if err := e.savePending(task, raw); err != nil {
		t.Fatal(err)
	}
	id := e.store.PendingRows()[0].ID
	e.store.SetPendingStatus(id, provisioncontract.PendingStateApproved)
	e.store.UpdateStack(stackID, func(st *biztest.StackRow) { st.ActiveRunID = "" })
	return e, id
}

func (e *env) adopt(want int) {
	e.t.Helper()
	n, err := e.states.AdoptApproved(ctx)
	if err != nil || n != want {
		e.t.Fatalf("adopt = %d, %v; want %d", n, err, want)
	}
}

func TestAdoptApproved(t *testing.T) {
	// 采纳不做资源集合核对：ghost 不在任何计划里，照样写入。
	raw := stateJSON(lineage, 7, "a", "b", "ghost")
	e, id := pendingEnv(t, raw)
	e.adopt(1)
	st := e.store.Stack(stackID)
	if st.StateSerial != 2 || st.ResourceCount != 3 {
		t.Fatalf("stack = %+v", st)
	}
	v := e.store.VersionRow(stackID, 2)
	if v == nil || v.RunID != "" || v.ExecutorSerial != 7 || v.SHA256 != sha(raw) {
		t.Fatalf("adopted version = %+v", v)
	}
	if got := e.store.PendingRows()[0]; got.ID != id || got.Status != provisioncontract.PendingStateAdopted {
		t.Fatalf("pending = %s", got.Status)
	}
	if e.obs.Runs(biz.EventPendingAdopted) != 1 {
		t.Fatal("pending_adopted not counted")
	}
	e.adopt(0) // 已采纳的不再处理
	// 采纳的版本读得回来。
	task := e.claim(e.queue(2, provisioncontract.RunCheck))
	if got, empty, err := e.read(task); err != nil || empty || !bytes.Equal(got, raw) {
		t.Fatalf("read adopted state: empty=%v err=%v", empty, err)
	}
}

func TestAdoptFailures(t *testing.T) {
	cases := map[string]struct {
		raw     []byte
		corrupt func(e *env)
		reason  string
	}{
		"lineage differs":         {raw: stateJSON("00000000-1111-2222-3333-444444444444", 9, "a"), reason: "谱系"},
		"serial not greater":      {raw: bytes.Replace(stateJSON(lineage, 1, "a"), []byte("vpc-1"), []byte("vpc-X"), 1), reason: "序号"},
		"unparsable":              {raw: []byte("garbage"), reason: "无法解析"},
		"current version missing": {raw: stateJSON(lineage, 9, "a"), corrupt: func(e *env) { e.store.DropVersion(stackID, 1) }, reason: "读不到"},
	}
	for name, c := range cases {
		e, _ := pendingEnv(t, c.raw)
		if c.corrupt != nil {
			c.corrupt(e)
		}
		e.adopt(1)
		p := e.store.PendingRows()[0]
		if p.Status != provisioncontract.PendingStateFailed || !strings.Contains(p.Reason, c.reason) {
			t.Errorf("%s: pending = %s %q", name, p.Status, p.Reason)
		}
		if st := e.store.Stack(stackID); st.StateSerial != 1 {
			t.Errorf("%s: a failed adoption wrote state", name)
		}
		if e.obs.Runs(biz.EventPendingFailed) != 1 {
			t.Errorf("%s: pending_failed not counted", name)
		}
	}
}

func TestAdoptSameContentAddsNoVersion(t *testing.T) {
	e := newEnv(t)
	raw := e.writeState(50, 1, "a")
	task := e.claim(e.queue(1, provisioncontract.RunSync))
	if err := e.savePending(task, raw); err != nil {
		t.Fatal(err)
	}
	e.finish(task, provisioncontract.OutcomeErrored)
	e.store.SetPendingStatus(e.store.PendingRows()[0].ID, provisioncontract.PendingStateApproved)
	e.adopt(1)
	if p := e.store.PendingRows()[0]; p.Status != provisioncontract.PendingStateAdopted {
		t.Fatalf("pending = %s", p.Status)
	}
	if st := e.store.Stack(stackID); st.StateSerial != 1 {
		t.Fatalf("identical content appended a version: serial %d", st.StateSerial)
	}
}

func TestAdoptWaitsForIdleStack(t *testing.T) {
	e, _ := pendingEnv(t, stateJSON(lineage, 7, "a", "b"))
	// 只有待审核（未批准）的不处理。
	e.store.SetPendingStatus(e.store.PendingRows()[0].ID, provisioncontract.PendingStateOpen)
	e.adopt(0)
	e.store.SetPendingStatus(e.store.PendingRows()[0].ID, provisioncontract.PendingStateApproved)
	// 栈有在途运行 / 被锁：推迟，不是失败。
	task := e.claim(e.queue(2, provisioncontract.RunCheck))
	e.adopt(0)
	if p := e.store.PendingRows()[0]; p.Status != provisioncontract.PendingStateApproved {
		t.Fatalf("pending = %s, want still approved", p.Status)
	}
	e.finish(task, provisioncontract.OutcomeOK)
	e.adopt(1)
	if st := e.store.Stack(stackID); st.StateSerial != 2 {
		t.Fatalf("serial = %d", st.StateSerial)
	}
}

func TestAdoptStoreError(t *testing.T) {
	e, _ := pendingEnv(t, stateJSON(lineage, 7, "a"))
	e.store.SetErr(errors.New("db down"))
	if _, err := e.states.AdoptApproved(ctx); err == nil {
		t.Fatal("adopt must surface a store failure")
	}
}

// 回归：一份落库必然出错的未采纳状态只在本轮被跳过，不让整轮报错、也不堵住它后面的；故障消除后照常采纳。
func TestAdoptSkipsARowThatKeepsFailing(t *testing.T) {
	e, id := pendingEnv(t, stateJSON(lineage, 7, "a"))
	e.store.FailAdopt(id, errors.New("numeric value out of range"))
	n, err := e.states.AdoptApproved(ctx)
	if err != nil || n != 0 {
		t.Fatalf("AdoptApproved() = %d, %v; a single failing row must be skipped, not surfaced", n, err)
	}
	if got := e.store.PendingRows()[0]; got.Status != provisioncontract.PendingStateApproved {
		t.Fatalf("the failing row must stay approved for the next round, got %s", got.Status)
	}
	e.store.FailAdopt("", nil)
	e.adopt(1)
}

// 回归：同一运行的未采纳状态有份数上限，超出的被拒（节点据此把文件留在本机隔离目录），重复内容仍是空操作。
func TestSavePendingCapPerRun(t *testing.T) {
	e := newEnv(t)
	task := e.applyTask(1, addr("a"), provisioncontract.ActionCreate)
	for i := range biz.MaxPendingPerRun {
		if err := e.savePending(task, stateJSON(lineage, int64(10+i), "a")); err != nil {
			t.Fatalf("save #%d: %v", i, err)
		}
	}
	if err := e.savePending(task, stateJSON(lineage, 99, "a")); !errors.Is(err, biz.ErrStateRejected) {
		t.Fatalf("save beyond the cap = %v, want ErrStateRejected", err)
	}
	if err := e.savePending(task, stateJSON(lineage, 10, "a")); err != nil {
		t.Fatalf("re-uploading an already stored content must stay a no-op: %v", err)
	}
	if n := len(e.store.PendingRows()); n != biz.MaxPendingPerRun {
		t.Fatalf("pending rows = %d, want %d", n, biz.MaxPendingPerRun)
	}
}
