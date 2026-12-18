package biz_test

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
	"github.com/lanyulei/reborn/backend/provision/internal/biztest"
)

const restoreID = "0193a1b2-c3d4-7e5f-8a9b-0000000009f1"

// restoreEnv 栈有三个状态版本（文件内序号 1、2、3），并有一份已批准的、恢复到第 serial 版的申请。
func restoreEnv(t *testing.T, serial int64) (*env, [][]byte) {
	t.Helper()
	e := newEnv(t)
	raws := [][]byte{
		e.writeState(50, 1, "a"),
		e.writeState(51, 2, "a", "b"),
		e.writeState(52, 3, "a", "b", "c"),
	}
	row := biztest.RestoreRow{ID: restoreID, StackID: stackID, Serial: serial, Status: provisioncontract.StateRestoreApproved}
	if v := e.store.VersionRow(stackID, serial); v != nil {
		row.SHA256 = v.SHA256
	}
	e.store.AddRestore(row)
	return e, raws
}

func (e *env) restore(want int) {
	e.t.Helper()
	n, err := e.restores.RestoreApproved(ctx)
	if err != nil || n != want {
		e.t.Fatalf("restore = %d, %v; want %d", n, err, want)
	}
}

func TestRestoreApproved(t *testing.T) {
	e, _ := restoreEnv(t, 1)
	e.restore(1)
	st := e.store.Stack(stackID)
	if st.StateSerial != 4 || st.ResourceCount != 1 {
		t.Fatalf("stack = %+v", st)
	}
	// 恢复出来的是一个新版本：中间的版本都还在，文件内的序号接在当前版本之后。
	v := e.store.VersionRow(stackID, 4)
	if v == nil || v.RunID != "" || v.ExecutorSerial != 4 || v.Lineage != lineage {
		t.Fatalf("restored version = %+v", v)
	}
	// 来源记为「恢复」（provision_state_version.origin 的 CHECK 取值之一），之前的版本仍是运行写入。
	if v.Origin != biz.VersionOriginRestore || e.store.VersionRow(stackID, 3).Origin == biz.VersionOriginRestore {
		t.Fatalf("origin = %q / %q", v.Origin, e.store.VersionRow(stackID, 3).Origin)
	}
	for serial := int64(1); serial <= 3; serial++ {
		if e.store.VersionRow(stackID, serial) == nil {
			t.Fatalf("version %d was removed", serial)
		}
	}
	if res := e.store.Resources(stackID); len(res) != 1 || res[0].Address != "terraform_data.a" {
		t.Fatalf("resources = %+v", res)
	}
	q := e.store.RestoreRows()[0]
	if q.Status != provisioncontract.StateRestoreRestored || q.ResultSerial != 4 || q.FailReason != "" {
		t.Fatalf("restore = %+v", q)
	}
	if e.obs.Runs(biz.EventRestoreDone) != 1 {
		t.Fatal("restore_done not counted")
	}
	e.restore(0) // 已恢复的不再处理

	// 恢复出来的内容读得回来：除了文件内的序号，与第 1 版是同一份；之后的状态写入接着它的序号走。
	task := e.claim(e.queue(60, provisioncontract.RunSync))
	got, empty, err := e.read(task)
	if err != nil || empty {
		t.Fatalf("read restored state: empty=%v err=%v", empty, err)
	}
	if !bytes.Contains(got, []byte(`"serial":4`)) || !bytes.Contains(got, []byte(`"vpc-1"`)) || bytes.Contains(got, []byte(`"name":"b"`)) {
		t.Fatalf("restored state = %s", got)
	}
	if err := e.states.Write(ctx, e.runner, ref(task), stateJSON(lineage, 5, "a")); err != nil {
		t.Fatalf("write after restore: %v", err)
	}
}

func TestRestoreFailures(t *testing.T) {
	cases := map[string]struct {
		serial int64
		mutate func(e *env)
		reason string
	}{
		"version gone": {serial: 1, mutate: func(e *env) { e.store.DropVersion(stackID, 1) }, reason: "不存在"},
		"not the same content": {serial: 1, mutate: func(e *env) {
			e.store.CorruptVersion(stackID, 1, func(v *biztest.VersionRow) { v.SHA256 = strings.Repeat("0", 64) })
		}, reason: "不是同一份"},
		"not older than current":  {serial: 3, reason: "不早于"},
		"current version missing": {serial: 1, mutate: func(e *env) { e.store.DropVersion(stackID, 3) }, reason: "读不到"},
		"lineage differs": {serial: 1, mutate: func(e *env) {
			e.store.UpdateStack(stackID, func(st *biztest.StackRow) { st.Lineage = "00000000-1111-2222-3333-444444444444" })
		}, reason: "谱系"},
	}
	for name, c := range cases {
		e, _ := restoreEnv(t, c.serial)
		if c.mutate != nil {
			c.mutate(e)
		}
		e.restore(1)
		q := e.store.RestoreRows()[0]
		if q.Status != provisioncontract.StateRestoreFailed || !strings.Contains(q.FailReason, c.reason) || q.ResultSerial != 0 {
			t.Errorf("%s: restore = %+v", name, q)
		}
		if st := e.store.Stack(stackID); st.StateSerial != 3 {
			t.Errorf("%s: a failed restore wrote state", name)
		}
		if e.obs.Runs(biz.EventRestoreFailed) != 1 {
			t.Errorf("%s: restore_failed not counted", name)
		}
	}
}

func TestRestoreWaitsForIdleStackAndApproval(t *testing.T) {
	e := newEnv(t)
	e.writeState(50, 1, "a")
	e.writeState(51, 2, "a", "b")
	sum := e.store.VersionRow(stackID, 1).SHA256
	// 待审批、已驳回的不处理。
	e.store.AddRestore(biztest.RestoreRow{ID: restoreID, StackID: stackID, Serial: 1, SHA256: sum, Status: provisioncontract.StateRestorePending})
	e.restore(0)
	e2 := newEnv(t)
	e2.writeState(50, 1, "a")
	e2.writeState(51, 2, "a", "b")
	e2.store.AddRestore(biztest.RestoreRow{ID: restoreID, StackID: stackID, Serial: 1, SHA256: sum, Status: provisioncontract.StateRestoreApproved})
	// 栈有在途运行 / 被锁：推迟，不是失败。
	task := e2.claim(e2.queue(60, provisioncontract.RunCheck))
	e2.restore(0)
	if q := e2.store.RestoreRows()[0]; q.Status != provisioncontract.StateRestoreApproved {
		t.Fatalf("restore = %s, want still approved", q.Status)
	}
	e2.finish(task, provisioncontract.OutcomeOK)
	e2.restore(1)
	if st := e2.store.Stack(stackID); st.StateSerial != 3 {
		t.Fatalf("serial = %d", st.StateSerial)
	}
}

func TestRestoreStoreErrors(t *testing.T) {
	e, _ := restoreEnv(t, 1)
	e.store.SetErr(errors.New("db down"))
	if _, err := e.restores.RestoreApproved(ctx); err == nil {
		t.Fatal("restore must surface a store failure")
	}
	e.store.SetErr(nil)
	// 一份落库必然出错的申请只在本轮被跳过；故障消除后照常恢复。
	e.store.FailAdopt(restoreID, errors.New("numeric value out of range"))
	e.restore(0)
	if q := e.store.RestoreRows()[0]; q.Status != provisioncontract.StateRestoreApproved {
		t.Fatalf("the failing row must stay approved, got %s", q.Status)
	}
	e.store.FailAdopt("", nil)
	e.restore(1)
}

func TestWithStateSerialKeepsEverythingElse(t *testing.T) {
	raw := []byte(`{"version":4,"serial":2,"lineage":"l","outputs":{"n":{"value":1.50,"type":"number"}},"resources":[{"x":"<&>"}]}`)
	out, err := biz.WithStateSerialForTest(raw, 9)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"serial":9`, `"value":1.50`, `"<&>"`, `"lineage":"l"`, `"version":4`} {
		if !bytes.Contains(out, []byte(want)) {
			t.Errorf("%s missing from %s", want, out)
		}
	}
	if _, err := biz.WithStateSerialForTest([]byte("garbage"), 1); err == nil {
		t.Error("garbage must be rejected")
	}
}
