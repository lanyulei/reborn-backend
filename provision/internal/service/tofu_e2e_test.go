package service_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// 用真实的 OpenTofu 走一遍状态后端：设置 TOFU_BIN=<tofu 可执行文件> 才运行。只用内置的 terraform_data
// （不下载 provider，不访问网络）。执行器的 http 后端指向测试里的转发口——它像执行节点那样给请求补上接入令牌与
// 三个头，并自己应答 LOCK / UNLOCK；GET / POST 原样转给引擎的状态接口。
func TestTofuStateBackendE2E(t *testing.T) {
	bin := os.Getenv("TOFU_BIN")
	if bin == "" {
		t.Skip("TOFU_BIN not set")
	}
	e := newEnv(t)
	var current atomic.Pointer[provisioncontract.Task]
	var locks, posts atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case "LOCK", "UNLOCK":
			locks.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		case http.MethodPost:
			posts.Add(1)
		}
		task := current.Load()
		body, _ := io.ReadAll(r.Body)
		code, out := e.call(r.Method, provisioncontract.RunnerPathState, body, stateHeaders(task))
		w.WriteHeader(code)
		_, _ = w.Write(out) //nolint:gosec // G705：测试里的转发口，对端是执行器不是浏览器
	}))
	defer proxy.Close()

	dir := t.TempDir()
	write := func(extra string) {
		t.Helper()
		src := `terraform {
  backend "http" {}
}
variable "v" {
  type    = string
  default = "1"
}
resource "terraform_data" "a" {
  input = var.v
}
output "v" {
  value = terraform_data.a.output
}
` + extra
		if err := os.WriteFile(filepath.Join(dir, "main.tf"), []byte(src), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	tofu := func(args ...string) (string, error) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, bin, args...)
		cmd.Dir = dir
		cmd.Env = []string{
			"PATH=" + os.Getenv("PATH"), "HOME=" + t.TempDir(), "TF_IN_AUTOMATION=1", "CHECKPOINT_DISABLE=1",
			"TF_HTTP_ADDRESS=" + proxy.URL + "/state", "TF_HTTP_LOCK_ADDRESS=" + proxy.URL + "/state",
			"TF_HTTP_UNLOCK_ADDRESS=" + proxy.URL + "/state", "TF_HTTP_RETRY_MAX=0",
		}
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	must := func(args ...string) string {
		t.Helper()
		out, err := tofu(args...)
		if err != nil {
			t.Fatalf("tofu %s: %v\n%s", strings.Join(args, " "), err, out)
		}
		return out
	}
	begin := func(n int, kind string, pairs ...string) *provisioncontract.Task {
		t.Helper()
		e.queue(n, kind, pairs...)
		task := e.claim()
		if task == nil {
			t.Fatalf("run %d not claimed", n)
		}
		current.Store(task)
		return task
	}
	const addrA, addrB = "terraform_data.a", "terraform_data.b"

	// 第一次执行：新栈（GET 204），写入版本 1。
	write("")
	first := begin(1, provisioncontract.RunApply, addrA, provisioncontract.ActionCreate)
	must("init", "-input=false", "-no-color")
	must("apply", "-auto-approve", "-input=false", "-no-color", "-var", "v=1")
	st := e.store.Stack(stackID)
	v1 := e.store.VersionRow(stackID, st.StateSerial)
	if st.StateSerial < 1 || st.ResourceCount != 1 || st.Lineage == "" || v1 == nil || v1.RunID != first.RunID {
		t.Fatalf("after the first apply: stack %+v version %+v", st, v1)
	}
	if res := e.store.Resources(stackID); len(res) != 1 || res[0].Address != addrA || res[0].Type != "terraform_data" ||
		res[0].Provider != "terraform.io/builtin/terraform" || res[0].ExternalID == "" {
		t.Fatalf("resources = %+v", res)
	}
	if !strings.Contains(string(v1.Outputs), `"v":{"value":"1"}`) {
		t.Fatalf("outputs = %s", v1.Outputs)
	}
	if locks.Load() == 0 || posts.Load() == 0 {
		t.Fatalf("tofu did not use the backend: locks %d posts %d", locks.Load(), posts.Load())
	}
	e.finish(first, provisioncontract.OutcomeOK)
	serial1, lineage1 := st.StateSerial, st.Lineage

	// 第二次执行：改变量，序号递增，谱系不变。
	second := begin(2, provisioncontract.RunApply, addrA, provisioncontract.ActionUpdate)
	must("apply", "-auto-approve", "-input=false", "-no-color", "-var", "v=2")
	st = e.store.Stack(stackID)
	v2 := e.store.VersionRow(stackID, st.StateSerial)
	if st.StateSerial <= serial1 || st.Lineage != lineage1 || v2 == nil || v2.ExecutorSerial <= v1.ExecutorSerial || v2.RunID != second.RunID {
		t.Fatalf("after the second apply: stack %+v, executor serial %d -> %d", st, v1.ExecutorSerial, v2.ExecutorSerial)
	}
	if e.store.VersionRow(stackID, serial1) == nil {
		t.Fatal("version 1 was overwritten")
	}
	e.finish(second, provisioncontract.OutcomeOK)

	// 只读核对：执行器读到的就是存下的那一份。
	check := begin(3, provisioncontract.RunCheck)
	pulled := must("state", "pull")
	code, stored := e.call(http.MethodGet, provisioncontract.RunnerPathState, nil, stateHeaders(check))
	if code != http.StatusOK {
		t.Fatalf("state GET = %d", code)
	}
	var a, b struct {
		Serial  int64  `json:"serial"`
		Lineage string `json:"lineage"`
		Outputs map[string]struct {
			Value json.RawMessage `json:"value"`
		} `json:"outputs"`
	}
	if err := json.Unmarshal([]byte(pulled), &a); err != nil {
		t.Fatalf("state pull output: %v\n%s", err, pulled)
	}
	if err := json.Unmarshal(stored, &b); err != nil {
		t.Fatal(err)
	}
	if a.Serial != b.Serial || a.Serial != v2.ExecutorSerial || a.Lineage != lineage1 || b.Lineage != lineage1 || string(a.Outputs["v"].Value) != `"2"` {
		t.Fatalf("pulled serial %d lineage %s output %s; stored serial %d", a.Serial, a.Lineage, a.Outputs["v"].Value, b.Serial)
	}
	// 没有差异的计划不写状态。
	out := must("plan", "-input=false", "-no-color", "-detailed-exitcode", "-var", "v=2")
	if !strings.Contains(out, "No changes") {
		t.Fatalf("plan output:\n%s", out)
	}
	if got := e.store.Stack(stackID).StateSerial; got != st.StateSerial {
		t.Fatalf("a read-only run changed the state serial to %d", got)
	}
	e.finish(check, provisioncontract.OutcomeOK)

	// 计划之外的资源：引擎拒绝这份状态（422），执行器报错，栈的状态不变。
	write(`resource "terraform_data" "b" {}` + "\n")
	rogue := begin(4, provisioncontract.RunApply, addrA, provisioncontract.ActionUpdate)
	before := e.store.Stack(stackID)
	out, err := tofu("apply", "-auto-approve", "-input=false", "-no-color", "-var", "v=2")
	if err == nil {
		t.Fatalf("apply creating a resource outside the plan must fail:\n%s", out)
	}
	after := e.store.Stack(stackID)
	if after.StateSerial != before.StateSerial || after.ResourceCount != 1 {
		t.Fatalf("a rejected state was written: %+v -> %+v", before, after)
	}
	for _, r := range e.store.Resources(stackID) {
		if r.Address == addrB {
			t.Fatal("the unexplained resource reached the stack resources")
		}
	}
	// 节点此时把工作目录里的最终状态作为未采纳状态上传（执行器在状态写不进去时落在 errored.tfstate）。
	errored, rerr := os.ReadFile(filepath.Join(dir, "errored.tfstate"))
	if rerr != nil {
		t.Fatalf("tofu left no errored.tfstate: %v\n%s", rerr, out)
	}
	hdr := stateHeaders(rogue)
	if code, body := e.call(http.MethodPost, provisioncontract.RunnerPathPendingState, errored, hdr); code != http.StatusOK {
		t.Fatalf("pending state upload: %d %s", code, body)
	}
	rows := e.store.PendingRows()
	if len(rows) != 1 || rows[0].Lineage != lineage1 || rows[0].ResourceCount != 2 || !bytes.Contains(errored, []byte(`"b"`)) {
		t.Fatalf("pending rows = %+v", rows)
	}
}
