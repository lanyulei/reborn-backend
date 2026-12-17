package biz_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
	"github.com/lanyulei/reborn/backend/provision/internal/biztest"
)

// 固定的测试标识（UUID 形态）。
const (
	runnerID  = "018f0000-0000-7000-8000-0000000000aa"
	runner2ID = "018f0000-0000-7000-8000-0000000000ab"
	accountID = "018f0000-0000-7000-8000-0000000000c1"
	stackID   = "018f0000-0000-7000-8000-0000000000d1"
	stack2ID  = "018f0000-0000-7000-8000-0000000000d2"
	tplVerID  = "018f0000-0000-7000-8000-0000000000e1"
	revID     = "018f0000-0000-7000-8000-0000000000f1"
	planID    = "018f0000-0000-7000-8000-000000000a01"
	lineage   = "5f0c2b1e-4c1f-0f5e-9a55-0f8a3b9f6a11"
)

// runID 第 n 条运行的 ID。
func runID(n int) string { return fmt.Sprintf("018f0000-0000-7000-8000-%012d", n) }

// env 一套内存里的引擎：仓储、加解密器、三个用例，以及一个启用的节点、一个云账号、一个空栈、一个模板版本与修订。
type env struct {
	t        *testing.T
	store    *biztest.Store
	cipher   *biztest.Cipher
	obs      *biztest.Observer
	uc       *biz.RunnerUsecase
	states   *biz.StateUsecase
	restores *biz.RestoreUsecase
	house    *biz.HousekeepUsecase
	runner   *biz.Runner
}

var ctx = context.Background()

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func newEnv(t *testing.T) *env {
	t.Helper()
	logger := discardLogger()
	e := &env{t: t, store: biztest.NewStore(), cipher: biztest.NewCipher(), obs: biztest.NewObserver()}
	e.uc = biz.NewRunnerUsecase(biz.RunnerDeps{Runners: e.store, Queue: e.store, Progress: e.store, Cipher: e.cipher, Obs: e.obs, Logger: logger})
	e.states = biz.NewStateUsecase(e.store, e.store, e.store, e.cipher, e.obs, logger)
	e.restores = biz.NewRestoreUsecase(e.store, e.cipher, e.obs, logger)
	e.house = biz.NewHousekeepUsecase(e.store, e.store, e.obs, logger)
	e.runner = &biz.Runner{ID: runnerID, Enabled: true, Contract: provisioncontract.ContractVersion}
	e.store.AddRunner(biztest.RunnerRow{Runner: *e.runner})
	e.store.AddAccount(biztest.AccountRow{ID: accountID, Account: biz.Account{
		MaxConcurrency: 3,
		ReadEnv:        e.seal(`{"CLOUD_KEY":"read-key"}`),
		WriteEnv:       e.seal(`{"CLOUD_KEY":"write-key"}`),
	}})
	files := map[string]string{"main.tf": `resource "terraform_data" "a" {}`, "variables.tf": "variable \"platform_tags\" {}\nvariable \"platform_region\" {}"}
	filesJSON, _ := json.Marshal(files)
	e.store.AddTemplate(tplVerID, biz.TemplateVersion{
		Files: filesJSON, FilesSHA256: provisioncontract.FilesDigest(files), Providers: []byte(`["terraform.io/builtin/terraform"]`),
	})
	e.store.AddRevision(revID, biz.Revision{
		TemplateVersionID: tplVerID,
		Variables:         []byte(`{"region":"cn-hangzhou","count":3}`),
		SecretVariables:   e.seal(`{"db_password":"p@ss"}`),
		Refs:              []byte(`[]`),
	})
	e.store.AddStack(biztest.StackRow{ID: stackID, Region: "cn-test-1"})
	return e
}

func (e *env) seal(plain string) []byte {
	e.t.Helper()
	out, err := e.cipher.Seal(plain)
	if err != nil {
		e.t.Fatal(err)
	}
	return out
}

// queue 建一条排队中的运行并设为栈的在途运行。
func (e *env) queue(n int, kind string, mut ...func(r *biztest.RunRow)) string {
	e.t.Helper()
	id := runID(n)
	r := biztest.RunRow{QueuedRun: biz.QueuedRun{
		ID: id, StackID: stackID, AccountID: accountID, RevisionID: revID, Kind: kind, TimeoutS: 3600,
		BaseSerial: e.store.Stack(stackID).StateSerial,
	}}
	for _, m := range mut {
		m(&r)
	}
	if r.Kind == provisioncontract.RunApply && r.PlanID == "" {
		r.PlanID = planID
	}
	e.store.AddRun(r)
	e.store.UpdateStack(r.StackID, func(st *biztest.StackRow) { st.ActiveRunID = id })
	return id
}

// claim 领取并要求拿到指定的运行。
func (e *env) claim(want string) *provisioncontract.Task {
	e.t.Helper()
	task, err := e.uc.Claim(ctx, e.runner)
	if err != nil {
		e.t.Fatalf("claim: %v", err)
	}
	if task == nil {
		e.t.Fatalf("claim: no task, want run %s (status %q, error %q)", want, e.store.Run(want).Status, e.store.Run(want).Error)
	}
	if task.RunID != want {
		e.t.Fatalf("claimed run %s, want %s", task.RunID, want)
	}
	return task
}

// claimNone 领取并要求没有任务。
func (e *env) claimNone() {
	e.t.Helper()
	task, err := e.uc.Claim(ctx, e.runner)
	if err != nil || task != nil {
		e.t.Fatalf("claim = %v, %v; want no task", task, err)
	}
}

// ref 任务对应的状态后端请求头。
func ref(task *provisioncontract.Task) biz.StateRef {
	return biz.StateRef{RunID: task.RunID, LeaseToken: task.LeaseToken, Fence: task.FenceToken}
}

// finish 以给定的结束方式结束任务，并清掉栈的在途运行（模拟 core 落账）。
func (e *env) finish(task *provisioncontract.Task, outcome string) {
	e.t.Helper()
	if err := e.uc.Finish(ctx, e.runner, &provisioncontract.FinishRequest{RunID: task.RunID, LeaseToken: task.LeaseToken, Outcome: outcome}); err != nil {
		e.t.Fatalf("finish: %v", err)
	}
	e.store.UpdateStack(task.StackID, func(st *biztest.StackRow) { st.ActiveRunID = "" })
}

// stateJSON 一份只有 terraform_data 资源的状态文件。
func stateJSON(lin string, serial int64, addrs ...string) []byte {
	var b strings.Builder
	fmt.Fprintf(&b, `{"version":4,"serial":%d,"lineage":%q,"outputs":{"vpc_id":{"value":"vpc-%d","type":"string"},"secret":{"value":"x","type":"string","sensitive":true}},"resources":[`, serial, lin, serial)
	for i, a := range addrs {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"mode":"managed","type":"terraform_data","name":%q,"provider":"provider[\"terraform.io/builtin/terraform\"]","instances":[{"attributes":{"id":"id-%s"}}]}`, a, a)
	}
	b.WriteString(`]}`)
	return []byte(b.String())
}

// addr terraform_data 资源的地址。
func addr(name string) string { return "terraform_data." + name }

func sha(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// changeSet 由「地址=动作」组出变更集。
func changeSet(pairs ...string) *provisioncontract.ChangeSet {
	cs := &provisioncontract.ChangeSet{}
	for i := 0; i+1 < len(pairs); i += 2 {
		cs.Resources = append(cs.Resources, provisioncontract.ResourceChange{
			Address: pairs[i], Type: "terraform_data", Provider: "terraform.io/builtin/terraform", Action: pairs[i+1],
		})
	}
	return cs
}

// addPlan 登记一个执行中的计划（由第 n 条运行执行），带计划文件与变更集。
func (e *env) addPlan(applyRun string, cs *provisioncontract.ChangeSet, mut ...func(p *biztest.PlanRow, file *biz.Blob)) {
	e.t.Helper()
	if err := cs.Normalize(); err != nil {
		e.t.Fatal(err)
	}
	digest, _ := cs.Digest()
	csJSON, _ := json.Marshal(cs)
	file := []byte("PLANFILE-BINARY-\x00\x01\x02")
	blob := biz.SealForTest(e.cipher, file)
	p := biztest.PlanRow{
		PlanMaterial: biz.PlanMaterial{ID: planID, Status: provisioncontract.PlanApplying, ApplyRunID: applyRun, ChangeSetDigest: digest},
		RunID:        runID(900), ChangeSet: csJSON,
	}
	for _, m := range mut {
		m(&p, blob)
	}
	e.store.AddPlan(p, blob)
}

// writeState 以一次状态同步运行把栈写到给定的资源集合（搭好「已有状态」的前提），返回写入的状态原文。
func (e *env) writeState(n int, serial int64, addrs ...string) []byte {
	e.t.Helper()
	id := e.queue(n, provisioncontract.RunSync)
	task := e.claim(id)
	raw := stateJSON(lineage, serial, addrs...)
	// 状态同步不允许出现新资源：这里直接经仓储提交，绕过资源集合核对。
	v := biz.NewVersionForTest(e.cipher, raw)
	if err := e.store.Commit(ctx, biz.StateCommit{
		StackID: stackID, RunID: id, Fence: task.FenceToken, ExpectSerial: e.store.Stack(stackID).StateSerial, Version: *v,
	}); err != nil {
		e.t.Fatalf("seed state: %v", err)
	}
	e.finish(task, provisioncontract.OutcomeOK)
	return raw
}
