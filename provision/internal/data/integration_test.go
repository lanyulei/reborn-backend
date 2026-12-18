//go:build integration

package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/dbx/dbtest"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
	"github.com/lanyulei/reborn/backend/provision/internal/biztest"

	"github.com/jackc/pgx/v5/pgxpool"
)

// engineRole 引擎的 DB 角色（NOLOGIN 组角色）；memberRole 模拟部署时的引擎登录账号——仅仅是 engineRole 的成员，
// 自身没有任何授权。全部仓储都跑在 SET ROLE 到 memberRole 的连接上：任何超出迁移 0184 授权范围的读写都会直接报
// permission denied。
const (
	engineRole = "provision_engine_role"
	memberRole = "provision_engine_it_member"
	itLineage  = "5f0c2b1e-4c1f-0f5e-9a55-0f8a3b9f6a11"
)

// env 一次集成测试的环境：admin 是 TEST_DATABASE_SOURCE 的原始账号（建单、改时间、断言——相当于 core）；
// 用例跑在引擎视角的连接池上。
type env struct {
	t        *testing.T
	admin    *pgxpool.Pool
	d        *Data
	cipher   *biztest.Cipher
	obs      *biztest.Observer
	uc       *biz.RunnerUsecase
	states   *biz.StateUsecase
	restores *biz.RestoreUsecase
	house    *biz.HousekeepUsecase
	runs     *runRepo
	runner   *biz.Runner
	account  string
	tplVer   string
	tpl      string
}

func ctxb() context.Context { return context.Background() }

func newID(t testing.TB) string {
	t.Helper()
	id, err := idgen.NewID()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func newEnv(t *testing.T) *env {
	t.Helper()
	dsn := dbtest.DSN(t)
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse TEST_DATABASE_SOURCE: %v", err)
	}
	ctx := ctxb()
	cfg.MaxConns = 8
	admin, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(admin.Close)
	if _, err := admin.Exec(ctx, `DO $$ BEGIN
		IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '`+memberRole+`') THEN
			CREATE ROLE `+memberRole+` NOLOGIN IN ROLE `+engineRole+`;
		END IF; END $$`); err != nil {
		t.Fatalf("create member role: %v", err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP ROLE IF EXISTS "+memberRole); err != nil {
			t.Errorf("drop member role: %v", err)
		}
	})
	engineCfg, _ := pgxpool.ParseConfig(dsn)
	engineCfg.MaxConns = 16
	engineCfg.ConnConfig.RuntimeParams["role"] = memberRole
	engine, err := pgxpool.NewWithConfig(ctx, engineCfg)
	if err != nil {
		t.Fatalf("connect as engine role: %v", err)
	}
	t.Cleanup(engine.Close)
	var who string
	if err := engine.QueryRow(ctx, "SELECT current_user").Scan(&who); err != nil || who != memberRole {
		t.Fatalf("engine pool runs as %q (%v), want %s", who, err, memberRole)
	}

	e := &env{t: t, admin: admin, d: &Data{Pool: engine}, cipher: biztest.NewCipher(), obs: biztest.NewObserver()}
	e.exec(`TRUNCATE TABLE provision_pending_state, provision_stack_resource, provision_state_version, provision_destroy_permit,
		provision_approval, provision_plan, provision_run_event, provision_run_log, provision_run_blob, provision_run,
		provision_runner, provision_stack_reference, provision_revision, provision_stack, provision_template_version,
		provision_template, provision_account CASCADE`)
	e.exec(`UPDATE provision_control SET paused = false, recovery_epoch = 0 WHERE id = 1`)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	e.runs = NewRunRepo(e.d)
	states := NewStateRepo(e.d)
	e.uc = biz.NewRunnerUsecase(biz.RunnerDeps{Runners: NewRunnerRepo(e.d), Queue: e.runs, Progress: e.runs, Cipher: e.cipher, Obs: e.obs, Logger: logger})
	e.states = biz.NewStateUsecase(states, states, states, e.cipher, e.obs, logger)
	e.restores = biz.NewRestoreUsecase(states, e.cipher, e.obs, logger)
	e.house = biz.NewHousekeepUsecase(e.runs, e.runs, e.obs, logger)

	e.account = e.newAccount(3)
	e.tpl = newID(t)
	e.exec(`INSERT INTO provision_template (id, name) VALUES ($1, $2)`, e.tpl, "tpl-"+e.tpl[24:])
	files := map[string]string{"main.tf": `resource "terraform_data" "a" {}`}
	filesJSON, _ := json.Marshal(files)
	e.tplVer = newID(t)
	e.exec(`INSERT INTO provision_template_version (id, template_id, label, files, files_sha256, providers)
		VALUES ($1, $2, 'v1', $3, $4, '["terraform.io/builtin/terraform"]')`, e.tplVer, e.tpl, string(filesJSON), provisioncontract.FilesDigest(files))
	e.runner = e.newRunner()
	return e
}

func (e *env) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.admin.Exec(ctxb(), sql, args...); err != nil {
		e.t.Fatalf("exec %.60q: %v", sql, err)
	}
}

func (e *env) count(sql string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.admin.QueryRow(ctxb(), sql, args...).Scan(&n); err != nil {
		e.t.Fatalf("count %.60q: %v", sql, err)
	}
	return n
}

func (e *env) text(sql string, args ...any) string {
	e.t.Helper()
	var s *string
	if err := e.admin.QueryRow(ctxb(), sql, args...).Scan(&s); err != nil {
		e.t.Fatalf("query %.60q: %v", sql, err)
	}
	if s == nil {
		return ""
	}
	return strings.TrimSpace(*s)
}

func (e *env) seal(plain string) []byte {
	e.t.Helper()
	out, err := e.cipher.Seal(plain)
	if err != nil {
		e.t.Fatal(err)
	}
	return out
}

func (e *env) newAccount(maxConcurrency int) string {
	e.t.Helper()
	id := newID(e.t)
	e.exec(`INSERT INTO provision_account (id, name, provider, read_env, write_env, max_concurrency) VALUES ($1, $2, 'test', $3, $4, $5)`,
		id, "acct-"+id[24:], e.seal(`{"K":"read"}`), e.seal(`{"K":"write"}`), maxConcurrency)
	return id
}

// newRunner 登记一个节点并发一次心跳（领取要看它上报的契约版本）。
func (e *env) newRunner() *biz.Runner {
	e.t.Helper()
	id := newID(e.t)
	token, hash, err := provisioncontract.NewRunnerToken(id)
	if err != nil {
		e.t.Fatal(err)
	}
	e.exec(`INSERT INTO provision_runner (id, name, token_hash) VALUES ($1, $2, $3)`, id, "runner-"+id[24:], hash)
	r, err := e.uc.Authenticate(ctxb(), token)
	if err != nil {
		e.t.Fatalf("authenticate: %v", err)
	}
	resp, err := e.uc.Heartbeat(ctxb(), r, &provisioncontract.HeartbeatRequest{
		AgentVersion: "it", Hostname: "node", Capacity: 4, ContractVersion: provisioncontract.ContractVersion,
	})
	if err != nil || !resp.Enabled {
		e.t.Fatalf("heartbeat: %v %v", resp, err)
	}
	if r, err = e.uc.Authenticate(ctxb(), token); err != nil || r.Contract != provisioncontract.ContractVersion {
		e.t.Fatalf("runner after heartbeat: %+v %v", r, err)
	}
	return r
}

// newStack 建一个栈与它的第一个修订，返回栈 ID。
func (e *env) newStack(account string) string {
	e.t.Helper()
	id := newID(e.t)
	e.exec(`INSERT INTO provision_stack (id, name, template_id, account_id, region, owner_user) VALUES ($1, $2, $3, $4, 'r', $1)`,
		id, "stack-"+id[24:], e.tpl, account)
	rev := newID(e.t)
	e.exec(`INSERT INTO provision_revision (id, stack_id, seq, template_version_id, variables, secret_variables)
		VALUES ($1, $2, 1, $3, '{"region":"x"}', $4)`, rev, id, e.tplVer, e.seal(`{"pw":"s3cret"}`))
	e.exec(`UPDATE provision_stack SET current_revision_id = $2 WHERE id = $1`, id, rev)
	return id
}

// queue 给栈排一条运行并设为在途运行（相当于 core 建单）。
func (e *env) queue(stack, kind string, plan ...string) string {
	e.t.Helper()
	id := newID(e.t)
	var planID any
	if len(plan) > 0 {
		planID = plan[0]
	}
	e.exec(`INSERT INTO provision_run (id, stack_id, account_id, revision_id, plan_id, kind, base_serial, timeout_s, creator)
		SELECT $1, s.id, s.account_id, s.current_revision_id, $3, $4, s.state_serial, 600, s.owner_user FROM provision_stack s WHERE s.id = $2`,
		id, stack, planID, kind)
	e.exec(`UPDATE provision_stack SET active_run_id = $2 WHERE id = $1`, stack, id)
	return id
}

func (e *env) claim(want string) *provisioncontract.Task {
	e.t.Helper()
	task, err := e.uc.Claim(ctxb(), e.runner)
	if err != nil {
		e.t.Fatalf("claim: %v", err)
	}
	if task == nil || task.RunID != want {
		e.t.Fatalf("claim = %+v, want run %s (status %s, error %q)", task, want,
			e.text(`SELECT status FROM provision_run WHERE id = $1`, want), e.text(`SELECT error FROM provision_run WHERE id = $1`, want))
	}
	return task
}

func (e *env) claimNone() {
	e.t.Helper()
	if task, err := e.uc.Claim(ctxb(), e.runner); err != nil || task != nil {
		e.t.Fatalf("claim = %+v, %v; want no task", task, err)
	}
}

// finish 结束运行并清掉栈的在途运行（core 落账）。
func (e *env) finish(task *provisioncontract.Task, outcome string) {
	e.t.Helper()
	if err := e.uc.Finish(ctxb(), e.runner, &provisioncontract.FinishRequest{RunID: task.RunID, LeaseToken: task.LeaseToken, Outcome: outcome}); err != nil {
		e.t.Fatalf("finish: %v", err)
	}
	e.settle(task.StackID)
}

func (e *env) settle(stack string) {
	e.t.Helper()
	e.exec(`UPDATE provision_stack SET active_run_id = NULL WHERE id = $1`, stack)
}

func itSHA(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func itAddr(name string) string { return "terraform_data." + name }

func itState(lin string, serial int64, names ...string) []byte {
	var b strings.Builder
	fmt.Fprintf(&b, `{"version":4,"serial":%d,"lineage":%q,"outputs":{"vpc_id":{"value":"vpc-%d","type":"string"},"pw":{"value":"x","type":"string","sensitive":true}},"resources":[`, serial, lin, serial)
	for i, n := range names {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"mode":"managed","type":"terraform_data","name":%q,"provider":"provider[\"terraform.io/builtin/terraform\"]","instances":[{"attributes":{"id":"id-%s"}}]}`, n, n)
	}
	b.WriteString(`]}`)
	return []byte(b.String())
}

// plan 走一遍真实的计划类运行（领取、带变更集与计划文件结束），再像 core 那样建计划行并排一条执行类运行；
// 返回已领取的执行类任务。pairs 是「地址, 动作」。
func (e *env) applyTask(stack string, pairs ...string) *provisioncontract.Task {
	e.t.Helper()
	planRun := e.claim(e.queue(stack, provisioncontract.RunPlan))
	cs := &provisioncontract.ChangeSet{}
	for i := 0; i+1 < len(pairs); i += 2 {
		cs.Resources = append(cs.Resources, provisioncontract.ResourceChange{
			Address: pairs[i], Type: "terraform_data", Provider: "terraform.io/builtin/terraform", Action: pairs[i+1],
		})
	}
	if err := cs.Normalize(); err != nil {
		e.t.Fatal(err)
	}
	digest, _ := cs.Digest()
	file := []byte("PLANFILE\x00\xff" + planRun.RunID)
	if err := e.uc.Finish(ctxb(), e.runner, &provisioncontract.FinishRequest{
		RunID: planRun.RunID, LeaseToken: planRun.LeaseToken, Outcome: provisioncontract.OutcomeOK,
		ChangeSet: cs, ChangeSetDigest: digest, PlanFile: file, PlanFileSHA256: itSHA(file),
	}); err != nil {
		e.t.Fatalf("finish plan run: %v", err)
	}
	if got := e.text(`SELECT changeset_digest FROM provision_run WHERE id = $1`, planRun.RunID); got != digest {
		e.t.Fatalf("plan run digest = %q", got)
	}
	planID := newID(e.t)
	e.exec(`INSERT INTO provision_plan (id, stack_id, revision_id, run_id, status, base_serial, changeset, changeset_digest, expire_time)
		SELECT $1, r.stack_id, r.revision_id, r.id, 'approved', r.base_serial, r.changeset, r.changeset_digest, now() + interval '1 day'
		FROM provision_run r WHERE r.id = $2`, planID, planRun.RunID)
	applyRun := e.queue(stack, provisioncontract.RunApply, planID)
	e.exec(`UPDATE provision_plan SET status = 'applying', apply_run_id = $2 WHERE id = $1`, planID, applyRun)
	task := e.claim(applyRun)
	if task.Plan == nil || !bytes.Equal(task.Plan.File, file) || task.Plan.ChangeSetDigest != digest || task.Env["K"] != "write" {
		e.t.Fatalf("apply task plan = %+v env = %v", task.Plan, task.Env)
	}
	return task
}

func itRef(task *provisioncontract.Task) biz.StateRef {
	return biz.StateRef{RunID: task.RunID, LeaseToken: task.LeaseToken, Fence: task.FenceToken}
}

func (e *env) write(task *provisioncontract.Task, raw []byte) error {
	return e.states.Write(ctxb(), e.runner, itRef(task), raw)
}

func (e *env) mustWrite(task *provisioncontract.Task, raw []byte) {
	e.t.Helper()
	if err := e.write(task, raw); err != nil {
		e.t.Fatalf("state write: %v", err)
	}
}

func (e *env) expire(run string) {
	e.t.Helper()
	e.exec(`UPDATE provision_run SET lease_until = now() - interval '1 second' WHERE id = $1`, run)
	e.exec(`UPDATE provision_stack SET lock_until = now() - interval '1 second' WHERE lock_run_id = $1`, run)
}

// ---------------------------------------------------------------------------

// 并发领取：每条运行恰好被一个请求拿到，栈锁（围栏令牌）每个栈只发一次。
func TestIntegration_ClaimConcurrency(t *testing.T) {
	e := newEnv(t)
	big := e.newAccount(20)
	const stacks, claimers = 12, 8
	want := map[string]bool{}
	for range stacks {
		want[e.queue(e.newStack(big), provisioncontract.RunCheck)] = true
	}
	var (
		mu   sync.Mutex
		got  = map[string]int{}
		wg   sync.WaitGroup
		errs []error
	)
	for range claimers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				task, err := e.uc.Claim(ctxb(), e.runner)
				mu.Lock()
				if err != nil {
					errs = append(errs, err)
					mu.Unlock()
					return
				}
				if task == nil {
					mu.Unlock()
					return
				}
				got[task.RunID]++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(errs) > 0 {
		t.Fatalf("claim errors: %v", errs)
	}
	// 并发下个别请求会因行被别人锁着而空手返回；补领到没有为止。
	for {
		task, err := e.uc.Claim(ctxb(), e.runner)
		if err != nil {
			t.Fatal(err)
		}
		if task == nil {
			break
		}
		got[task.RunID]++
	}
	if len(got) != stacks {
		t.Fatalf("claimed %d runs, want %d", len(got), stacks)
	}
	for id, n := range got {
		if n != 1 || !want[id] {
			t.Fatalf("run %s claimed %d times", id, n)
		}
	}
	if n := e.count(`SELECT count(*) FROM provision_stack WHERE lock_token = 1 AND lock_run_id = active_run_id AND lock_until > now()`); n != stacks {
		t.Fatalf("%d stacks hold exactly one lock, want %d", n, stacks)
	}
	if n := e.count(`SELECT count(*) FROM provision_run r JOIN provision_stack s ON s.id = r.stack_id
		WHERE r.status = 'running' AND r.fence_token = s.lock_token AND r.lease_token IS NOT NULL AND r.runner_id = $1
		  AND r.start_time IS NOT NULL AND r.deadline_time > r.start_time + interval '600 seconds'`, e.runner.ID); n != stacks {
		t.Fatalf("%d runs marked running consistently, want %d", n, stacks)
	}
}

// 两个请求抢同一条运行：只有一个赢。
func TestIntegration_ClaimOneWinner(t *testing.T) {
	e := newEnv(t)
	for round := range 15 {
		stack := e.newStack(e.newAccount(5))
		id := e.queue(stack, provisioncontract.RunCheck)
		tasks := make(chan *provisioncontract.Task, 2)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				task, err := e.uc.Claim(ctxb(), e.runner)
				if err != nil {
					t.Errorf("claim: %v", err)
				}
				tasks <- task
			}()
		}
		close(start)
		wg.Wait()
		close(tasks)
		winners := 0
		for task := range tasks {
			if task != nil {
				winners++
				if task.RunID != id {
					t.Fatalf("round %d: claimed %s", round, task.RunID)
				}
			}
		}
		if winners > 1 {
			t.Fatalf("round %d: %d winners", round, winners)
		}
		if winners == 0 { // 两个都撞上对方的行锁：运行仍在排队，下一次请求拿到
			e.claim(id)
		}
		if n := e.count(`SELECT lock_token FROM provision_stack WHERE id = $1`, stack); n != 1 {
			t.Fatalf("round %d: lock token = %d", round, n)
		}
	}
}

// 云账号的并发上限在并发领取下不被突破。
func TestIntegration_AccountConcurrencyCap(t *testing.T) {
	e := newEnv(t)
	acct := e.newAccount(2)
	const stacks = 8
	for range stacks {
		e.queue(e.newStack(acct), provisioncontract.RunCheck)
	}
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		claimed []*provisioncontract.Task
	)
	for range stacks {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 3 {
				task, err := e.uc.Claim(ctxb(), e.runner)
				if err != nil {
					t.Errorf("claim: %v", err)
					return
				}
				if task != nil {
					mu.Lock()
					claimed = append(claimed, task)
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	if len(claimed) != 2 {
		t.Fatalf("claimed %d runs with max_concurrency 2", len(claimed))
	}
	if n := e.count(`SELECT count(*) FROM provision_run WHERE account_id = $1 AND status = 'running'`, acct); n != 2 {
		t.Fatalf("running = %d", n)
	}
	if n := e.count(`SELECT count(*) FROM provision_run WHERE account_id = $1 AND status = 'queued'`, acct); n != stacks-2 {
		t.Fatalf("queued = %d: runs over the cap must stay queued, not fail", n)
	}
	// 腾出一个名额就再派发一条。
	e.finish(claimed[0], provisioncontract.OutcomeOK)
	if task, err := e.uc.Claim(ctxb(), e.runner); err != nil || task == nil {
		t.Fatalf("claim after a slot freed: %v %v", task, err)
	}
	e.claimNone()
}

func TestIntegration_ClaimGates(t *testing.T) {
	e := newEnv(t)
	stack := e.newStack(e.account)
	id := e.queue(stack, provisioncontract.RunPlan)

	// 全局暂停只拦执行类；恢复纪元不符的不派发。
	e.exec(`UPDATE provision_control SET recovery_epoch = 1 WHERE id = 1`)
	e.claimNone()
	e.exec(`UPDATE provision_control SET recovery_epoch = 0, paused = true WHERE id = 1`)
	task := e.claim(id)
	if task.Env["K"] != "read" || string(task.Variables["pw"]) != `"s3cret"` || string(task.Variables["region"]) != `"x"` {
		t.Fatalf("task env %v vars %v", task.Env, task.Variables)
	}
	e.finish(task, provisioncontract.OutcomeNoChanges)
	e.exec(`UPDATE provision_control SET paused = false WHERE id = 1`)

	// 状态在提交之后变过：置为失败（stale），不派发。
	stale := e.queue(stack, provisioncontract.RunCheck)
	e.exec(`UPDATE provision_run SET base_serial = 5 WHERE id = $1`, stale)
	e.claimNone()
	if got := e.text(`SELECT status || '/' || outcome FROM provision_run WHERE id = $1`, stale); got != "failed/stale" {
		t.Fatalf("stale run = %s", got)
	}
	if n := e.count(`SELECT count(*) FROM provision_run WHERE id = $1 AND finish_time IS NOT NULL AND start_time IS NULL AND lease_token IS NULL`, stale); n != 1 {
		t.Fatal("a run failed at claim must be finished without ever starting")
	}
	if n := e.count(`SELECT lock_token FROM provision_stack WHERE id = $1`, stack); n != 1 {
		t.Fatalf("lock token = %d: a stale run must not take the lock", n)
	}
	e.settle(stack)

	// 执行类没有计划：失败。
	orphan := e.queue(stack, provisioncontract.RunApply, newID(t))
	e.claimNone()
	if got := e.text(`SELECT status || '/' || outcome FROM provision_run WHERE id = $1`, orphan); got != "failed/stale" {
		t.Fatalf("apply without a plan = %s", got)
	}
}

// 围栏令牌每次拿锁加一；过期的令牌读写状态一律 409。
func TestIntegration_FenceToken(t *testing.T) {
	e := newEnv(t)
	stack := e.newStack(e.account)
	first := e.applyTask(stack, itAddr("a"), provisioncontract.ActionCreate) // 计划类运行拿过一次锁：执行类是第 2 次
	if first.FenceToken != 2 {
		t.Fatalf("fence token = %d, want 2", first.FenceToken)
	}
	e.mustWrite(first, itState(itLineage, 1, "a"))
	e.finish(first, provisioncontract.OutcomeOK)

	second := e.claim(e.queue(stack, provisioncontract.RunSync))
	if second.FenceToken != 3 {
		t.Fatalf("fence token = %d, want 3", second.FenceToken)
	}
	// 上一次运行迟到的写入与读取。
	if err := e.write(first, itState(itLineage, 2, "a")); !errors.Is(err, biz.ErrLeaseLost) {
		t.Fatalf("write by the finished run: %v", err)
	}
	if _, _, err := e.states.Read(ctxb(), e.runner, itRef(first)); !errors.Is(err, biz.ErrLeaseLost) {
		t.Fatalf("read by the finished run: %v", err)
	}
	// 当前运行带着旧的围栏令牌。
	staleRef := itRef(second)
	staleRef.Fence = first.FenceToken
	if err := e.states.Write(ctxb(), e.runner, staleRef, itState(itLineage, 2, "a")); !errors.Is(err, biz.ErrLeaseLost) {
		t.Fatalf("write with a stale fence token: %v", err)
	}
	// 栈锁租约过期（未续租）：同样拒绝，哪怕令牌是对的。
	e.exec(`UPDATE provision_stack SET lock_until = now() - interval '1 second' WHERE id = $1`, stack)
	if err := e.write(second, itState(itLineage, 2, "a")); !errors.Is(err, biz.ErrLeaseLost) {
		t.Fatalf("write with an expired lock: %v", err)
	}
	if n := e.count(`SELECT state_serial FROM provision_stack WHERE id = $1`, stack); n != 1 {
		t.Fatalf("state serial = %d, want 1", n)
	}
	// 上报续租之后恢复。
	if _, err := e.uc.Report(ctxb(), e.runner, &provisioncontract.ReportRequest{RunID: second.RunID, LeaseToken: second.LeaseToken}); err != nil {
		t.Fatal(err)
	}
	e.mustWrite(second, itState(itLineage, 2, "a"))
}

// 状态写入与读回、版本只追加、资源清单随状态重写。
func TestIntegration_StateRoundTrip(t *testing.T) {
	e := newEnv(t)
	stack := e.newStack(e.account)
	task := e.applyTask(stack, itAddr("a"), provisioncontract.ActionCreate, itAddr("b"), provisioncontract.ActionCreate)

	if raw, empty, err := e.states.Read(ctxb(), e.runner, itRef(task)); err != nil || !empty || raw != nil {
		t.Fatalf("fresh stack read: %q %v %v", raw, empty, err)
	}
	first := itState(itLineage, 1, "a", "b")
	e.mustWrite(task, first)
	e.mustWrite(task, first) // 同内容重写：幂等
	if n := e.count(`SELECT count(*) FROM provision_state_version WHERE stack_id = $1`, stack); n != 1 {
		t.Fatalf("versions = %d", n)
	}
	if got := e.text(`SELECT state_serial || '/' || state_lineage || '/' || resource_count FROM provision_stack WHERE id = $1`, stack); got != "1/"+itLineage+"/2" {
		t.Fatalf("stack = %s", got)
	}
	if n := e.count(`SELECT count(*) FROM provision_state_version WHERE stack_id = $1 AND serial = 1 AND executor_serial = 1 AND run_id = $2
		AND sha256 = $3 AND size = $4 AND resource_count = 2 AND lineage = $5 AND NOT final
		AND outputs = '{"vpc_id":{"value":"vpc-1"},"pw":{"sensitive":true}}'::jsonb`, stack, task.RunID, itSHA(first), len(first), itLineage); n != 1 {
		t.Fatalf("version row does not match: %s", e.text(`SELECT outputs::text FROM provision_state_version WHERE stack_id = $1`, stack))
	}
	if n := e.count(`SELECT count(*) FROM provision_state_version WHERE stack_id = $1 AND position('terraform_data'::bytea in content) > 0`, stack); n != 0 {
		t.Fatal("state stored in plaintext")
	}
	// 资源清单连同依赖一起落库：状态里没记依赖的是空数组（不是 NULL）。
	if got := e.text(`SELECT string_agg(address || '=' || type || '=' || provider || '=' || external_id || '=' || array_to_string(depends_on, '|'), ',' ORDER BY address)
		FROM provision_stack_resource WHERE stack_id = $1`, stack); got != "terraform_data.a=terraform_data=terraform.io/builtin/terraform=id-a=,terraform_data.b=terraform_data=terraform.io/builtin/terraform=id-b=" {
		t.Fatalf("stack resources = %s", got)
	}
	raw, empty, err := e.states.Read(ctxb(), e.runner, itRef(task))
	if err != nil || empty || !bytes.Equal(raw, first) {
		t.Fatalf("read back: empty=%v err=%v", empty, err)
	}
	e.finish(task, provisioncontract.OutcomeOK)

	// 第二次执行：销毁 b、新建 c。资源清单整体改写为 {a, c}，旧版本仍在。
	task2 := e.applyTask(stack, itAddr("b"), provisioncontract.ActionDelete, itAddr("c"), provisioncontract.ActionCreate)
	// c 依赖 a 与一个数据源：数据源不记，依赖去重后按地址记在 c 上；a 没有依赖。
	second := bytes.Replace(itState(itLineage, 2, "a", "c"), []byte(`"instances":[{"attributes":{"id":"id-c"}}]`),
		[]byte(`"instances":[{"attributes":{"id":"id-c"},"dependencies":["terraform_data.a","data.terraform_data.x","terraform_data.a"]}]`), 1)
	e.mustWrite(task2, second)
	if got := e.text(`SELECT string_agg(address || '=' || array_to_string(depends_on, '|'), ',' ORDER BY address) FROM provision_stack_resource WHERE stack_id = $1`, stack); got != "terraform_data.a=,terraform_data.c=terraform_data.a" {
		t.Fatalf("stack resources after the second write = %s", got)
	}
	if got := e.text(`SELECT string_agg(serial::text, ',' ORDER BY serial) FROM provision_state_version WHERE stack_id = $1`, stack); got != "1,2" {
		t.Fatalf("versions = %s", got)
	}
	e.finish(task2, provisioncontract.OutcomeOK)

	// 读不到绝不当空：密文被改、版本行丢失，都是错误。
	check := e.claim(e.queue(stack, provisioncontract.RunCheck))
	if raw, _, err := e.states.Read(ctxb(), e.runner, itRef(check)); err != nil || !bytes.Equal(raw, second) {
		t.Fatalf("check run read: %v", err)
	}
	e.exec(`UPDATE provision_state_version SET content = set_byte(content, length(content) - 1, get_byte(content, length(content) - 1) # 255) WHERE stack_id = $1 AND serial = 2`, stack)
	if raw, empty, err := e.states.Read(ctxb(), e.runner, itRef(check)); err == nil || empty || raw != nil {
		t.Fatalf("read of a corrupt version: %q empty=%v err=%v", raw, empty, err)
	}
	e.exec(`DELETE FROM provision_state_version WHERE stack_id = $1 AND serial = 2`, stack)
	raw, empty, err = e.states.Read(ctxb(), e.runner, itRef(check))
	if err == nil || empty || raw != nil || errors.Is(err, biz.ErrLeaseLost) {
		t.Fatalf("read with the version row missing: %q empty=%v err=%v", raw, empty, err)
	}
}

func TestIntegration_StateRejections(t *testing.T) {
	e := newEnv(t)
	stack := e.newStack(e.account)
	seed := e.applyTask(stack, itAddr("a"), provisioncontract.ActionCreate)
	e.mustWrite(seed, itState(itLineage, 3, "a"))
	e.finish(seed, provisioncontract.OutcomeOK)

	task := e.applyTask(stack, itAddr("b"), provisioncontract.ActionCreate)
	for name, raw := range map[string][]byte{
		"lineage":            itState("00000000-1111-2222-3333-444444444444", 9, "a"),
		"serial not greater": bytes.Replace(itState(itLineage, 3, "a"), []byte("vpc-3"), []byte("vpc-X"), 1),
		"serial lower":       itState(itLineage, 2, "a"),
		"appeared":           itState(itLineage, 4, "a", "ghost"),
		"vanished":           itState(itLineage, 4, "b"),
		"garbage":            []byte("garbage"),
	} {
		if err := e.write(task, raw); !errors.Is(err, biz.ErrStateRejected) {
			t.Errorf("%s: err = %v, want state rejected", name, err)
		}
	}
	if got := e.text(`SELECT state_serial || '/' || resource_count FROM provision_stack WHERE id = $1`, stack); got != "1/1" {
		t.Fatalf("stack after rejected writes = %s", got)
	}
	if n := e.count(`SELECT count(*) FROM provision_state_version WHERE stack_id = $1`, stack); n != 1 {
		t.Fatalf("versions = %d", n)
	}
	// 只读类运行不得写状态。
	e.mustWrite(task, itState(itLineage, 4, "a", "b"))
	e.finish(task, provisioncontract.OutcomeOK)
	check := e.claim(e.queue(stack, provisioncontract.RunCheck))
	if err := e.write(check, itState(itLineage, 5, "a", "b")); !errors.Is(err, biz.ErrStateRejected) {
		t.Fatalf("check run write: %v", err)
	}
}

// 同一次运行的并发写入：版本序号连续，文件内序号严格递增，绝不出现两个同序号的版本。
func TestIntegration_ConcurrentStateWrites(t *testing.T) {
	e := newEnv(t)
	stack := e.newStack(e.account)
	task := e.applyTask(stack, itAddr("a"), provisioncontract.ActionCreate)
	const writers = 8
	var wg sync.WaitGroup
	for i := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			raw := itState(itLineage, int64(i+1), "a")
			for range 20 {
				err := e.write(task, raw)
				if errors.Is(err, biz.ErrStateConflict) {
					continue // 可重试
				}
				if err != nil && !errors.Is(err, biz.ErrStateRejected) {
					t.Errorf("writer %d: %v", i, err)
				}
				return
			}
		}()
	}
	wg.Wait()
	n := e.count(`SELECT count(*) FROM provision_state_version WHERE stack_id = $1`, stack)
	if n == 0 || n != e.count(`SELECT state_serial FROM provision_stack WHERE id = $1`, stack) {
		t.Fatalf("versions = %d, stack serial differs", n)
	}
	if bad := e.count(`SELECT count(*) FROM (
		SELECT executor_serial, lag(executor_serial) OVER (ORDER BY serial) AS prev, serial, lag(serial) OVER (ORDER BY serial) AS prev_serial
		FROM provision_state_version WHERE stack_id = $1) v
		WHERE prev IS NOT NULL AND (executor_serial <= prev OR serial <> prev_serial + 1)`, stack); bad != 0 {
		t.Fatalf("%d versions break the ordering invariants", bad)
	}
	// 最后一版一定是文件内序号最大的那份。
	if got := e.count(`SELECT executor_serial FROM provision_state_version WHERE stack_id = $1 ORDER BY serial DESC LIMIT 1`, stack); got != writers {
		t.Fatalf("latest executor serial = %d, want %d", got, writers)
	}
}

// 清扫器：失联的运行置为结果未知、释放栈锁，绝不重新排队；会写状态的运行给栈设围栏期。
func TestIntegration_SweepSetsFence(t *testing.T) {
	e := newEnv(t)
	writer, reader := e.newStack(e.account), e.newStack(e.account)
	apply := e.applyTask(writer, itAddr("a"), provisioncontract.ActionCreate)
	check := e.claim(e.queue(reader, provisioncontract.RunCheck))
	alive := e.claim(e.queue(e.newStack(e.account), provisioncontract.RunCheck))

	if n, err := e.house.SweepLeases(ctxb()); err != nil || n != 0 {
		t.Fatalf("sweep with live leases = %d, %v", n, err)
	}
	e.expire(apply.RunID)
	e.expire(check.RunID)
	if n, err := e.house.SweepLeases(ctxb()); err != nil || n != 2 {
		t.Fatalf("sweep = %d, %v; want 2", n, err)
	}
	for _, id := range []string{apply.RunID, check.RunID} {
		if n := e.count(`SELECT count(*) FROM provision_run WHERE id = $1 AND status = 'unknown' AND outcome = '' AND finish_time IS NOT NULL
			AND error = $2 AND lease_token IS NOT NULL AND runner_id IS NOT NULL`, id, biz.LeaseExpiredReason); n != 1 {
			t.Fatalf("run %s not marked unknown: %s", id, e.text(`SELECT status FROM provision_run WHERE id = $1`, id))
		}
	}
	if n := e.count(`SELECT count(*) FROM provision_run WHERE id = $1 AND status = 'running'`, alive.RunID); n != 1 {
		t.Fatal("a run with a live lease was swept")
	}
	// 执行类：围栏期 = 运行的最迟结束时间；只读类：不设。
	if n := e.count(`SELECT count(*) FROM provision_stack s JOIN provision_run r ON r.id = $2
		WHERE s.id = $1 AND s.lock_run_id IS NULL AND s.lock_until IS NULL AND s.fence_until = r.deadline_time AND s.fence_until > now() + interval '9 minutes'`,
		writer, apply.RunID); n != 1 {
		t.Fatalf("writer stack fence: %s", e.text(`SELECT fence_until::text FROM provision_stack WHERE id = $1`, writer))
	}
	if n := e.count(`SELECT count(*) FROM provision_stack WHERE id = $1 AND lock_run_id IS NULL AND fence_until IS NULL`, reader); n != 1 {
		t.Fatal("reader stack must be unlocked without a fence")
	}
	if n, err := e.house.SweepLeases(ctxb()); err != nil || n != 0 {
		t.Fatalf("second sweep = %d, %v", n, err)
	}
	// 失联的运行不会被再次领取，迟到的上报与结束也不让它复活。
	e.claimNone()
	if _, err := e.uc.Report(ctxb(), e.runner, &provisioncontract.ReportRequest{RunID: apply.RunID, LeaseToken: apply.LeaseToken}); !errors.Is(err, biz.ErrLeaseLost) {
		t.Fatalf("late report: %v", err)
	}
	if err := e.uc.Finish(ctxb(), e.runner, &provisioncontract.FinishRequest{RunID: apply.RunID, LeaseToken: apply.LeaseToken, Outcome: provisioncontract.OutcomeOK}); !errors.Is(err, biz.ErrLeaseLost) {
		t.Fatalf("late finish: %v", err)
	}
	if err := e.write(apply, itState(itLineage, 1, "a")); !errors.Is(err, biz.ErrLeaseLost) {
		t.Fatalf("late state write: %v", err)
	}

	// 围栏期内：只读核对照常派发，会写状态的不派发；围栏期过后放行。
	e.settle(writer)
	e.finish(e.claim(e.queue(writer, provisioncontract.RunCheck)), provisioncontract.OutcomeOK)
	sync := e.queue(writer, provisioncontract.RunSync)
	e.claimNone()
	if got := e.text(`SELECT status FROM provision_run WHERE id = $1`, sync); got != "queued" {
		t.Fatalf("fenced sync run = %s, want queued", got)
	}
	e.exec(`UPDATE provision_stack SET fence_until = now() - interval '1 second' WHERE id = $1`, writer)
	e.claim(sync)

	// 清扫不缩短已有的更长的围栏期。
	e.exec(`UPDATE provision_stack SET fence_until = now() + interval '3 days' WHERE id = $1`, writer)
	e.expire(sync)
	if n, err := e.house.SweepLeases(ctxb()); err != nil || n != 1 {
		t.Fatalf("sweep = %d, %v", n, err)
	}
	if n := e.count(`SELECT count(*) FROM provision_stack WHERE id = $1 AND fence_until > now() + interval '2 days'`, writer); n != 1 {
		t.Fatal("sweep shortened an existing fence")
	}
}

// 未采纳状态：入库（幂等）、批准后采纳为新版本、对不上的标为失败。
func TestIntegration_PendingStateAdoption(t *testing.T) {
	e := newEnv(t)
	stack := e.newStack(e.account)
	seed := e.applyTask(stack, itAddr("a"), provisioncontract.ActionCreate)
	e.mustWrite(seed, itState(itLineage, 1, "a"))
	e.finish(seed, provisioncontract.OutcomeOK)

	lost := e.applyTask(stack, itAddr("b"), provisioncontract.ActionCreate)
	e.expire(lost.RunID)
	if n, err := e.house.SweepLeases(ctxb()); err != nil || n != 1 {
		t.Fatalf("sweep = %d, %v", n, err)
	}
	final := itState(itLineage, 5, "a", "b", "ghost")
	ref := biz.StateRef{RunID: lost.RunID, LeaseToken: lost.LeaseToken}
	for range 2 { // 重复上传同一内容
		if err := e.states.SavePending(ctxb(), e.runner, ref, final); err != nil {
			t.Fatalf("save pending: %v", err)
		}
	}
	foreign := itState("00000000-1111-2222-3333-444444444444", 9, "a")
	if err := e.states.SavePending(ctxb(), e.runner, ref, foreign); err != nil {
		t.Fatal(err)
	}
	if err := e.states.SavePending(ctxb(), e.runner, biz.StateRef{RunID: lost.RunID, LeaseToken: "deadbeef"}, final); !errors.Is(err, biz.ErrLeaseLost) {
		t.Fatalf("pending upload with a wrong token: %v", err)
	}
	if n := e.count(`SELECT count(*) FROM provision_pending_state WHERE run_id = $1`, lost.RunID); n != 2 {
		t.Fatalf("pending rows = %d, want 2", n)
	}
	if n := e.count(`SELECT count(*) FROM provision_pending_state WHERE run_id = $1 AND stack_id = $2 AND status = 'pending' AND sha256 = $3
		AND size = $4 AND lineage = $5 AND executor_serial = 5 AND resource_count = 3 AND reason <> ''
		AND position('terraform_data'::bytea in content) = 0`, lost.RunID, stack, itSHA(final), len(final), itLineage); n != 1 {
		t.Fatal("pending row does not match")
	}
	if n := e.count(`SELECT state_serial FROM provision_stack WHERE id = $1`, stack); n != 1 {
		t.Fatal("saving a pending state must not write state")
	}

	adopt := func(want int) {
		t.Helper()
		if n, err := e.states.AdoptApproved(ctxb()); err != nil || n != want {
			t.Fatalf("adopt = %d, %v; want %d", n, err, want)
		}
	}
	adopt(0) // 未批准
	e.exec(`UPDATE provision_pending_state SET status = 'approved' WHERE run_id = $1`, lost.RunID)
	adopt(0) // 栈还有在途运行：推迟
	if n := e.count(`SELECT count(*) FROM provision_pending_state WHERE run_id = $1 AND status = 'approved'`, lost.RunID); n != 2 {
		t.Fatal("deferred adoption must leave the rows approved")
	}
	e.settle(stack)
	adopt(2)
	// 合规的那份成为版本 2（不做资源集合核对：ghost 照收）；谱系不符的标为失败并写明原因。
	if n := e.count(`SELECT count(*) FROM provision_pending_state WHERE run_id = $1 AND sha256 = $2 AND status = 'adopted'`, lost.RunID, itSHA(final)); n != 1 {
		t.Fatal("pending state not adopted")
	}
	if got := e.text(`SELECT status || '/' || reason FROM provision_pending_state WHERE run_id = $1 AND sha256 = $2`, lost.RunID, itSHA(foreign)); !strings.HasPrefix(got, "failed/") || !strings.Contains(got, "谱系") {
		t.Fatalf("foreign pending state = %s", got)
	}
	if n := e.count(`SELECT count(*) FROM provision_state_version WHERE stack_id = $1 AND serial = 2 AND executor_serial = 5 AND run_id IS NULL
		AND sha256 = $2 AND resource_count = 3`, stack, itSHA(final)); n != 1 {
		t.Fatal("adopted version row missing")
	}
	if got := e.text(`SELECT state_serial || '/' || resource_count FROM provision_stack WHERE id = $1`, stack); got != "2/3" {
		t.Fatalf("stack = %s", got)
	}
	if n := e.count(`SELECT count(*) FROM provision_stack_resource WHERE stack_id = $1`, stack); n != 3 {
		t.Fatalf("stack resources = %d", n)
	}
	adopt(0)
	// 采纳的状态读得回来（围栏期过后）。
	e.exec(`UPDATE provision_stack SET fence_until = NULL WHERE id = $1`, stack)
	check := e.claim(e.queue(stack, provisioncontract.RunCheck))
	if raw, _, err := e.states.Read(ctxb(), e.runner, itRef(check)); err != nil || !bytes.Equal(raw, final) {
		t.Fatalf("read adopted state: %v", err)
	}
}

// 恢复到旧的状态版本：已批准的申请在栈空闲时被写成一个新的状态版本（文件内序号顺延、资源清单回到旧版本），
// 中间的版本保留；待审批的不处理；目标版本对不上的标为失败并写明原因。多个实例同时跑：每份只处理一次。
func TestIntegration_StateRestore(t *testing.T) {
	e := newEnv(t)
	stack := e.newStack(e.account)
	first := itState(itLineage, 1, "a")
	for i, raw := range [][]byte{first, itState(itLineage, 2, "a", "b")} {
		names := []string{itAddr("a"), provisioncontract.ActionCreate}
		if i == 1 {
			names = []string{itAddr("b"), provisioncontract.ActionCreate}
		}
		task := e.applyTask(stack, names...)
		e.mustWrite(task, raw)
		e.finish(task, provisioncontract.OutcomeOK)
		e.settle(stack)
	}
	request := func(serial int64, sha, status string) string {
		t.Helper()
		id := e.text(`INSERT INTO provision_state_restore (id, stack_id, serial, sha256, status, reason, request_user, review_time)
			VALUES (gen_random_uuid(), $1, $2, $3, $4, 'roll back', gen_random_uuid(), now()) RETURNING id::text`, stack, serial, sha, status)
		return id
	}
	restore := func(want int) {
		t.Helper()
		if n, err := e.restores.RestoreApproved(ctxb()); err != nil || n != want {
			t.Fatalf("restore = %d, %v; want %d", n, err, want)
		}
	}

	// 待审批的不处理；一个栈至多一份未了结的申请。
	pending := request(1, itSHA(first), "pending")
	restore(0)
	if _, err := e.admin.Exec(ctxb(), `INSERT INTO provision_state_restore (id, stack_id, serial, sha256, reason, request_user)
		VALUES (gen_random_uuid(), $1, 1, $2, 'again', gen_random_uuid())`, stack, itSHA(first)); err == nil {
		t.Fatal("a second open restore request on the same stack must hit the unique index")
	}
	// 批准后、栈有在途运行：推迟。
	e.exec(`UPDATE provision_state_restore SET status = 'approved' WHERE id = $1`, pending)
	busy := e.claim(e.queue(stack, provisioncontract.RunCheck))
	restore(0)
	e.finish(busy, provisioncontract.OutcomeOK)
	e.settle(stack)

	// 多个实例同时跑：只恢复一次。
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		total int
	)
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n, err := e.restores.RestoreApproved(ctxb())
			if err != nil {
				t.Errorf("restore: %v", err)
			}
			mu.Lock()
			total += n
			mu.Unlock()
		}()
	}
	wg.Wait()
	if total != 1 {
		t.Fatalf("restored %d times, want 1", total)
	}
	if got := e.text(`SELECT status || '/' || result_serial || '/' || (done_time IS NOT NULL) FROM provision_state_restore WHERE id = $1`, pending); got != "restored/3/true" {
		t.Fatalf("restore row = %s", got)
	}
	if n := e.count(`SELECT count(*) FROM provision_state_version WHERE stack_id = $1`, stack); n != 3 {
		t.Fatalf("versions = %d, want the two old ones plus the restored one", n)
	}
	if n := e.count(`SELECT count(*) FROM provision_state_version WHERE stack_id = $1 AND serial = 3 AND executor_serial = 3
		AND run_id IS NULL AND resource_count = 1 AND lineage = $2`, stack, itLineage); n != 1 {
		t.Fatal("restored version row does not match")
	}
	if got := e.text(`SELECT state_serial || '/' || resource_count FROM provision_stack WHERE id = $1`, stack); got != "3/1" {
		t.Fatalf("stack = %s", got)
	}
	if got := e.text(`SELECT string_agg(address, ',') FROM provision_stack_resource WHERE stack_id = $1`, stack); got != itAddr("a") {
		t.Fatalf("stack resources = %s", got)
	}

	// 目标版本与申请时不是同一份：标为失败，不写状态。
	bad := request(1, strings.Repeat("0", 64), "approved")
	restore(1)
	if got := e.text(`SELECT status || '/' || fail_reason FROM provision_state_restore WHERE id = $1`, bad); !strings.HasPrefix(got, "failed/") || !strings.Contains(got, "不是同一份") {
		t.Fatalf("mismatching restore = %s", got)
	}
	if n := e.count(`SELECT state_serial FROM provision_stack WHERE id = $1`, stack); n != 3 {
		t.Fatal("a failed restore must not write state")
	}
	restore(0)
}

// 多个实例同时跑采纳循环：每份只处理一次。
func TestIntegration_ConcurrentAdoption(t *testing.T) {
	e := newEnv(t)
	const stacks = 6
	for range stacks {
		stack := e.newStack(e.newAccount(3))
		task := e.claim(e.queue(stack, provisioncontract.RunSync))
		if err := e.states.SavePending(ctxb(), e.runner, itRef(task), itState(itLineage, 1)); err != nil {
			t.Fatal(err)
		}
		e.finish(task, provisioncontract.OutcomeErrored)
	}
	e.exec(`UPDATE provision_pending_state SET status = 'approved'`)
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		total int
	)
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 3 {
				n, err := e.states.AdoptApproved(ctxb())
				if err != nil {
					t.Errorf("adopt: %v", err)
				}
				mu.Lock()
				total += n
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if total != stacks {
		t.Fatalf("adopted %d times, want %d", total, stacks)
	}
	if n := e.count(`SELECT count(*) FROM provision_state_version`); n != stacks {
		t.Fatalf("versions = %d", n)
	}
	if n := e.count(`SELECT count(*) FROM provision_stack WHERE state_serial = 1`); n != stacks {
		t.Fatalf("stacks at serial 1 = %d", n)
	}
}

func TestIntegration_ReportAndPurge(t *testing.T) {
	e := newEnv(t)
	stack := e.newStack(e.account)
	task := e.claim(e.queue(stack, provisioncontract.RunCheck))
	report := func(chunks []provisioncontract.LogChunk, events []provisioncontract.ProgressEvent) *provisioncontract.ReportResponse {
		t.Helper()
		resp, err := e.uc.Report(ctxb(), e.runner, &provisioncontract.ReportRequest{RunID: task.RunID, LeaseToken: task.LeaseToken, Chunks: chunks, Events: events})
		if err != nil {
			t.Fatalf("report: %v", err)
		}
		return resp
	}
	ev := func(seq int64) provisioncontract.ProgressEvent {
		return provisioncontract.ProgressEvent{Seq: seq, Address: itAddr("a"), Action: provisioncontract.ActionCreate, Phase: provisioncontract.PhaseStart}
	}
	report([]provisioncontract.LogChunk{{Seq: 1, Content: "one"}, {Seq: 2, Content: "two\x00"}}, []provisioncontract.ProgressEvent{ev(1)})
	e.exec(`UPDATE provision_run SET stop_requested = true WHERE id = $1`, task.RunID)
	resp := report([]provisioncontract.LogChunk{{Seq: 2, Content: "CHANGED"}, {Seq: 3, Content: "three"}, {Seq: 5, Content: "gap"}}, []provisioncontract.ProgressEvent{ev(1), ev(2)})
	if resp.AckSeq != 3 || resp.AckEventSeq != 2 || !resp.Stop {
		t.Fatalf("report = %+v", resp)
	}
	if got := e.text(`SELECT string_agg(content, '|' ORDER BY seq) FROM provision_run_log WHERE run_id = $1`, task.RunID); got != "one|two|three" {
		t.Fatalf("logs = %q", got)
	}
	if n := e.count(`SELECT count(*) FROM provision_run_event WHERE run_id = $1`, task.RunID); n != 2 {
		t.Fatalf("events = %d", n)
	}
	if n := e.count(`SELECT count(*) FROM provision_run r JOIN provision_stack s ON s.lock_run_id = r.id
		WHERE r.id = $1 AND r.log_seq = 3 AND r.log_bytes = 11 AND r.event_seq = 2 AND r.lease_until > now() + interval '50 seconds'
		  AND s.lock_until > now() + interval '50 seconds'`, task.RunID); n != 1 {
		t.Fatal("report did not record sequence numbers or renew both leases")
	}
	e.finish(task, provisioncontract.OutcomeInterrupted)
	if got := e.text(`SELECT status || '/' || outcome FROM provision_run WHERE id = $1`, task.RunID); got != "failed/interrupted" {
		t.Fatalf("run = %s", got)
	}
	if n := e.count(`SELECT count(*) FROM provision_stack WHERE id = $1 AND lock_run_id IS NULL AND lock_until IS NULL`, stack); n != 1 {
		t.Fatal("finish did not release the stack lock")
	}

	// 保留期清理：一条很旧的运行（日志多于单批）、计划文件；保留期内的不动。
	old := e.applyTask(stack, itAddr("a"), provisioncontract.ActionCreate)
	e.finish(old, provisioncontract.OutcomeErrored)
	planRun := e.text(`SELECT p.run_id::text FROM provision_plan p WHERE p.apply_run_id = $1`, old.RunID)
	e.exec(`INSERT INTO provision_run_log (run_id, seq, content) SELECT $1, g, 'x' FROM generate_series(1, 4500) g`, old.RunID)
	e.exec(`INSERT INTO provision_run_event (run_id, seq, address, action, phase) SELECT $1, g, 'a', 'create', 'start' FROM generate_series(1, 2500) g`, old.RunID)
	e.exec(`UPDATE provision_run SET create_time = now() - interval '101 days', finish_time = now() - interval '100 days' WHERE id = $1`, old.RunID)
	if n := e.count(`SELECT count(*) FROM provision_run_blob WHERE run_id = $1`, planRun); n != 1 {
		t.Fatal("plan file missing before the purge")
	}
	// 计划还在执行中：计划文件绝不删除。
	if n, err := e.house.Purge(ctxb()); err != nil || n != 7000 {
		t.Fatalf("purge = %d, %v; want 7000 rows in one round (beyond a single batch)", n, err)
	}
	if n := e.count(`SELECT count(*) FROM provision_run_blob WHERE run_id = $1`, planRun); n != 1 {
		t.Fatal("plan file of an applying plan was purged")
	}
	e.exec(`UPDATE provision_plan SET status = 'failed', update_time = now() - interval '8 days' WHERE apply_run_id = $1`, old.RunID)
	if n, err := e.house.Purge(ctxb()); err != nil || n != 1 {
		t.Fatalf("purge = %d, %v; want the plan file", n, err)
	}
	if n := e.count(`SELECT count(*) FROM provision_run_blob WHERE run_id = $1`, planRun); n != 0 {
		t.Fatal("plan file of a finished plan not purged")
	}
	if n := e.count(`SELECT count(*) FROM provision_run_log WHERE run_id = $1`, task.RunID); n != 3 {
		t.Fatalf("logs within the retention = %d", n)
	}
	if n, err := e.house.Purge(ctxb()); err != nil || n != 0 {
		t.Fatalf("idle purge = %d, %v", n, err)
	}
}

func TestIntegration_RunnerRepo(t *testing.T) {
	e := newEnv(t)
	if n := e.count(`SELECT count(*) FROM provision_runner WHERE id = $1 AND agent_version = 'it' AND hostname = 'node' AND capacity = 4
		AND contract = $2 AND NOT draining AND last_seen > now() - interval '1 minute'`, e.runner.ID, provisioncontract.ContractVersion); n != 1 {
		t.Fatal("heartbeat not recorded")
	}
	if !e.uc.KnownRunner(ctxb(), e.runner.ID) || e.uc.KnownRunner(ctxb(), newID(t)) {
		t.Fatal("KnownRunner")
	}
	e.exec(`UPDATE provision_runner SET enabled = false WHERE id = $1`, e.runner.ID)
	resp, err := e.uc.Heartbeat(ctxb(), e.runner, &provisioncontract.HeartbeatRequest{ContractVersion: 1, Draining: true})
	if err != nil || resp.Enabled {
		t.Fatalf("heartbeat of a disabled runner: %+v %v", resp, err)
	}
	e.exec(`UPDATE provision_runner SET delete_time = now() WHERE id = $1`, e.runner.ID)
	if _, err := e.uc.Heartbeat(ctxb(), e.runner, &provisioncontract.HeartbeatRequest{}); !errors.Is(err, biz.ErrUnauthorized) {
		t.Fatalf("heartbeat of a deleted runner: %v", err)
	}
	// 选主锁可用。
	release, ok, err := NewLocker(e.d).TryLock(ctxb(), "provision:purge")
	if err != nil || !ok {
		t.Fatalf("TryLock: %v %v", ok, err)
	}
	if _, again, _ := NewLocker(e.d).TryLock(ctxb(), "provision:purge"); again {
		t.Fatal("lock taken twice")
	}
	release()
}

// 引擎角色的授权边界：它建不了运行、改不了配置、读不到别的域。
func TestIntegration_EngineGrants(t *testing.T) {
	e := newEnv(t)
	stack := e.newStack(e.account)
	for name, sql := range map[string]string{
		"insert run":       `INSERT INTO provision_run (id, stack_id, account_id, revision_id, kind, timeout_s) SELECT gen_random_uuid(), id, account_id, current_revision_id, 'check', 60 FROM provision_stack`,
		"update account":   `UPDATE provision_account SET paused = true`,
		"lock account row": `SELECT 1 FROM provision_account FOR UPDATE`,
		"update control":   `UPDATE provision_control SET paused = true`,
		"stack status":     `UPDATE provision_stack SET status = 'synced'`,
		"stack active run": `UPDATE provision_stack SET active_run_id = NULL`,
		"run stop flag":    `UPDATE provision_run SET stop_requested = true`,
		"delete version":   `DELETE FROM provision_state_version`,
		"update version":   `UPDATE provision_state_version SET final = true`,
		"delete pending":   `DELETE FROM provision_pending_state`,
		"insert restore":   `INSERT INTO provision_state_restore (id, stack_id, serial, sha256, reason, request_user) SELECT gen_random_uuid(), id, 1, repeat('0', 64), 'x', gen_random_uuid() FROM provision_stack`,
		"review restore":   `UPDATE provision_state_restore SET review_note = 'x'`,
		"delete restore":   `DELETE FROM provision_state_restore`,
		"runner token":     `UPDATE provision_runner SET token_hash = ''`,
		"update plan":      `UPDATE provision_plan SET status = 'void'`,
		"read permit":      `SELECT 1 FROM provision_destroy_permit`,
	} {
		_, err := e.d.Pool.Exec(ctxb(), sql)
		if err == nil || !strings.Contains(err.Error(), "permission denied") {
			t.Errorf("%s: err = %v, want permission denied", name, err)
		}
	}
	_ = stack
}
