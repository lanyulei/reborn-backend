package biz_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
	"github.com/lanyulei/reborn/backend/provision/internal/biztest"
)

// 测试用的假密钥（形态随意，不是任何云上的真实密钥）。
const (
	longKeyID  = "test-long-key-id"
	longSecret = "test-long-secret-value"
	stsRole    = "acs:ram::1234567890123456:role/reborn-provision"
)

// fakeIssuer 按脚本应答的签发器：errs[i] 是第 i 次调用的错误，用完之后返回 cred。
type fakeIssuer struct {
	mu    sync.Mutex
	errs  []error
	cred  biz.TempCredential
	calls []biz.CredentialRequest
}

func (f *fakeIssuer) Issue(_ context.Context, req biz.CredentialRequest) (biz.TempCredential, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, req)
	if n := len(f.calls); n <= len(f.errs) {
		return biz.TempCredential{}, f.errs[n-1]
	}
	return f.cred, nil
}

func (f *fakeIssuer) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

// newSTSEnv 云账号配置了临时凭据签发（阿里云，角色最大会话时长 maxSeconds）的引擎；issuer 为 nil = 本实例不能签发。
func newSTSEnv(t *testing.T, issuer biz.CredentialIssuer, maxSeconds int32) *env {
	t.Helper()
	e := newEnv(t)
	e.uc = biz.NewRunnerUsecase(biz.RunnerDeps{
		Runners: e.store, Queue: e.store, Progress: e.store, Cipher: e.cipher, Issuer: issuer, Obs: e.obs, Logger: discardLogger(),
	})
	e.uc.WithOptions(biz.RunnerOptions{IssueBackoff: []time.Duration{time.Millisecond, time.Millisecond}})
	cfg, _ := json.Marshal(provisioncontract.WriteSTS{Kind: provisioncontract.STSAliyun, RoleARN: stsRole, MaxDurationSeconds: maxSeconds})
	e.store.AddAccount(biztest.AccountRow{ID: accountID, Account: biz.Account{
		MaxConcurrency: 3, WriteFenceable: true, WriteSTS: cfg,
		ReadEnv:  e.seal(`{"ALICLOUD_ACCESS_KEY":"read-id","ALICLOUD_SECRET_KEY":"read-secret"}`),
		WriteEnv: e.seal(fmt.Sprintf(`{"ALICLOUD_ACCESS_KEY":%q,"ALICLOUD_SECRET_KEY":%q,"ALICLOUD_SECURITY_TOKEN":"stale","ALICLOUD_REGION":"cn-hangzhou"}`, longKeyID, longSecret)),
	}})
	return e
}

func goodCred() biz.TempCredential {
	return biz.TempCredential{KeyID: "STS.temp-id", Secret: "temp-secret", Token: "temp-token"}
}

func (e *env) queueApply(n int) string {
	e.t.Helper()
	id := e.queue(n, provisioncontract.RunApply)
	e.addPlan(id, changeSet(addr("a"), provisioncontract.ActionCreate))
	return id
}

// 执行类运行拿到的是临时凭据：长期密钥不出现在任务的任何位置，到期时刻随领取落账。
func TestClaimIssuesTemporaryCredential(t *testing.T) {
	issuer := &fakeIssuer{cred: goodCred()}
	e := newSTSEnv(t, issuer, 7200)
	id := e.queueApply(1)
	started := e.store.Now()
	task := e.claim(id)

	want := map[string]string{
		"ALICLOUD_ACCESS_KEY": "STS.temp-id", "ALICLOUD_SECRET_KEY": "temp-secret", "ALICLOUD_SECURITY_TOKEN": "temp-token",
		"ALICLOUD_REGION": "cn-hangzhou",
	}
	if fmt.Sprint(task.Env) != fmt.Sprint(want) {
		t.Fatalf("env = %v, want %v", task.Env, want)
	}
	raw, _ := json.Marshal(task)
	if strings.Contains(string(raw), longKeyID) || strings.Contains(string(raw), longSecret) || strings.Contains(string(raw), "stale") {
		t.Fatal("the long-lived write key must never be handed to the node")
	}
	if issuer.count() != 1 {
		t.Fatalf("issuer calls = %d", issuer.count())
	}
	req := issuer.calls[0]
	// 有效期 = 时限 3600 + 收尾宽限 300。
	if req.KeyID != longKeyID || req.Secret != longSecret || req.DurationSeconds != 3900 || req.Config.RoleARN != stsRole ||
		req.SessionName != provisioncontract.STSSessionPrefix+id {
		t.Fatalf("request = %+v", req)
	}
	run := e.store.Run(id)
	if wantExp := started.Add((3900 + 120) * time.Second); !run.CredExpire.Equal(wantExp) {
		t.Fatalf("cred_expire = %v, want %v", run.CredExpire, wantExp)
	}
	if run.Status != provisioncontract.RunRunning || e.obs.Runs(biz.EventDispatched) != 1 {
		t.Fatalf("run = %s", run.Status)
	}
}

// 只读的运行不签发：用只读凭据，也不记到期时刻。
func TestClaimReadRunDoesNotIssue(t *testing.T) {
	issuer := &fakeIssuer{cred: goodCred()}
	e := newSTSEnv(t, issuer, 7200)
	id := e.queue(1, provisioncontract.RunPlan)
	task := e.claim(id)
	if task.Env["ALICLOUD_ACCESS_KEY"] != "read-id" || issuer.count() != 0 || !e.store.Run(id).CredExpire.IsZero() {
		t.Fatalf("env = %v, calls = %d", task.Env, issuer.count())
	}
}

// 节点失联：栈的围栏期覆盖到临时凭据到期为止（晚于运行的最迟结束时间）。
func TestSweepFencesUntilCredentialExpiry(t *testing.T) {
	e := newSTSEnv(t, &fakeIssuer{cred: goodCred()}, 7200)
	id := e.queueApply(1)
	started := e.store.Now()
	e.claim(id)
	e.store.Advance(61 * time.Second)
	if n, err := e.house.SweepLeases(ctx); err != nil || n != 1 {
		t.Fatalf("sweep = %d, %v", n, err)
	}
	stack := e.store.Stack(stackID)
	if want := started.Add((3900 + 120) * time.Second); !stack.FenceUntil.Equal(want) {
		t.Fatalf("fence_until = %v, want %v", stack.FenceUntil, want)
	}
}

// 暂时性错误重试，成功后照常下发。
func TestClaimRetriesTransientIssueError(t *testing.T) {
	issuer := &fakeIssuer{errs: []error{errors.New("timeout"), errors.New("HTTP 503")}, cred: goodCred()}
	e := newSTSEnv(t, issuer, 7200)
	id := e.queueApply(1)
	task := e.claim(id)
	if issuer.count() != 3 || task.Env["ALICLOUD_SECURITY_TOKEN"] != "temp-token" {
		t.Fatalf("calls = %d, env = %v", issuer.count(), task.Env)
	}
}

// 换不到凭据：运行置为失败（未改动云上资源），不下发、不退回长期密钥；栈锁释放，说明里不含密钥。
func TestClaimCredentialFailures(t *testing.T) {
	rejected := fmt.Errorf("%w: HTTP 403 NoPermission: key %s is not allowed, secret %s", biz.ErrCredentialRejected, longKeyID, longSecret)
	cases := []struct {
		name   string
		issuer *fakeIssuer
		calls  int
	}{
		{"rejected is not retried", &fakeIssuer{errs: []error{rejected}, cred: goodCred()}, 1},
		{"transient exhausted", &fakeIssuer{errs: []error{errors.New("a"), errors.New("b"), errors.New("c")}, cred: goodCred()}, 3},
		{"empty token", &fakeIssuer{cred: biz.TempCredential{KeyID: "a", Secret: "b"}}, 1},
		{"control characters", &fakeIssuer{cred: biz.TempCredential{KeyID: "a", Secret: "b\nX=1", Token: "c"}}, 1},
		{"oversized", &fakeIssuer{cred: biz.TempCredential{KeyID: "a", Secret: "b", Token: strings.Repeat("x", 8193)}}, 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newSTSEnv(t, c.issuer, 7200)
			id := e.queueApply(1)
			e.claimNone()
			run, stack := e.store.Run(id), e.store.Stack(stackID)
			if run.Status != provisioncontract.RunFailed || run.Outcome != provisioncontract.OutcomeError || run.Applied {
				t.Fatalf("run = %s / %s", run.Status, run.Outcome)
			}
			if !strings.HasPrefix(run.Error, "临时凭据签发失败") || strings.Contains(run.Error, longKeyID) || strings.Contains(run.Error, longSecret) {
				t.Fatalf("error = %q", run.Error)
			}
			if stack.LockRunID != "" {
				t.Fatal("stack lock must be released")
			}
			if c.issuer.count() != c.calls {
				t.Fatalf("issuer calls = %d, want %d", c.issuer.count(), c.calls)
			}
			if e.obs.Runs(biz.EventDispatchFailed) != 1 || e.obs.Runs(biz.EventDispatched) != 0 {
				t.Fatal("metrics")
			}
			// 失败的运行不会再被领到。
			e.claimNone()
			if c.issuer.count() != c.calls {
				t.Fatal("failed run must not be issued for again")
			}
		})
	}
}

// 本实例没有签发器：同样置为失败，绝不退回长期密钥。
func TestClaimWithoutIssuerFails(t *testing.T) {
	e := newSTSEnv(t, nil, 7200)
	id := e.queueApply(1)
	e.claimNone()
	if run := e.store.Run(id); run.Status != provisioncontract.RunFailed {
		t.Fatalf("run = %s", run.Status)
	}
}

// 签发失败时运行已被别处落账（撤销 / 清扫）：不覆盖。
func TestCredentialFailureDoesNotOverwriteSettledRun(t *testing.T) {
	e := newSTSEnv(t, nil, 7200)
	id := e.queueApply(1)
	issuer := &settlingIssuer{settle: func() {
		e.store.UpdateRun(id, func(r *biztest.RunRow) { r.Status = provisioncontract.RunUnknown; r.Error = "swept" })
	}}
	e.uc = biz.NewRunnerUsecase(biz.RunnerDeps{
		Runners: e.store, Queue: e.store, Progress: e.store, Cipher: e.cipher, Issuer: issuer, Obs: e.obs, Logger: discardLogger(),
	})
	e.claimNone()
	if run := e.store.Run(id); run.Status != provisioncontract.RunUnknown || run.Error != "swept" {
		t.Fatalf("run = %s %q", run.Status, run.Error)
	}
}

type settlingIssuer struct{ settle func() }

func (s *settlingIssuer) Issue(context.Context, biz.CredentialRequest) (biz.TempCredential, error) {
	s.settle()
	return biz.TempCredential{}, biz.ErrCredentialRejected
}

// 签发成功了、但签发期间运行已不归本节点（被撤销 / 清扫 / 别处落账）：不下发任务，也不改运行的现状。
func TestCredentialIssuedButLeaseLostIsNotDispatched(t *testing.T) {
	e := newSTSEnv(t, nil, 7200)
	id := e.queueApply(1)
	issuer := &reclaimingIssuer{cred: goodCred(), reclaim: func() {
		e.store.UpdateRun(id, func(r *biztest.RunRow) { r.Status = provisioncontract.RunUnknown; r.Error = "swept" })
	}}
	e.uc = biz.NewRunnerUsecase(biz.RunnerDeps{
		Runners: e.store, Queue: e.store, Progress: e.store, Cipher: e.cipher, Issuer: issuer, Obs: e.obs, Logger: discardLogger(),
	})
	e.claimNone()
	if run := e.store.Run(id); run.Status != provisioncontract.RunUnknown || run.Error != "swept" {
		t.Fatalf("run = %s %q, must be left as settled elsewhere", run.Status, run.Error)
	}
	if e.obs.Runs(biz.EventDispatched) != 0 {
		t.Fatal("a run whose lease was lost must not count as dispatched")
	}
}

type reclaimingIssuer struct {
	cred    biz.TempCredential
	reclaim func()
}

func (s *reclaimingIssuer) Issue(context.Context, biz.CredentialRequest) (biz.TempCredential, error) {
	s.reclaim()
	return s.cred, nil
}

// 组不出签发入参的在事务里就判为无法派发：不调云，不下发。
func TestClaimCredentialRequestFailures(t *testing.T) {
	cases := []struct {
		name  string
		max   int32
		setup func(e *env)
		want  string
	}{
		{"needs longer than the role allows", 3600, nil, "最大会话时长"},
		{"config unparsable", 7200, func(e *env) {
			e.store.AddAccount(biztest.AccountRow{ID: accountID, Account: biz.Account{
				MaxConcurrency: 3, WriteSTS: []byte(`{"kind":"aliyun","role_arn":"nope","max_duration_seconds":7200}`),
				WriteEnv: e.seal(`{"ALICLOUD_ACCESS_KEY":"a","ALICLOUD_SECRET_KEY":"b"}`),
			}})
		}, "签发配置"},
		{"write env lacks the key", 7200, func(e *env) {
			cfg, _ := json.Marshal(provisioncontract.WriteSTS{Kind: provisioncontract.STSAliyun, RoleARN: stsRole, MaxDurationSeconds: 7200})
			e.store.AddAccount(biztest.AccountRow{ID: accountID, Account: biz.Account{
				MaxConcurrency: 3, WriteSTS: cfg, WriteEnv: e.seal(`{"ALICLOUD_ACCESS_KEY":"a"}`),
			}})
		}, "访问密钥"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			issuer := &fakeIssuer{cred: goodCred()}
			e := newSTSEnv(t, issuer, c.max)
			if c.setup != nil {
				c.setup(e)
			}
			id := e.queueApply(1)
			e.claimNone()
			run := e.store.Run(id)
			if run.Status != provisioncontract.RunFailed || !strings.Contains(run.Error, c.want) || issuer.count() != 0 || !run.CredExpire.IsZero() {
				t.Fatalf("run = %s %q, calls = %d", run.Status, run.Error, issuer.count())
			}
		})
	}
}
