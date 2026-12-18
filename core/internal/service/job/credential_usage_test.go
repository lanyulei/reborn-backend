package service

import (
	"context"
	"slices"
	"testing"

	v1 "github.com/lanyulei/reborn/backend/core/api/job/v1"
	bizjob "github.com/lanyulei/reborn/backend/core/internal/biz/job"
	"github.com/lanyulei/reborn/backend/core/internal/testfake"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	jc "github.com/lanyulei/reborn/backend/kit/jobcontract"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

const (
	usageAlice = "018f3e1a-0000-7000-8000-0000000000a1" // 持有 roleOps
	usageBob   = "018f3e1a-0000-7000-8000-0000000000b2" // 持有 roleDev（不在范围内）
	usageRoot  = "018f3e1a-0000-7000-8000-0000000000c3" // 超级管理员
	usageNone  = "018f3e1a-0000-7000-8000-0000000000d4" // 没有任何角色
	roleOps    = "018f3e1a-1111-7000-8000-000000000001"
	roleDev    = "018f3e1a-1111-7000-8000-000000000002"
)

// usageHosts 目标主机来源的替身：恒解析出一台主机。
type usageHosts struct{}

func (usageHosts) Check(context.Context, string, jc.Target) error { return nil }

func (usageHosts) Resolve(context.Context, string, jc.Target, int) (bizjob.ResourceSet, error) {
	return bizjob.ResourceSet{Items: []bizjob.Resource{{ID: "018f3e1a-2222-7000-8000-000000000001", Name: "web-01", Address: "10.0.0.1"}}}, nil
}

func (usageHosts) ModelNames(context.Context, string, []string) (map[string]string, error) {
	return map[string]string{}, nil
}

type usageEnv struct {
	js    *testfake.JobStore
	creds *CredentialService
	exec  *bizjob.ExecutionUsecase
}

func newUsageEnv() usageEnv {
	js := testfake.NewJobStore()
	dir := &testfake.MonitorOrg{}
	runs := testfake.JobRuns{
		Admins:    map[string]bool{usageRoot: true},
		UserRoles: map[string][]string{usageAlice: {roleOps}, usageBob: {roleDev}},
	}
	exec := bizjob.NewExecutionUsecase(bizjob.ExecutionCoreDeps{
		Reader: js.Executions(), Logs: js.Executions(), Writer: js.Executions(), Templates: js.Templates(),
		Projects: js.Projects(), Credentials: js.Credentials(), Runners: js.Runners(),
		Targets: bizjob.NewTargetUsecase(usageHosts{}), Dir: dir,
		Ext: bizjob.ExecutionDeps{
			Txs: testfake.NewTxManager(), Policies: js.Policies(), Rules: js.RiskRules(), Scripts: js.Scripts(),
			Files: &testfake.JobFiles{}, Approvals: &testfake.JobApprovals{}, Sources: testfake.JobSources{}, Runs: runs,
		},
	})
	return usageEnv{
		js: js, exec: exec,
		creds: NewCredentialService(bizjob.NewCredentialUsecase(js.Credentials(), js.Credentials(), &testfake.JobSealer{}, dir)),
	}
}

func passwordSpec(name string, usage *v1.JobCredentialUsage) *v1.JobCredentialSpec {
	secret := "s3cret-password"
	return &v1.JobCredentialSpec{Name: name, Type: jc.CredentialSSHPassword, Username: "ops", Secret: &secret, Usage: usage}
}

// 凭据接口：不传 usage 与改动前一致（新建不限制、编辑不动已有范围）；传了以它为准（空 = 清除）。
func TestCredentialUsageAPI(t *testing.T) {
	t.Parallel()
	env := newUsageEnv()
	ctx := userCtx(usageRoot)

	created, err := env.creds.CreateJobCredential(ctx, &v1.CreateJobCredentialRequest{Spec: passwordSpec("plain", nil)})
	if err != nil || len(created.Credential.Spec.GetUsage().GetRoleIds()) != 0 {
		t.Fatalf("create without usage: %v, %+v; want unrestricted", err, created)
	}
	id, version := created.Credential.Id, created.Credential.Version

	// 配上范围（大写与重复被规整）。
	edit := &v1.JobCredentialSpec{
		Name: "plain", Type: jc.CredentialSSHPassword, Username: "ops",
		Usage: &v1.JobCredentialUsage{RoleIds: []string{"018F3E1A-1111-7000-8000-000000000001", roleOps}},
	}
	updated, err := env.creds.UpdateJobCredential(ctx, &v1.UpdateJobCredentialRequest{Id: id, Version: version, Spec: edit})
	if err != nil || !slices.Equal(updated.Credential.Spec.Usage.RoleIds, []string{roleOps}) {
		t.Fatalf("set usage: %v, %+v", err, updated)
	}
	version = updated.Credential.Version

	// 不认识这个字段的前端整体替换（不带 usage）：范围保留。
	legacy := &v1.JobCredentialSpec{Name: "renamed", Type: jc.CredentialSSHPassword, Username: "ops"}
	updated, err = env.creds.UpdateJobCredential(ctx, &v1.UpdateJobCredentialRequest{Id: id, Version: version, Spec: legacy})
	if err != nil || updated.Credential.Spec.Name != "renamed" || !slices.Equal(updated.Credential.Spec.Usage.RoleIds, []string{roleOps}) {
		t.Fatalf("update without usage must keep the scope: %v, %+v", err, updated)
	}
	version = updated.Credential.Version
	got, err := env.creds.GetJobCredential(ctx, &v1.GetJobCredentialRequest{Id: id})
	if err != nil || !slices.Equal(got.Credential.Spec.Usage.RoleIds, []string{roleOps}) {
		t.Fatalf("get: %v, %+v", err, got)
	}

	// 角色 ID 格式不对：400，范围不变。
	bad := &v1.JobCredentialSpec{
		Name: "renamed", Type: jc.CredentialSSHPassword, Username: "ops",
		Usage: &v1.JobCredentialUsage{RoleIds: []string{"not-a-uuid"}},
	}
	if _, err := env.creds.UpdateJobCredential(ctx, &v1.UpdateJobCredentialRequest{Id: id, Version: version, Spec: bad}); !kerrors.Is(err, bizjob.ErrCredentialInvalid) {
		t.Fatalf("bad role id: err = %v, want invalid", err)
	}

	// 传空的 usage = 清除限制。
	legacy.Usage = &v1.JobCredentialUsage{}
	updated, err = env.creds.UpdateJobCredential(ctx, &v1.UpdateJobCredentialRequest{Id: id, Version: version, Spec: legacy})
	if err != nil || len(updated.Credential.Spec.Usage.RoleIds) != 0 {
		t.Fatalf("clear usage: %v, %+v", err, updated)
	}

	// 新建时直接带范围。
	scoped, err := env.creds.CreateJobCredential(ctx, &v1.CreateJobCredentialRequest{
		Spec: passwordSpec("scoped", &v1.JobCredentialUsage{RoleIds: []string{roleOps, roleDev}}),
	})
	if err != nil || !slices.Equal(scoped.Credential.Spec.Usage.RoleIds, []string{roleOps, roleDev}) {
		t.Fatalf("create with usage: %v, %+v", err, scoped)
	}
}

func (e usageEnv) credential(t *testing.T, name string, roles ...string) string {
	t.Helper()
	var usage *v1.JobCredentialUsage
	if len(roles) > 0 {
		usage = &v1.JobCredentialUsage{RoleIds: roles}
	}
	out, err := e.creds.CreateJobCredential(userCtx(usageRoot), &v1.CreateJobCredentialRequest{Spec: passwordSpec(name, usage)})
	if err != nil {
		t.Fatalf("create credential %s: %v", name, err)
	}
	return out.Credential.Id
}

func (e usageEnv) adhoc(userID, credentialID string) error {
	_, err := e.exec.SubmitAdhoc(context.Background(), userID, bizjob.AdhocInput{
		Kind: jc.KindCommand, Adhoc: jc.Adhoc{Command: "uptime"}, CredentialID: credentialID,
		Target: jc.Target{ModelCode: "host", Mode: jc.TargetModeFilter},
	})
	return err
}

// 快速执行：凭据配了使用范围，范围外的提交人拿不到它；范围内的人与超管照常；没配范围的凭据谁都能用（现状）。
func TestSubmitAdhocCredentialUsage(t *testing.T) {
	t.Parallel()
	env := newUsageEnv()
	open, scoped := env.credential(t, "open"), env.credential(t, "scoped", roleOps)

	for _, user := range []string{usageAlice, usageBob, usageRoot, usageNone} {
		if err := env.adhoc(user, open); err != nil {
			t.Errorf("unrestricted credential, user %s: %v", user, err)
		}
	}
	for _, user := range []string{usageBob, usageNone} {
		if err := env.adhoc(user, scoped); !kerrors.Is(err, bizjob.ErrCredentialForbidden) {
			t.Errorf("scoped credential, user %s: err = %v, want forbidden", user, err)
		}
	}
	for _, user := range []string{usageAlice, usageRoot} {
		if err := env.adhoc(user, scoped); err != nil {
			t.Errorf("scoped credential, allowed user %s: %v", user, err)
		}
	}
}

// 按模板执行（手动 / 定时 / 触发器共用 Submit）：同一口径，按提交人（定时与触发器为负责人）判定。
func TestSubmitTemplateCredentialUsage(t *testing.T) {
	t.Parallel()
	env := newUsageEnv()
	ctx := context.Background()
	project := &bizjob.Project{ID: newTestID(t), Name: "p", RepoURL: "https://git.example.com/ops/playbooks.git", Ref: "main"}
	if err := env.js.Projects().Create(ctx, project, nil, usageRoot); err != nil {
		t.Fatal(err)
	}
	template := func(name, credentialID string) string {
		tpl := &bizjob.Template{
			ID: newTestID(t), Name: name, ProjectID: project.ID, Playbook: "site.yml", CredentialID: credentialID, Enabled: true,
			Target: jc.Target{ModelCode: "host", Mode: jc.TargetModeFilter},
		}
		if err := env.js.Templates().Create(ctx, tpl, usageRoot); err != nil {
			t.Fatal(err)
		}
		return tpl.ID
	}
	open, scoped := template("open", env.credential(t, "open")), template("scoped", env.credential(t, "scoped", roleOps))
	run := func(user, tpl string, trigger int32) error {
		_, err := env.exec.Submit(ctx, user, bizjob.SubmitInput{TemplateID: tpl, Trigger: trigger})
		return err
	}
	for _, trigger := range []int32{jc.TriggerManual, jc.TriggerSchedule} {
		if err := run(usageBob, open, trigger); err != nil {
			t.Errorf("trigger %d, unrestricted credential: %v", trigger, err)
		}
		if err := run(usageBob, scoped, trigger); !kerrors.Is(err, bizjob.ErrCredentialForbidden) {
			t.Errorf("trigger %d, scoped credential outside the scope: err = %v, want forbidden", trigger, err)
		}
		if err := run(usageAlice, scoped, trigger); err != nil {
			t.Errorf("trigger %d, scoped credential inside the scope: %v", trigger, err)
		}
		if err := run(usageRoot, scoped, trigger); err != nil {
			t.Errorf("trigger %d, scoped credential as admin: %v", trigger, err)
		}
	}
}

func newTestID(t *testing.T) string {
	t.Helper()
	id, err := idgen.NewID()
	if err != nil {
		t.Fatal(err)
	}
	return id
}
