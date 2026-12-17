package biz

import (
	"errors"
	"slices"
	"testing"
	"time"

	notifyevents "github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

func TestNewConfig(t *testing.T) {
	def, err := NewConfig(Config{})
	if err != nil {
		t.Fatalf("NewConfig(zero) error = %v", err)
	}
	if def.PlanTTL != 24*time.Hour || def.PermitTTL != 24*time.Hour || def.Cooling != 30*time.Minute || def.RunTimeout != 2*time.Hour ||
		def.BlastCount != 5 || def.BlastPercent != 30 || def.WarnResources != 200 || def.MaxResources != 500 ||
		len(def.ProtectedTypes) == 0 || len(def.DeletionGuardAttrs) == 0 {
		t.Fatalf("defaults = %+v", def)
	}
	in := []string{"x_db"}
	got, err := NewConfig(Config{PlanTTL: time.Hour, Cooling: 10 * time.Minute, BlastCount: 9, ProtectedTypes: in})
	if err != nil || got.PlanTTL != time.Hour || got.Cooling != 10*time.Minute || got.BlastCount != 9 || got.PermitTTL != def.PermitTTL {
		t.Fatalf("NewConfig(override) = %+v, %v", got, err)
	}
	in[0] = "mutated"
	if got.ProtectedTypes[0] != "x_db" {
		t.Fatal("NewConfig must clone its slices")
	}
	for name, bad := range map[string]Config{
		"plan_ttl too short":     {PlanTTL: time.Minute},
		"plan_ttl too long":      {PlanTTL: 8 * 24 * time.Hour},
		"permit_ttl too long":    {PermitTTL: 8 * 24 * time.Hour},
		"cooling >= plan_ttl":    {PlanTTL: time.Hour, Cooling: time.Hour},
		"negative cooling":       {Cooling: -time.Second},
		"run_timeout too short":  {RunTimeout: time.Second},
		"run_timeout too long":   {RunTimeout: 25 * time.Hour},
		"blast_percent > 100":    {BlastPercent: 101},
		"negative blast_count":   {BlastCount: -1},
		"max below warn":         {WarnResources: 100, MaxResources: 50},
		"bad protected type":     {ProtectedTypes: []string{"Not A Type"}},
		"bad deletion guard key": {DeletionGuardAttrs: []string{"a.b"}},
	} {
		if _, err := NewConfig(bad); err == nil {
			t.Errorf("%s: NewConfig() = nil error", name)
		}
	}
}

func TestConfigProtectedSet(t *testing.T) {
	c := Config{ProtectedTypes: []string{"x_db"}}
	set := c.protectedSet([]string{"x_bucket", "x_db"})
	if _, ok := set["x_db"]; !ok || len(set) != 2 {
		t.Fatalf("protectedSet = %v", set)
	}
}

func TestNormalizeAccount(t *testing.T) {
	env := map[string]string{"X_ACCESS_KEY": "k"}
	good := func() AccountInput {
		return AccountInput{Name: " prod ", Provider: "alicloud", ReadEnv: env, WriteEnv: env, PauseReason: "stale"}
	}
	in := good()
	if err := normalizeAccount(&in, true); err != nil {
		t.Fatalf("normalizeAccount() error = %v", err)
	}
	if in.Name != "prod" || in.MaxConcurrency != defaultMaxConcurrency || in.PauseReason != "" {
		t.Fatalf("normalized = %+v", in)
	}
	cases := map[string]struct {
		edit   func(in *AccountInput)
		create bool
		ok     bool
	}{
		"blank name":                       {func(in *AccountInput) { in.Name = "  " }, true, false},
		"bad provider":                     {func(in *AccountInput) { in.Provider = "Ali Cloud" }, true, false},
		"concurrency too high":             {func(in *AccountInput) { in.MaxConcurrency = maxMaxConcurrency + 1 }, true, false},
		"create without write credentials": {func(in *AccountInput) { in.WriteEnv = nil }, true, false},
		"create without read credentials":  {func(in *AccountInput) { in.ReadEnv = nil }, true, false},
		"update may keep both credentials": {func(in *AccountInput) { in.ReadEnv, in.WriteEnv = nil, nil }, false, true},
		"bad env name":                     {func(in *AccountInput) { in.ReadEnv = map[string]string{"bad name": "v"} }, true, false},
		"env name injection":               {func(in *AccountInput) { in.WriteEnv = map[string]string{"A=B": "v"} }, true, false},
		"executor switch TF_":              {func(in *AccountInput) { in.ReadEnv = map[string]string{"TF_CLI_ARGS": "-auto-approve"} }, true, false},
		"executor switch TOFU_":            {func(in *AccountInput) { in.WriteEnv = map[string]string{"TOFU_X": "v"} }, true, false},
		"reserved PATH":                    {func(in *AccountInput) { in.WriteEnv = map[string]string{"PATH": "/tmp"} }, true, false},
		"reserved HOME":                    {func(in *AccountInput) { in.ReadEnv = map[string]string{"HOME": "/tmp"} }, true, false},
		"reserved LD_":                     {func(in *AccountInput) { in.ReadEnv = map[string]string{"LD_PRELOAD": "x.so"} }, true, false},
		"reserved DOCKER_":                 {func(in *AccountInput) { in.WriteEnv = map[string]string{"DOCKER_HOST": "tcp://x"} }, true, false},
		"reserved name on update":          {func(in *AccountInput) { in.ReadEnv, in.WriteEnv = nil, map[string]string{"TF_VAR_x": "v"} }, false, false},
		"similar but allowed names": {func(in *AccountInput) {
			in.ReadEnv = map[string]string{"HOME_REGION": "a", "TFE_TOKEN": "b", "PATHS": "c"}
		}, true, true},
		"paused keeps its reason": {func(in *AccountInput) { in.Paused = true }, true, true},
	}
	for name, tc := range cases {
		in := good()
		tc.edit(&in)
		err := normalizeAccount(&in, tc.create)
		if tc.ok != (err == nil) || (err != nil && !errors.Is(err, ErrInvalid)) {
			t.Errorf("%s: normalizeAccount() = %v, want ok=%v", name, err, tc.ok)
		}
		if name == "paused keeps its reason" && in.PauseReason != "stale" {
			t.Errorf("pause reason dropped: %+v", in)
		}
	}
}

func TestNormalizePermit(t *testing.T) {
	c := DefaultConfig()
	good := func() PermitInput {
		return PermitInput{Addresses: []string{"x_db.b", "x_db.a"}, Reason: " retire ", BackupNote: " snap-1 "}
	}
	in := good()
	if err := normalizePermit(&in, c); err != nil {
		t.Fatalf("normalizePermit() error = %v", err)
	}
	if in.TTL != c.PermitTTL || in.Reason != "retire" || in.BackupNote != "snap-1" || !slices.Equal(in.Addresses, []string{"x_db.a", "x_db.b"}) {
		t.Fatalf("normalized = %+v", in)
	}
	many := make([]string, maxPermitTargets+1)
	cases := map[string]struct {
		edit func(in *PermitInput)
		ok   bool
	}{
		"whole stack":                {func(in *PermitInput) { in.WholeStack = true; in.Addresses = nil }, true},
		"no reason":                  {func(in *PermitInput) { in.Reason = " " }, false},
		"no backup note":             {func(in *PermitInput) { in.BackupNote = "" }, false},
		"ttl too short":              {func(in *PermitInput) { in.TTL = time.Second }, false},
		"ttl too long":               {func(in *PermitInput) { in.TTL = MaxPermitTTL + time.Second }, false},
		"whole stack with addresses": {func(in *PermitInput) { in.WholeStack = true }, false},
		"no addresses":               {func(in *PermitInput) { in.Addresses = nil }, false},
		"too many addresses":         {func(in *PermitInput) { in.Addresses = many }, false},
		"duplicate address":          {func(in *PermitInput) { in.Addresses = []string{"x_db.a", "x_db.a"} }, false},
	}
	for name, tc := range cases {
		in := good()
		tc.edit(&in)
		err := normalizePermit(&in, c)
		if tc.ok != (err == nil) || (err != nil && !errors.Is(err, ErrInvalid)) {
			t.Errorf("%s: normalizePermit() = %v, want ok=%v", name, err, tc.ok)
		}
	}
}

func TestCheckStackDelete(t *testing.T) {
	cases := map[string]struct {
		stack      Stack
		dependents int
		want       error
	}{
		"empty":                      {Stack{Status: pc.StackEmpty}, 0, nil},
		"destroyed":                  {Stack{Status: pc.StackDestroyed, StateSerial: 9}, 0, nil},
		"synced":                     {Stack{Status: pc.StackSynced, StateSerial: 3}, 0, ErrStackState},
		"empty status but has state": {Stack{Status: pc.StackEmpty, StateSerial: 1}, 0, ErrStackState},
		"needs_check":                {Stack{Status: pc.StackNeedsCheck}, 0, ErrStackState},
		"run in progress":            {Stack{Status: pc.StackEmpty, ActiveRunID: "r"}, 0, ErrStackBusy},
		"open plan":                  {Stack{Status: pc.StackEmpty, ActivePlanID: "p"}, 0, ErrStackBusy},
		"still referenced":           {Stack{Status: pc.StackDestroyed}, 2, ErrInUse},
	}
	for name, tc := range cases {
		err := checkStackDelete(&tc.stack, tc.dependents)
		if (tc.want == nil) != (err == nil) || (tc.want != nil && !errors.Is(err, tc.want)) {
			t.Errorf("%s: checkStackDelete() = %v, want %v", name, err, tc.want)
		}
	}
}

func TestStackPatchEmpty(t *testing.T) {
	if !(StackPatch{}).empty() {
		t.Error("zero patch must be empty")
	}
	if (StackPatch{CheckedNow: true}).empty() || (StackPatch{ActivePlan: ptr("")}).empty() {
		t.Error("non-zero patch reported empty")
	}
}

func TestRunTimeoutS(t *testing.T) {
	k := &Kernel{Deps: Deps{Config: Config{RunTimeout: 2 * time.Hour}}}
	if got := k.runTimeoutS(nil); got != 7200 {
		t.Fatalf("runTimeoutS(nil) = %d, want the platform default 7200", got)
	}
	if got := k.runTimeoutS(&TemplateVersion{}); got != 7200 {
		t.Fatalf("runTimeoutS(unset) = %d, want the platform default 7200", got)
	}
	if got := k.runTimeoutS(&TemplateVersion{RunTimeoutS: 600}); got != 600 {
		t.Fatalf("runTimeoutS(600) = %d, want the version's own 600", got)
	}
}

func TestScopeWritable(t *testing.T) {
	if v := (Scope{All: true}).writable(); v.Projects != nil {
		t.Fatalf("super admin writable() = %v, want unrestricted (nil)", v.Projects)
	}
	sc := Scope{Levels: map[string]int32{"view": 1, "dev": LevelWrite, "rel": LevelWriteProduction}}
	got := sc.writable().Projects
	slices.Sort(got)
	if !slices.Equal(got, []string{"dev", "rel"}) {
		t.Fatalf("writable() = %v, want only projects at develop level or above", got)
	}
	// 没有任何项目档位：空而非 nil（nil 表示不限）。
	if v := (Scope{}).writable(); v.Projects == nil || len(v.Projects) != 0 {
		t.Fatalf("writable() with no levels = %#v, want an empty non-nil list", v.Projects)
	}
}

func TestCheckProductionAccount(t *testing.T) {
	cases := []struct {
		name       string
		production bool
		acct       Account
		ok         bool
	}{
		{"non-production stack on a plain account", false, Account{}, true},
		{"production stack on a plain account", true, Account{Name: "a"}, false},
		{"production stack, account allowed for production", true, Account{AllowProduction: true}, true},
		{"production stack, fenceable write credentials", true, Account{WriteFenceable: true}, true},
	}
	for _, tc := range cases {
		err := checkProductionAccount(tc.production, &tc.acct)
		if (err == nil) != tc.ok {
			t.Errorf("%s: checkProductionAccount() = %v, want ok=%v", tc.name, err, tc.ok)
		}
		if err != nil && !kerrIs(err, ErrInvalid) {
			t.Errorf("%s: want ErrInvalid, got %v", tc.name, err)
		}
	}
}

func TestCheckRestoreTarget(t *testing.T) {
	s := &Stack{Status: pc.StackSynced, StateSerial: 5}
	for _, serial := range []int64{1, 4} {
		if err := checkRestoreTarget(s, serial); err != nil {
			t.Errorf("serial %d: unexpected error %v", serial, err)
		}
	}
	for _, serial := range []int64{-1, 0, 5, 6} {
		if err := checkRestoreTarget(s, serial); !kerrIs(err, ErrInvalid) {
			t.Errorf("serial %d: error = %v, want invalid", serial, err)
		}
	}
	if err := checkRestoreTarget(&Stack{Status: pc.StackDestroyed, StateSerial: 5}, 1); !kerrIs(err, ErrStackState) {
		t.Errorf("destroyed stack: error = %v", err)
	}
	if err := checkRestoreTarget(&Stack{Status: pc.StackEmpty}, 1); !kerrIs(err, ErrInvalid) {
		t.Errorf("stack without state: error = %v", err)
	}
}

func TestCheckRestoreApproval(t *testing.T) {
	stack := func(mut ...func(*Stack)) *Stack {
		s := &Stack{Name: "web", Status: pc.StackSynced, StateSerial: 5}
		for _, m := range mut {
			m(s)
		}
		return s
	}
	pending := &StateRestore{Status: pc.StateRestorePending, Serial: 2, RequestUser: "alice"}
	if err := checkRestoreApproval(stack(), pending, "bob", "web"); err != nil {
		t.Fatalf("unexpected error %v", err)
	}
	cases := []struct {
		name    string
		s       *Stack
		r       *StateRestore
		user    string
		confirm string
		want    error
	}{
		{"already approved", stack(), &StateRestore{Status: pc.StateRestoreApproved, Serial: 2, RequestUser: "alice"}, "bob", "web", ErrStateRestoreState},
		{"already restored", stack(), &StateRestore{Status: pc.StateRestoreRestored, Serial: 2, RequestUser: "alice"}, "bob", "web", ErrStateRestoreState},
		{"own request", stack(), pending, "alice", "web", ErrApprovalForbidden},
		{"wrong stack name", stack(), pending, "bob", "Web", ErrConfirmMismatch},
		{"run in progress", stack(func(s *Stack) { s.ActiveRunID = "run-1" }), pending, "bob", "web", ErrStackBusy},
		{"stack destroyed since", stack(func(s *Stack) { s.Status = pc.StackDestroyed }), pending, "bob", "web", ErrStackState},
	}
	for _, c := range cases {
		if err := checkRestoreApproval(c.s, c.r, c.user, c.confirm); !kerrIs(err, c.want) {
			t.Errorf("%s: error = %v, want %v", c.name, err, c.want)
		}
	}
}

func TestRestorePendingNotice(t *testing.T) {
	s := &Stack{ID: "stack-1", Name: "web", Env: "prod", Production: true, StateSerial: 7}
	n := restorePendingNotice("https://ops.example.test", s, &StateRestore{ID: "r-1", Serial: 3, Reason: "bad apply"}, []string{"u1"})
	p, ok := n.Payload.(notifyevents.ProvisionStateRestorePendingApproval)
	if !ok {
		t.Fatalf("payload = %T", n.Payload)
	}
	if p.Serial != 3 || p.CurrentSerial != 7 || p.Reason != "bad apply" || p.URL != "https://ops.example.test/provision/stack/stack-1" ||
		!p.Production || n.DedupKey != "provision:state_restore:r-1:pending" || len(n.Recipients) != 1 {
		t.Fatalf("notice = %+v payload = %+v", n, p)
	}
}

func TestConfigCheckSettings(t *testing.T) {
	def, err := NewConfig(Config{})
	if err != nil || def.CheckInterval != time.Hour || def.CheckOff || def.CheckMaxQueued != 20 || def.OrphanGrace != 30*time.Minute {
		t.Fatalf("defaults = %+v, %v", def, err)
	}
	off, err := NewConfig(Config{CheckOff: true})
	if err != nil || !off.CheckOff {
		t.Fatalf("check off = %+v, %v", off, err)
	}
	for name, c := range map[string]Config{
		"interval too short": {CheckInterval: time.Minute},
		"interval too long":  {CheckInterval: 31 * 24 * time.Hour},
		"queue cap too big":  {CheckMaxQueued: 1001},
		"grace too short":    {OrphanGrace: time.Second},
		"grace too long":     {OrphanGrace: 25 * time.Hour},
	} {
		if _, err := NewConfig(c); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// 平台创建、却不在状态里的资源算不算孤儿。
func TestOrphanCertainty(t *testing.T) {
	run := func(kind, status string) *Run { return &Run{Kind: kind, Status: status} }
	for _, c := range []struct {
		name         string
		run          *Run
		appliedLater bool
		stack        string
		want         string
	}{
		{"run succeeded: state is complete, the resource was replaced or removed", run(pc.RunApply, pc.RunSucceeded), false, pc.StackSynced, ""},
		{"run canceled before it started", run(pc.RunApply, pc.RunCanceled), false, pc.StackSynced, ""},
		{"not an apply run", run(pc.RunCheck, pc.RunFailed), false, pc.StackSynced, ""},
		{"failed run, nothing applied since", run(pc.RunApply, pc.RunFailed), false, pc.StackPartial, pc.CertaintyConfirmed},
		{"unknown run, nothing applied since", run(pc.RunApply, pc.RunUnknown), false, pc.StackNeedsCheck, pc.CertaintyConfirmed},
		{"failed run, applied again later", run(pc.RunApply, pc.RunFailed), true, pc.StackSynced, pc.CertaintySuspected},
		{"failed run, stack destroyed", run(pc.RunApply, pc.RunFailed), false, pc.StackDestroyed, pc.CertaintySuspected},
	} {
		if got := orphanCertainty(c.run, c.appliedLater, c.stack); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}

// 回滚计划：只有计划类运行可以带回滚标记、只在漂移待处理的栈上提交；派发时漂移待处理的栈只放行回滚计划。
func TestRevertRules(t *testing.T) {
	stack := func(status string) *Stack {
		return &Stack{ID: "s", TemplateID: "tpl", Status: status, StateSerial: 3, RecoveryEpoch: 1}
	}
	facts := func(kind, status string, revert bool) submitFacts {
		return submitFacts{Kind: kind, Revert: revert, Stack: stack(status), Epoch: 1, RevisionStackID: "s", VersionTemplateID: "tpl"}
	}
	if err := checkSubmit(facts(pc.RunPlan, pc.StackDrifted, true)); err != nil {
		t.Errorf("revert plan on a drifted stack: %v", err)
	}
	if err := checkSubmit(facts(pc.RunPlan, pc.StackDrifted, false)); !kerrIs(err, ErrStackState) {
		t.Errorf("ordinary plan on a drifted stack: %v, want ErrStackState", err)
	}
	if err := checkSubmit(facts(pc.RunPlan, pc.StackSynced, true)); !kerrIs(err, ErrStackState) {
		t.Errorf("revert plan on a synced stack: %v, want ErrStackState", err)
	}
	if err := checkSubmit(facts(pc.RunCheck, pc.StackDrifted, true)); !kerrIs(err, ErrInvalid) {
		t.Errorf("revert flag on a check run: %v, want ErrInvalid", err)
	}
}
