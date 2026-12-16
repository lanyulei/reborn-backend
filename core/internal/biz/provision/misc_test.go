package biz

import (
	"errors"
	"slices"
	"testing"
	"time"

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
