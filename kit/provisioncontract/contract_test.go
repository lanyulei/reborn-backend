package provisioncontract

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestChangeSetNormalizeAndDigestAreStable(t *testing.T) {
	a := &ChangeSet{Resources: []ResourceChange{
		{Address: "b.y", Type: "b", Action: ActionUpdate, Before: json.RawMessage(`{"z":1,"a":{"k":2, "c":3}}`), After: json.RawMessage(`{"a":{"c":3,"k":2},"z":10000000000000000000001}`)},
		{Address: "a.x", Type: "a", Action: ActionCreate, ReplacePaths: []string{"q", "p"}},
	}}
	b := &ChangeSet{Resources: []ResourceChange{
		{Address: "a.x", Type: "a", Action: ActionCreate, ReplacePaths: []string{"p", "q"}},
		{Address: "b.y", Type: "b", Action: ActionUpdate, Before: json.RawMessage(` {"a":{"c":3,"k":2},"z":1} `), After: json.RawMessage(`{"z":10000000000000000000001,"a":{"k":2,"c":3}}`)},
	}}
	for _, cs := range []*ChangeSet{a, b} {
		if err := cs.Normalize(); err != nil {
			t.Fatal(err)
		}
	}
	da, _ := a.Digest()
	db, _ := b.Digest()
	if da != db || da == "" {
		t.Fatalf("digests differ: %s vs %s", da, db)
	}
	if got := string(a.Resources[1].After); got != `{"a":{"c":3,"k":2},"z":10000000000000000000001}` {
		t.Fatalf("large number or key order not preserved: %s", got)
	}
	b.Resources[0].Action = ActionReplace
	if dc, _ := b.Digest(); dc == da {
		t.Fatal("digest must change with action")
	}
}

func TestChangeSetNormalizeRejects(t *testing.T) {
	cases := map[string]*ChangeSet{
		"bad action": {Resources: []ResourceChange{{Address: "a.x", Action: "noop"}}},
		"empty addr": {Resources: []ResourceChange{{Action: ActionCreate}}},
		"duplicate":  {Resources: []ResourceChange{{Address: "a.x", Action: ActionCreate}, {Address: "a.x", Action: ActionDelete}}},
		"bad json":   {Resources: []ResourceChange{{Address: "a.x", Action: ActionCreate, After: json.RawMessage(`{"a":`)}}},
		"trailing":   {Resources: []ResourceChange{{Address: "a.x", Action: ActionCreate, After: json.RawMessage(`{} {}`)}}},
	}
	for name, cs := range cases {
		if err := cs.Normalize(); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestCounts(t *testing.T) {
	cs := &ChangeSet{Resources: []ResourceChange{{Action: ActionCreate}, {Action: ActionReplace}, {Action: ActionDelete}, {Action: ActionUpdate}, {Action: ActionDelete}}}
	c := cs.Counts()
	if c != (Counts{Create: 1, Update: 1, Replace: 1, Delete: 2}) || c.Destroys() != 3 || c.Total() != 5 {
		t.Fatalf("unexpected counts %+v", c)
	}
	var nilSet *ChangeSet
	if !nilSet.Empty() || nilSet.Counts().Total() != 0 {
		t.Fatal("nil change set must be empty")
	}
}

func TestCheckStateDelta(t *testing.T) {
	plan := &ChangeSet{Resources: []ResourceChange{
		{Address: "new", Action: ActionCreate},
		{Address: "gone", Action: ActionDelete},
		{Address: "swap", Action: ActionReplace},
		{Address: "edit", Action: ActionUpdate},
	}}
	base := []string{"gone", "swap", "edit", "keep"}
	ok := []struct {
		name string
		kind string
		next []string
		cs   *ChangeSet
	}{
		{"apply final", RunApply, []string{"new", "swap", "edit", "keep"}, plan},
		{"apply nothing done yet", RunApply, base, plan},
		{"apply mid replace", RunApply, []string{"gone", "edit", "keep"}, plan},
		{"sync unchanged", RunSync, base, nil},
		{"sync resource deleted out of band", RunSync, []string{"edit", "keep"}, nil},
	}
	for _, c := range ok {
		if err := CheckStateDelta(c.kind, base, c.next, c.cs); err != nil {
			t.Errorf("%s: unexpected error %v", c.name, err)
		}
	}
	bad := []struct {
		name string
		kind string
		next []string
		cs   *ChangeSet
	}{
		{"apply drops unplanned resource", RunApply, []string{"new", "swap", "edit"}, plan},
		{"apply drops updated resource", RunApply, []string{"new", "swap", "keep"}, plan},
		{"apply adds unplanned resource", RunApply, append([]string{"stranger"}, base...), plan},
		{"apply with empty state", RunApply, nil, plan},
		{"apply without change set drops", RunApply, []string{"keep"}, nil},
		{"sync adds resource", RunSync, append([]string{"stranger"}, base...), nil},
		{"sync ignores change set", RunSync, append([]string{"new"}, base...), plan},
		{"plan writes state", RunPlan, base, plan},
		{"check writes state", RunCheck, base, nil},
	}
	for _, c := range bad {
		if err := CheckStateDelta(c.kind, base, c.next, c.cs); !errors.Is(err, ErrStateDelta) {
			t.Errorf("%s: expected ErrStateDelta, got %v", c.name, err)
		}
	}
}

func TestFilesDigest(t *testing.T) {
	a := FilesDigest(map[string]string{"main.tf": "x", "vars.tf": "y"})
	if a != FilesDigest(map[string]string{"vars.tf": "y", "main.tf": "x"}) {
		t.Fatal("digest must not depend on map order")
	}
	// 路径与内容的边界不同，摘要必须不同
	if FilesDigest(map[string]string{"ab": "c"}) == FilesDigest(map[string]string{"a": "bc"}) {
		t.Fatal("digest must be unambiguous")
	}
	if a == FilesDigest(map[string]string{"main.tf": "x"}) {
		t.Fatal("digest must cover all files")
	}
}

func TestRunnerToken(t *testing.T) {
	id := "0193f0a0-0000-7000-8000-000000000001"
	token, hash, err := NewRunnerToken(id)
	if err != nil {
		t.Fatal(err)
	}
	gotID, secret, ok := ParseRunnerToken(token)
	if !ok || gotID != id || !RunnerSecretMatches(secret, hash) || RunnerSecretMatches(secret+"x", hash) {
		t.Fatalf("token round trip failed: %v %s", ok, gotID)
	}
}

func TestStatusHelpers(t *testing.T) {
	if !StackAllowsPlan(StackEmpty) || StackAllowsPlan(StackDrifted) || StackAllowsPlan(StackNeedsCheck) || StackAllowsPlan(StackDestroyed) {
		t.Fatal("StackAllowsPlan")
	}
	if !RunWritesCloud(RunApply) || RunWritesCloud(RunSync) || RunWritesCloud(RunPlan) || RunWritesCloud(RunCheck) {
		t.Fatal("only apply may write cloud")
	}
	if RunWritesState(RunPlan) || RunWritesState(RunCheck) || !RunWritesState(RunSync) || !RunWritesState(RunApply) {
		t.Fatal("RunWritesState")
	}
	if RunTerminal(RunQueued) || RunTerminal(RunRunning) || !RunTerminal(RunUnknown) {
		t.Fatal("RunTerminal")
	}
	if !PlanOpen(PlanApproved) || PlanOpen(PlanBlocked) || PlanOpen(PlanApplied) {
		t.Fatal("PlanOpen")
	}
}

func TestOutputDigestIgnoresFormatting(t *testing.T) {
	a, err := OutputDigest(json.RawMessage(`{"b": [1, 2], "a": "x"}`))
	if err != nil {
		t.Fatal(err)
	}
	b, err := OutputDigest(json.RawMessage(`{"a":"x","b":[1,2]}`))
	if err != nil {
		t.Fatal(err)
	}
	if a != b || len(a) != 64 {
		t.Fatalf("digests differ: %s vs %s", a, b)
	}
	if c, _ := OutputDigest(json.RawMessage(`{"a":"y","b":[1,2]}`)); c == a {
		t.Fatal("digest must change with the value")
	}
	for _, bad := range []string{"", "  ", "{"} {
		if _, err := OutputDigest(json.RawMessage(bad)); err == nil {
			t.Fatalf("OutputDigest(%q) must fail", bad)
		}
	}
}

func TestWriteSTSValidate(t *testing.T) {
	t.Parallel()
	ok := []WriteSTS{
		{Kind: STSAliyun, RoleARN: "acs:ram::1234567890123456:role/reborn-provision", MaxDurationSeconds: 3600},
		{Kind: STSTencent, RoleARN: "qcs::cam::uin/100000000001:roleName/reborn-provision", MaxDurationSeconds: 43200, Region: "ap-guangzhou"},
	}
	for _, c := range ok {
		if err := c.Validate(); err != nil {
			t.Errorf("%+v: unexpected error %v", c, err)
		}
	}
	bad := []WriteSTS{
		{},
		{Kind: "aws", RoleARN: "arn:aws:iam::1:role/x", MaxDurationSeconds: 3600},
		{Kind: STSAliyun, RoleARN: "qcs::cam::uin/1:roleName/x", MaxDurationSeconds: 3600},
		{Kind: STSAliyun, RoleARN: "acs:ram::1:role/x", MaxDurationSeconds: 3600, Region: "cn-hangzhou"},
		{Kind: STSAliyun, RoleARN: "acs:ram::1:role/x y", MaxDurationSeconds: 3600},
		{Kind: STSAliyun, RoleARN: "acs:ram::1:role/x", MaxDurationSeconds: 899},
		{Kind: STSAliyun, RoleARN: "acs:ram::1:role/x", MaxDurationSeconds: 43201},
		{Kind: STSTencent, RoleARN: "qcs::cam::uin/1:roleName/x", MaxDurationSeconds: 3600},
		{Kind: STSTencent, RoleARN: "qcs::cam::uin/1:roleName/x", MaxDurationSeconds: 3600, Region: "AP_GZ"},
	}
	for _, c := range bad {
		if err := c.Validate(); !errors.Is(err, ErrSTSInvalid) {
			t.Errorf("%+v: want ErrSTSInvalid, got %v", c, err)
		}
	}
	var c WriteSTS
	c.Normalize()
	if c.MaxDurationSeconds != STSDefaultMaxDurationSeconds {
		t.Fatalf("Normalize: got %d", c.MaxDurationSeconds)
	}
}

func TestSTSDuration(t *testing.T) {
	t.Parallel()
	cases := []struct {
		need   int64
		limit  int32
		want   int32
		wantOK bool
	}{
		{60, 3600, 900, true},      // 短运行抬到云接受的下限
		{900, 900, 900, true},      // 恰好等于上限
		{7500, 7500, 7500, true},   // 2 小时 + 5 分钟收尾
		{7501, 7500, 0, false},     // 超过角色的最大会话时长：不签发
		{1 << 40, 43200, 0, false}, // 不溢出
		{-5, 3600, 900, true},
	}
	for _, c := range cases {
		got, ok := STSDuration(c.need, c.limit)
		if got != c.want || ok != c.wantOK {
			t.Errorf("STSDuration(%d, %d) = %d, %v; want %d, %v", c.need, c.limit, got, ok, c.want, c.wantOK)
		}
	}
	if _, ok := STSEnvNames("aws"); ok {
		t.Fatal("unknown kind must not resolve")
	}
	for _, kind := range []string{STSAliyun, STSTencent} {
		n, ok := STSEnvNames(kind)
		if !ok || n.KeyID == "" || n.Secret == "" || n.Token == "" || n.KeyID == n.Secret || n.Secret == n.Token {
			t.Errorf("%s: bad env names %+v", kind, n)
		}
	}
	if got := STSSessionName("0198c0de-0000-7000-8000-000000000001"); len(got) > 64 || got != "reborn-0198c0de-0000-7000-8000-000000000001" {
		t.Fatalf("session name %q", got)
	}
}
