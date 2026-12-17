package provisioncontract

import (
	"encoding/json"
	"errors"
	"slices"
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

func TestMoveAction(t *testing.T) {
	if !ValidAction(ActionMove) || ActionDestroys(ActionMove) {
		t.Fatal("move is a supported action that destroys nothing")
	}
	cs := &ChangeSet{Resources: []ResourceChange{
		{Address: "b", Action: ActionMove, PreviousAddress: "a"},
		{Address: "d", Action: ActionUpdate, PreviousAddress: "c"},
	}}
	if err := cs.Normalize(); err != nil {
		t.Fatal(err)
	}
	if c := cs.Counts(); c.Total() != 1 || c.Update != 1 {
		t.Fatalf("a pure move changes nothing in the cloud, got %+v", c)
	}
	if cs.Empty() {
		t.Fatal("a plan that only moves addresses still has something to apply")
	}
	for name, r := range map[string]ResourceChange{
		"move without previous address": {Address: "b", Action: ActionMove},
		"moved onto itself":             {Address: "b", Action: ActionMove, PreviousAddress: "b"},
		"created with previous address": {Address: "b", Action: ActionCreate, PreviousAddress: "a"},
	} {
		if err := (&ChangeSet{Resources: []ResourceChange{r}}).Normalize(); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestCheckStateDeltaWithMoves(t *testing.T) {
	plan := &ChangeSet{Resources: []ResourceChange{
		{Address: "b", Action: ActionMove, PreviousAddress: "a"},
		{Address: "d", Action: ActionUpdate, PreviousAddress: "c"},
		{Address: "f", Action: ActionDelete, PreviousAddress: "e"},
	}}
	base := []string{"a", "c", "e", "keep"}
	for name, next := range map[string][]string{
		"final":          {"b", "d", "keep"},
		"nothing yet":    base,
		"moved, not yet": {"b", "d", "f", "keep"},
	} {
		if err := CheckStateDelta(RunApply, base, next, plan); err != nil {
			t.Errorf("%s: unexpected error %v", name, err)
		}
	}
	for name, next := range map[string][]string{
		"unrelated resource vanished": {"b", "d"},
		"stranger appeared":           {"b", "d", "keep", "stranger"},
	} {
		if err := CheckStateDelta(RunApply, base, next, plan); !errors.Is(err, ErrStateDelta) {
			t.Errorf("%s: expected ErrStateDelta, got %v", name, err)
		}
	}
	// 状态跟随实际不带变更集：改地址不被放行。
	if err := CheckStateDelta(RunSync, base, []string{"b", "c", "e", "keep"}, plan); !errors.Is(err, ErrStateDelta) {
		t.Errorf("sync must not move addresses, got %v", err)
	}
}

func TestWaiverNormalize(t *testing.T) {
	ok := Waiver{Address: "alicloud_instance.web", Attributes: []string{"tags", "description", "tags"}}
	if err := ok.Normalize(); err != nil || !slices.Equal(ok.Attributes, []string{"description", "tags"}) {
		t.Fatalf("Normalize() = %v, %v", ok.Attributes, err)
	}
	for name, w := range map[string]Waiver{
		"module resource":   {Address: "module.a.x.y", Attributes: []string{"a"}},
		"instance index":    {Address: "x.y[0]", Attributes: []string{"a"}},
		"injection in name": {Address: "x.y\" {}", Attributes: []string{"a"}},
		"no attributes":     {Address: "x.y"},
		"nested attribute":  {Address: "x.y", Attributes: []string{"a.b"}},
		"attr injection":    {Address: "x.y", Attributes: []string{"a]\n}"}},
		"uppercase type":    {Address: "X.y", Attributes: []string{"a"}},
	} {
		if err := w.Normalize(); err == nil {
			t.Errorf("%s: Normalize() accepted %+v", name, w)
		}
	}
	if _, err := NormalizeWaivers([]Waiver{{Address: "x.y", Attributes: []string{"a"}}, {Address: "x.y", Attributes: []string{"b"}}}); err == nil {
		t.Error("duplicate address accepted")
	}
	ws, err := NormalizeWaivers([]Waiver{{Address: "x.z", Attributes: []string{"b"}}, {Address: "x.a", Attributes: []string{"a"}}})
	if err != nil || ws[0].Address != "x.a" {
		t.Fatalf("NormalizeWaivers() = %+v, %v", ws, err)
	}
}

func TestWaiverAddress(t *testing.T) {
	for in, want := range map[string]string{
		"x.y": "x.y", "x.y[0]": "x.y", `x.y["k"]`: "x.y", "module.m.x.y": "", "data.x.y": "", "x": "",
	} {
		got, ok := WaiverAddress(in)
		if got != want || ok != (want != "") {
			t.Errorf("WaiverAddress(%q) = %q, %v; want %q", in, got, ok, want)
		}
	}
}

func TestChangedAttributesAndApplyWaivers(t *testing.T) {
	before := json.RawMessage(`{"a":1,"b":{"x":1,"y":2},"c":"same","gone":true}`)
	after := json.RawMessage(`{"a":2,"b":{"y":2,"x":1},"c":"same","new":1}`)
	if got := ChangedAttributes(before, after); !slices.Equal(got, []string{"a", "gone", "new"}) {
		t.Fatalf("ChangedAttributes() = %v", got)
	}
	big := ChangedAttributes(json.RawMessage(`{"n":10000000000000000000001}`), json.RawMessage(`{"n": 10000000000000000000002}`))
	if !slices.Equal(big, []string{"n"}) {
		t.Fatalf("ChangedAttributes(big numbers) = %v", big)
	}
	if got := ChangedAttributes(before, nil); got != nil {
		t.Fatalf("ChangedAttributes(deleted) = %v, want nil", got)
	}
	drift := &ChangeSet{Resources: []ResourceChange{
		{Address: "x.a", Action: ActionUpdate, Before: json.RawMessage(`{"tags":1,"size":1}`), After: json.RawMessage(`{"tags":2,"size":1}`)},
		{Address: "x.b[0]", Action: ActionUpdate, Before: json.RawMessage(`{"tags":1,"size":1}`), After: json.RawMessage(`{"tags":2,"size":2}`)},
		{Address: "x.c", Action: ActionDelete, Before: json.RawMessage(`{"tags":1}`)},
		{Address: "module.m.x.a", Action: ActionUpdate, Before: json.RawMessage(`{"tags":1}`), After: json.RawMessage(`{"tags":2}`)},
	}}
	waivers := []Waiver{
		{Address: "x.a", Attributes: []string{"tags"}},
		{Address: "x.b", Attributes: []string{"tags"}},
		{Address: "x.c", Attributes: []string{"tags"}},
	}
	got := ApplyWaivers(drift, waivers)
	var addrs []string
	for _, rc := range got.Resources {
		addrs = append(addrs, rc.Address)
	}
	// x.a 只动了已豁免的属性：去掉；x.b 还动了别的属性、x.c 被删除、模块里的资源不支持豁免：都保留。
	if !slices.Equal(addrs, []string{"x.b[0]", "x.c", "module.m.x.a"}) {
		t.Fatalf("ApplyWaivers() kept %v", addrs)
	}
	if len(drift.Resources) != 4 {
		t.Fatal("ApplyWaivers() modified its input")
	}
	if ApplyWaivers(drift, nil) != drift {
		t.Fatal("ApplyWaivers() without waivers must return the input")
	}
}

func TestNormalizeAuditIdentities(t *testing.T) {
	ids, err := NormalizeAuditIdentities([]AuditIdentity{{Match: IdentityName, Value: " backup-bot ", Note: "备份"}})
	if err != nil || ids[0].Value != "backup-bot" {
		t.Fatalf("NormalizeAuditIdentities() = %+v, %v", ids, err)
	}
	for name, in := range map[string][]AuditIdentity{
		"bad match": {{Match: "x", Value: "v"}},
		"empty":     {{Match: IdentityName, Value: " "}},
		"duplicate": {{Match: IdentityName, Value: "a"}, {Match: IdentityName, Value: "a"}},
	} {
		if _, err := NormalizeAuditIdentities(in); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
