package biz

import (
	"strings"
	"testing"
)

func TestTemplateTransition(t *testing.T) {
	t.Parallel()
	cases := []struct {
		cur, action string
		canary      bool
		want        string
		wantErr     bool
	}{
		{TemplateDraft, templateActionPublish, true, TemplateCanary, false},
		{TemplateDraft, templateActionPublish, false, TemplateReleased, false},
		{TemplateCanary, templateActionPublish, false, TemplateReleased, false},
		{TemplateCanary, templateActionPublish, true, TemplateCanary, false},
		{TemplateReleased, templateActionPublish, false, "", true},
		{TemplateReleased, templateActionPublish, true, "", true},
		{TemplateWithdrawn, templateActionPublish, false, "", true},
		{TemplateCanary, templateActionWithdraw, false, TemplateWithdrawn, false},
		{TemplateReleased, templateActionWithdraw, false, TemplateWithdrawn, false},
		{TemplateDraft, templateActionWithdraw, false, "", true},
		{TemplateWithdrawn, templateActionWithdraw, false, "", true},
	}
	for _, c := range cases {
		got, err := templateTransition(c.cur, c.action, c.canary)
		if (err != nil) != c.wantErr || got != c.want {
			t.Errorf("templateTransition(%s, %s, %v) = (%q, %v), want (%q, err=%v)", c.cur, c.action, c.canary, got, err, c.want, c.wantErr)
		}
	}
}

func TestDiffLines(t *testing.T) {
	t.Parallel()
	lines, added, removed := DiffLines("a\nb\nc\n", "a\nx\nc\nd")
	if added != 2 || removed != 1 {
		t.Fatalf("added/removed = %d/%d, want 2/1", added, removed)
	}
	var ops []string
	for _, l := range lines {
		ops = append(ops, l.Op+l.Text)
	}
	if got := strings.Join(ops, ","); got != " a,-b,+x, c,+d" {
		t.Fatalf("diff = %q", got)
	}
	if l, a, r := DiffLines("", ""); len(l) != 0 || a != 0 || r != 0 {
		t.Fatalf("empty diff = %v %d %d", l, a, r)
	}
	// 超过上限：只比较前 maxDiffLines 行，末尾追加截断说明。
	big := strings.Repeat("x\n", maxDiffLines+5)
	l, a, r := DiffLines(big, big+"y\n")
	if a != 0 || r != 0 || len(l) != maxDiffLines+1 || l[len(l)-1].Op != "!" {
		t.Fatalf("truncated diff: len=%d added=%d removed=%d last=%+v", len(l), a, r, l[len(l)-1])
	}
}

func TestSameImage(t *testing.T) {
	t.Parallel()
	cases := []struct {
		a, b string
		want bool
	}{
		{"reg/app:v1@sha256:abc", "reg/app:other@sha256:abc", true},
		{"reg/app:v1@sha256:abc", "reg/app:v1@sha256:def", false},
		{"reg/app:v1", "reg/app:v1", true},
		{"docker.io/library/nginx:1.25", "nginx:1.25", true},
		{"nginx", "nginx:latest", true},
		{"reg/app:v1", "reg/app:v2", false},
		{"reg/app:v1", "", false},
	}
	for _, c := range cases {
		if got := SameImage(c.a, c.b); got != c.want {
			t.Errorf("SameImage(%q, %q) = %v, want %v", c.a, c.b, got, c.want)
		}
	}
}

func TestParseTemplateRef(t *testing.T) {
	t.Parallel()
	cases := []struct {
		ref     string
		key     string
		version int32
		ok      bool
	}{
		{"go", "go", -1, true},
		{"go@0", "go", 0, true},
		{"java-maven@12", "java-maven", 12, true},
		{"Go@1", "", 0, false},
		{"go@x", "", 0, false},
		{"go@-1", "", 0, false},
		{"", "", 0, false},
	}
	for _, c := range cases {
		key, ver, ok := ParseTemplateRef(c.ref)
		if key != c.key || ver != c.version || ok != c.ok {
			t.Errorf("ParseTemplateRef(%q) = (%q, %d, %v), want (%q, %d, %v)", c.ref, key, ver, ok, c.key, c.version, c.ok)
		}
	}
	if !templateUpgradeAvailable("go@1", map[string]*TemplateVersion{"go": {Version: 2}}) || templateUpgradeAvailable("go@2", map[string]*TemplateVersion{"go": {Version: 2}}) {
		t.Fatal("templateUpgradeAvailable mismatch")
	}
}

func TestBuiltinTemplatesLint(t *testing.T) {
	t.Parallel()
	for _, tpl := range Templates() {
		if err := lintTemplate(tpl.Params, tpl.yaml); err != nil {
			t.Errorf("builtin template %s: %v", tpl.Key, err)
		}
	}
}

func TestSplitYAMLAndParseExplanation(t *testing.T) {
	t.Parallel()
	y, notes := splitYAML("说明在前\n```yaml\nversion: 1\n```\n后记")
	if y != "version: 1" || !strings.Contains(notes, "说明在前") || !strings.Contains(notes, "后记") {
		t.Fatalf("splitYAML = %q / %q", y, notes)
	}
	if y, _ := splitYAML("version: 1"); y != "version: 1" {
		t.Fatalf("splitYAML plain = %q", y)
	}
	e := parseExplanation(`前言 {"conclusion":"测试失败","category":"user","causes":["断言不过"],"fixes":["修用例"," "]} 后记`, "infra")
	if e.Conclusion != "测试失败" || e.Category != "user" || len(e.Causes) != 1 || len(e.Fixes) != 1 {
		t.Fatalf("parseExplanation = %+v", e)
	}
	if e := parseExplanation("not json", "infra"); e.Category != "infra" || e.Conclusion != "not json" {
		t.Fatalf("parseExplanation fallback = %+v", e)
	}
}
