package biz

import (
	"strings"
	"testing"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// TestParseMRCommand 评论命令的解析：只看首行、不区分大小写、参数限定字符集；其余一律不是命令。
func TestParseMRCommand(t *testing.T) {
	cases := []struct {
		body string
		cmd  string
		args string
		ok   bool
	}{
		{"/retest", cc.MRCommandRetest, "", true},
		{"  /ReTest  \r\n之后的内容不解析 /deploy prod", cc.MRCommandRetest, "", true},
		{"/cancel", cc.MRCommandCancel, "", true},
		{"/help", cc.MRCommandHelp, "", true},
		{"/deploy dev", cc.MRCommandDeploy, "dev", true},
		{"/DEPLOY Test-1 web.api", cc.MRCommandDeploy, "test-1 web.api", true},
		{"/deploy", "", "", false},
		{"/deploy dev web extra", "", "", false},
		{"/deploy dev;rm", "", "", false},
		{"/deploy ../prod", "", "", false},
		{"/retest now", "", "", false},
		{"/unknown", "", "", false},
		{"/etc/hosts 里要改", "", "", false},
		{"先说点别的\n/retest", "", "", false},
		{"retest", "", "", false},
		{"/", "", "", false},
		{"/deploy " + strings.Repeat("a", mrCommandLineMax), "", "", false},
		{"/retest\n" + strings.Repeat("x", mrCommandBodyMax), "", "", false},
	}
	for _, c := range cases {
		cmd, args, ok := parseMRCommand(c.body)
		if ok != c.ok || cmd != c.cmd || strings.Join(args, " ") != c.args {
			t.Errorf("parseMRCommand(%.30q) = (%q, %v, %v), want (%q, %q, %v)", c.body, cmd, args, ok, c.cmd, c.args, c.ok)
		}
	}
}

// TestMRCommandGate 执行前的准入判定：谁的命令会被执行、谁被拒绝（回复原因）、谁被忽略（不回复）。
func TestMRCommandGate(t *testing.T) {
	ok := mrCommandFacts{Cmd: cc.MRCommandRetest, HasApp: true, Mapped: true, Active: true}
	with := func(mut func(*mrCommandFacts)) mrCommandFacts {
		f := ok
		mut(&f)
		return f
	}
	cases := []struct {
		name  string
		facts mrCommandFacts
		want  string
	}{
		{"已绑定且可用的评论人", ok, cc.MRCommandAccepted},
		{"派生仓库里已绑定的人可以重跑", with(func(f *mrCommandFacts) { f.Fork = true }), cc.MRCommandAccepted},
		{"帮助不需要绑定账号", mrCommandFacts{Cmd: cc.MRCommandHelp, HasApp: true}, cc.MRCommandAccepted},
		{"平台自己的评论", with(func(f *mrCommandFacts) { f.Self = true }), cc.MRCommandIgnored},
		{"仓库没有绑定应用", with(func(f *mrCommandFacts) { f.HasApp = false }), cc.MRCommandIgnored},
		{"未绑定账号", with(func(f *mrCommandFacts) { f.Mapped, f.Active = false, false }), cc.MRCommandRejected},
		{"派生仓库里未绑定账号的陌生人不回复", with(func(f *mrCommandFacts) { f.Mapped, f.Active, f.Fork = false, false, true }), cc.MRCommandIgnored},
		{"登录名已易主", with(func(f *mrCommandFacts) { f.Renamed = true }), cc.MRCommandRejected},
		{"绑定的账号已停用", with(func(f *mrCommandFacts) { f.Active = false }), cc.MRCommandRejected},
		{"派生仓库不能用评论发布", with(func(f *mrCommandFacts) { f.Cmd, f.Fork = cc.MRCommandDeploy, true }), cc.MRCommandRejected},
		{"同仓库的合并请求可以发布", with(func(f *mrCommandFacts) { f.Cmd = cc.MRCommandDeploy }), cc.MRCommandAccepted},
	}
	for _, c := range cases {
		if got, _ := mrCommandGate(c.facts); got != c.want {
			t.Errorf("%s: got %s, want %s", c.name, got, c.want)
		}
	}
	if containsStr(mrDeployClasses, cc.EnvProd) || containsStr(mrDeployClasses, cc.EnvStaging) {
		t.Error("comment commands must never deploy to staging / prod")
	}
}

// TestParseNote 四个平台的合并请求评论事件归一；issue 下的评论、编辑评论不算。
//
//nolint:misspell // noteable_type 是 GitLab / Gitee 载荷里的字段名
func TestParseNote(t *testing.T) {
	gh := `{"action":"created","issue":{"number":7,"pull_request":{"url":"x"}},"comment":{"id":99,"body":"/retest","user":{"login":"amy"}},"repository":{"full_name":"g/p"}}`
	cases := []struct {
		name string
		kind int32
		h    WebhookHeaders
		body string
		want bool
	}{
		{
			"gitlab", cc.SCMGitLab,
			WebhookHeaders{GitlabEvent: "Note Hook"},
			`{"user":{"username":"amy"},"project":{"path_with_namespace":"g/p"},"object_attributes":{"id":99,"note":"/retest","noteable_type":"MergeRequest"},"merge_request":{"iid":7}}`, true,
		},
		{
			"gitlab 提交下的评论", cc.SCMGitLab,
			WebhookHeaders{GitlabEvent: "Note Hook"},
			`{"user":{"username":"amy"},"project":{"path_with_namespace":"g/p"},"object_attributes":{"id":99,"note":"/retest","noteable_type":"Commit"}}`, false,
		},
		{"github", cc.SCMGitHub, WebhookHeaders{GithubEvent: "issue_comment"}, gh, true},
		{"github issue 下的评论", cc.SCMGitHub, WebhookHeaders{GithubEvent: "issue_comment"}, strings.Replace(gh, `,"pull_request":{"url":"x"}`, "", 1), false},
		{"github 编辑评论", cc.SCMGitHub, WebhookHeaders{GithubEvent: "issue_comment"}, strings.Replace(gh, "created", "edited", 1), false},
		{"github 其它事件", cc.SCMGitHub, WebhookHeaders{GithubEvent: "push"}, gh, false},
		{"gitea", cc.SCMGitea, WebhookHeaders{GiteaEvent: "issue_comment"}, strings.Replace(gh, `"issue":`, `"is_pull":true,"issue":`, 1), true},
		{
			"gitee", cc.SCMGitee,
			WebhookHeaders{GiteeEvent: "Note Hook"},
			`{"action":"comment","noteable_type":"PullRequest","comment":{"id":99,"body":"/retest","user":{"login":"amy"}},"pull_request":{"number":7},"project":{"path_with_namespace":"g/p"}}`, true,
		},
		{
			"gitee issue 下的评论", cc.SCMGitee,
			WebhookHeaders{GiteeEvent: "Note Hook"},
			`{"action":"comment","noteable_type":"Issue","comment":{"id":99,"body":"/retest"},"project":{"path_with_namespace":"g/p"}}`, false,
		},
	}
	for _, c := range cases {
		n := parseNote(c.kind, c.h, []byte(c.body))
		if (n != nil) != c.want {
			t.Errorf("%s: got %+v, want note=%v", c.name, n, c.want)
			continue
		}
		if n != nil && (n.Repo != "g/p" || n.IID != 7 || n.NoteID != "99" || n.Author != "amy" || n.Body != "/retest") {
			t.Errorf("%s: unexpected note %+v", c.name, n)
		}
	}
}

// TestMRCommandBindingMatrix 评论人的绑定能不能授权命令：代码源是否配置 OAuth 应用 × 绑定是否验证过 × 记下的代码平台
// 用户 ID 与评论人是否一致。
func TestMRCommandBindingMatrix(t *testing.T) {
	const author = "42"
	cases := []struct {
		name     string
		oauth    bool
		verified bool
		pinned   string
		fork     bool
		want     string
	}{
		{"未配置 OAuth：手填的绑定照旧可用", false, false, author, false, cc.MRCommandAccepted},
		{"未配置 OAuth：已验证的绑定可用", false, true, author, false, cc.MRCommandAccepted},
		{"未配置 OAuth：登录名已易主", false, false, "7", false, cc.MRCommandRejected},
		{"配置了 OAuth：已验证的绑定可用", true, true, author, false, cc.MRCommandAccepted},
		{"配置了 OAuth：手填的绑定不被采信", true, false, author, false, cc.MRCommandRejected},
		{"配置了 OAuth：手填且还没记过用户 ID 的绑定不被采信", true, false, "", false, cc.MRCommandRejected},
		{"配置了 OAuth：已验证但评论人不是那个代码平台用户", true, true, "7", false, cc.MRCommandRejected},
		{"配置了 OAuth：派生仓库里未验证的绑定不回复", true, false, author, true, cc.MRCommandIgnored},
		{"配置了 OAuth：派生仓库里已验证的人可以重跑", true, true, author, true, cc.MRCommandAccepted},
	}
	for _, c := range cases {
		f := mrCommandFacts{Cmd: cc.MRCommandRetest, HasApp: true, Active: true, Fork: c.fork}
		b := &Identity{Login: "alice", UserID: "u1", Manual: true, Verified: c.verified, ExternalID: c.pinned}
		f.applyBinding(c.oauth, b, c.pinned, author)
		if got, msg := mrCommandGate(f); got != c.want {
			t.Errorf("%s: got %s (%s), want %s", c.name, got, msg, c.want)
		}
		// 不被采信的绑定不能借首次评论把评论人的用户 ID 记到自己名下。
		if want := c.oauth && !c.verified; mrBindingUnverified(c.oauth, b) != want {
			t.Errorf("%s: mrBindingUnverified = %v, want %v", c.name, !want, want)
		}
	}
}
