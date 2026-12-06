package biz

import "testing"

func TestParseGitee(t *testing.T) {
	t.Parallel()
	push := []byte(`{"ref":"refs/heads/main","before":"aaa","after":"bbb111","project":{"path_with_namespace":"grp/app","url":"https://gitee.com/grp/app"},
	 "sender":{"login":"alice","email":"a@x.io"},"head_commit":{"id":"bbb111","message":"feat: x\n\nbody","url":"https://gitee.com/grp/app/commit/bbb111"},
	 "commits":[{"id":"bbb111","message":"feat: x","added":["a.go"],"modified":["b/c.go"]}]}`)
	p, err := parseGitee(giteeEventPush, push)
	if err != nil {
		t.Fatal(err)
	}
	if p.Kind != "push" || p.Repo != "grp/app" || p.Event.Branch != "main" || p.Event.SHA != "bbb111" || p.Event.Author != "alice" || p.Event.Message != "feat: x" || len(p.Event.Paths) != 2 {
		t.Fatalf("push parsed = %+v event %+v", p, p.Event)
	}
	tag := []byte(`{"ref":"refs/tags/v1.0.0","after":"ccc","project":{"path_with_namespace":"grp/app"},"sender":{"login":"bob"}}`)
	if p, _ = parseGitee(giteeEventTag, tag); p.Kind != "tag" || p.Event.Tag != "v1.0.0" {
		t.Fatalf("tag parsed = %+v", p)
	}
	del := []byte(`{"ref":"refs/heads/old","after":"0000000000000000000000000000000000000000","deleted":true,"project":{"path_with_namespace":"grp/app"}}`)
	if p, _ = parseGitee(giteeEventPush, del); !p.Deleted {
		t.Fatal("deleted branch should be flagged")
	}
	mr := []byte(`{"action":"open","project":{"path_with_namespace":"grp/app"},"sender":{"login":"carol"},
	 "pull_request":{"number":7,"title":"Fix","html_url":"https://gitee.com/grp/app/pulls/7","state":"open",
	   "head":{"ref":"fix","sha":"ddd","repo":{"path_with_namespace":"carol/app"}},"base":{"ref":"main","repo":{"path_with_namespace":"grp/app"}},"user":{"login":"carol"}}}`)
	p, err = parseGitee(giteeEventMR, mr)
	if err != nil {
		t.Fatal(err)
	}
	if p.Kind != "merge_request" || p.Event.MR == nil || p.Event.MR.IID != 7 || !p.Event.MR.Fork || p.Event.MR.TargetBranch != "main" || p.Event.SHA != "ddd" {
		t.Fatalf("mr parsed = %+v mr %+v", p, p.Event.MR)
	}
	closed := []byte(`{"action":"close","project":{"path_with_namespace":"grp/app"},"pull_request":{"number":7,"state":"closed","head":{"ref":"fix"},"base":{"ref":"main"}}}`)
	if p, _ = parseGitee(giteeEventMR, closed); p.Kind != "" {
		t.Fatalf("closed MR should not trigger: %+v", p)
	}
	if _, err := parseGitee(giteeEventPush, []byte("not json")); err == nil {
		t.Fatal("invalid payload should fail")
	}
	if h := replayHeaders("merge_request"); h.GiteeEvent != giteeEventMR || h.GithubEvent != "pull_request" {
		t.Fatalf("replayHeaders = %+v", h)
	}
}
