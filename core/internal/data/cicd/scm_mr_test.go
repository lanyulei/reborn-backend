package data

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
)

// TestMergeRequestHead 四个平台「取合并请求头提交」的路径与字段映射。
func TestMergeRequestHead(t *testing.T) {
	pull := func(headRepo string) string {
		return `{"head":{"ref":"feat","sha":"abc","repo":{"full_name":"` + headRepo + `"}},"base":{"ref":"main","repo":{"full_name":"g/p"}}}`
	}
	cases := []struct {
		name   string
		path   string
		body   string
		client func(h *restClient) biz.SCMClient
		fork   bool
	}{
		{
			"gitlab", "/api/v4/projects/g%2Fp/merge_requests/7", `{"sha":"abc","source_branch":"feat","target_branch":"main","source_project_id":1,"target_project_id":1}`,
			func(h *restClient) biz.SCMClient { return &gitlabClient{restClient: h} }, false,
		},
		{
			"gitlab fork", "/api/v4/projects/g%2Fp/merge_requests/7", `{"sha":"abc","source_branch":"feat","target_branch":"main","source_project_id":2,"target_project_id":1}`,
			func(h *restClient) biz.SCMClient { return &gitlabClient{restClient: h} }, true,
		},
		{"github", "/repos/g/p/pulls/7", pull("g/p"), func(h *restClient) biz.SCMClient { return &githubClient{restClient: h} }, false},
		{"gitea fork", "/repos/g/p/pulls/7", pull("stranger/p"), func(h *restClient) biz.SCMClient { return &githubClient{restClient: h, gitea: true} }, true},
		{"gitee", "/api/v5/repos/g/p/pulls/7", pull("g/p"), func(h *restClient) biz.SCMClient { return newGiteeClient(h, "t") }, false},
	}
	for _, c := range cases {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.EscapedPath() != c.path {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write([]byte(c.body))
		}))
		sha, source, target, fork, err := c.client(&restClient{http: srv.Client(), base: srv.URL, token: "t"}).MergeRequestHead(context.Background(), "g/p", 7)
		srv.Close()
		if err != nil || sha != "abc" || source != "feat" || target != "main" || fork != c.fork {
			t.Errorf("%s: got (%q, %q, %q, %v, %v), want (abc, feat, main, %v, nil)", c.name, sha, source, target, fork, err, c.fork)
		}
	}
}

// TestMergeRequestNote 四个平台「按评论 ID 取评论」的路径与字段映射；评论不在这个合并请求下的拒绝。
func TestMergeRequestNote(t *testing.T) {
	comment := func(owner string) string {
		return `{"body":"/retest","user":{"id":42,"login":"amy"},` + owner + `}`
	}
	gitlab := func(h *restClient) biz.SCMClient { return &gitlabClient{restClient: h} }
	github := func(h *restClient) biz.SCMClient { return &githubClient{restClient: h} }
	gitea := func(h *restClient) biz.SCMClient { return &githubClient{restClient: h, gitea: true} }
	gitee := func(h *restClient) biz.SCMClient { return newGiteeClient(h, "t") }
	cases := []struct {
		name   string
		path   string
		body   string
		client func(h *restClient) biz.SCMClient
		ok     bool
	}{
		{"gitlab", "/api/v4/projects/g%2Fp/merge_requests/7/notes/99", `{"body":"/retest","author":{"id":42,"username":"amy"}}`, gitlab, true},
		{"gitlab system note", "/api/v4/projects/g%2Fp/merge_requests/7/notes/99", `{"body":"/retest","system":true,"author":{"id":42,"username":"amy"}}`, gitlab, false},
		{"github", "/repos/g/p/issues/comments/99", comment(`"issue_url":"https://api.example/repos/g/p/issues/7"`), github, true},
		{"github other pull", "/repos/g/p/issues/comments/99", comment(`"issue_url":"https://api.example/repos/g/p/issues/17"`), github, false},
		{"github no owner", "/repos/g/p/issues/comments/99", comment(`"x":1`), github, false},
		{"gitea", "/repos/g/p/issues/comments/99", comment(`"issue_url":"","pull_request_url":"https://gitea.example/g/p/pulls/7"`), gitea, true},
		{"gitee", "/api/v5/repos/g/p/pulls/comments/99", comment(`"pull_request_url":"https://gitee.example/api/v5/repos/g/p/pulls/7"`), gitee, true},
		{"gitee other pull", "/api/v5/repos/g/p/pulls/comments/99", comment(`"pull_request_url":"https://gitee.example/api/v5/repos/g/p/pulls/8"`), gitee, false},
	}
	for _, c := range cases {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.EscapedPath() != c.path {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write([]byte(c.body))
		}))
		n, err := c.client(&restClient{http: srv.Client(), base: srv.URL, token: "t"}).MergeRequestNote(context.Background(), "g/p", 7, "99")
		srv.Close()
		if (err == nil) != c.ok || (c.ok && (n.AuthorLogin != "amy" || n.AuthorID != "42" || n.Body != "/retest")) {
			t.Errorf("%s: got (%+v, %v), want ok=%v", c.name, n, err, c.ok)
		}
	}
}
