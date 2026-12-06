package data

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
)

// ---------------------------------------------------------------------------
// Gitee（开放 API v5）。认证：Gitee v5 只认 access_token 参数（GET 走查询串、写操作同时放进 JSON 体），不接受
// Authorization 头部，所以底层 restClient 的 token 留空、由本客户端在每次调用时附加。错误体与 URL 不进日志。
// ---------------------------------------------------------------------------

type giteeClient struct {
	*restClient
	token string
}

// newGiteeClient 构造 Gitee 客户端（h.base 为实例地址，API 前缀 /api/v5）。
func newGiteeClient(h *restClient, token string) *giteeClient {
	h.token = ""
	return &giteeClient{restClient: h, token: token}
}

// call 附加 access_token 后调用。
func (c *giteeClient) call(ctx context.Context, method, path string, q url.Values, body map[string]any, out any) error {
	if q == nil {
		q = url.Values{}
	}
	q.Set("access_token", c.token)
	var payload any
	if body != nil {
		body["access_token"] = c.token
		payload = body
	}
	return c.do(ctx, method, "/api/v5"+path, q, payload, out)
}

func (c *giteeClient) repoPath(repo string) string {
	owner, name, _ := strings.Cut(repo, "/")
	return "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(name)
}

// Test implements biz.SCMClient.
func (c *giteeClient) Test(ctx context.Context) (string, error) {
	var me struct {
		Login string `json:"login"`
	}
	if err := c.call(ctx, http.MethodGet, "/user", nil, nil, &me); err != nil {
		return "", classify(err, nil)
	}
	return me.Login, nil
}

// SearchRepos implements biz.SCMClient.
func (c *giteeClient) SearchRepos(ctx context.Context, keyword string) ([]biz.Repo, error) {
	q := url.Values{"per_page": {fmt.Sprint(scmPageSize)}, "sort": {"updated"}}
	if keyword != "" {
		q.Set("q", keyword)
	}
	var items []githubRepo
	if err := c.call(ctx, http.MethodGet, "/user/repos", q, nil, &items); err != nil {
		return nil, classify(err, nil)
	}
	out := make([]biz.Repo, 0, len(items))
	for _, r := range items {
		out = append(out, r.repo())
	}
	return out, nil
}

// RepoInfo implements biz.SCMClient.
func (c *giteeClient) RepoInfo(ctx context.Context, repo string) (*biz.Repo, error) {
	var r githubRepo
	if err := c.call(ctx, http.MethodGet, c.repoPath(repo), nil, nil, &r); err != nil {
		return nil, classify(err, fmt.Errorf("%w: repository %q not found", biz.ErrSCMInvalid, repo))
	}
	out := r.repo()
	return &out, nil
}

// ListBranches implements biz.SCMClient.
func (c *giteeClient) ListBranches(ctx context.Context, repo, keyword string) ([]string, error) {
	out := []string{}
	kw := strings.ToLower(keyword)
	for page := 1; page <= scmMaxPages; page++ {
		var items []struct {
			Name string `json:"name"`
		}
		if err := c.call(ctx, http.MethodGet, c.repoPath(repo)+"/branches", url.Values{"per_page": {fmt.Sprint(scmPageSize)}, "page": {fmt.Sprint(page)}}, nil, &items); err != nil {
			return nil, classify(err, fmt.Errorf("%w: repository %q not found", biz.ErrSCMInvalid, repo))
		}
		for _, b := range items {
			if kw == "" || strings.Contains(strings.ToLower(b.Name), kw) {
				out = append(out, b.Name)
			}
		}
		if len(items) < scmPageSize {
			break
		}
	}
	return out, nil
}

// GetFile implements biz.SCMClient.
func (c *giteeClient) GetFile(ctx context.Context, repo, ref, path string) ([]byte, error) {
	var f struct {
		Type     string `json:"type"`
		Encoding string `json:"encoding"`
		Content  string `json:"content"`
		Size     int    `json:"size"`
	}
	if err := c.call(ctx, http.MethodGet, c.repoPath(repo)+"/contents/"+escapePath(path), url.Values{"ref": {ref}}, nil, &f); err != nil {
		return nil, classify(err, biz.ErrFileNotFound)
	}
	if f.Type != "" && f.Type != "file" {
		return nil, biz.ErrFileNotFound
	}
	if f.Size > scmMaxFileSize {
		return nil, fmt.Errorf("%w: file %q exceeds %d bytes", biz.ErrPipelineInvalid, path, scmMaxFileSize)
	}
	return decodeContent(f.Encoding, f.Content)
}

// ListDir implements biz.SCMClient.
func (c *giteeClient) ListDir(ctx context.Context, repo, ref, dir string) ([]string, error) {
	p := c.repoPath(repo) + "/contents"
	if dir != "" && dir != "." {
		p += "/" + escapePath(dir)
	}
	var items []struct {
		Name string `json:"name"`
	}
	if err := c.call(ctx, http.MethodGet, p, url.Values{"ref": {ref}}, nil, &items); err != nil {
		return nil, classify(err, biz.ErrFileNotFound)
	}
	out := make([]string, 0, len(items))
	for _, e := range items {
		out = append(out, e.Name)
	}
	return out, nil
}

// ListTree implements biz.SCMClient.
func (c *giteeClient) ListTree(ctx context.Context, repo, ref, dir string) ([]biz.TreeEntry, error) {
	p := c.repoPath(repo) + "/contents"
	if dir != "" && dir != "." {
		p += "/" + escapePath(dir)
	}
	var items []struct {
		Name string `json:"name"`
		Type string `json:"type"` // dir | file | symlink | submodule
	}
	if err := c.call(ctx, http.MethodGet, p, url.Values{"ref": {ref}}, nil, &items); err != nil {
		return nil, classify(err, biz.ErrFileNotFound)
	}
	out := make([]biz.TreeEntry, 0, len(items))
	for _, e := range items {
		out = append(out, biz.TreeEntry{Name: e.Name, Dir: e.Type == "dir"})
	}
	return out, nil
}

// ResolveRef implements biz.SCMClient.
func (c *giteeClient) ResolveRef(ctx context.Context, repo, ref string) (string, error) {
	var commit struct {
		SHA string `json:"sha"`
	}
	if err := c.call(ctx, http.MethodGet, c.repoPath(repo)+"/commits/"+url.PathEscape(ref), nil, nil, &commit); err != nil {
		return "", classify(err, fmt.Errorf("%w: ref %q not found", biz.ErrInputsInvalid, ref))
	}
	return commit.SHA, nil
}

// CreateWebhook implements biz.SCMClient：Gitee 的 webhook 以 password 字段作签名口令（投递头 X-Gitee-Token）。
func (c *giteeClient) CreateWebhook(ctx context.Context, repo, hookURL, secret string) error {
	var hooks []struct {
		ID  int64  `json:"id"`
		URL string `json:"url"`
	}
	if err := c.call(ctx, http.MethodGet, c.repoPath(repo)+"/hooks", url.Values{"per_page": {fmt.Sprint(scmPageSize)}}, nil, &hooks); err != nil {
		return classify(err, fmt.Errorf("%w: repository %q not found", biz.ErrSCMInvalid, repo))
	}
	body := func() map[string]any {
		return map[string]any{"url": hookURL, "password": secret, "push_events": true, "tag_push_events": true, "merge_requests_events": true, "note_events": true}
	}
	for _, h := range hooks {
		if h.URL == hookURL {
			return classify(c.call(ctx, http.MethodPatch, fmt.Sprintf("%s/hooks/%d", c.repoPath(repo), h.ID), nil, body(), nil), nil)
		}
	}
	return classify(c.call(ctx, http.MethodPost, c.repoPath(repo)+"/hooks", nil, body(), nil), nil)
}

// SetCommitStatus implements biz.SCMClient.
func (c *giteeClient) SetCommitStatus(ctx context.Context, repo, sha string, st biz.CommitStatus) error {
	state := st.State
	if st.State == biz.CommitRunning {
		state = "pending"
	}
	body := map[string]any{"state": state, "context": st.Context, "description": st.Description, "target_url": st.TargetURL}
	return classify(c.call(ctx, http.MethodPost, c.repoPath(repo)+"/statuses/"+url.PathEscape(sha), nil, body, nil), nil)
}

// CommentMergeRequest implements biz.SCMClient：含标记的已有评论更新，否则新建。
func (c *giteeClient) CommentMergeRequest(ctx context.Context, repo string, iid int64, marker, body string) error {
	var comments []struct {
		ID   int64  `json:"id"`
		Body string `json:"body"`
	}
	path := fmt.Sprintf("%s/pulls/%d/comments", c.repoPath(repo), iid)
	if err := c.call(ctx, http.MethodGet, path, url.Values{"per_page": {fmt.Sprint(scmPageSize)}}, nil, &comments); err != nil {
		return classify(err, fmt.Errorf("%w: merge request !%d not found", biz.ErrSCMInvalid, iid))
	}
	for _, cm := range comments {
		if strings.Contains(cm.Body, marker) {
			return classify(c.call(ctx, http.MethodPatch, fmt.Sprintf("%s/pulls/comments/%d", c.repoPath(repo), cm.ID), nil, map[string]any{"body": body}, nil), nil)
		}
	}
	return classify(c.call(ctx, http.MethodPost, path, nil, map[string]any{"body": body}, nil), nil)
}
