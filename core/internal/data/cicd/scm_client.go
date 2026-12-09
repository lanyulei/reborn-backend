package data

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

const (
	scmTimeout     = 15 * time.Second
	scmMaxBody     = 4 << 20 // 单次响应体上限（文件内容 / 列表）
	scmMaxFileSize = cc.MaxYAMLBytes
	scmPageSize    = 100
	// scmMaxPages 列表接口最多翻的页数（分支 / 目录 / hook）。
	scmMaxPages = 5
)

var _ biz.SCMFactory = (*SCMFactory)(nil)

// SCMFactory 代码平台 REST 适配器工厂：所有出站经 kit/netguard 策略拨号，不跟随跳转。
// 传输层按「地址 + 自签 CA」复用（连接池跟代码平台数而不是请求数走），每次调用只新建轻量的 http.Client。
type SCMFactory struct {
	dialer     *netguard.Dialer
	transports sync.Map // key: baseURL + "\x00" + caCert → http.RoundTripper
}

// transport 取（或建）某代码平台的传输层。
func (f *SCMFactory) transport(tlsCfg *tls.Config, key string) http.RoundTripper {
	if rt, ok := f.transports.Load(key); ok {
		return rt.(http.RoundTripper)
	}
	rt := f.dialer.Transport(&http.Transport{
		TLSClientConfig: tlsCfg, MaxIdleConns: 32, MaxIdleConnsPerHost: 8, IdleConnTimeout: 90 * time.Second,
		TLSHandshakeTimeout: 5 * time.Second, ResponseHeaderTimeout: scmTimeout,
	})
	actual, _ := f.transports.LoadOrStore(key, rt)
	return actual.(http.RoundTripper)
}

// NewSCMFactory new a SCMFactory（policy 为配置 outbound 的出站策略）。
func NewSCMFactory(policy netguard.Policy) *SCMFactory {
	return &SCMFactory{dialer: netguard.NewDialer(policy, 5*time.Second)}
}

// httpClient 某代码源的出站客户端（出站策略拨号、自签 CA、不跟随跳转）与解析后的实例地址。
func (f *SCMFactory) httpClient(src *biz.ScmSource) (*http.Client, *url.URL, error) {
	base, err := url.Parse(strings.TrimRight(src.BaseURL, "/"))
	if err != nil || base.Host == "" {
		return nil, nil, fmt.Errorf("%w: invalid base url", biz.ErrSCMInvalid)
	}
	var tlsCfg *tls.Config
	if src.CACert != "" {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM([]byte(src.CACert)) {
			return nil, nil, fmt.Errorf("%w: invalid ca certificate", biz.ErrSCMInvalid)
		}
		tlsCfg = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	return &http.Client{
		Timeout:       scmTimeout,
		Transport:     f.transport(tlsCfg, base.String()+"\x00"+src.CACert),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, base, nil
}

// Client implements biz.SCMFactory.
func (f *SCMFactory) Client(src *biz.ScmSource, token string) (biz.SCMClient, error) {
	hc, base, err := f.httpClient(src)
	if err != nil {
		return nil, err
	}
	h := &restClient{http: hc, base: base.String(), token: token}
	switch src.Kind {
	case cc.SCMGitLab:
		return &gitlabClient{restClient: h}, nil
	case cc.SCMGitee:
		return newGiteeClient(h, token), nil
	case cc.SCMGitHub, cc.SCMGitea:
		api := base.String()
		switch {
		case src.Kind == cc.SCMGitHub && strings.EqualFold(base.Host, "github.com"):
			api = base.Scheme + "://api.github.com"
		case src.Kind == cc.SCMGitHub:
			api += "/api/v3"
		default:
			api += "/api/v1"
		}
		h.base = api
		return &githubClient{restClient: h, gitea: src.Kind == cc.SCMGitea}, nil
	default:
		return nil, fmt.Errorf("%w: unsupported code platform kind %d", biz.ErrSCMInvalid, src.Kind)
	}
}

// ---------------------------------------------------------------------------
// 通用 REST 客户端
// ---------------------------------------------------------------------------

type restClient struct {
	http  *http.Client
	base  string
	token string
}

type httpError struct {
	Status int
	Body   string
}

func (e *httpError) Error() string {
	return fmt.Sprintf("code platform returned %d: %s", e.Status, e.Body)
}

// do 发请求并解析 JSON；非 2xx 返回 *httpError。
func (c *restClient) do(ctx context.Context, method, path string, query url.Values, body, out any) error {
	u := c.base + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	var rd io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, rd)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "reborn-cicd")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %v", biz.ErrSCMUnreachable, stripURLQuery(err))
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, scmMaxBody))
	if err != nil {
		return fmt.Errorf("%w: read response: %v", biz.ErrSCMUnreachable, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := strings.TrimSpace(string(raw))
		if len(msg) > 200 {
			msg = msg[:200]
		}
		return &httpError{Status: resp.StatusCode, Body: msg}
	}
	if out == nil || len(raw) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("%w: decode response: %v", biz.ErrSCMUnreachable, err)
	}
	return nil
}

// stripURLQuery *url.Error 的 Error() 带完整 URL（含查询串——Gitee 的 access_token 走查询参数）：去掉查询串后再进错误信息 / 日志。
func stripURLQuery(err error) error {
	var ue *url.Error
	if !errors.As(err, &ue) {
		return err
	}
	u, perr := url.Parse(ue.URL)
	if perr != nil {
		return fmt.Errorf("%s: %v", ue.Op, ue.Err)
	}
	u.RawQuery, u.Fragment = "", ""
	return fmt.Errorf("%s %s: %v", ue.Op, u.String(), ue.Err)
}

// classify 把 HTTP 错误归到领域错误：401/403 → 令牌无效或权限不足；404 → 文件 / 仓库不存在；其余 → 不可达。
func classify(err error, notFound error) error {
	var he *httpError
	if !errors.As(err, &he) {
		return err
	}
	switch he.Status {
	case http.StatusUnauthorized:
		return fmt.Errorf("%w: token rejected (401)", biz.ErrSCMForbidden)
	case http.StatusForbidden:
		return fmt.Errorf("%w: %s", biz.ErrSCMForbidden, he.Body)
	case http.StatusNotFound:
		if notFound != nil {
			return notFound
		}
		return fmt.Errorf("%w: %s", biz.ErrSCMUnreachable, he.Error())
	default:
		return fmt.Errorf("%w: %s", biz.ErrSCMUnreachable, he.Error())
	}
}

func decodeContent(encoding, content string) ([]byte, error) {
	if encoding != "base64" && encoding != "" {
		return nil, fmt.Errorf("%w: unexpected content encoding %q", biz.ErrSCMUnreachable, encoding)
	}
	if encoding == "" {
		return []byte(content), nil
	}
	raw, err := base64.StdEncoding.DecodeString(strings.ReplaceAll(content, "\n", ""))
	if err != nil {
		return nil, fmt.Errorf("%w: decode file content: %v", biz.ErrSCMUnreachable, err)
	}
	return raw, nil
}

// ---------------------------------------------------------------------------
// GitLab（API v4）
// ---------------------------------------------------------------------------

type gitlabClient struct {
	*restClient
}

func (c *gitlabClient) project(repo string) string { return "/api/v4/projects/" + url.PathEscape(repo) }

type gitlabProject struct {
	PathWithNamespace string `json:"path_with_namespace"`
	Name              string `json:"name"`
	WebURL            string `json:"web_url"`
	DefaultBranch     string `json:"default_branch"`
	Description       string `json:"description"`
}

func (p gitlabProject) repo() biz.Repo {
	return biz.Repo{Path: p.PathWithNamespace, Name: p.Name, URL: p.WebURL, DefaultBranch: p.DefaultBranch, Description: p.Description}
}

// Test implements biz.SCMClient.
func (c *gitlabClient) Test(ctx context.Context) (string, error) {
	var me struct {
		Username string `json:"username"`
	}
	if err := c.do(ctx, http.MethodGet, "/api/v4/user", nil, nil, &me); err != nil {
		return "", classify(err, nil)
	}
	return me.Username, nil
}

// SearchRepos implements biz.SCMClient.
func (c *gitlabClient) SearchRepos(ctx context.Context, keyword string) ([]biz.Repo, error) {
	q := url.Values{"membership": {"true"}, "simple": {"true"}, "per_page": {fmt.Sprint(scmPageSize)}, "order_by": {"last_activity_at"}}
	if keyword != "" {
		q.Set("search", keyword)
	}
	var items []gitlabProject
	if err := c.do(ctx, http.MethodGet, "/api/v4/projects", q, nil, &items); err != nil {
		return nil, classify(err, nil)
	}
	out := make([]biz.Repo, 0, len(items))
	for _, p := range items {
		out = append(out, p.repo())
	}
	return out, nil
}

// RepoInfo implements biz.SCMClient.
func (c *gitlabClient) RepoInfo(ctx context.Context, repo string) (*biz.Repo, error) {
	var p gitlabProject
	if err := c.do(ctx, http.MethodGet, c.project(repo), nil, nil, &p); err != nil {
		return nil, classify(err, fmt.Errorf("%w: repository %q not found", biz.ErrSCMInvalid, repo))
	}
	r := p.repo()
	return &r, nil
}

// ListBranches implements biz.SCMClient.
func (c *gitlabClient) ListBranches(ctx context.Context, repo, keyword string) ([]string, error) {
	q := url.Values{"per_page": {fmt.Sprint(scmPageSize)}}
	if keyword != "" {
		q.Set("search", keyword)
	}
	var out []string
	for page := 1; page <= scmMaxPages; page++ {
		q.Set("page", fmt.Sprint(page))
		var items []struct {
			Name string `json:"name"`
		}
		if err := c.do(ctx, http.MethodGet, c.project(repo)+"/repository/branches", q, nil, &items); err != nil {
			return nil, classify(err, fmt.Errorf("%w: repository %q not found", biz.ErrSCMInvalid, repo))
		}
		for _, b := range items {
			out = append(out, b.Name)
		}
		if len(items) < scmPageSize {
			break
		}
	}
	if out == nil {
		out = []string{}
	}
	return out, nil
}

// GetFile implements biz.SCMClient.
func (c *gitlabClient) GetFile(ctx context.Context, repo, ref, path string) ([]byte, error) {
	var f struct {
		Encoding string `json:"encoding"`
		Content  string `json:"content"`
		Size     int    `json:"size"`
	}
	if err := c.do(ctx, http.MethodGet, c.project(repo)+"/repository/files/"+url.PathEscape(path), url.Values{"ref": {ref}}, nil, &f); err != nil {
		return nil, classify(err, biz.ErrFileNotFound)
	}
	if f.Size > scmMaxFileSize {
		return nil, fmt.Errorf("%w: file %q exceeds %d bytes", biz.ErrPipelineInvalid, path, scmMaxFileSize)
	}
	return decodeContent(f.Encoding, f.Content)
}

// ListDir implements biz.SCMClient.
func (c *gitlabClient) ListDir(ctx context.Context, repo, ref, dir string) ([]string, error) {
	q := url.Values{"ref": {ref}, "per_page": {fmt.Sprint(scmPageSize)}}
	if dir != "" && dir != "." {
		q.Set("path", dir)
	}
	out := []string{}
	for page := 1; page <= scmMaxPages; page++ {
		q.Set("page", fmt.Sprint(page))
		var items []struct {
			Name string `json:"name"`
		}
		if err := c.do(ctx, http.MethodGet, c.project(repo)+"/repository/tree", q, nil, &items); err != nil {
			return nil, classify(err, biz.ErrFileNotFound)
		}
		for _, e := range items {
			out = append(out, e.Name)
		}
		if len(items) < scmPageSize {
			break
		}
	}
	return out, nil
}

// ListTree implements biz.SCMClient.
func (c *gitlabClient) ListTree(ctx context.Context, repo, ref, dir string) ([]biz.TreeEntry, error) {
	q := url.Values{"ref": {ref}, "per_page": {fmt.Sprint(scmPageSize)}}
	if dir != "" && dir != "." {
		q.Set("path", dir)
	}
	out := []biz.TreeEntry{}
	for page := 1; page <= scmMaxPages; page++ {
		q.Set("page", fmt.Sprint(page))
		var items []struct {
			Name string `json:"name"`
			Type string `json:"type"` // tree | blob | commit（子模块）
		}
		if err := c.do(ctx, http.MethodGet, c.project(repo)+"/repository/tree", q, nil, &items); err != nil {
			return nil, classify(err, biz.ErrFileNotFound)
		}
		for _, e := range items {
			out = append(out, biz.TreeEntry{Name: e.Name, Dir: e.Type == "tree"})
		}
		if len(items) < scmPageSize {
			break
		}
	}
	return out, nil
}

// ResolveRef implements biz.SCMClient.
func (c *gitlabClient) ResolveRef(ctx context.Context, repo, ref string) (string, error) {
	var commit struct {
		ID string `json:"id"`
	}
	if err := c.do(ctx, http.MethodGet, c.project(repo)+"/repository/commits/"+url.PathEscape(ref), nil, nil, &commit); err != nil {
		return "", classify(err, fmt.Errorf("%w: ref %q not found", biz.ErrInputsInvalid, ref))
	}
	return commit.ID, nil
}

// CreateWebhook implements biz.SCMClient.
func (c *gitlabClient) CreateWebhook(ctx context.Context, repo, hookURL, secret string) error {
	// 已存在同地址的 hook 则更新令牌。
	var hooks []struct {
		ID  int64  `json:"id"`
		URL string `json:"url"`
	}
	if err := c.do(ctx, http.MethodGet, c.project(repo)+"/hooks", url.Values{"per_page": {fmt.Sprint(scmPageSize)}}, nil, &hooks); err != nil {
		return classify(err, fmt.Errorf("%w: repository %q not found", biz.ErrSCMInvalid, repo))
	}
	body := map[string]any{
		"url": hookURL, "token": secret, "push_events": true, "tag_push_events": true, "merge_requests_events": true, "note_events": true,
		"enable_ssl_verification": strings.HasPrefix(hookURL, "https://"),
	}
	for _, h := range hooks {
		if h.URL == hookURL {
			return classify(c.do(ctx, http.MethodPut, fmt.Sprintf("%s/hooks/%d", c.project(repo), h.ID), nil, body, nil), nil)
		}
	}
	return classify(c.do(ctx, http.MethodPost, c.project(repo)+"/hooks", nil, body, nil), nil)
}

// SetCommitStatus implements biz.SCMClient.
func (c *gitlabClient) SetCommitStatus(ctx context.Context, repo, sha string, st biz.CommitStatus) error {
	state := st.State
	switch st.State {
	case biz.CommitError:
		state = "failed"
	case biz.CommitFailure:
		state = "failed"
	}
	body := map[string]any{"state": state, "name": st.Context, "description": st.Description, "target_url": st.TargetURL}
	return classify(c.do(ctx, http.MethodPost, c.project(repo)+"/statuses/"+url.PathEscape(sha), nil, body, nil), nil)
}

// CommentMergeRequest implements biz.SCMClient（notes API：含标记的已有评论更新，否则新建）。
func (c *gitlabClient) CommentMergeRequest(ctx context.Context, repo string, iid int64, marker, body string) error {
	path := fmt.Sprintf("%s/merge_requests/%d/notes", c.project(repo), iid)
	var notes []struct {
		ID   int64  `json:"id"`
		Body string `json:"body"`
	}
	if err := c.do(ctx, http.MethodGet, path, url.Values{"per_page": {fmt.Sprint(scmPageSize)}, "sort": {"desc"}}, nil, &notes); err != nil {
		return classify(err, fmt.Errorf("%w: merge request !%d not found", biz.ErrSCMInvalid, iid))
	}
	for _, n := range notes {
		if strings.Contains(n.Body, marker) {
			return classify(c.do(ctx, http.MethodPut, fmt.Sprintf("%s/%d", path, n.ID), nil, map[string]any{"body": body}, nil), nil)
		}
	}
	return classify(c.do(ctx, http.MethodPost, path, nil, map[string]any{"body": body}, nil), nil)
}

// ---------------------------------------------------------------------------
// GitHub / Gitea（REST v3 兼容）
// ---------------------------------------------------------------------------

type githubClient struct {
	*restClient
	gitea bool
}

func (c *githubClient) repoPath(repo string) string {
	owner, name, _ := strings.Cut(repo, "/")
	return "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(name)
}

type githubRepo struct {
	FullName      string `json:"full_name"`
	Name          string `json:"name"`
	HTMLURL       string `json:"html_url"`
	DefaultBranch string `json:"default_branch"`
	Description   string `json:"description"`
}

func (r githubRepo) repo() biz.Repo {
	return biz.Repo{Path: r.FullName, Name: r.Name, URL: r.HTMLURL, DefaultBranch: r.DefaultBranch, Description: r.Description}
}

// Test implements biz.SCMClient.
func (c *githubClient) Test(ctx context.Context) (string, error) {
	var me struct {
		Login string `json:"login"`
	}
	if err := c.do(ctx, http.MethodGet, "/user", nil, nil, &me); err != nil {
		return "", classify(err, nil)
	}
	return me.Login, nil
}

// SearchRepos implements biz.SCMClient.
func (c *githubClient) SearchRepos(ctx context.Context, keyword string) ([]biz.Repo, error) {
	var items []githubRepo
	if keyword == "" {
		q := url.Values{"per_page": {fmt.Sprint(scmPageSize)}, "sort": {"updated"}}
		if err := c.do(ctx, http.MethodGet, "/user/repos", q, nil, &items); err != nil {
			return nil, classify(err, nil)
		}
	} else {
		var res struct {
			Items []githubRepo `json:"items"`
		}
		q := url.Values{"q": {keyword}, "per_page": {fmt.Sprint(scmPageSize)}}
		if c.gitea {
			q.Set("uid", "0")
		}
		if err := c.do(ctx, http.MethodGet, "/search/repositories", q, nil, &res); err != nil {
			return nil, classify(err, nil)
		}
		items = res.Items
	}
	out := make([]biz.Repo, 0, len(items))
	for _, r := range items {
		out = append(out, r.repo())
	}
	return out, nil
}

// RepoInfo implements biz.SCMClient.
func (c *githubClient) RepoInfo(ctx context.Context, repo string) (*biz.Repo, error) {
	var r githubRepo
	if err := c.do(ctx, http.MethodGet, c.repoPath(repo), nil, nil, &r); err != nil {
		return nil, classify(err, fmt.Errorf("%w: repository %q not found", biz.ErrSCMInvalid, repo))
	}
	out := r.repo()
	return &out, nil
}

// ListBranches implements biz.SCMClient.
func (c *githubClient) ListBranches(ctx context.Context, repo, keyword string) ([]string, error) {
	// GitHub / Gitea 的分支接口没有服务端搜索：翻几页后在本地按关键字过滤。
	out := []string{}
	kw := strings.ToLower(keyword)
	for page := 1; page <= scmMaxPages; page++ {
		var items []struct {
			Name string `json:"name"`
		}
		if err := c.do(ctx, http.MethodGet, c.repoPath(repo)+"/branches", url.Values{"per_page": {fmt.Sprint(scmPageSize)}, "page": {fmt.Sprint(page)}}, nil, &items); err != nil {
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
func (c *githubClient) GetFile(ctx context.Context, repo, ref, path string) ([]byte, error) {
	var f struct {
		Type     string `json:"type"`
		Encoding string `json:"encoding"`
		Content  string `json:"content"`
		Size     int    `json:"size"`
	}
	if err := c.do(ctx, http.MethodGet, c.repoPath(repo)+"/contents/"+escapePath(path), url.Values{"ref": {ref}}, nil, &f); err != nil {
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
func (c *githubClient) ListDir(ctx context.Context, repo, ref, dir string) ([]string, error) {
	p := c.repoPath(repo) + "/contents"
	if dir != "" && dir != "." {
		p += "/" + escapePath(dir)
	}
	var items []struct {
		Name string `json:"name"`
	}
	if err := c.do(ctx, http.MethodGet, p, url.Values{"ref": {ref}}, nil, &items); err != nil {
		return nil, classify(err, biz.ErrFileNotFound)
	}
	out := make([]string, 0, len(items))
	for _, e := range items {
		out = append(out, e.Name)
	}
	return out, nil
}

// ListTree implements biz.SCMClient.
func (c *githubClient) ListTree(ctx context.Context, repo, ref, dir string) ([]biz.TreeEntry, error) {
	p := c.repoPath(repo) + "/contents"
	if dir != "" && dir != "." {
		p += "/" + escapePath(dir)
	}
	var items []struct {
		Name string `json:"name"`
		Type string `json:"type"` // dir | file | symlink | submodule
	}
	if err := c.do(ctx, http.MethodGet, p, url.Values{"ref": {ref}}, nil, &items); err != nil {
		return nil, classify(err, biz.ErrFileNotFound)
	}
	out := make([]biz.TreeEntry, 0, len(items))
	for _, e := range items {
		out = append(out, biz.TreeEntry{Name: e.Name, Dir: e.Type == "dir"})
	}
	return out, nil
}

// ResolveRef implements biz.SCMClient.
func (c *githubClient) ResolveRef(ctx context.Context, repo, ref string) (string, error) {
	var commit struct {
		SHA string `json:"sha"`
	}
	if err := c.do(ctx, http.MethodGet, c.repoPath(repo)+"/commits/"+url.PathEscape(ref), nil, nil, &commit); err != nil {
		return "", classify(err, fmt.Errorf("%w: ref %q not found", biz.ErrInputsInvalid, ref))
	}
	return commit.SHA, nil
}

// CreateWebhook implements biz.SCMClient.
func (c *githubClient) CreateWebhook(ctx context.Context, repo, hookURL, secret string) error {
	var hooks []struct {
		ID     int64             `json:"id"`
		Config map[string]string `json:"config"`
	}
	if err := c.do(ctx, http.MethodGet, c.repoPath(repo)+"/hooks", url.Values{"per_page": {fmt.Sprint(scmPageSize)}}, nil, &hooks); err != nil {
		return classify(err, fmt.Errorf("%w: repository %q not found", biz.ErrSCMInvalid, repo))
	}
	body := map[string]any{
		"active": true, "events": []string{"push", "pull_request", "issue_comment"}, // issue_comment：合并请求评论命令
		"config": map[string]string{"url": hookURL, "content_type": "json", "secret": secret, "insecure_ssl": "0"},
	}
	if c.gitea {
		body["type"] = "gitea"
		body["events"] = []string{"push", "pull_request", "issue_comment", "pull_request_comment"}
	}
	for _, h := range hooks {
		if h.Config["url"] == hookURL {
			return classify(c.do(ctx, http.MethodPatch, fmt.Sprintf("%s/hooks/%d", c.repoPath(repo), h.ID), nil, body, nil), nil)
		}
	}
	return classify(c.do(ctx, http.MethodPost, c.repoPath(repo)+"/hooks", nil, body, nil), nil)
}

// SetCommitStatus implements biz.SCMClient.
func (c *githubClient) SetCommitStatus(ctx context.Context, repo, sha string, st biz.CommitStatus) error {
	state := st.State
	if st.State == biz.CommitRunning {
		state = "pending"
	}
	body := map[string]any{"state": state, "context": st.Context, "description": st.Description, "target_url": st.TargetURL}
	return classify(c.do(ctx, http.MethodPost, c.repoPath(repo)+"/statuses/"+url.PathEscape(sha), nil, body, nil), nil)
}

// CommentMergeRequest implements biz.SCMClient（issue comments API，PR 与 issue 同号）。
func (c *githubClient) CommentMergeRequest(ctx context.Context, repo string, iid int64, marker, body string) error {
	path := fmt.Sprintf("%s/issues/%d/comments", c.repoPath(repo), iid)
	var comments []struct {
		ID   int64  `json:"id"`
		Body string `json:"body"`
	}
	if err := c.do(ctx, http.MethodGet, path, url.Values{"per_page": {fmt.Sprint(scmPageSize)}}, nil, &comments); err != nil {
		return classify(err, fmt.Errorf("%w: pull request #%d not found", biz.ErrSCMInvalid, iid))
	}
	for _, cm := range comments {
		if strings.Contains(cm.Body, marker) {
			return classify(c.do(ctx, http.MethodPatch, fmt.Sprintf("%s/issues/comments/%d", c.repoPath(repo), cm.ID), nil, map[string]any{"body": body}, nil), nil)
		}
	}
	return classify(c.do(ctx, http.MethodPost, path, nil, map[string]any{"body": body}, nil), nil)
}

// escapePath 逐段转义路径（保留 /）。
func escapePath(p string) string {
	parts := strings.Split(strings.Trim(p, "/"), "/")
	for i, s := range parts {
		parts[i] = url.PathEscape(s)
	}
	return strings.Join(parts, "/")
}
