package data

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// ---------------------------------------------------------------------------
// 写文件（GitOps：把镜像提交到配置仓库）。四个平台都是「读出版本标记 → 带标记更新」的乐观并发：
//   - GitLab：标记 = 文件最近一次提交（last_commit_id），经 commits API 的 update 动作提交（应答带提交号）；
//   - GitHub / Gitea / Gitee：标记 = 文件的 blob sha，经 contents API 更新。
// 提交人是令牌的身份。错误说明里的应答体先抹掉令牌再带出（Gitee 的令牌在查询串 / 请求体里，平台可能原样回显）。
// ---------------------------------------------------------------------------

// fileRev contents API（GitHub / Gitea / Gitee）与 GitLab files API 的读取应答里用得到的字段。
type fileRev struct {
	Type         string `json:"type"`
	Encoding     string `json:"encoding"`
	Content      string `json:"content"`
	Size         int    `json:"size"`
	SHA          string `json:"sha"`
	LastCommitID string `json:"last_commit_id"`
}

// decode 取内容：不是普通文件按不存在处理；超过上限拒绝。
func (f fileRev) decode(path string) ([]byte, error) {
	if f.Type != "" && f.Type != "file" {
		return nil, biz.ErrFileNotFound
	}
	if f.Size > biz.GitOpsMaxFileBytes {
		return nil, kerrors.New(int(biz.ErrGitOpsInvalid.Code), biz.ErrGitOpsInvalid.Reason, fmt.Sprintf("file %s exceeds %d bytes", path, biz.GitOpsMaxFileBytes))
	}
	return decodeContent(f.Encoding, f.Content)
}

// writeRejected 各平台「分支保护 / 规则集 / 推送规则拒绝了这次提交」的应答特征（状态码各不相同：GitHub 用 409，
// GitLab 用 400 / 403，Gitea 用 403 / 422）。writeStale 「文件自读取之后被改过」的应答特征：GitLab 400
// 「…has changed since you started editing it」；GitHub 409 「<path> does not match <sha>」「is at <sha> but expected <sha>」；
// Gitea 422 「sha does not match [given: …, expected: …]」。
var (
	writeRejected = []string{"protected", "rule violation", "through a pull request", "not allowed to push", "push rule", "hook declined"}
	writeStale    = []string{"changed since", "does not match", "but expected"}
)

func containsAny(s string, subs []string) bool {
	for _, sub := range subs {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}

// writeError 把写文件相关调用的错误归到领域错误，并抹掉应答体里可能回显的令牌：
//   - 401 / 403，以及 400 / 409 / 422 里带保护分支 / 规则集 / 推送规则特征的 → ErrSCMForbidden（重试无益，先于冲突判断）；
//   - 400 / 409 / 422 里带「文件已被改过」特征的 → ErrSCMConflict（调用方重读后重试）。bare409 为真（Gitee：其冲突应答
//     的文案未见于文档，沿用「409 即冲突」的假设）时其余 409 也算冲突；GitHub 的其余 409（空仓库等）不算；
//   - 404（以及 GitLab 用 400 表达的文件 / 分支不存在）→ ErrFileNotFound；其余 → ErrSCMUnreachable。
func writeError(err error, token string, bare409 bool) error {
	var he *httpError
	if !errors.As(err, &he) {
		return err
	}
	body := he.Body
	if token != "" {
		body = strings.ReplaceAll(body, token, "***")
	}
	lower := strings.ToLower(body)
	write := he.Status == http.StatusBadRequest || he.Status == http.StatusConflict || he.Status == http.StatusUnprocessableEntity
	switch {
	case he.Status == http.StatusUnauthorized, he.Status == http.StatusForbidden, write && containsAny(lower, writeRejected):
		return fmt.Errorf("%w (%d): %s", biz.ErrSCMForbidden, he.Status, body)
	case write && containsAny(lower, writeStale), he.Status == http.StatusConflict && bare409:
		return fmt.Errorf("%w (%d)", biz.ErrSCMConflict, he.Status)
	case he.Status == http.StatusNotFound,
		he.Status == http.StatusBadRequest && (strings.Contains(lower, "doesn't exist") || strings.Contains(lower, "when you are on a branch")):
		return biz.ErrFileNotFound
	}
	return fmt.Errorf("%w: code platform returned %d: %s", biz.ErrSCMUnreachable, he.Status, body)
}

func encodeContent(content []byte) string { return base64.StdEncoding.EncodeToString(content) }

// GetFileRev implements biz.SCMClient.
func (c *gitlabClient) GetFileRev(ctx context.Context, repo, ref, path string) ([]byte, string, error) {
	var f fileRev
	if err := c.do(ctx, http.MethodGet, c.project(repo)+"/repository/files/"+url.PathEscape(path), url.Values{"ref": {ref}}, nil, &f); err != nil {
		return nil, "", writeError(err, c.token, false)
	}
	content, err := f.decode(path)
	return content, f.LastCommitID, err
}

// CommitFile implements biz.SCMClient.
func (c *gitlabClient) CommitFile(ctx context.Context, repo, branch, path string, content []byte, message, rev string) (string, error) {
	body := map[string]any{
		"branch": branch, "commit_message": message,
		"actions": []map[string]any{{
			"action": "update", "file_path": path, "content": encodeContent(content), "encoding": "base64", "last_commit_id": rev,
		}},
	}
	var commit struct {
		ID string `json:"id"`
	}
	if err := c.do(ctx, http.MethodPost, c.project(repo)+"/repository/commits", nil, body, &commit); err != nil {
		return "", writeError(err, c.token, false)
	}
	return commit.ID, nil
}

// contentsCommit contents API 更新文件的应答。
type contentsCommit struct {
	Commit struct {
		SHA string `json:"sha"`
	} `json:"commit"`
}

// GetFileRev implements biz.SCMClient.
func (c *githubClient) GetFileRev(ctx context.Context, repo, ref, path string) ([]byte, string, error) {
	var f fileRev
	if err := c.do(ctx, http.MethodGet, c.repoPath(repo)+"/contents/"+escapePath(path), url.Values{"ref": {ref}}, nil, &f); err != nil {
		return nil, "", writeError(err, c.token, false)
	}
	content, err := f.decode(path)
	return content, f.SHA, err
}

// CommitFile implements biz.SCMClient.
func (c *githubClient) CommitFile(ctx context.Context, repo, branch, path string, content []byte, message, rev string) (string, error) {
	body := map[string]any{"branch": branch, "message": message, "content": encodeContent(content), "sha": rev}
	var out contentsCommit
	if err := c.do(ctx, http.MethodPut, c.repoPath(repo)+"/contents/"+escapePath(path), nil, body, &out); err != nil {
		return "", writeError(err, c.token, false)
	}
	return out.Commit.SHA, nil
}

// GetFileRev implements biz.SCMClient.
func (c *giteeClient) GetFileRev(ctx context.Context, repo, ref, path string) ([]byte, string, error) {
	var f fileRev
	if err := c.call(ctx, http.MethodGet, c.repoPath(repo)+"/contents/"+escapePath(path), url.Values{"ref": {ref}}, nil, &f); err != nil {
		return nil, "", writeError(err, c.token, true)
	}
	content, err := f.decode(path)
	return content, f.SHA, err
}

// CommitFile implements biz.SCMClient.
func (c *giteeClient) CommitFile(ctx context.Context, repo, branch, path string, content []byte, message, rev string) (string, error) {
	body := map[string]any{"branch": branch, "message": message, "content": encodeContent(content), "sha": rev}
	var out contentsCommit
	if err := c.call(ctx, http.MethodPut, c.repoPath(repo)+"/contents/"+escapePath(path), nil, body, &out); err != nil {
		return "", writeError(err, c.token, true)
	}
	return out.Commit.SHA, nil
}
