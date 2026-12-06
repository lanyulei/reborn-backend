package data

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
)

// 合并请求的头提交（评论命令用）：各平台的「取单个合并请求」接口。

// MergeRequestHead implements biz.SCMClient.
func (c *gitlabClient) MergeRequestHead(ctx context.Context, repo string, iid int64) (sha, source, target string, fork bool, err error) {
	var mr struct {
		SHA          string `json:"sha"`
		SourceBranch string `json:"source_branch"`
		TargetBranch string `json:"target_branch"`
		SourceProj   int64  `json:"source_project_id"`
		TargetProj   int64  `json:"target_project_id"`
	}
	if err := c.do(ctx, http.MethodGet, fmt.Sprintf("%s/merge_requests/%d", c.project(repo), iid), nil, nil, &mr); err != nil {
		return "", "", "", false, classify(err, fmt.Errorf("%w: merge request !%d not found", biz.ErrSCMInvalid, iid))
	}
	return mr.SHA, mr.SourceBranch, mr.TargetBranch, mr.SourceProj != 0 && mr.SourceProj != mr.TargetProj, nil
}

// pullHead GitHub / Gitea / Gitee 的 pull 对象里与头提交有关的字段（三家同构）。头仓库已被删除时 repo 为 null：按派生处理。
type pullHead struct {
	Head struct {
		Ref  string `json:"ref"`
		SHA  string `json:"sha"`
		Repo *struct {
			FullName string `json:"full_name"`
		} `json:"repo"`
	} `json:"head"`
	Base struct {
		Ref  string `json:"ref"`
		Repo *struct {
			FullName string `json:"full_name"`
		} `json:"repo"`
	} `json:"base"`
}

func (p pullHead) result() (sha, source, target string, fork bool) {
	fork = p.Head.Repo == nil || p.Base.Repo == nil || p.Head.Repo.FullName != p.Base.Repo.FullName
	return p.Head.SHA, p.Head.Ref, p.Base.Ref, fork
}

// MergeRequestHead implements biz.SCMClient.
func (c *githubClient) MergeRequestHead(ctx context.Context, repo string, iid int64) (sha, source, target string, fork bool, err error) {
	var p pullHead
	if err := c.do(ctx, http.MethodGet, fmt.Sprintf("%s/pulls/%d", c.repoPath(repo), iid), nil, nil, &p); err != nil {
		return "", "", "", false, classify(err, fmt.Errorf("%w: pull request #%d not found", biz.ErrSCMInvalid, iid))
	}
	sha, source, target, fork = p.result()
	return sha, source, target, fork, nil
}

// MergeRequestHead implements biz.SCMClient.
func (c *giteeClient) MergeRequestHead(ctx context.Context, repo string, iid int64) (sha, source, target string, fork bool, err error) {
	var p pullHead
	if err := c.call(ctx, http.MethodGet, fmt.Sprintf("%s/pulls/%d", c.repoPath(repo), iid), nil, nil, &p); err != nil {
		return "", "", "", false, classify(err, fmt.Errorf("%w: pull request #%d not found", biz.ErrSCMInvalid, iid))
	}
	sha, source, target, fork = p.result()
	return sha, source, target, fork, nil
}

// ---------------------------------------------------------------------------
// 合并请求下的单条评论（评论命令用）：webhook 载荷里的评论人与正文只凭共享密钥认证，执行前按评论 ID 用代码源令牌
// 重新取一遍，以代码平台的应答为准。
// ---------------------------------------------------------------------------

// noteID 评论 ID 须是正整数（来自载荷，拼进路径前复核）。
func noteID(id string) (int64, error) {
	n, err := strconv.ParseInt(id, 10, 64)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%w: invalid note id", biz.ErrSCMInvalid)
	}
	return n, nil
}

// MergeRequestNote implements biz.SCMClient（路径自带合并请求号：评论不在这个合并请求下即 404）。
func (c *gitlabClient) MergeRequestNote(ctx context.Context, repo string, iid int64, id string) (*biz.MRNote, error) {
	n, err := noteID(id)
	if err != nil {
		return nil, err
	}
	var note struct {
		Body   string `json:"body"`
		System bool   `json:"system"`
		Author struct {
			ID       int64  `json:"id"`
			Username string `json:"username"`
		} `json:"author"`
	}
	if err := c.do(ctx, http.MethodGet, fmt.Sprintf("%s/merge_requests/%d/notes/%d", c.project(repo), iid, n), nil, nil, &note); err != nil {
		return nil, classify(err, fmt.Errorf("%w: note %d not found on merge request !%d", biz.ErrSCMInvalid, n, iid))
	}
	if note.System || note.Author.ID == 0 {
		return nil, fmt.Errorf("%w: note %d is not a user comment", biz.ErrSCMInvalid, n)
	}
	return &biz.MRNote{AuthorLogin: note.Author.Username, AuthorID: strconv.FormatInt(note.Author.ID, 10), Body: note.Body}, nil
}

// issueComment GitHub / Gitea 的 issue 评论、Gitee 的 pull 评论里用得到的字段。
type issueComment struct {
	Body string `json:"body"`
	User struct {
		ID    int64  `json:"id"`
		Login string `json:"login"`
	} `json:"user"`
	// IssueURL / PullRequestURL 评论所属的 issue / pull 的地址（末段是编号）：GitHub 只有 issue_url，Gitea 两个都有，
	// Gitee 是 pull_request_url。
	IssueURL       string `json:"issue_url"`
	PullRequestURL string `json:"pull_request_url"`
}

// note 复核评论确实挂在这个合并请求下（评论接口按评论 ID 取，不带合并请求号）。strict 为假时应答里没有所属地址也放行。
func (ic issueComment) note(iid int64, id int64, strict bool) (*biz.MRNote, error) {
	owned, known := false, false
	for _, raw := range []string{ic.IssueURL, ic.PullRequestURL} {
		if raw == "" {
			continue
		}
		known = true
		if u, err := url.Parse(raw); err == nil && strings.HasSuffix(strings.TrimRight(u.Path, "/"), "/"+strconv.FormatInt(iid, 10)) {
			owned = true
		}
	}
	if (known && !owned) || (!known && strict) || ic.User.ID == 0 {
		return nil, fmt.Errorf("%w: comment %d does not belong to pull request #%d", biz.ErrSCMInvalid, id, iid)
	}
	return &biz.MRNote{AuthorLogin: ic.User.Login, AuthorID: strconv.FormatInt(ic.User.ID, 10), Body: ic.Body}, nil
}

// MergeRequestNote implements biz.SCMClient（GitHub / Gitea：合并请求的评论即 issue 评论）。
func (c *githubClient) MergeRequestNote(ctx context.Context, repo string, iid int64, id string) (*biz.MRNote, error) {
	n, err := noteID(id)
	if err != nil {
		return nil, err
	}
	var ic issueComment
	if err := c.do(ctx, http.MethodGet, fmt.Sprintf("%s/issues/comments/%d", c.repoPath(repo), n), nil, nil, &ic); err != nil {
		return nil, classify(err, fmt.Errorf("%w: comment %d not found", biz.ErrSCMInvalid, n))
	}
	return ic.note(iid, n, true)
}

// MergeRequestNote implements biz.SCMClient。Gitee v5：GET /repos/{owner}/{repo}/pulls/comments/{id}（与本适配器更新评论
// 用的 PATCH 同一路径）。假设：应答与 GitHub 的评论同构（body、user.id / login），所属合并请求在 pull_request_url 里；
// 该字段缺失时无法复核归属，只按评论 ID 取到的作者与正文为准。
func (c *giteeClient) MergeRequestNote(ctx context.Context, repo string, iid int64, id string) (*biz.MRNote, error) {
	n, err := noteID(id)
	if err != nil {
		return nil, err
	}
	var ic issueComment
	if err := c.call(ctx, http.MethodGet, fmt.Sprintf("%s/pulls/comments/%d", c.repoPath(repo), n), nil, nil, &ic); err != nil {
		return nil, classify(err, fmt.Errorf("%w: comment %d not found", biz.ErrSCMInvalid, n))
	}
	return ic.note(iid, n, false)
}
