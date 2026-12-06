package biz

import (
	"encoding/json"
	"strconv"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// 合并请求评论事件的解析（纯函数）。签名校验在 TriggerUsecase.Webhook 里已完成；这里只把四个平台的评论载荷归一。
// 事件头取值：GitLab「Note Hook」（评论对象是 MergeRequest）、GitHub「issue_comment」（action = created、issue 带
// pull_request）、Gitea「issue_comment」/「pull_request_comment」（is_pull）、Gitee「Note Hook」（评论对象是 PullRequest）。

const (
	gitlabEventNote = "Note Hook"
	giteeEventNote  = "Note Hook"
	githubEventNote = "issue_comment"
	giteaEventPRNot = "pull_request_comment"
)

// mrNote 一条合并请求评论。
type mrNote struct {
	Repo   string
	IID    int64
	NoteID string
	// Author 评论人在代码平台的登录名。
	Author string
	Body   string
}

// parseNote 载荷是合并请求下新增的评论时返回它，否则返回 nil（包括：不是评论事件、评论在 issue / 提交上、编辑或删除评论、载荷不合法）。
func parseNote(kind int32, h WebhookHeaders, body []byte) *mrNote {
	var n *mrNote
	switch kind {
	case cc.SCMGitLab:
		if h.GitlabEvent == gitlabEventNote {
			n = parseGitLabNote(body)
		}
	case cc.SCMGitHub:
		if h.GithubEvent == githubEventNote {
			n = parseGitHubNote(body)
		}
	case cc.SCMGitea:
		if h.GiteaEvent == githubEventNote || h.GiteaEvent == giteaEventPRNot {
			n = parseGitHubNote(body)
		}
	case cc.SCMGitee:
		if h.GiteeEvent == giteeEventNote {
			n = parseGiteeNote(body)
		}
	}
	if n == nil || n.IID <= 0 || n.NoteID == "" || n.NoteID == "0" || len(n.NoteID) > 64 || !cc.ValidRepoPath(n.Repo) {
		return nil
	}
	return n
}

func parseGitLabNote(body []byte) *mrNote {
	var p struct {
		User struct {
			Username string `json:"username"`
		} `json:"user"`
		Project struct {
			Path string `json:"path_with_namespace"`
		} `json:"project"`
		Attrs struct {
			ID           int64  `json:"id"`
			Note         string `json:"note"`
			NoteableType string `json:"noteable_type"` //nolint:misspell // GitLab 的字段名
			System       bool   `json:"system"`
			Action       string `json:"action"`
		} `json:"object_attributes"`
		MergeRequest *struct {
			IID int64 `json:"iid"`
		} `json:"merge_request"`
	}
	if json.Unmarshal(body, &p) != nil || p.Attrs.NoteableType != "MergeRequest" || p.MergeRequest == nil || p.Attrs.System {
		return nil
	}
	// 新版 GitLab 带 action（create / update）：编辑评论不重复执行。
	if p.Attrs.Action != "" && p.Attrs.Action != "create" {
		return nil
	}
	return &mrNote{
		Repo: p.Project.Path, IID: p.MergeRequest.IID, NoteID: strconv.FormatInt(p.Attrs.ID, 10),
		Author: p.User.Username, Body: p.Attrs.Note,
	}
}

// parseGitHubNote GitHub / Gitea 的 issue_comment（两家同构；Gitea 另有 is_pull）。
func parseGitHubNote(body []byte) *mrNote {
	var p struct {
		Action string `json:"action"`
		IsPull *bool  `json:"is_pull"`
		Issue  struct {
			Number      int64           `json:"number"`
			PullRequest json.RawMessage `json:"pull_request"`
		} `json:"issue"`
		Comment struct {
			ID   int64  `json:"id"`
			Body string `json:"body"`
			User struct {
				Login string `json:"login"`
			} `json:"user"`
		} `json:"comment"`
		Repository struct {
			FullName string `json:"full_name"`
		} `json:"repository"`
	}
	if json.Unmarshal(body, &p) != nil || p.Action != "created" {
		return nil
	}
	isPull := len(p.Issue.PullRequest) > 0 && string(p.Issue.PullRequest) != "null"
	if p.IsPull != nil {
		isPull = *p.IsPull
	}
	if !isPull {
		return nil
	}
	return &mrNote{
		Repo: p.Repository.FullName, IID: p.Issue.Number, NoteID: strconv.FormatInt(p.Comment.ID, 10),
		Author: p.Comment.User.Login, Body: p.Comment.Body,
	}
}

func parseGiteeNote(body []byte) *mrNote {
	var p struct {
		Action       string `json:"action"`
		NoteableType string `json:"noteable_type"` //nolint:misspell // Gitee 的字段名
		Comment      struct {
			ID   int64  `json:"id"`
			Body string `json:"body"`
			User struct {
				Login string `json:"login"`
			} `json:"user"`
		} `json:"comment"`
		PullRequest *struct {
			Number int64 `json:"number"`
		} `json:"pull_request"`
		Project struct {
			Path string `json:"path_with_namespace"`
		} `json:"project"`
		Repository struct {
			Path string `json:"path_with_namespace"`
		} `json:"repository"`
	}
	if json.Unmarshal(body, &p) != nil || p.NoteableType != "PullRequest" || p.PullRequest == nil {
		return nil
	}
	if p.Action != "" && p.Action != "comment" {
		return nil
	}
	return &mrNote{
		Repo: firstNonEmpty(p.Project.Path, p.Repository.Path), IID: p.PullRequest.Number, NoteID: strconv.FormatInt(p.Comment.ID, 10),
		Author: p.Comment.User.Login, Body: p.Comment.Body,
	}
}
