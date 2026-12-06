package biz

import (
	"encoding/json"
	"strings"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// Gitee webhook 的事件头（X-Gitee-Event）取值。
const (
	giteeEventPush = "Push Hook"
	giteeEventTag  = "Tag Push Hook"
	giteeEventMR   = "Merge Request Hook"
)

// giteePayload Gitee webhook 载荷（Push Hook / Tag Push Hook / Merge Request Hook 共用的字段）。
type giteePayload struct {
	Ref     string `json:"ref"`
	After   string `json:"after"`
	Before  string `json:"before"`
	Deleted bool   `json:"deleted"`
	Project struct {
		PathWithNamespace string `json:"path_with_namespace"`
		URL               string `json:"url"`
	} `json:"project"`
	Repository struct {
		PathWithNamespace string `json:"path_with_namespace"`
		URL               string `json:"url"`
	} `json:"repository"`
	Sender struct {
		Login string `json:"login"`
		Email string `json:"email"`
	} `json:"sender"`
	Pusher struct {
		Login string `json:"login"`
		Email string `json:"email"`
	} `json:"pusher"`
	HeadCommit *struct {
		ID        string `json:"id"`
		Message   string `json:"message"`
		Timestamp string `json:"timestamp"`
		URL       string `json:"url"`
	} `json:"head_commit"`
	Commits []struct {
		ID        string   `json:"id"`
		Message   string   `json:"message"`
		Timestamp string   `json:"timestamp"`
		URL       string   `json:"url"`
		Added     []string `json:"added"`
		Modified  []string `json:"modified"`
		Removed   []string `json:"removed"`
	} `json:"commits"`
	Action      string `json:"action"`
	PullRequest *struct {
		Number  int64  `json:"number"`
		Title   string `json:"title"`
		HTMLURL string `json:"html_url"`
		Draft   bool   `json:"draft"`
		State   string `json:"state"`
		Head    struct {
			Ref  string `json:"ref"`
			SHA  string `json:"sha"`
			Repo *struct {
				PathWithNamespace string `json:"path_with_namespace"`
			} `json:"repo"`
		} `json:"head"`
		Base struct {
			Ref  string `json:"ref"`
			Repo *struct {
				PathWithNamespace string `json:"path_with_namespace"`
			} `json:"repo"`
		} `json:"base"`
		User struct {
			Login string `json:"login"`
		} `json:"user"`
	} `json:"pull_request"`
}

// parseGitee 解析 Gitee 的 Push Hook / Tag Push Hook / Merge Request Hook 载荷；其它事件返回 Kind 为空。
func parseGitee(event string, body []byte) (*parsedWebhook, error) {
	var p giteePayload
	if err := json.Unmarshal(body, &p); err != nil {
		return nil, ErrWebhookInvalid
	}
	repo, repoURL := p.Project.PathWithNamespace, p.Project.URL
	if repo == "" {
		repo, repoURL = p.Repository.PathWithNamespace, p.Repository.URL
	}
	out := &parsedWebhook{Repo: repo}
	author, email := p.Sender.Login, p.Sender.Email
	if author == "" {
		author, email = p.Pusher.Login, p.Pusher.Email
	}
	switch event {
	case giteeEventPush, giteeEventTag:
		out.Event = cc.Event{Ref: p.Ref, SHA: p.After, BeforeSHA: p.Before, Author: author, AuthorEmail: email, URL: repoURL}
		out.Deleted = p.Deleted || strings.Trim(p.After, "0") == ""
		if strings.HasPrefix(p.Ref, "refs/tags/") {
			out.Kind, out.Event.Tag = "tag", strings.TrimPrefix(p.Ref, "refs/tags/")
		} else {
			out.Kind, out.Event.Branch = "push", strings.TrimPrefix(p.Ref, "refs/heads/")
		}
		if p.HeadCommit != nil {
			out.Event.Message, out.Event.URL = firstLineOf(p.HeadCommit.Message), p.HeadCommit.URL
			if p.HeadCommit.ID == p.After {
				out.Event.CommitTime = normCommitTime(p.HeadCommit.Timestamp)
			}
		}
		paths := map[string]struct{}{}
		for _, c := range p.Commits {
			if c.ID == p.After && out.Event.Message == "" {
				out.Event.Message, out.Event.URL = firstLineOf(c.Message), c.URL
			}
			if c.ID == p.After && out.Event.CommitTime == "" {
				out.Event.CommitTime = normCommitTime(c.Timestamp)
			}
			for _, list := range [][]string{c.Added, c.Modified, c.Removed} {
				for _, f := range list {
					paths[f] = struct{}{}
				}
			}
		}
		for f := range paths {
			out.Event.Paths = append(out.Event.Paths, f)
		}
		out.SkipCI = skipCI(out.Event.Message)
	case giteeEventMR:
		pr := p.PullRequest
		if pr == nil || (p.Action != "open" && p.Action != "update" && p.Action != "reopen") || (pr.State != "" && pr.State != "open") {
			return out, nil
		}
		fork := pr.Head.Repo != nil && pr.Base.Repo != nil && pr.Head.Repo.PathWithNamespace != pr.Base.Repo.PathWithNamespace
		out.Kind = "merge_request"
		out.Event = cc.Event{
			Ref: "refs/heads/" + pr.Head.Ref, Branch: pr.Head.Ref, SHA: pr.Head.SHA, Message: firstLineOf(pr.Title), Author: firstNonEmpty(pr.User.Login, author), URL: pr.HTMLURL,
			MR: &cc.MergeRequest{IID: pr.Number, Title: pr.Title, SourceBranch: pr.Head.Ref, TargetBranch: pr.Base.Ref, Fork: fork, Draft: pr.Draft, URL: pr.HTMLURL},
		}
	}
	return out, nil
}
