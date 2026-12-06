package service

import (
	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
)

func toGitOpsDeploy(g *v1.GitOpsDeploy) *biz.GitOpsDeploy {
	if g == nil {
		return nil
	}
	return &biz.GitOpsDeploy{
		ScmSourceID: g.GetScmSourceId(), Repo: g.GetRepo(), Branch: g.GetBranch(), Path: g.GetPath(), Kind: g.GetKind(),
		ImageName: g.GetImageName(), Pin: g.GetPin(), Key: g.GetKey(), ValueFormat: g.GetValueFormat(), Doc: g.GetDoc(),
		ImageKey: g.GetImageKey(), TagKey: g.GetTagKey(), CommitMessage: g.GetCommitMessage(), WaitSync: g.GetWaitSync(),
	}
}

func toProtoGitOpsDeploy(g *biz.GitOpsDeploy) *v1.GitOpsDeploy {
	if g == nil {
		return nil
	}
	return &v1.GitOpsDeploy{
		ScmSourceId: g.ScmSourceID, Repo: g.Repo, Branch: g.Branch, Path: g.Path, Kind: g.Kind,
		ImageName: g.ImageName, Pin: g.Pin, Key: g.Key, ValueFormat: g.ValueFormat, Doc: g.Doc,
		ImageKey: g.ImageKey, TagKey: g.TagKey, CommitMessage: g.CommitMessage, WaitSync: g.WaitSync,
	}
}

func toProtoGitOpsCommits(items []biz.GitOpsCommit) []*v1.CicdGitOpsCommit {
	out := make([]*v1.CicdGitOpsCommit, 0, len(items))
	for _, c := range items {
		out = append(out, &v1.CicdGitOpsCommit{Repo: c.Repo, Sha: c.SHA, Url: c.URL})
	}
	return out
}

func toProtoGitOpsFiles(items []biz.GitOpsFilePreview) []*v1.CicdGitOpsFilePreview {
	out := make([]*v1.CicdGitOpsFilePreview, 0, len(items))
	for _, f := range items {
		p := &v1.CicdGitOpsFilePreview{
			Repo: f.Repo, Branch: f.Branch, Path: f.Path, Changed: f.Changed, Error: f.Error,
			Added: int32(f.Added), Removed: int32(f.Removed), //nolint:gosec // 行数有上限（DiffLines 每侧至多 2000 行）
		}
		for _, l := range f.Lines {
			p.Lines = append(p.Lines, &v1.CicdDiffLine{Op: l.Op, Text: l.Text})
		}
		out = append(out, p)
	}
	return out
}
