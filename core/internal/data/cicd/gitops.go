package data

import (
	"context"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
)

// AddGitOpsCommitTx implements biz.ReleaseRepo.
func (r *releaseRepo) AddGitOpsCommitTx(ctx context.Context, tx biz.Tx, id, commit string) error {
	if _, err := tx.Exec(ctx, "UPDATE cicd_release SET gitops_commits = array_append(gitops_commits, $2::text) WHERE id = $1 AND NOT ($2::text = ANY(gitops_commits))", id, commit); err != nil {
		return fmt.Errorf("add cicd release gitops commit: %w", err)
	}
	return nil
}

// gitopsCommits 把 cicd_release.gitops_commits（repo@sha）转成领域类型。
func gitopsCommits(refs []string) []biz.GitOpsCommit {
	if len(refs) == 0 {
		return nil
	}
	out := make([]biz.GitOpsCommit, 0, len(refs))
	for _, ref := range refs {
		out = append(out, biz.ParseGitOpsCommit(ref))
	}
	return out
}
