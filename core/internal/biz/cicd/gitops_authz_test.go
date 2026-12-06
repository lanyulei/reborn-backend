package biz

import (
	"testing"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// TestGitOpsNeedsRight 位置授权的判定：自己的仓库不需要；外部仓库需要，除非已保存的外部绑定「写到哪里」没变。
func TestGitOpsNeedsRight(t *testing.T) {
	app := &Application{ScmSourceID: "s1", Repo: "team/app"}
	ext := func(mut func(g *GitOpsDeploy)) *GitOpsDeploy {
		g := &GitOpsDeploy{ScmSourceID: "s1", Repo: "other/config", Branch: "main", Path: "envs/${TIER}/k.yaml", Kind: cc.GitOpsYAMLPath, Key: "image"}
		if mut != nil {
			mut(g)
		}
		return g
	}
	saved := &AppEnv{Method: cc.DeployGitOps, Config: DeployConfig{GitOps: ext(nil)}, Variables: map[string]string{"TIER": "dev", "X": "1"}}
	cases := []struct {
		name string
		cur  *AppEnv
		next *GitOpsDeploy
		vars map[string]string
		want bool
	}{
		{"own repo", nil, &GitOpsDeploy{ScmSourceID: "s1", Repo: "Team/App", Branch: "main", Path: "k.yaml"}, nil, false},
		{"own repo on another source", nil, &GitOpsDeploy{ScmSourceID: "s2", Repo: "team/app"}, nil, true},
		{"new external", nil, ext(nil), nil, true},
		{"external replacing another method", &AppEnv{Method: cc.DeploySetImage}, ext(nil), nil, true},
		{"unchanged external, other variable edited", saved, ext(func(g *GitOpsDeploy) { g.CommitMessage, g.WaitSync = "m", true }), map[string]string{"TIER": "dev", "X": "2"}, false},
		{"path variable edited", saved, ext(nil), map[string]string{"TIER": "prod", "X": "1"}, true},
		{"path variable removed", saved, ext(nil), map[string]string{"X": "1"}, true},
		{"branch changed", saved, ext(func(g *GitOpsDeploy) { g.Branch = "release" }), saved.Variables, true},
		{"path changed", saved, ext(func(g *GitOpsDeploy) { g.Path = "envs/prod/k.yaml" }), saved.Variables, true},
		{"key changed", saved, ext(func(g *GitOpsDeploy) { g.Key = "spec.image" }), saved.Variables, true},
		{"repo changed", saved, ext(func(g *GitOpsDeploy) { g.Repo = "third/config" }), saved.Variables, true},
	}
	for _, c := range cases {
		if got := gitopsNeedsRight(app, c.cur, c.next, c.vars); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}
