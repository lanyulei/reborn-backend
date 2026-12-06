package biz

import (
	"testing"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// TestDecideAutoRollback 自动回滚的判定：哪些发布回滚、哪些记原因跳过、哪些不在范围内。
func TestDecideAutoRollback(t *testing.T) {
	// 基线：环境开了「失败 + 告警」，一次已写过目标后失败的普通发布，之前有成功的发布可回滚。
	failed := autoRollbackFacts{
		By: autoRollbackByFailure, Kind: cc.ReleaseDeploy, Status: cc.ReleaseFailed, Applied: true,
		Mode: cc.AutoRollbackAlert, FeatureOn: true, HasTarget: true,
	}
	alerted := failed
	alerted.By, alerted.Status, alerted.Applied = autoRollbackByAlert, cc.ReleaseSucceeded, false
	with := func(f autoRollbackFacts, mut func(*autoRollbackFacts)) autoRollbackFacts {
		mut(&f)
		return f
	}
	cases := []struct {
		name  string
		facts autoRollbackFacts
		want  autoRollbackAction
	}{
		{"失败且已写过目标", failed, autoRollbackDo},
		{"只应用配置的发布同样回滚", with(failed, func(f *autoRollbackFacts) { f.Kind = cc.ReleaseConfig }), autoRollbackDo},
		{"成功后观察窗内有告警", alerted, autoRollbackDo},
		{"回滚不再回滚", with(failed, func(f *autoRollbackFacts) { f.Kind = cc.ReleaseRollback }), autoRollbackIgnore},
		{"自动回滚产生的发布不再回滚", with(failed, func(f *autoRollbackFacts) { f.IsAutoRB = true }), autoRollbackIgnore},
		{"发布单内的发布由发布单负责", with(failed, func(f *autoRollbackFacts) { f.InTrain = true }), autoRollbackIgnore},
		{"已处理过", with(failed, func(f *autoRollbackFacts) { f.Processed = true }), autoRollbackIgnore},
		{"功能开关关闭", with(failed, func(f *autoRollbackFacts) { f.FeatureOn = false }), autoRollbackIgnore},
		{"环境未开启", with(failed, func(f *autoRollbackFacts) { f.Mode = cc.AutoRollbackOff }), autoRollbackIgnore},
		{"被取消的发布", with(failed, func(f *autoRollbackFacts) { f.Status = cc.ReleaseCancelled }), autoRollbackIgnore},
		{"审批未通过的发布", with(failed, func(f *autoRollbackFacts) { f.Status = cc.ReleaseRejected }), autoRollbackIgnore},
		{"环境只开了失败回滚时不看告警", with(alerted, func(f *autoRollbackFacts) { f.Mode = cc.AutoRollbackFailure }), autoRollbackIgnore},
		{"灰度被人中止", with(failed, func(f *autoRollbackFacts) { f.HumanAborted = true }), autoRollbackSkip},
		{"失败前没有写过任何目标", with(failed, func(f *autoRollbackFacts) { f.Applied = false }), autoRollbackSkip},
		{"没有可回滚的成功发布", with(failed, func(f *autoRollbackFacts) { f.HasTarget = false }), autoRollbackSkip},
		{"之后已有更新的成功发布", with(alerted, func(f *autoRollbackFacts) { f.HasTarget, f.Superseded = false, true }), autoRollbackSkip},
		{"环境已锁定", with(failed, func(f *autoRollbackFacts) { f.EnvLocked = true }), autoRollbackSkip},
		{"维护模式", with(alerted, func(f *autoRollbackFacts) { f.Maintenance = true }), autoRollbackSkip},
	}
	for _, c := range cases {
		got, why := decideAutoRollback(c.facts)
		if got != c.want {
			t.Errorf("%s: got %d (%s), want %d", c.name, got, why, c.want)
		}
		if (got == autoRollbackSkip) != (why != "") {
			t.Errorf("%s: a reason must be given exactly when skipping, got %q", c.name, why)
		}
	}
}

// TestDeployApplied 由部署作业的进度判断环境是否已被改动。
func TestDeployApplied(t *testing.T) {
	job := func(status int32, ref string, outputs map[string]string) []*Job {
		return []*Job{
			{Spec: cc.JobSpec{Uses: "builtin/checkout@1"}, Status: cc.JobSucceeded},
			{Spec: cc.JobSpec{Uses: "platform/" + cc.PlatformDeployTarget + "@1"}, Status: status, ExternalRef: ref, Outputs: outputs},
		}
	}
	cases := []struct {
		name string
		jobs []*Job
		want bool
	}{
		{"没有部署作业", nil, false},
		{"第一个目标就被拒绝", job(cc.JobFailed, "", map[string]string{"target_index": "0"}), false},
		{"只开了变更单（被驳回）", job(cc.JobFailed, "chg-1", map[string]string{"target_index": "0", "change_ids": "chg-1"}), false},
		{"写完第一个目标后第二个失败", job(cc.JobFailed, "", map[string]string{"target_index": "0", "targets_applied": "1"}), true},
		{"第二个目标的变更单失败", job(cc.JobFailed, "chg-2", map[string]string{"target_index": "1"}), true},
		{"Helm 升级中途失败", job(cc.JobFailed, helmExternalRef+"web", nil), true},
		{"部署成功、就绪观察失败", job(cc.JobSucceeded, "", map[string]string{"targets_done": "2"}), true},
	}
	for _, c := range cases {
		if got := deployApplied(c.jobs); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}
