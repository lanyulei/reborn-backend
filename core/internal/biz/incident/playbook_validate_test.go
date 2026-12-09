package biz

import (
	"context"
	"testing"
)

// anyMatchers 匹配条件编译桩：一律通过。
type anyMatchers struct{}

func (anyMatchers) Compile([]Matcher) (MatcherSet, error) { return nil, nil }

// 只有操作文档、没有可执行步骤的预案是合法的，也不要求代理执行人；一旦有步骤，代理执行人必填。
func TestPlaybookValidateDocOnly(t *testing.T) {
	t.Parallel()
	d := &testDeps{Dir: fakeDirectory{}, Matchers: anyMatchers{}, Flows: &viewFlows{}, Logger: testLogger()}
	uc := &PlaybookUsecase{d: d.core(), x: d.integ()}

	docOnly := PlaybookSpec{Name: "数据库主从切换手册", Doc: "1. 确认主库不可用\n2. 提升从库"}
	if _, err := uc.validate(context.Background(), &docOnly); err != nil {
		t.Fatalf("validate(doc-only) = %v, want nil", err)
	}
	withStep := PlaybookSpec{Name: "回滚", Steps: []PlaybookStep{{Name: "回滚发布", Kind: "workflow", Ref: "rollback", Approval: ApprovalDirect, Risk: RiskLow}}}
	if _, err := uc.validate(context.Background(), &withStep); !ErrPlaybookInvalid.Is(err) {
		t.Fatalf("validate(steps without agent user) = %v, want ErrPlaybookInvalid", err)
	}
}

// 「走既有审批」是保留值：已保存的预案仍能通过校验，自动批准的判定与「直接执行」逐项相同。
func TestApprovalExistingBehavesAsDirect(t *testing.T) {
	t.Parallel()
	settings := DefaultSettings()
	for _, sev := range []int32{SeverityS1, SeverityS2, SeverityS3, SeverityS4} {
		for _, auto := range []bool{true, false} {
			for _, proposer := range []int32{ActorUser, ActorSystem} {
				for _, risk := range []int32{RiskLow, RiskMedium, RiskHigh} {
					inc := &Incident{Severity: sev, AutoApprove: auto}
					direct := autoApproved(ApprovalDirect, proposer, risk, inc, settings)
					if got := autoApproved(ApprovalExisting, proposer, risk, inc, settings); got != direct {
						t.Fatalf("autoApproved(existing) = %v, direct = %v (S%d auto=%v proposer=%d risk=%d)", got, direct, sev, auto, proposer, risk)
					}
				}
			}
		}
	}
}

// 改进项类型的展示名与界面一致（3 = 监控）。
func TestItemKindLabel(t *testing.T) {
	t.Parallel()
	want := map[int32]string{ItemFix: "修复", ItemPrevent: "预防", ItemDetect: "监控", ItemProcess: "流程"}
	for k, label := range want {
		if got := itemKindLabel(k); got != label {
			t.Fatalf("itemKindLabel(%d) = %q, want %q", k, got, label)
		}
	}
}
