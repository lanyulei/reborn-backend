package biz

import (
	"context"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// CheckUsecase 定时与事件触发的只读核对（设计 7.4）：
//   - 定时：栈距上次核对（或上次尝试）超过 Config.CheckInterval 即提交一次只读核对；
//   - 事件：别处请求了核对（审计日志里服务 / 自动化身份的写操作、外部写操作被发现、漂移项关闭、豁免删除）。
//
// 提交的是普通的只读核对运行（只读凭据、不写状态、不改云上资源），发起人为空、触发来源记为 schedule / event；
// 执行引擎派发时把系统发起的运行排在人提交的之后。
//
// 多实例：领取时对栈行加排它锁并跳过被锁的栈，提交运行走与人工提交同一段判定（submitRun：栈「在途运行」位的
// 条件占用），两个实例不会给同一个栈各提交一次。每次尝试——无论是否提交成功——都记下尝试时间并清掉事件请求，
// 所以提交不了的栈（恢复后尚未核对、状态版本恢复中）不会一直排在队首挡住后面的。
type CheckUsecase struct {
	k *Kernel
}

// NewCheckUsecase new a CheckUsecase.
func NewCheckUsecase(k *Kernel) *CheckUsecase { return &CheckUsecase{k: k} }

// checkJob 一次核对提交：栈与同一事务里读到的全局控制。
type checkJob struct {
	stack *Stack
	ctl   *Control
}

// Run 为一批到期或被请求核对的栈提交只读核对，返回处理的栈数。
func (uc *CheckUsecase) Run(ctx context.Context) (int, error) {
	interval := uc.k.Config.CheckInterval
	if uc.k.Config.CheckOff {
		interval = 0
	}
	return drain(ctx, uc.k, "provision-check",
		func(ctx context.Context, tx txrun.Tx, exclude []string) (*checkJob, error) {
			// 加锁顺序：控制行（共享）→ 栈行（ClaimCheckDue 里）。
			ctl, err := uc.k.Controls.Share(ctx, tx)
			if err != nil {
				return nil, err
			}
			s, err := uc.k.Stacks.ClaimCheckDue(ctx, tx, interval, int(uc.k.Config.CheckMaxQueued), exclude)
			if err != nil || s == nil {
				return nil, err
			}
			return &checkJob{stack: s, ctl: ctl}, nil
		},
		func(j *checkJob) string { return j.stack.ID },
		uc.checkOne)
}

// checkOne 在一个事务里为一个栈提交只读核对（栈行已由领取语句加锁）。提交不了不算失败：记下尝试，下个周期再来。
func (uc *CheckUsecase) checkOne(ctx context.Context, tx txrun.Tx, j *checkJob) error {
	s := j.stack
	runID, err := idgen.NewID()
	if err != nil {
		return err
	}
	trigger := pc.TriggerSchedule
	if s.CheckRequestTime != nil {
		trigger = pc.TriggerEvent
	}
	_, err = uc.k.submitRun(ctx, tx, j.ctl, s, runSpec{ID: runID, Kind: pc.RunCheck, Trigger: trigger})
	if err != nil && !isRefusal(err) {
		return err
	}
	if err != nil {
		uc.k.Log.DebugContext(ctx, "provision-check: stack skipped", "stack", s.ID, "trigger", trigger, "reason", err)
	}
	// 无论提交成没成都记下这次尝试；事件请求只在提交成功后清掉——提交不了的（围栏等待期等）留着，稍后再试。
	return uc.k.Stacks.TouchCheck(ctx, tx, s.ID, err == nil)
}

// isRefusal 这个错误是不是状态机的拒绝（栈此刻不接受这次运行），而不是故障。模板版本用了平台清单之外的 provider
// （ErrTemplateRejected，见 checkProviderSources）同样是拒绝：不能让这样的栈每一轮都按失败处理、挡住后面的。
func isRefusal(err error) bool {
	return kerrIs(err, ErrStackBusy) || kerrIs(err, ErrStackState) || kerrIs(err, ErrPendingStateOpen) || kerrIs(err, ErrFenced) ||
		kerrIs(err, ErrInvalid) || kerrIs(err, ErrNotFound) || kerrIs(err, ErrTemplateRejected)
}
