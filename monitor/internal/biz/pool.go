package biz

import (
	"context"
	"fmt"
	"log/slog"
)

// TaskPool 一条领取循环的工作池（评估任务与记录规则任务共用）：至多同时执行 Batch 个任务，空出槽位就按空闲
// 槽数再领取，不等上一批全部结束——否则批里一个又慢又成功的查询（不触发熔断）会让整条循环在它跑完之前
// 不再领取任何任务。
//
// 与逐批等待相比不变的：并发上限仍是 Batch（槽数），任务仍带着本循环的属主令牌领取（租约围栏），每个任务
// 仍在不受取消的 ctx 上按自己的超时跑完，领取后发现 ctx 已取消仍整批归还。
//
// RunOnce 只由所属循环的那一个 goroutine 调用；Drain 在循环停止后调用。
type TaskPool struct {
	// slots 正在执行的任务各占一格；freed 有任务结束时的通知（容量 1，丢通知无妨：等待方每次醒来都重新看 slots）。
	slots chan struct{}
	freed chan struct{}
	// fill 领取并启动任务（各用例自己的 RunOnce 前半段），返回领取数。
	fill func(ctx context.Context, p *TaskPool) (int, error)
}

func newTaskPool(size int, fill func(ctx context.Context, p *TaskPool) (int, error)) *TaskPool {
	return &TaskPool{slots: make(chan struct{}, max(size, 1)), freed: make(chan struct{}, 1), fill: fill}
}

// RunOnce 按空闲槽数领取并启动任务，返回领取数（> 0 时循环立即进入下一轮）。启动后槽位全满时等到空出一个
// 再返回：等待放在返回之前而不是下一轮的开头，停机（循环不再开始新迭代）之后就不会再领取新任务。
func (p *TaskPool) RunOnce(ctx context.Context) (int, error) {
	n, err := p.fill(ctx, p)
	for len(p.slots) == cap(p.slots) {
		select {
		case <-p.freed:
		case <-ctx.Done():
			return n, err
		}
	}
	return n, err
}

// Drain 等在途任务全部结束或 ctx 结束（停机：已开始的任务跑完再退出）。
func (p *TaskPool) Drain(ctx context.Context) {
	for len(p.slots) > 0 {
		select {
		case <-p.freed:
		case <-ctx.Done():
			return
		}
	}
}

// done 一个任务结束：让出槽位并通知等待方。
func (p *TaskPool) done() {
	<-p.slots
	select {
	case p.freed <- struct{}{}:
	default:
	}
}

// claimAndRun 按空闲槽数领取到期任务并各自启动执行，不等它们结束；返回领取数。
func (p *TaskPool) claimAndRun(ctx context.Context, tasks TaskRepo, token string, o EvaluatorOptions, log *slog.Logger,
	run func(ctx context.Context, task *Task),
) (int, error) {
	// 只有本 goroutine 占槽，别的 goroutine 只会让出：这里读到的空闲数只会偏小。
	free := cap(p.slots) - len(p.slots)
	if free == 0 {
		return 0, nil
	}
	claimed, err := tasks.Claim(ctx, token, free, o.Lease, o.QueryTimeoutMax, leaseMargin)
	if err != nil {
		return 0, fmt.Errorf("claim tasks: %w", err)
	}
	work := context.WithoutCancel(ctx)
	if ctx.Err() != nil {
		releaseTasks(work, tasks, token, claimed, 0, log)
		return len(claimed), nil
	}
	for i, task := range claimed {
		if i >= free {
			// 仓储返回的比要的多（不该发生）：多出的归还，不突破并发上限。
			releaseTasks(work, tasks, token, claimed[i:], 0, log)
			break
		}
		p.slots <- struct{}{}
		go func() {
			defer p.done()
			defer recoverTask(work, tasks, task, log)
			run(work, task)
		}()
	}
	return len(claimed), nil
}
