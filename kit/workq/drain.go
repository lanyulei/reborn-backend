package workq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
)

// errDrainEmpty 本轮没有可领取的行。
var errDrainEmpty = errors.New("workq: nothing to drain")

// RowHandler 逐行事务处理一张发件箱 / 队列表所需的动作。Tx 是调用方的事务句柄类型（本包不依赖具体实现）。
type RowHandler[T any, Tx any] struct {
	// Claim 在事务内行锁领取一行（FOR UPDATE SKIP LOCKED；exclude 为本轮已失败、不要再领的行）；没有可领取的
	// 返回 nil。
	Claim func(ctx context.Context, tx Tx, exclude []string) (*T, error)
	// ID 行的标识（进 exclude 与日志）。
	ID func(row *T) string
	// Process 在同一事务内处理这一行；返回 nil 表示该行已终结（随事务提交）。
	Process func(ctx context.Context, tx Tx, row *T) error
	// Fail 事务回滚后独立记一次失败（attempts +1、原因、达到上限即丢弃），见 RecordFailure；只有记账本身失败
	// 才返回 error。nil = 不记失败，首次失败即停止本轮并返回该错误（没有失败次数列的队列）。
	Fail func(ctx context.Context, row *T, cause error) error
}

// DrainOptions 一轮的边界。
type DrainOptions struct {
	// Name 日志与错误文本里的队列名。
	Name string
	// Batch 一轮至多处理（成功 + 失败）的行数；≤0 取 1。
	Batch int
	// MaxConsecutiveFailures 连续失败这么多行即收手并返回 error（系统性故障）；≤0 取 1。
	MaxConsecutiveFailures int
}

// Drain 逐行事务处理一批：每行一个事务——领取与处理一起提交，处理失败整行回滚后另记一次失败、本轮不再碰它；
// 领取本身失败（数据库不可用）或正在停机时不记失败次数，留给下一轮。返回处理成功的行数；error 只代表系统性
// 失败（领取不了、记不了账、连续多行失败）。
//
// 用于「处理 = 几条写入，同一事务提交」的发件箱（通知派发、平台事件、执行结束通知）；处理含外部调用、
// 不能在事务里等的队列用 Runner。
func Drain[T any, Tx any](ctx context.Context, within func(ctx context.Context, fn func(tx Tx) error) error, o DrainOptions, h RowHandler[T, Tx]) (int, error) {
	batch := max(o.Batch, 1)
	maxStreak := max(o.MaxConsecutiveFailures, 1)
	var failed []string
	var last error
	done, streak := 0, 0
	for done+len(failed) < batch && streak < maxStreak {
		var row *T
		err := within(ctx, func(tx Tx) error {
			var err error
			if row, err = h.Claim(ctx, tx, failed); err != nil {
				return err
			}
			if row == nil {
				return errDrainEmpty
			}
			return h.Process(ctx, tx, row)
		})
		switch {
		case errors.Is(err, errDrainEmpty):
			return done, nil
		case err == nil:
			done++
			streak = 0
		case row == nil || ctx.Err() != nil:
			// 领取本身失败（数据库不可用）或正在停机：不记失败次数，留给下一轮。
			return done, err
		case h.Fail == nil:
			return done, fmt.Errorf("%s: row %s: %w", o.Name, h.ID(row), err)
		default:
			failed = append(failed, h.ID(row))
			streak++
			last = err
			if err := h.Fail(ctx, row, err); err != nil {
				return done, err
			}
		}
	}
	if streak >= maxStreak {
		return done, fmt.Errorf("%s: %d consecutive rows failed, last: %w", o.Name, streak, last)
	}
	return done, nil
}

// RecordFailure 事务回滚后独立记一次失败的通用写法：不受停机取消影响（停机中途失败的行也要留下次数）、
// 独立超时；record 执行「attempts +1、记原因、达到上限即置为已丢弃」的单语句并报告是否已丢弃。
// 丢弃记 error 级日志、将重试记 warn；只有 record 本身失败才返回 error（带上原始失败）。
func RecordFailure(ctx context.Context, log *slog.Logger, what string, attrs []any, cause error,
	record func(ctx context.Context, reason string) (dropped bool, err error),
) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultFinishTimeout)
	defer cancel()
	dropped, err := record(ctx, Truncate(cause.Error(), defaultReasonBytes))
	if err != nil {
		return fmt.Errorf("%s: %w (record failure: %w)", what, cause, err)
	}
	if log == nil {
		return nil
	}
	if dropped {
		log.ErrorContext(ctx, what+" dropped after too many failures", append(attrs, "error", cause)...)
	} else {
		log.WarnContext(ctx, what+" failed, will retry after backoff", append(attrs, "error", cause)...)
	}
	return nil
}
