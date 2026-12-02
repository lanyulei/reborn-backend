package workq

import "context"

// Walk 水位线读取：从某个位置之后按键序分页读取并逐条处理，给出新的水位线。
//
// 规则（审计里反复出错的地方，写成一份）：
//   - 按键严格升序读取（Read 只返回 after 之后的）；同一时刻的多条靠键里的第二分量（ID）定序，不会漏也不会重。
//   - 水位线只在一条处理成功之后越过它；处理失败的那条：水位线停在它之前（下一轮从它重读），
//     ContinueAfterFailure 决定这一轮是停下还是继续处理后面的（继续时后面成功的条目**不**推进水位线——
//     否则失败的那条会被越过）。
//   - 一轮至多读 MaxPages 页；读满页数上限、后面还有时报告 Backlog，调用方据此让循环立即续跑。
//   - 跨批重复（「取号早、提交晚」的事务落在水位线之前）不在这里处理：调用方按需从水位线之前一段距离开始重读
//     并自行去重（已处理集合 / 唯一键）。
//
// K 是游标键（int64 序号、(时间, ID) 组合等），Less 给出它的全序。
type Walk[T any, K any] struct {
	// Read 返回 after 之后按键升序的至多 limit 条。
	Read func(ctx context.Context, after K, limit int) ([]T, error)
	// Key 条目的游标键。
	Key func(item T) K
	// Less 键的全序。
	Less func(a, b K) bool
	// Handle 处理一条；返回 error 表示这条没处理成。
	Handle func(ctx context.Context, item T) error
	// Batch 每页条数；MaxPages 一轮至多读的页数（≤0 = 1 页）。
	Batch    int
	MaxPages int
	// ContinueAfterFailure 一条失败后是否继续处理同轮后面的条目（水位线仍停在失败那条之前）。
	ContinueAfterFailure bool
}

// Walked 一轮的结果。
type Walked[K any] struct {
	// Mark 新的水位线：有失败就是失败那条之前的位置，否则是最后一条处理成功的键（没读到任何条目时等于入参）。
	Mark K
	// Failed 第一条处理失败的错误（ContinueAfterFailure 时后面的失败不覆盖它）；nil = 全部成功。
	Failed error
	// Backlog 读满页数上限、后面还有没读的。
	Backlog bool
	// Processed 处理成功的条数。
	Processed int
}

// Run 从 from 之后开始走一轮。读取出错原样返回（Walked 给出此前已推进到的水位线）。
func (w Walk[T, K]) Run(ctx context.Context, from K) (Walked[K], error) {
	out := Walked[K]{Mark: from}
	cursor := from
	var stuck *K
	pages := max(w.MaxPages, 1)
	batch := max(w.Batch, 1)
	for page := 1; ; page++ {
		items, err := w.Read(ctx, cursor, batch)
		if err != nil {
			return out, err
		}
		for _, it := range items {
			before := cursor
			k := w.Key(it)
			cursor = k
			if err := w.Handle(ctx, it); err != nil {
				if stuck == nil {
					stuck = &before
					out.Failed = err
					out.Mark = before
				}
				if !w.ContinueAfterFailure {
					return out, nil
				}
				continue
			}
			out.Processed++
			if stuck == nil && w.Less(out.Mark, k) {
				out.Mark = k
			}
		}
		if len(items) < batch {
			return out, nil
		}
		if page >= pages {
			out.Backlog = true
			return out, nil
		}
	}
}
