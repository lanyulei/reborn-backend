package biz

import "context"

// RunAnyLane 测试用：先跑快车道，没有可做的再跑 AI 摘要车道（生产里两条车道各自一个循环）。
func (uc *ActionUsecase) RunAnyLane(ctx context.Context) (int, error) {
	if n, err := uc.Run(ctx); n > 0 || err != nil {
		return n, err
	}
	return uc.RunSlow(ctx)
}
