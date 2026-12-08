package biz

import (
	"context"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/operator"
)

// requestID 这次操作写审计时用的请求 ID：操作审计中间件给写请求生成的服务端请求 ID（= 操作日志那一行的
// 主键，两边能互相找到）；没有时（只读入口、WebSocket 终端、后台任务）自己生成一个，与原先一致。
// 生成失败返回空串——审计照写，只是关联不上。
func requestID(ctx context.Context) string {
	if id := operator.RequestID(ctx); id != "" {
		return id
	}
	id, err := idgen.NewID()
	if err != nil {
		return ""
	}
	return id
}
