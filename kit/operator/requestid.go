package operator

import "context"

type requestIDKey struct{}

// WithRequestID 注入本次请求的服务端请求 ID（空串等价于未注入）。
//
// core 的操作审计中间件为每个「会改数据」的请求生成一个 ID，同时用作那一行操作日志的主键；各域写自己的变更
// 记录（资源变更历史、容器操作审计……）时取它填 request_id，两边就能互相找到。它由服务端生成，不取自客户端的头。
func WithRequestID(ctx context.Context, id string) context.Context {
	if id == "" {
		return ctx
	}
	return context.WithValue(ctx, requestIDKey{}, id)
}

// RequestID 取本次请求的服务端请求 ID；未注入（只读请求、后台任务）返回空串。
func RequestID(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}
