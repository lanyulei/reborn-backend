package operator

import "context"

// Actor 操作者的展示信息快照：登录名与来源 IP。与操作者 ID 分开放，是因为它们只用于留痕
// （变更记录里的「谁、从哪里」），不参与任何判定。
type Actor struct {
	// Name 登录名。
	Name string
	// IP 客户端 IP。
	IP string
}

type actorKey struct{}

// WithActor 注入操作者的登录名与来源 IP（零值等价于未注入）。由传输层在鉴权后调用。
func WithActor(ctx context.Context, actor Actor) context.Context {
	if actor == (Actor{}) {
		return ctx
	}
	return context.WithValue(ctx, actorKey{}, actor)
}

// ActorFrom 取操作者的登录名与来源 IP；未注入（匿名接口、后台任务、测试）返回零值。
func ActorFrom(ctx context.Context) Actor {
	actor, _ := ctx.Value(actorKey{}).(Actor)
	return actor
}
