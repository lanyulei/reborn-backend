package plugin

import "context"

// redactMinLen 短于它的值不脱敏：一两个字符的「凭据」会把日志里所有相同的字符都换掉。
const redactMinLen = 4

type secretsKey struct{}

// WithSecrets 返回带有「本次调用里的敏感值」的 ctx（凭据、令牌等）。以它调用宿主的 Manager.Call 时，这些值在
// 插件的输出写进宿主日志之前、以及在插件返回的错误信息里，都会被替换成星号（脱敏在 kit/plugin/host 实现）。
//
// 这只挡得住原样输出：插件把凭据编码、截断或拆开之后再输出的，替换不到。短于 4 个字符的值不处理。
func WithSecrets(ctx context.Context, secrets ...string) context.Context {
	kept := make([]string, 0, len(secrets))
	for _, s := range secrets {
		if len(s) >= redactMinLen {
			kept = append(kept, s)
		}
	}
	if len(kept) == 0 {
		return ctx
	}
	return context.WithValue(ctx, secretsKey{}, append(Secrets(ctx), kept...))
}

// Secrets 返回 ctx 里由 WithSecrets 带上的敏感值；没有则为 nil。
func Secrets(ctx context.Context) []string {
	s, _ := ctx.Value(secretsKey{}).([]string)
	return s
}
