package runner

import (
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/secretmask"
)

// 凭据掩码的规则只在 kit/secretmask 写一份（三个域的执行节点共用）；本文件只保留「这个域的任务里哪些值算凭据」。
// 包内沿用原来的名字，调用处与测试不变。

// maskText 凭据在日志与错误信息里的替身。
const maskText = secretmask.Text

// masker 见 secretmask.Masker：Mask 一次性处理完整文本，Write / Flush 流式处理一条输出流（非并发安全）。
type masker = secretmask.Masker

// newMasker 由凭据明文构造。
func newMasker(secrets ...string) *masker { return secretmask.New(secrets...) }

// basicAuth HTTP Basic 认证的凭据编码。
func basicAuth(user, password string) string { return secretmask.BasicAuth(user, password) }

// taskSecrets 一个任务里全部需要掩码的值：密文变量、代码源令牌、镜像仓库口令，以及令牌的 Basic 认证编码
// （git / docker 报错时可能回显请求头）。
func taskSecrets(t *cc.Task) []string {
	var out []string
	for _, v := range t.Secrets {
		out = append(out, v)
	}
	if t.Checkout != nil && t.Checkout.Auth.Password != "" {
		// 与 checkout 实际发出的请求头一致：用户名为空时用 oauth2。
		out = append(out, t.Checkout.Auth.Password, basicAuth(firstNonEmpty(t.Checkout.Auth.Username, "oauth2"), t.Checkout.Auth.Password))
	}
	for _, r := range t.Registries {
		if r.Password != "" {
			out = append(out, r.Password, basicAuth(r.Username, r.Password))
		}
	}
	return out
}
