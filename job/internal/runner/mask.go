package runner

import (
	"github.com/lanyulei/reborn/backend/kit/jobcontract"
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

// taskSecrets 一个任务里全部需要掩码的值：登录私钥 / 密码、提权密码、Git 令牌或私钥，
// 以及 Git 令牌的 Basic 认证编码（git 报错时可能回显请求头）。
func taskSecrets(t *jobcontract.Task) []string {
	out := []string{t.Credential.Secret, t.Credential.BecomeSecret, t.Git.Secret}
	if t.Git.Type == jobcontract.GitAuthToken {
		out = append(out, basicAuth(gitUser(t.Git), t.Git.Secret))
	}
	return out
}

// gitUser 令牌认证用的用户名：未填时用占位用户名 git（多数平台只看令牌）。请求头与掩码目标都取它，
// 两者必须是同一个值。
func gitUser(auth jobcontract.GitAuth) string {
	if auth.Username == "" {
		return "git"
	}
	return auth.Username
}
