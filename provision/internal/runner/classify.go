package runner

import (
	"strings"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// failureCategory 把执行器与云接口的报错归成几类（pc.ErrCat*），页面据此给出常见原因的本地化说明；原文照留在
// message 里。归不进去返回空串。
//
// 只做关键词匹配，不求准确率：各家云的错误码没有统一约定，同一类报错在不同云、不同产品上写法不同。因此
//   - 宁可漏归（返回空串，页面只显示原文），不可错归：每类只收辨识度高的词；
//   - 顺序即优先级，越具体的越先：限流（RequestLimitExceeded）排在配额（LimitExceeded）前面，
//     认证失败（Forbidden / Unauthorized）排在通用的「不允许」前面。
//
// 匹配前统一转小写并去掉空白：云的错误码有的写成驼峰（QuotaExceeded.Quota），有的用点分（AuthFailure.SignatureFailure）。
func failureCategory(text string) string {
	if text == "" {
		return ""
	}
	t := strings.ToLower(text)
	rules := []struct {
		category string
		patterns []string
	}{
		// 被限流：稍后重试即可。阿里云 Throttling*、腾讯云 RequestLimitExceeded、HTTP 429。
		{pc.ErrCatThrottled, []string{"throttl", "ratelimit", "rate limit", "requestlimit", "toomanyrequests", "flow control", "http 429", "status 429"}},
		// 配额不足：要申请提额。阿里云 *Quota*、腾讯云 LimitExceeded（不含上面的 RequestLimit）、账户限制。
		{pc.ErrCatQuota, []string{"quota", "limitexceed", "limit exceed", "exceeded your", "account limitation"}},
		// 库存不足：换个可用区 / 规格。
		{pc.ErrCatOutOfStock, []string{"stock", "soldout", "sold out", "inventory is insufficient", "not enough resources"}},
		// 凭据无权限或被拒绝：子账号未授权、密钥错、令牌过期。
		{pc.ErrCatPermission, []string{
			"forbidden", "unauthorized", "unauthori", "not authorized", "no permission", "accessdenied",
			"authfailure", "invalidaccesskey", "invalidaccesskeyid", "signaturedoesnotmatch", "signature failure",
			"securitytoken", "tokenexpired", "token has expired", "http 403", "http 401",
		}},
		// 依赖的资源不存在：镜像、可用区、实例规格、专有网络、子网。
		{pc.ErrCatNotFound, []string{"notfound", "not found", "not exist", "doesn't exist", "does not exist", "http 404"}},
		// 资源状态冲突：正被另一个操作占用、状态不对、已存在。
		// 阿里云一类状态冲突的错误码是「Incorrect<资源>Status」（IncorrectInstanceStatus、IncorrectVpcStatus…），
		// 逐个列不现实：同时出现 incorrect 与 status 即按冲突。
		{pc.ErrCatConflict, []string{
			"conflict", "already exist", "alreadyexists", "incorrectstatus", "incorrect status",
			"not in correct status", "status is not", "in use by", "operation.inprogress", "locked by", "http 409",
			"incorrectinstancestatus", "incorrectvpcstatus", "incorrectdiskstatus", "incorrectloadbalancerstatus",
		}},
		// 参数不合法或冲突：规格与可用区不匹配、缺少必填项、取值越界、不支持的操作。
		{pc.ErrCatInvalidParam, []string{
			"invalidparameter", "invalid parameter", "invalid argument", "invalidvalue",
			"invalid value", "invalidformat", "missing required", "unsupported", "not supported", "notsupported",
			"deprecated", "malformed", "validation", "http 400", "http 422",
		}},
		// 网络不通或超时：云接口、镜像源、状态后端连不上。
		{pc.ErrCatTimeout, []string{
			"timeout", "timed out", "deadline exceeded", "connection refused", "connection reset",
			"no such host", "i/o timeout", "network is unreachable", "tls handshake",
		}},
	}
	for _, rule := range rules {
		for _, p := range rule.patterns {
			if strings.Contains(t, p) {
				return rule.category
			}
		}
	}
	return ""
}
