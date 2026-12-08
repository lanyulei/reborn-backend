package netguard

import (
	"net/url"
	"strings"
)

// SameOrigin 报告两个 http(s) 地址是否指向同一个目标：协议 + 主机 + 端口。主机不区分大小写、忽略尾点，
// 缺省端口按协议补齐（http 80，其余 443）。解析不了或没有主机的地址按不同处理。
//
// 用途：只写不读的凭据只属于保存它时的那个目标——更新配置时换了目标而不重新提交凭据，各域都据此拒绝。
func SameOrigin(a, b string) bool {
	ua, errA := url.Parse(a)
	ub, errB := url.Parse(b)
	if errA != nil || errB != nil || ua.Host == "" || ub.Host == "" {
		return false
	}
	host := func(u *url.URL) string { return strings.ToLower(strings.TrimSuffix(u.Hostname(), ".")) }
	port := func(u *url.URL) string {
		if p := u.Port(); p != "" {
			return p
		}
		if strings.EqualFold(u.Scheme, "http") {
			return "80"
		}
		return "443"
	}
	return strings.EqualFold(ua.Scheme, ub.Scheme) && host(ua) == host(ub) && port(ua) == port(ub)
}
