package server

import (
	"net/http"
	"regexp"
	"strings"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/opcode"
	"github.com/lanyulei/reborn/backend/kit/httpx"

	"google.golang.org/protobuf/proto"
)

// 请求体上限：通用 8MiB（httpx.LimitRequestBody）；个别接口在 proto 上用 system.v1.body_limit_bytes 声明自己的上限
// （>0）或声明「不在 core 限制、流式转给数据面」（-1）。过滤器跑在路由之前，所以按接口的 HTTP 路由模板匹配
// 请求方法与路径；没有声明的一律通用上限。规则只在 proto 上一份，这里不再按路径前后缀特判。

type bodyLimitRule struct {
	method string
	path   *regexp.Regexp
	limit  int64
}

// bodyLimitRules 启动期由注册表算一次。
var bodyLimitRules = func() []bodyLimitRule {
	var rules []bodyLimitRule
	for _, e := range opcode.All() {
		if e.Method == nil {
			continue
		}
		opts := e.Method.Options()
		if opts == nil || !proto.HasExtension(opts, v1.E_BodyLimitBytes) {
			continue
		}
		limit, _ := proto.GetExtension(opts, v1.E_BodyLimitBytes).(int64)
		if limit == 0 {
			continue
		}
		method, path := opcode.HTTPRoute(e.Method)
		if method == "" || path == "" {
			continue
		}
		rules = append(rules, bodyLimitRule{method: method, path: routeTemplateRegexp(path), limit: limit})
	}
	return rules
}()

// routeTemplateRegexp 把 google.api.http 的路径模板编译成正则：{field} 匹配一段，{field=**} 匹配余下全部。
func routeTemplateRegexp(template string) *regexp.Regexp {
	var b strings.Builder
	b.WriteString("^")
	rest := template
	for {
		i := strings.IndexByte(rest, '{')
		if i < 0 {
			b.WriteString(regexp.QuoteMeta(rest))
			break
		}
		b.WriteString(regexp.QuoteMeta(rest[:i]))
		j := strings.IndexByte(rest[i:], '}')
		if j < 0 {
			b.WriteString(regexp.QuoteMeta(rest[i:]))
			break
		}
		if strings.Contains(rest[i:i+j], "=**") {
			b.WriteString(".+")
		} else {
			b.WriteString("[^/]+")
		}
		rest = rest[i+j+1:]
	}
	b.WriteString("$")
	return regexp.MustCompile(b.String())
}

// bodyLimitFilter kratos HTTP Filter：按接口声明选上限。
func bodyLimitFilter(next http.Handler) http.Handler {
	general := httpx.LimitRequestBody(next)
	limited := make([]http.Handler, len(bodyLimitRules))
	for i, rule := range bodyLimitRules {
		limited[i] = httpx.LimitRequestBodyN(next, rule.limit)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for i, rule := range bodyLimitRules {
			if r.Method == rule.method && rule.path.MatchString(r.URL.Path) {
				limited[i].ServeHTTP(w, r)
				return
			}
		}
		general.ServeHTTP(w, r)
	})
}
