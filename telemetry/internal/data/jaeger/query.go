package jaeger

import (
	"encoding/json"
	"net/url"
	"slices"
	"strconv"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
)

// maxFanoutServices 请求没给 service 时至多逐个去查的服务数；范围覆盖的服务更多时要求用户先选服务。
const maxFanoutServices = 20

// searchServices 决定一次检索要查哪些服务。Jaeger 的检索接口必须带 service：
//   - 请求给了 service：它必须在允许集合内（用例层已判过，这里再判一次，适配器不依赖调用方）；
//   - 没给，且范围里每个 Grant 都限定了 service：逐个查这些服务再合并；
//   - 没给，且范围不限定 service（不受限，或有 Grant 没有 service 条件）：没法枚举，要求用户选一个服务。
func searchServices(scope tc.Scope, service string) ([]string, error) {
	if service != "" {
		if !biz.ServiceAllowed(scope, service) {
			return nil, tc.Errorf(tc.ReasonScopeDenied, "service is outside your data scope")
		}
		return []string{service}, nil
	}
	needService := tc.Errorf(tc.ReasonQueryInvalid, "a service must be selected to search traces on a Jaeger datasource")
	if scope.Unrestricted {
		return nil, needService
	}
	var services []string
	for _, g := range scope.Grants {
		constrained := false
		for _, c := range g.Conds {
			if c.Field == tc.StdService {
				constrained = true
				services = append(services, c.Values...)
			}
		}
		if !constrained {
			return nil, needService
		}
	}
	slices.Sort(services)
	services = slices.Compact(services)
	if len(services) == 0 || len(services) > maxFanoutServices {
		return nil, needService
	}
	return services, nil
}

// pushdownTags 范围里能下推成 Jaeger 等值 tag 的条件：每个 Grant 都带、且都是同一个单值的非 service 条件
// （例如所有 Grant 都要求 namespace = shop）。Jaeger 的 tag 只有等值、条件之间只有合取，多值条件与各 Grant
// 不一致的条件表达不了，留给用例层按 SpanStd 复核。下推只为让后端少返回范围外的链路（limit 不被白白占掉），
// 不承担强制的职责——强制由 service 判定与复核保证。
//
// 下推后的语义是「命中检索条件的那个 span 自己在范围内」（tag 与 service / operation 作用在同一个 span 上，
// Jaeger 的 tag 匹配同时看 span 标签与进程标签），比复核的「链路里至少有一个范围内的 span」更严。
func pushdownTags(scope tc.Scope, m tc.Mapping) map[string]string {
	if scope.Unrestricted || len(scope.Grants) == 0 {
		return nil
	}
	out := map[string]string{}
	for _, c := range scope.Grants[0].Conds {
		key := m.Field(c.Field)
		if c.Field == tc.StdService || len(c.Values) != 1 || key == "" {
			continue
		}
		shared := true
		for _, g := range scope.Grants[1:] {
			if !slices.ContainsFunc(g.Conds, func(o tc.Cond) bool {
				return o.Field == c.Field && len(o.Values) == 1 && o.Values[0] == c.Values[0]
			}) {
				shared = false
				break
			}
		}
		if shared {
			out[key] = c.Values[0]
		}
	}
	return out
}

// searchParams 把检索条件翻译成 /api/traces 的查询串。pushdown 是范围下推的 tag。返回 false 表示条件自相矛盾
// （同一个 tag 被要求等于两个不同的值），结果必为空，不必发请求。
//
// Jaeger 的参数：start / end 是微秒；minDuration / maxDuration 是带单位的时长；tags 是 JSON 对象（等值、合取）；
// 「仅错误」是 tag error=true。
func searchParams(q *tc.TraceQuery, service string, pushdown map[string]string) (url.Values, bool) {
	v := url.Values{}
	v.Set("service", service)
	if q.Operation != "" {
		v.Set("operation", q.Operation)
	}
	v.Set("start", strconv.FormatInt(q.FromMs*1000, 10))
	v.Set("end", strconv.FormatInt(q.ToMs*1000, 10))
	if q.MinDurationMs > 0 {
		v.Set("minDuration", strconv.FormatInt(q.MinDurationMs, 10)+"ms")
	}
	if q.MaxDurationMs > 0 {
		v.Set("maxDuration", strconv.FormatInt(q.MaxDurationMs, 10)+"ms")
	}
	v.Set("limit", strconv.FormatInt(int64(q.Limit), 10))

	tags := make(map[string]string, len(q.Tags)+len(pushdown)+1)
	add := func(k, val string) bool {
		if old, ok := tags[k]; ok && old != val {
			return false
		}
		tags[k] = val
		return true
	}
	for k, val := range q.Tags {
		tags[k] = val
	}
	if q.Status == tc.TraceStatusError && !add(tagError, "true") {
		return nil, false
	}
	for k, val := range pushdown {
		if !add(k, val) {
			return nil, false
		}
	}
	if len(tags) > 0 {
		// 键与值都是字符串，序列化不会失败；键按字典序输出。
		raw, _ := json.Marshal(tags) //nolint:errchkjson // map[string]string
		v.Set("tags", string(raw))
	}
	return v, true
}
