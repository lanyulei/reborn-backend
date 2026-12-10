// Package podguard 是「工作负载守卫」的判定逻辑：给定一个要写入集群的对象（或它的补丁），找出 Pod 规格里
// 能让容器逃出命名空间隔离、接管节点的字段。纯函数，不访问集群、不读配置——是否启用、对谁生效由调用方决定
// （数据面配置 plane.workload_guard，见 data/kube/guard.go）。
//
// 检查的资源：Pod，以及带 Pod 模板的工作负载 Deployment / StatefulSet / DaemonSet / ReplicaSet /
// ReplicationController / Job / CronJob。检查的字段：
//
//   - hostNetwork / hostPID / hostIPC 为 true；
//   - volumes[].hostPath；
//   - 容器（containers / initContainers / ephemeralContainers）的 securityContext.privileged 为 true；
//   - 容器的 securityContext.capabilities.add 里出现 Pod Security Standards「baseline」允许清单之外的能力
//     （SYS_ADMIN、NET_ADMIN、SYS_PTRACE、ALL ……）。
//
// 这只是平台侧的补充：它只看经平台（清单应用、限时 kubeconfig 透传）提交的请求，也只覆盖上面这几个字段。
// 完整的约束应由集群侧的 Pod Security Admission（或同类准入策略）承担。
//
// 对象与补丁都按「部分对象」检查：字段没出现 = 不改动，不算命中。键名按大小写不敏感匹配——旧版本
// API Server 的 JSON 解码对字段名大小写不敏感，宁可多拦不可漏拦。
package podguard

import (
	"fmt"
	"strings"
)

// Violation 命中的一个字段。
type Violation struct {
	// Field 命中的字段路径（如 spec.template.spec.containers[0].securityContext.privileged）。
	Field string
	// Reason 说明。
	Reason string
}

func (v Violation) String() string { return v.Field + " (" + v.Reason + ")" }

// Describe 把命中的字段拼成一句话（至多列出前 5 个）。
func Describe(vs []Violation) string {
	const listed = 5
	parts := make([]string, 0, min(len(vs), listed))
	for i, v := range vs {
		if i == listed {
			parts = append(parts, fmt.Sprintf("and %d more", len(vs)-listed))
			break
		}
		parts = append(parts, v.String())
	}
	return strings.Join(parts, "; ")
}

// podSpecPaths 各资源里 Pod 规格所在的路径。键为 "<group>/<resource>"。
var podSpecPaths = func() map[string][]string {
	template := []string{"spec", "template", "spec"}
	cron := []string{"spec", "jobTemplate", "spec", "template", "spec"}
	return map[string][]string{
		"/pods":                   {"spec"},
		"/replicationcontrollers": template,
		"apps/deployments":        template,
		"apps/statefulsets":       template,
		"apps/daemonsets":         template,
		"apps/replicasets":        template,
		"batch/jobs":              template,
		"batch/cronjobs":          cron,
		// 旧集群（1.16 之前）仍在 extensions 组下提供这几种工作负载。
		"extensions/deployments": template,
		"extensions/daemonsets":  template,
		"extensions/replicasets": template,
	}
}()

// Guarded 报告该资源是否在守卫范围内（Pod 或带 Pod 模板的工作负载）。group 为 API 组（核心组为空串），
// resource 为复数资源名（pods / deployments ……）。
func Guarded(group, resource string) bool {
	_, ok := podSpecPaths[strings.ToLower(group)+"/"+strings.ToLower(resource)]
	return ok
}

// allowedCapabilities Pod Security Standards「baseline」允许添加的能力；其余一律视为危险。
var allowedCapabilities = map[string]struct{}{
	"AUDIT_WRITE": {}, "CHOWN": {}, "DAC_OVERRIDE": {}, "FOWNER": {}, "FSETID": {}, "KILL": {}, "MKNOD": {},
	"NET_BIND_SERVICE": {}, "SETFCAP": {}, "SETGID": {}, "SETPCAP": {}, "SETUID": {}, "SYS_CHROOT": {},
}

// Check 检查一个对象（完整对象，或合并补丁 / 策略合并补丁 / 服务端应用这类「部分对象」形态的补丁）。
// 不在守卫范围内的资源恒返回 nil。
func Check(group, resource string, obj map[string]any) []Violation {
	path, ok := podSpecPaths[strings.ToLower(group)+"/"+strings.ToLower(resource)]
	if !ok {
		return nil
	}
	var out []Violation
	walk(obj, path, "", &out)
	return out
}

// walk 沿 path 走到 Pod 规格。键名大小写不敏感：同一层有多个大小写不同的同名键时全部都看。
func walk(node any, path []string, at string, out *[]Violation) {
	if len(path) == 0 {
		checkPodSpec(node, at, out)
		return
	}
	for _, child := range lookup(node, path[0]) {
		walk(child.value, path[1:], join(at, child.key), out)
	}
}

type entry struct {
	key   string
	value any
}

// lookup 取映射里名字（大小写不敏感）等于 name 的全部条目。
func lookup(node any, name string) []entry {
	m, ok := node.(map[string]any)
	if !ok {
		return nil
	}
	if v, ok := m[name]; ok && len(m) == 1 {
		return []entry{{name, v}}
	}
	var out []entry
	for k, v := range m {
		if strings.EqualFold(k, name) {
			out = append(out, entry{k, v})
		}
	}
	return out
}

func join(at, key string) string {
	if at == "" {
		return key
	}
	return at + "." + key
}

// isTrue 布尔 true。字符串形式的 "true" 也算：类型不对的值集群本来就会拒绝，这里不替它放行。
func isTrue(v any) bool {
	switch t := v.(type) {
	case bool:
		return t
	case string:
		return strings.EqualFold(strings.TrimSpace(t), "true")
	}
	return false
}

func checkPodSpec(node any, at string, out *[]Violation) {
	for _, host := range []struct{ field, reason string }{
		{"hostNetwork", "shares the node's network namespace"},
		{"hostPID", "shares the node's process namespace"},
		{"hostIPC", "shares the node's IPC namespace"},
	} {
		for _, e := range lookup(node, host.field) {
			if isTrue(e.value) {
				*out = append(*out, Violation{Field: join(at, e.key), Reason: host.reason})
			}
		}
	}
	for _, vols := range lookup(node, "volumes") {
		items, _ := vols.value.([]any)
		for i, item := range items {
			for _, hp := range lookup(item, "hostPath") {
				if hp.value != nil {
					*out = append(*out, Violation{
						Field:  fmt.Sprintf("%s[%d].%s", join(at, vols.key), i, hp.key),
						Reason: "mounts a directory of the node",
					})
				}
			}
		}
	}
	for _, list := range []string{"containers", "initContainers", "ephemeralContainers"} {
		for _, cs := range lookup(node, list) {
			items, _ := cs.value.([]any)
			for i, item := range items {
				checkContainer(item, fmt.Sprintf("%s[%d]", join(at, cs.key), i), out)
			}
		}
	}
}

func checkContainer(node any, at string, out *[]Violation) {
	for _, sc := range lookup(node, "securityContext") {
		scAt := join(at, sc.key)
		for _, p := range lookup(sc.value, "privileged") {
			if isTrue(p.value) {
				*out = append(*out, Violation{Field: join(scAt, p.key), Reason: "privileged container"})
			}
		}
		for _, caps := range lookup(sc.value, "capabilities") {
			for _, add := range lookup(caps.value, "add") {
				items, ok := add.value.([]any)
				if !ok && add.value != nil {
					items = []any{add.value}
				}
				for _, item := range items {
					name, _ := item.(string)
					norm := strings.TrimPrefix(strings.ToUpper(strings.TrimSpace(name)), "CAP_")
					if _, ok := allowedCapabilities[norm]; !ok {
						*out = append(*out, Violation{
							Field:  join(join(scAt, caps.key), add.key),
							Reason: fmt.Sprintf("adds capability %q", name),
						})
					}
				}
			}
		}
	}
}
