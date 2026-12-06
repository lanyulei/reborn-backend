package biz

import (
	"fmt"
	"regexp"
	"strings"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"gopkg.in/yaml.v3"
)

// 部署方式 4：表单生成标准清单。绑定里只填副本数 / 端口 / 环境变量 / 资源 / 健康检查，发布时渲染出 Deployment + Service
// 两份清单（标签 app=<应用名>，容器镜像 = 发布镜像），走 Deployer.ApplyManifest；观察就绪与「更新镜像」方式同一口径
// （Deployment/<应用名>）。

// FormDeploy 表单生成清单的参数（cicd_app_env.config.form）。
type FormDeploy struct {
	// Replicas 副本数 1-50。
	Replicas int32 `json:"replicas"`
	// Port Service 端口；TargetPort 容器端口（0 = 同 Port）。
	Port       int32 `json:"port"`
	TargetPort int32 `json:"target_port,omitempty"`
	// Env 容器环境变量（值可含 ${IMAGE} ${VERSION} ${APP} ${ENV} ${PROJECT} ${NAMESPACE} 变量）。
	Env map[string]string `json:"env,omitempty"`
	// CPU / Memory 资源（requests = limits；空 = 不限）。
	CPU    string `json:"cpu,omitempty"`
	Memory string `json:"memory,omitempty"`
	// HealthPath 就绪探针 HTTP 路径；空 = 不加探针。
	HealthPath string `json:"health_path,omitempty"`
	// ServiceType ClusterIP（缺省）/ NodePort。
	ServiceType string `json:"service_type,omitempty"`
	// Strategy 渐进式发布策略（见 formrollout.go）：非空时生成 Rollout 而不是 Deployment。
	Strategy *DeployStrategy `json:"strategy,omitempty"`
}

var (
	k8sQuantityPattern = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?(m|Ki|Mi|Gi|Ti|k|M|G|T)?$`)
	healthPathPattern  = regexp.MustCompile(`^/[A-Za-z0-9._~!$&'()*+,;=:@%/-]*$`)
)

// normalizeForm 规整并校验表单参数。
func normalizeForm(f *FormDeploy) error {
	if f == nil {
		return detail(ErrAppEnvInvalid, "form settings are required for the form method")
	}
	f.CPU, f.Memory, f.HealthPath, f.ServiceType = strings.TrimSpace(f.CPU), strings.TrimSpace(f.Memory), strings.TrimSpace(f.HealthPath), strings.TrimSpace(f.ServiceType)
	if f.ServiceType == "" {
		f.ServiceType = "ClusterIP"
	}
	if f.TargetPort == 0 {
		f.TargetPort = f.Port
	}
	switch {
	case f.Replicas < 1 || f.Replicas > 50:
		return detail(ErrAppEnvInvalid, "replicas must be 1-50")
	case f.Port < 1 || f.Port > 65535 || f.TargetPort < 1 || f.TargetPort > 65535:
		return detail(ErrAppEnvInvalid, "port and target_port must be 1-65535")
	case f.ServiceType != "ClusterIP" && f.ServiceType != "NodePort":
		return detail(ErrAppEnvInvalid, "service_type must be ClusterIP or NodePort")
	case f.CPU != "" && !k8sQuantityPattern.MatchString(f.CPU):
		return detail(ErrAppEnvInvalid, "cpu %q is not a valid quantity (e.g. 500m, 1)", f.CPU)
	case f.Memory != "" && !k8sQuantityPattern.MatchString(f.Memory):
		return detail(ErrAppEnvInvalid, "memory %q is not a valid quantity (e.g. 256Mi, 1Gi)", f.Memory)
	case f.HealthPath != "" && (!healthPathPattern.MatchString(f.HealthPath) || len(f.HealthPath) > 255):
		return detail(ErrAppEnvInvalid, "health_path must be an absolute URL path")
	}
	if err := validateVarNames(f.Env, ErrAppEnvInvalid); err != nil {
		return detail(ErrAppEnvInvalid, "env: %s", Message(err))
	}
	var err error
	f.Strategy, err = normalizeStrategy(f.Strategy)
	return err
}

// renderFormManifests 渲染 Deployment（配置了发布策略时为 Rollout）+ Service（多文档 YAML）。vars 用于展开环境变量值里的 ${} 引用。
func renderFormManifests(appName, image string, f *FormDeploy, vars map[string]string) (string, error) {
	if f == nil {
		return "", detail(ErrReleaseInvalid, "form deployment is not configured for this environment")
	}
	labels := map[string]any{"app": appName}
	container := map[string]any{
		"name":  appName,
		"image": image,
		"ports": []any{map[string]any{"name": "http", "containerPort": int(f.TargetPort)}},
	}
	if len(f.Env) > 0 {
		var env []any
		for _, k := range SortedVarNames(f.Env) {
			env = append(env, map[string]any{"name": k, "value": cc.Expand(f.Env[k], vars)})
		}
		container["env"] = env
	}
	if f.CPU != "" || f.Memory != "" {
		res := map[string]any{}
		if f.CPU != "" {
			res["cpu"] = f.CPU
		}
		if f.Memory != "" {
			res["memory"] = f.Memory
		}
		container["resources"] = map[string]any{"requests": res, "limits": res}
	}
	if f.HealthPath != "" {
		probe := map[string]any{
			"httpGet":             map[string]any{"path": f.HealthPath, "port": "http"},
			"initialDelaySeconds": 5, "periodSeconds": 10, "timeoutSeconds": 3, "failureThreshold": 3,
		}
		container["readinessProbe"] = probe
		container["livenessProbe"] = probe
	}
	deployment := map[string]any{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": map[string]any{"name": appName, "labels": labels},
		"spec": map[string]any{
			"replicas": int(f.Replicas),
			"selector": map[string]any{"matchLabels": labels},
			"template": map[string]any{
				"metadata": map[string]any{"labels": labels},
				"spec":     map[string]any{"containers": []any{container}},
			},
		},
	}
	service := map[string]any{
		"apiVersion": "v1", "kind": "Service",
		"metadata": map[string]any{"name": appName, "labels": labels},
		"spec": map[string]any{
			"type":     f.ServiceType,
			"selector": labels,
			"ports":    []any{map[string]any{"name": "http", "port": int(f.Port), "targetPort": "http"}},
		},
	}
	docs := []any{deployment, service}
	if f.Strategy != nil && f.Strategy.Kind != cc.StrategyRolling {
		rollout, preview := formRollout(appName, f.Strategy, deployment, service)
		if docs[0] = rollout; preview != nil {
			docs = append(docs, preview)
		}
	}
	var sb strings.Builder
	for i, doc := range docs {
		if i > 0 {
			sb.WriteString("---\n")
		}
		raw, err := yaml.Marshal(doc)
		if err != nil {
			return "", fmt.Errorf("render form manifest: %w", err)
		}
		sb.Write(raw)
	}
	return sb.String(), nil
}
