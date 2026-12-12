package service

import (
	"regexp"
	"strings"
	"testing"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
	"github.com/lanyulei/reborn/backend/kit/aicontract"

	"google.golang.org/protobuf/reflect/protoreflect"
)

// secretFieldPattern 响应里「像明文凭据」的字段名：命中而没有标 secret_response 的 RPC 视为漏标。
// 新 RPC 返回令牌 / 密钥 / kubeconfig 时必须标注；确实不是凭据（如 token_prefix、has_secret）的字段名不会命中。
var secretFieldPattern = regexp.MustCompile(`^(token|secret|become_secret|password|kubeconfig|api_key|signing_key|plain(text)?)$`)

// writeOnlySpecFields 请求 / 响应共用的 spec 消息里「只写不回读」的凭据字段：service 的 toProto* 从不填它们（响应用
// has_secret 之类的标志位代替），所以出现在响应里不算泄露。新加一个共用 spec 的凭据字段时要么保持只写并登记在此，
// 要么给 rpc 标 secret_response。
var writeOnlySpecFields = map[string]bool{
	"job.v1.JobCredentialSpec.secret":         true, // service/job/credential.go toProtoCredential 不填
	"job.v1.JobCredentialSpec.become_secret":  true,
	"job.v1.JobProjectSpec.secret":            true, // service/job/project.go toProtoProject 不填
	"monitor.v1.DatasourceConnection.secret":  true, // service/monitor/datasource.go toProtoDatasource 不填
	"telemetry.v1.TelemetryConnection.secret": true, // service/telemetry/datasource.go 的响应转换不得填（has_secret 代替）
}

// TestToolCatalog_SecretResponses 守护：响应顶层带凭据字段的 RPC 都标了 secret_response，且都不在工具目录里；
// 标了 no_tool / secret_response 的也都不在目录里；容器平台域只有 tool_allowed 的在目录里。
func TestToolCatalog_SecretResponses(t *testing.T) {
	t.Parallel()
	cat, err := NewToolCatalog()
	if err != nil {
		t.Fatal(err)
	}
	inCatalog := map[string]bool{}
	for _, spec := range cat.Tools() {
		inCatalog[spec.Operation] = true
	}
	for _, m := range systemservice.AuthorizableMethods() {
		secret := m.Flag(v1.E_SecretResponse)
		if !secret {
			if field := secretField(m.Method.Output()); field != "" {
				t.Errorf("%s returns field %q but is not marked (system.v1.secret_response); mark it so it never enters the tool catalog", m.Name, field)
			}
		}
		if (secret || m.Flag(v1.E_NoTool)) && inCatalog[m.Name] {
			t.Errorf("%s is marked no_tool/secret_response but is in the tool catalog", m.Name)
		}
		if strings.HasPrefix(m.Name, k8sModulePrefix) && inCatalog[m.Name] != m.Flag(v1.E_ToolAllowed) {
			t.Errorf("%s: k8s rpc in catalog = %v, tool_allowed = %v", m.Name, inCatalog[m.Name], m.Flag(v1.E_ToolAllowed))
		}
	}
	// 已知的几条必须被标注（防止有人把标注删掉）。
	for _, op := range []string{
		"/notify.v1.NotifyProducerService/RotateProducerToken",
		"/oncall.v1.OncallShareService/GetShareLinkToken",
		"/incident.v1.IncidentUpdateService/GetShareLinkToken",
		"/k8s.v1.K8sGovernanceService/IssueKubeconfig",
		// 容器平台：凭据、Secret 明文、终端、紧急变更与集群接入管理不交给模型。
		"/k8s.v1.K8sResourceService/RevealSecret",
		"/k8s.v1.K8sClusterService/CreateCluster",
		"/k8s.v1.K8sClusterService/UpdateCluster",
		"/k8s.v1.K8sClusterService/DeleteCluster",
		"/k8s.v1.K8sClusterService/InstallAgent",
		"/k8s.v1.K8sClusterService/OpenClusterTerminal",
		"/k8s.v1.K8sWorkloadService/OpenExecTicket",
		"/k8s.v1.K8sGovernanceService/GetExecRecord",
		"/k8s.v1.K8sChangeService/CheckChangeBypass",
		"/k8s.v1.K8sHelmRepoService/CreateHelmRepo",
		"/k8s.v1.K8sHelmRepoService/UpdateHelmRepo",
	} {
		if inCatalog[op] {
			t.Errorf("%s must not be a tool", op)
		}
	}
}

// TestToolCatalog_K8sWritesNeedHuman 守护：容器平台的写工具都要人确认——目录里确实有写工具（放行没有被悄悄撤掉），
// 预检按读处理，且没有一个写工具能登记为自主运行的自动放行。
func TestToolCatalog_K8sWritesNeedHuman(t *testing.T) {
	t.Parallel()
	cat, err := NewToolCatalog()
	if err != nil {
		t.Fatal(err)
	}
	writes := 0
	for _, spec := range cat.Tools() {
		if spec.Module != "k8s" {
			continue
		}
		if strings.Contains(spec.Name, "_Preview") {
			if spec.Write {
				t.Errorf("%s is a dry-run and must be a read tool", spec.Name)
			}
			continue
		}
		if !spec.Write {
			continue
		}
		writes++
		if aicontract.AutoApprovable(spec) {
			t.Errorf("%s is a container-platform write and must never be auto-approvable", spec.Name)
		}
	}
	for _, name := range []string{"K8sWorkloadService_ScaleWorkload", "K8sResourceService_ApplyManifest", "K8sHelmReleaseService_UpgradeHelmRelease"} {
		if spec := cat.Find(name); spec == nil || !spec.Write {
			t.Errorf("%s should be a write tool in the catalog", name)
		}
	}
	if writes < 20 {
		t.Errorf("only %d container-platform write tools in the catalog", writes)
	}
}

// secretField 递归扫描响应消息（含嵌套、列表、map 值）里像凭据的字段名；返回第一处的路径。
func secretField(msg protoreflect.MessageDescriptor) string {
	return secretFieldIn(msg, "", map[protoreflect.FullName]bool{})
}

func secretFieldIn(msg protoreflect.MessageDescriptor, prefix string, seen map[protoreflect.FullName]bool) string {
	if msg == nil || seen[msg.FullName()] || strings.HasPrefix(string(msg.FullName()), "google.protobuf.") {
		return ""
	}
	seen[msg.FullName()] = true
	fields := msg.Fields()
	for i := range fields.Len() {
		fd := fields.Get(i)
		name := string(fd.Name())
		if secretFieldPattern.MatchString(name) && !writeOnlySpecFields[string(fd.FullName())] {
			return prefix + name
		}
		var sub protoreflect.MessageDescriptor
		switch {
		case fd.IsMap():
			if fd.MapValue().Kind() == protoreflect.MessageKind {
				sub = fd.MapValue().Message()
			}
		case fd.Kind() == protoreflect.MessageKind:
			sub = fd.Message()
		}
		if sub != nil {
			if hit := secretFieldIn(sub, prefix+name+".", seen); hit != "" {
				return hit
			}
		}
	}
	return ""
}
