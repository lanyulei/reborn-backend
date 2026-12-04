package service

import (
	"regexp"
	"strings"
	"testing"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/reflect/protoreflect"
)

// secretFieldPattern 响应里「像明文凭据」的字段名：命中而没有标 secret_response 的 RPC 视为漏标。
// 新 RPC 返回令牌 / 密钥 / kubeconfig 时必须标注；确实不是凭据（如 token_prefix、has_secret）的字段名不会命中。
var secretFieldPattern = regexp.MustCompile(`^(token|secret|password|kubeconfig|api_key|signing_key|plain(text)?)$`)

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
	} {
		if inCatalog[op] {
			t.Errorf("%s must not be a tool", op)
		}
	}
}

func secretField(msg protoreflect.MessageDescriptor) string {
	if msg == nil {
		return ""
	}
	fields := msg.Fields()
	for i := range fields.Len() {
		if name := string(fields.Get(i).Name()); secretFieldPattern.MatchString(name) {
			return name
		}
	}
	return ""
}
