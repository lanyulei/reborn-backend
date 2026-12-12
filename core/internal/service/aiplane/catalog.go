// Package service 是 AI 网关的接口层：工具目录的生成（从可授权接口的 proto 描述符，启动期一次）、core 对数据面开放的
// 内部接口（/internal/v1/plane/*）、助手用户接口的转发样板。业务规则在 biz/aiplane。
package service

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/aiplane"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
	"github.com/lanyulei/reborn/backend/kit/aicontract"

	"google.golang.org/protobuf/reflect/protoreflect"
)

// pathVarPattern 匹配 HTTP 路径模板里的 {field} / {field=**} 占位。
var pathVarPattern = regexp.MustCompile(`\{([a-zA-Z0-9_.]+)(?:=[^}]*)?\}`)

// 哪些 RPC 能作为工具、是读是写、是否常驻，由 proto 上的方法选项声明（api/system/v1/annotations.proto）：
//
//   - no_tool：不作为工具（助手自身接口、二进制 HttpBody、必须由人在界面上操作的入口），原因在 rpc 注释里；
//   - secret_response：响应含明文凭据，永不进入目录——守护测试按响应字段名核对标注齐全（TestToolCatalog_SecretResponses）；
//   - tool_allowed：容器平台域缺省不开放，逐个放行——新加的容器平台接口不会自动变成工具。已放行：查询与诊断、
//     资源 / 工作负载 / Helm Release 的变更、变更单与自助申请、巡检、令牌吊销、数据范围。响应里的 Secret 内容与
//     Helm values 由数据面掩码。不放行：返回或接收凭据的（kubeconfig、Secret 明文、集群与 Helm 仓库的登记 / 编辑 /
//     连接测试、Agent 安装）、移除集群、终端与调试容器（票据、录制回放）、文件传输、流式接口（日志、监听、节点排空）、
//     免审批的紧急变更；
//   - read_only：POST 承载但无副作用，按读工具处理（不需要确认）；没标的非 GET 一律按写处理；
//   - resident：常驻工具。
//
// 规则在这里只有一份：加新 RPC 时在 proto 上标注，不在 Go 里维护清单。

// k8sModulePrefix 容器平台域的 proto 包前缀（缺省不开放，须 tool_allowed）。写操作与其它域一样：对话里当场交给用户
// 确认，自主运行里挂起等人裁决；不在自动放行清单里（TestToolCatalog_K8sWritesNeedHuman）。
const k8sModulePrefix = "/k8s.v1."

// toolEligible 报告一个可授权 RPC 是否进入工具目录。
func toolEligible(m systemservice.AuthorizableMethod) bool {
	if m.Flag(v1.E_NoTool) || m.Flag(v1.E_SecretResponse) {
		return false
	}
	if strings.HasPrefix(m.Name, k8sModulePrefix) && !m.Flag(v1.E_ToolAllowed) {
		return false
	}
	return true
}

// NewToolCatalog 从可授权 RPC 枚举生成模型工具目录（启动期一次性反射；之后只读纯数据，经 tool-catalog 内部接口
// 下发给数据面）。HTTP body 绑定仅支持 "" 与 "*"（项目内全部如此），出现其它绑定形式在装配阶段报错，防止回环
// 执行器静默错传参数。
func NewToolCatalog() (*biz.Catalog, error) {
	tools, err := buildTools()
	if err != nil {
		return nil, err
	}
	return biz.NewCatalog(tools)
}

func buildTools() ([]aicontract.ToolSpec, error) {
	methods := systemservice.AuthorizableMethods()
	catalog := make([]aicontract.ToolSpec, 0, len(methods))
	for _, m := range methods {
		if !toolEligible(m) {
			continue
		}
		if m.HTTPMethod == "" || m.Path == "" {
			return nil, fmt.Errorf("assistant tool %s: missing http route", m.Name)
		}
		if m.Body != "" && m.Body != "*" {
			return nil, fmt.Errorf("assistant tool %s: unsupported http body binding %q", m.Name, m.Body)
		}
		spec, err := buildToolSpec(m)
		if err != nil {
			return nil, err
		}
		catalog = append(catalog, spec)
	}
	return catalog, nil
}

func buildToolSpec(m systemservice.AuthorizableMethod) (aicontract.ToolSpec, error) {
	svc, method, _ := strings.Cut(strings.TrimPrefix(m.Name, "/"), "/")
	short := svc[strings.LastIndexByte(svc, '.')+1:]
	name := short + "_" + method
	pathFields, err := pathFieldJSONNames(m.Path, m.Input)
	if err != nil {
		return aicontract.ToolSpec{}, fmt.Errorf("assistant tool %s: %w", m.Name, err)
	}
	schema, err := json.Marshal(messageSchema(m.Input, pathFields))
	if err != nil {
		return aicontract.ToolSpec{}, fmt.Errorf("assistant tool %s: schema: %w", m.Name, err)
	}
	desc := m.Title
	if desc == "" {
		desc = method
	}
	desc += fmt.Sprintf("（%s %s）", m.HTTPMethod, m.Path)
	write := isWriteOperation(m)
	if write {
		desc += "；写操作，执行前需用户确认"
	}
	resident := m.Flag(v1.E_Resident)
	return aicontract.ToolSpec{
		Name:         name,
		Module:       svc[:strings.IndexByte(svc+".", '.')],
		Operation:    m.Name,
		Code:         m.Code,
		Title:        m.Title,
		Description:  desc,
		Write:        write,
		Resident:     resident,
		Source:       aicontract.ToolSourcePlatform,
		UserContent:  !write && aicontract.UserContentTool(name),
		HTTPMethod:   m.HTTPMethod,
		PathTemplate: m.Path,
		PathFields:   pathFields,
		BodyAll:      m.Body == "*",
		InputSchema:  schema,
	}, nil
}

// isWriteOperation 写操作判定：HTTP GET 一律是读（本项目的 GET 接口都不改数据，如全局搜索、拓扑查询）；
// 其余方法视为写（含 SendTestEvent / SetRolePermissions 等有副作用的 POST、PUT），除非 proto 上标了
// read_only。写操作执行前须用户确认，所以拿不准的一律算写。
func isWriteOperation(m systemservice.AuthorizableMethod) bool {
	if m.HTTPMethod == "GET" {
		return false
	}
	return !m.Flag(v1.E_ReadOnly)
}

// pathFieldJSONNames 把路径模板占位（proto 字段名）映射为 protojson 字段名，
// 按出现顺序返回；占位字段不存在于入参消息时报错。
func pathFieldJSONNames(path string, input protoreflect.MessageDescriptor) ([]string, error) {
	matches := pathVarPattern.FindAllStringSubmatch(path, -1)
	names := make([]string, 0, len(matches))
	for _, mt := range matches {
		fd := input.Fields().ByName(protoreflect.Name(mt[1]))
		if fd == nil {
			fd = input.Fields().ByJSONName(mt[1])
		}
		if fd == nil {
			return nil, fmt.Errorf("path var %q not found in %s", mt[1], input.FullName())
		}
		names = append(names, fd.JSONName())
	}
	return names, nil
}
