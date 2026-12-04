// Command collector-plugin 是一个最小的采集器插件示例（kit/plugin 的 cmdb 分组），演示调用契约：
// 宿主以方法 discover 调用插件，请求是 cmdbcontract.PluginDiscoverRequest，响应是按页返回的
// cmdbcontract.PluginDiscoverResponse。真实的插件在这里调用外部系统的接口；本示例直接把采集源配置里
// 列出的主机当作采集结果。
//
// 发布（清单由程序自己生成，文件名与摘要由宿主自动发现，不用手工录入）：
//
//	go build -o demo_collector ./examples/collector-plugin
//	./demo_collector -plugin-meta > demo_collector.manifest.json     # 清单（先生成，签名要覆盖它）
//	pluginctl sign -key <私钥文件> demo_collector                      # 写出 demo_collector.sig（见 kit/cmd/pluginctl）
//	pluginctl verify -pub <公钥> demo_collector                        # 发布前自检
//
// 把三个文件放进各数据面实例的插件目录（plugin.source_dir）。「插件管理」的待登记列表里会出现它，
// 确认后各实例自动加载；再建一个提供方为 demo_hosts 的采集源，配置形如：
//
//	{"hosts": [{"id": "i-001", "name": "web-1", "private_ip": "10.0.0.1"}], "page_size": 100}
//
// 约定：
//   - 插件必须幂等：进程崩溃后整次采集从头重来。
//   - 凭据只在请求里出现：不要落盘，也不要打印请求内容——标准输出 / 标准错误会进宿主日志。
//     宿主会把原样出现的凭据换成星号，但编码或拆开之后再输出的它认不出来。
//   - 清单与可执行文件一起被签名：两者任何一个有改动都要重新 pluginctl sign。
//   - 升级必须改版本号（-ldflags "-X main.version=…"）：同版本号、内容不同的文件会被判为不可用。
//   - 发布时先写成临时名（.tmp 后缀）再改名，宿主就不会看到半截的文件。
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/plugin"
	"github.com/lanyulei/reborn/backend/kit/pluginhost/contract"
)

// config 本插件自己定义的采集源配置。
type config struct {
	Hosts []struct {
		ID        string `json:"id"`
		Name      string `json:"name"`
		PrivateIP string `json:"private_ip"`
	} `json:"hosts"`
	// PageSize 每页条数，缺省 100。
	PageSize int `json:"page_size"`
}

// version 版本号；发布时由构建参数注入：go build -ldflags "-X main.version=1.2.0"。
var version = "1.0.0"

// manifest 本插件包的自描述：登记信息的唯一来源。宿主加载时拿它与登记表逐项核对，不一致拒绝加载；
// 采集结果里出现 Models 之外的资源类型时整次采集失败。升级要改 Version。
var manifest = contract.Manifest{
	Bundle:  "demo_pack",
	Group:   contract.GroupCMDB,
	Version: version,
	Plugins: []contract.ManifestPlugin{
		{Name: "demo_hosts", Title: "示例主机", Models: []string{cmdbcontract.ModelCloudHost}},
	},
}

func main() {
	if err := plugin.Serve(map[string]plugin.Handler{"demo_hosts": handle}, plugin.WithMeta(manifest)); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func handle(_ context.Context, method string, body []byte) ([]byte, error) {
	if method != cmdbcontract.PluginMethodDiscover {
		return nil, &plugin.Error{Code: "unknown_method", Message: method}
	}
	var req cmdbcontract.PluginDiscoverRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, &plugin.Error{Code: "bad_request", Message: err.Error()}
	}
	var cfg config
	if err := json.Unmarshal(req.Config, &cfg); err != nil {
		return nil, &plugin.Error{Code: "bad_config", Message: err.Error()}
	}
	if req.Credential == "" {
		// Retryable 为 false：凭据不对，重试没有意义。
		return nil, &plugin.Error{Code: "auth", Message: "credential is required"}
	}
	size := cfg.PageSize
	if size <= 0 || size > cmdbcontract.PluginPageMaxResources {
		size = 100
	}
	// 游标是下一条的下标；第一页为空。
	start := 0
	if req.Cursor != "" {
		n, err := strconv.Atoi(req.Cursor)
		if err != nil || n < 0 || n > len(cfg.Hosts) {
			return nil, &plugin.Error{Code: "bad_cursor", Message: req.Cursor}
		}
		start = n
	}
	end := min(start+size, len(cfg.Hosts))
	resp := cmdbcontract.PluginDiscoverResponse{Resources: make([]cmdbcontract.PluginResource, 0, end-start)}
	for _, h := range cfg.Hosts[start:end] {
		resp.Resources = append(resp.Resources, cmdbcontract.PluginResource{
			ModelCode:  cmdbcontract.ModelCloudHost,
			ExternalID: h.ID,
			Name:       h.Name,
			// 键是模型字段编码；模型没有定义的键会被宿主丢弃。
			Attrs: map[string]any{"provider": "other", "instance_id": h.ID, "private_ip": h.PrivateIP},
		})
	}
	if end < len(cfg.Hosts) {
		resp.NextCursor = strconv.Itoa(end)
	}
	return json.Marshal(resp)
}
