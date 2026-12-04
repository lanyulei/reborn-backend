// Package protocol 是宿主（kit/plugin/host）与插件（kit/plugin）两侧共用的线上约定：环境变量、描述符编号、
// 调用路径、握手行的形状。只有两侧的实现需要知道这些细节，所以放在 internal 下；对外可见的协议元素
// （版本号、错误码、Error、Handshake）在 kit/plugin 导出。
package protocol

import (
	"encoding/json"
	"regexp"
)

// Version 宿主与插件之间的协议版本；两端不一致时握手失败。
const Version = 1

// 宿主传给插件进程的环境变量与约定。
const (
	// EnvMagic 标记「由宿主拉起」。不是安全机制，只为了让手工执行插件文件时得到明确的提示。
	EnvMagic   = "REBORN_PLUGIN_MAGIC"
	MagicValue = "reborn-kit-plugin-5d1c9a47"
	// EnvProtocol 宿主的协议版本。
	EnvProtocol = "REBORN_PLUGIN_PROTOCOL"
	// EnvMaxRequest 单次请求体的字节上限。
	EnvMaxRequest = "REBORN_PLUGIN_MAX_REQUEST"
	// EnvPrefix 保留前缀：Spec.Env 不得使用。
	EnvPrefix = "REBORN_PLUGIN_"
	// ListenerFD 宿主创建的监听 socket 在插件进程里的描述符编号（标准输入 / 输出 / 错误之后的第一个）。
	ListenerFD = 3

	// CallPath 调用路径前缀：POST /call/<插件名>/<方法名>。
	CallPath = "/call/"
	// HeaderError 响应头：存在即表示响应体是 Error 的 JSON。
	HeaderError = "X-Plugin-Error"

	// MaxMetaBytes 自描述的字节上限（握手行整体不能超过宿主的单行上限）。
	MaxMetaBytes = 32 << 10
	// DefaultMaxMessage 请求 / 响应体的缺省上限。
	DefaultMaxMessage = 4 << 20
)

// NamePattern 插件包名、插件名、方法名：小写字母开头，只含小写字母、数字、下划线，至多 64 个字符。
var NamePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

// ValidName 与 NamePattern 等价的手写判断（调用热路径上不跑正则）。
func ValidName(s string) bool {
	if len(s) == 0 || len(s) > 64 || s[0] < 'a' || s[0] > 'z' {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' {
			return false
		}
	}
	return true
}

// Handshake 插件进程就绪后写到标准输出的第一行（JSON）。
type Handshake struct {
	Protocol int      `json:"protocol"`
	Plugins  []string `json:"plugins"`
	// Meta 插件的自描述（Serve 的 WithMeta）；没有则省略。
	Meta json.RawMessage `json:"meta,omitempty"`
}
