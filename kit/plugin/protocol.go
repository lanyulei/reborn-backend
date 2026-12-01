package plugin

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
)

// ProtocolVersion 宿主与插件之间的协议版本；两端不一致时握手失败。
const ProtocolVersion = 1

// 宿主传给插件进程的环境变量与约定。
const (
	// envMagic 标记「由宿主拉起」。不是安全机制，只为了让手工执行插件文件时得到明确的提示。
	envMagic   = "REBORN_PLUGIN_MAGIC"
	magicValue = "reborn-kit-plugin-5d1c9a47"
	// envProtocol 宿主的协议版本。
	envProtocol = "REBORN_PLUGIN_PROTOCOL"
	// envMaxRequest 单次请求体的字节上限。
	envMaxRequest = "REBORN_PLUGIN_MAX_REQUEST"
	// envPrefix 保留前缀：Spec.Env 不得使用。
	envPrefix = "REBORN_PLUGIN_"
	// listenerFD 宿主创建的监听 socket 在插件进程里的描述符编号（标准输入 / 输出 / 错误之后的第一个）。
	listenerFD = 3

	// callPath 调用路径前缀：POST /call/<插件名>/<方法名>。
	callPath = "/call/"
	// headerError 响应头：存在即表示响应体是 Error 的 JSON。
	headerError = "X-Plugin-Error"
)

// 插件一侧产生的错误码（Error.Code）；处理函数自己返回的 *Error 可以用任意错误码。
const (
	// CodeNotFound 插件包里没有这个插件。
	CodeNotFound = "not_found"
	// CodeTooLarge 请求体超过上限。
	CodeTooLarge = "too_large"
	// CodePanic 处理函数 panic。
	CodePanic = "panic"
	// CodeInternal 处理函数返回了非 *Error 的错误。
	CodeInternal = "internal"
)

// namePattern 插件包名、插件名、方法名：小写字母开头，只含小写字母、数字、下划线，至多 64 个字符。
var namePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

// MetaFlag 以它为唯一参数执行插件程序时，Serve 把自描述（WithMeta）打印到标准输出后返回，不提供服务。
// 插件的作者用它在构建时生成清单文件，宿主从不这样执行未登记的文件。
const MetaFlag = "-plugin-meta"

// maxMetaBytes 自描述的字节上限（握手行整体不能超过 maxOutputLine）。
const maxMetaBytes = 32 << 10

// handshake 插件进程就绪后写到标准输出的第一行（JSON）。
type handshake struct {
	Protocol int      `json:"protocol"`
	Plugins  []string `json:"plugins"`
	// Meta 插件的自描述（Serve 的 WithMeta）；没有则省略。
	Meta json.RawMessage `json:"meta,omitempty"`
}

// Handshake 插件进程握手时报告的内容，交给 Spec.Verify 核对。
type Handshake struct {
	// Plugins 进程实际注册了处理函数的全部插件名（升序）。
	Plugins []string
	// Meta 插件的自描述（JSON）；插件没有提供时为 nil。
	Meta []byte
}

// Error 插件处理函数返回给调用方的业务错误。处理函数返回 *Error 时原样送达宿主；
// 返回其他错误时 Code 为 CodeInternal、Message 为错误文本。
type Error struct {
	// Code 错误码，由插件与调用方约定。
	Code string `json:"code"`
	// Message 错误说明。
	Message string `json:"message"`
	// Retryable 调用方是否可以重试。
	Retryable bool `json:"retryable"`
}

// Error implements error.
func (e *Error) Error() string {
	return fmt.Sprintf("plugin error %s: %s", e.Code, e.Message)
}

// 宿主一侧的调用错误；用 errors.Is 判断。插件自己返回的业务错误是 *Error。
var (
	// ErrNotFound 没有这个插件（未加载，或插件包里没有注册）。
	ErrNotFound = errors.New("plugin: not found")
	// ErrUnavailable 插件进程当前不可用：崩溃、正在退避、被隔离、进程数已满或连接失败。可重试；
	// 在途调用遇到它时，操作可能已经执行了一部分。
	ErrUnavailable = errors.New("plugin: unavailable")
	// ErrTimeout 调用超过了 Spec.CallTimeout。
	ErrTimeout = errors.New("plugin: call timeout")
	// ErrTooLarge 请求或响应超过了大小上限。
	ErrTooLarge = errors.New("plugin: message too large")
	// ErrDisabled 插件所在的包已被停用（Manager.Disable）。重试没有意义，要先 Enable。
	ErrDisabled = errors.New("plugin: disabled")
	// ErrClosed 管理器已关闭。
	ErrClosed = errors.New("plugin: manager closed")
)
