// Command channel-plugin 是一个最小的通知渠道插件示例（kit/plugin 的 notify 分组）：把消息以 JSON 形式
// POST 到渠道配置里的地址（兼容 Slack 这类「incoming webhook」）。演示调用契约：管道以方法 send 调用插件，
// 请求是 notifycontract.PluginSendRequest，响应是 notifycontract.PluginSendResponse。
//
// 发布（清单由程序自己生成，文件名与摘要由管道自动发现，不用手工录入）：
//
//	go build -ldflags "-X main.version=1.0.0" -o demo_channel ./examples/channel-plugin
//	./demo_channel -plugin-meta > demo_channel.manifest.json          # 清单（先生成，签名要覆盖它）
//	pluginctl sign -key <私钥文件> demo_channel                        # 写出 demo_channel.sig（见 kit/cmd/pluginctl）
//
// 把三个文件放进各管道实例的插件目录（plugin.source_dir），在「插件管理」的待登记列表里确认；
// 然后新建一个类型为「插件」、插件选 demo_webhook 的渠道，配置形如：
//
//	{"url": "https://hooks.example.com/services/T000/B000/XXXX", "username": "reborn"}
//
// 渠道的密钥（可选）会作为 Authorization: Bearer <密钥> 带上。
//
// 约定：
//   - 发送要幂等或可重入：管道会重试可重试的失败，进程崩溃后在途的发送也会重来（请求里的 send_key 是幂等键）。
//   - 如实区分能不能重试：超时、连接错误、对端 5xx / 429 → retryable；地址错误、鉴权失败、内容非法 → 不可重试
//     （直接进死信，可以在页面上重放）。
//   - 一次调用要在管道的发送时限内返回（缺省 3 秒）：自己的出站请求要设更短的超时。
//   - 凭据只在请求里出现：不要落盘，也不要打印请求内容——标准输出 / 标准错误会进管道日志。
//   - 升级必须改版本号；清单与可执行文件一起被签名，两者任何一个有改动都要重新 pluginctl sign。
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/lanyulei/reborn/backend/kit/notifycontract"
	"github.com/lanyulei/reborn/backend/kit/plugin"
	"github.com/lanyulei/reborn/backend/kit/pluginhost/contract"
)

// version 版本号；发布时由构建参数注入。
var version = "1.0.0"

// manifest 本插件包的自描述：登记信息的唯一来源。
var manifest = contract.Manifest{
	Bundle:  "demo_channel_pack",
	Group:   contract.GroupNotify,
	Version: version,
	Plugins: []contract.ManifestPlugin{{Name: "demo_webhook", Title: "示例 Webhook 渠道"}},
}

// config 本插件自己定义的渠道配置。
type config struct {
	// URL 接收消息的地址（必填，https）。
	URL string `json:"url"`
	// Username 显示的发送者名称（可选）。
	Username string `json:"username"`
}

// outboundTimeout 出站请求的时限：比管道的发送时限短，留出往返的余量。
const outboundTimeout = 2 * time.Second

var client = &http.Client{Timeout: outboundTimeout}

func main() {
	if err := plugin.Serve(map[string]plugin.Handler{"demo_webhook": handle}, plugin.WithMeta(manifest)); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// failure 一次失败的发送。
func failure(reason string, retryable bool, retryAfter time.Duration) ([]byte, error) {
	return json.Marshal(notifycontract.PluginSendResponse{
		Error: reason, Retryable: retryable, RetryAfterMS: retryAfter.Milliseconds(),
	})
}

func handle(ctx context.Context, method string, body []byte) ([]byte, error) {
	if method != notifycontract.PluginMethodSend {
		return nil, &plugin.Error{Code: "unknown_method", Message: method}
	}
	var req notifycontract.PluginSendRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, &plugin.Error{Code: "bad_request", Message: err.Error()}
	}
	var cfg config
	if err := json.Unmarshal(req.Channel.Config, &cfg); err != nil {
		return failure("invalid channel config: "+err.Error(), false, 0)
	}
	target, err := url.Parse(cfg.URL)
	if err != nil || target.Scheme != "https" || target.Host == "" {
		return failure("channel config: url must be an https address", false, 0)
	}
	text := req.Message.Body
	if req.Message.Subject != "" {
		text = req.Message.Subject + "\n" + text
	}
	payload, err := json.Marshal(map[string]string{"text": text, "username": cfg.Username})
	if err != nil {
		return failure(err.Error(), false, 0)
	}
	out, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(payload))
	if err != nil {
		return failure(err.Error(), false, 0)
	}
	out.Header.Set("Content-Type", "application/json")
	out.Header.Set("Idempotency-Key", req.Message.SendKey)
	if req.Secret != "" {
		out.Header.Set("Authorization", "Bearer "+req.Secret)
	}
	resp, err := client.Do(out)
	if err != nil {
		// 连接错误、超时：换个时间多半能成。错误里不带地址（地址的路径常常就是令牌）。
		return failure("request failed: "+scrub(err), true, 0)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	switch {
	case resp.StatusCode < 300:
		return json.Marshal(notifycontract.PluginSendResponse{OK: true, ProviderMsgID: resp.Header.Get("X-Request-Id")})
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		var wait time.Duration
		if s, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && s > 0 {
			wait = time.Duration(s) * time.Second
		}
		return failure("endpoint answered "+resp.Status, true, wait)
	default:
		return failure("endpoint answered "+resp.Status, false, 0)
	}
}

// scrub 去掉 *url.Error 里的完整地址，只留操作与根因。
func scrub(err error) string {
	if ue, ok := err.(*url.Error); ok { //nolint:errorlint // 标准库的出站错误就是这个类型，取它的字段
		return ue.Op + ": " + ue.Err.Error()
	}
	return err.Error()
}
