// Package channel 实现 biz.ChannelSender 渠道适配器（出站 I/O 唯一落位）：
// email（SMTP）、webhook（HTTPS + HMAC 签名）、群机器人（dingtalk / wecom / feishu）、短信与语音电话（阿里云 / 腾讯云），
// 以及交给渠道插件发送的插件渠道（plugin.go；出站 I/O 在插件进程里）。
package channel

import (
	"errors"
	"fmt"
	"net/url"

	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/notify/internal/biz"
)

// NewMux 装配全部适配器为单一 ChannelSender（wire 入口）。插件渠道的适配器恒在（没有启用插件运行时的
// 实例上它只会报「本实例发不了」，任务留给别的实例），内置渠道的适配器不受它影响。policy 是内置渠道出站
// 目标的地址策略（配置 outbound，kit/netguard）；插件渠道的出站在插件进程里，不经它。
func NewMux(plugin *PluginSender, policy netguard.Policy) biz.ChannelSender {
	return biz.NewSenderMux(NewEmailSender(policy), NewWebhookSender(policy), NewRobotSender(policy), NewTelecomSender(policy), plugin)
}

// scrubURLError 去掉 *url.Error 里的完整 URL，只留操作与根因。net/http 的出站错误文本
// 自带请求 URL——机器人的 access_token / key / hook 路径、webhook 的查询串都在其中，
// 而错误会落入 notify_dispatch.last_error、delivery_log、死信与日志。错误链保留
// （errors.Is / As 仍可穿透到根因）。
func scrubURLError(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return fmt.Errorf("%s: %w", ue.Op, ue.Err)
	}
	return err
}
