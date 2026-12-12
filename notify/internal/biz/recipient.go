package biz

import (
	"context"
	"regexp"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/notifycontract"
)

// Target 一个发送目标（渠道实例 × 收件标识）。UserID 是收件标识对应的平台用户（仅短信 / 语音渠道按用户解析出
// 号码时有值；去重不看它）。
type Target struct {
	ChannelID string
	Recipient string
	UserID    string
}

// SubscriberSource 按 (biz, event_type) 实时解析订阅者（订阅不进 10s 快照，
// 设计 §4.4）；实现为 notify_subscription ⋈ "system_user" 的 SQL 匹配。
type SubscriberSource interface {
	ListSubscribers(ctx context.Context, bizID, eventType string) ([]Subscriber, error)
}

// robotTarget 群机器人渠道的隐含收件标识（目标群由实例 secret 决定）。
const robotTarget = "$bot"

// uuidPattern 用户 ID 形态（显式收件里的用户 ID 经平台用户表解析为邮箱）。
var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// ExplicitRecipients 事件显式收件（notify_event.recipients）按渠道类别分拣后的结果
// （DDL 约定取值：邮箱 / 群标识 / 用户 ID / 手机号）：
//   - 邮箱（含 @）→ Emails；
//   - 用户 ID（uuid）→ 经平台用户表解析：有邮箱进 Emails，有手机号进 Phones（带用户 ID）；用户不存在 / 停用，
//     或邮箱与手机号都没有 → Unresolved；
//   - 手机号写法 → Phones（不带用户 ID）；
//   - 以 $ 开头的群标识（如 $group:ops / $bot）→ Groups（群机器人渠道）；
//   - 其余形态 → Unresolved（调用方记日志，不中断）。
type ExplicitRecipients struct {
	Emails     []string
	Phones     []PhoneRecipient
	Groups     []string
	Unresolved []string
	// Addressed 事件点了具体的人（用户 ID / 邮箱 / 手机号，解析成不成功都算）。短信与语音渠道据此只发给被点到的人：
	// 被点到的人没有手机号时不会退回路由的固定号码与订阅者——电话打给不相干的人比不打更糟。
	Addressed bool
}

// PhoneRecipient 一个手机号收件人（Number 原样，解析目标时按渠道的缺省区号归一）。
type PhoneRecipient struct {
	Number string
	UserID string
}

// UserIDs 提取显式收件里的用户 ID（供批内一次性查询）。
func UserIDs(recipients []string) []string {
	var ids []string
	for _, r := range recipients {
		if uuidPattern.MatchString(strings.TrimSpace(r)) {
			ids = append(ids, strings.ToLower(strings.TrimSpace(r)))
		}
	}
	return ids
}

// ClassifyRecipients 分拣显式收件；users 为 用户ID → 联系方式（已查得的平台用户）。
func ClassifyRecipients(recipients []string, users map[string]UserContact) *ExplicitRecipients {
	if len(recipients) == 0 {
		return nil
	}
	out := &ExplicitRecipients{}
	for _, raw := range recipients {
		r := strings.TrimSpace(raw)
		switch {
		case r == "":
		case strings.HasPrefix(r, "$"):
			out.Groups = append(out.Groups, r)
		case strings.Contains(r, "@"):
			out.Addressed = true
			out.Emails = append(out.Emails, r)
		case uuidPattern.MatchString(r):
			out.Addressed = true
			id := strings.ToLower(r)
			c := users[id]
			if c.Email != "" {
				out.Emails = append(out.Emails, c.Email)
			}
			if c.Phone != "" {
				out.Phones = append(out.Phones, PhoneRecipient{Number: c.Phone, UserID: id})
			}
			if c.Email == "" && c.Phone == "" {
				out.Unresolved = append(out.Unresolved, r)
			}
		case notifycontract.LooksLikePhone(r):
			out.Addressed = true
			out.Phones = append(out.Phones, PhoneRecipient{Number: r})
		default:
			out.Unresolved = append(out.Unresolved, r)
		}
	}
	return out
}

// ResolveTargets 按路由收件策略解析目标集合（设计 §4.4）。去重口径：
//   - 邮件 / webhook / 群机器人 / 插件：同一渠道内同一收件标识只生成一条（邮箱不分大小写）；
//   - 短信 / 语音：按「渠道类型 + 归一后的号码」跨渠道去重——一条路由绑了两个短信渠道、同一个人既在固定号码里
//     又是订阅者、同一个号码写成 138… 与 +86138… ，都只发一条短信、只打一通电话（先出现的渠道负责）。
//
// 各类渠道的收件来源：
//   - 渠道缺失（已删除）/ 停用 → 跳过（停用实例被路由跳过，§5.1.1）；
//   - email：显式邮箱非空时以其替代策略；否则 fixed 里的邮箱 + 订阅者邮箱；
//   - sms / voice：事件点了具体的人（ExplicitRecipients.Addressed）时只发给其中有手机号的；否则 fixed 里的
//     手机号 + 订阅了该类型且资料里有手机号的订阅者。写法不合法的号码跳过（invalid 回调上报）；
//   - webhook：收件 = 实例 url（显式/fixed/订阅均不适用；超过列宽时截断）；
//   - 内置群机器人（钉钉 / 企业微信 / 飞书）：恒为一个隐含目标 "$bot"——消息发往渠道凭据对应的那个群，
//     发送端不看收件标识，按收件人各建一条任务只会让同一条消息在群里重复出现；
//   - 插件渠道：显式群标识非空时以其替代策略；否则 fixed → 订阅者该类型目标 → 隐含 "$bot"。
//
// explicit 为 nil 表示事件无显式收件；subscribers 仅在策略 subscription=true 时需要。
func ResolveTargets(snap *Snapshot, route *Route, explicit *ExplicitRecipients, subscribers []Subscriber) []Target {
	targets, _ := ResolveTargetsReport(snap, route, explicit, subscribers)
	return targets
}

// ResolveTargetsReport 同 ResolveTargets，并返回因写法不合法被跳过的号码（已打码，供日志）。
func ResolveTargetsReport(snap *Snapshot, route *Route, explicit *ExplicitRecipients, subscribers []Subscriber) (targets []Target, invalidPhones []string) {
	type key struct{ scope, recipient string }
	seen := make(map[key]int, 8)
	out := make([]Target, 0, 8)
	// add 按 scope 去重：scope 是渠道 ID（常规）或渠道类型（短信 / 语音，跨渠道）。重复出现时只补上先前缺的用户 ID。
	add := func(scope, dedup string, t Target) {
		k := key{scope, dedup}
		if i, dup := seen[k]; dup {
			if out[i].UserID == "" {
				out[i].UserID = t.UserID
			}
			return
		}
		seen[k] = len(out)
		out = append(out, t)
	}
	plain := func(channelID, recipient string) {
		if recipient = strings.TrimSpace(recipient); recipient != "" {
			add(channelID, recipient, Target{ChannelID: channelID, Recipient: recipient})
		}
	}
	email := func(channelID, addr string) {
		if addr = strings.TrimSpace(addr); addr != "" {
			add(channelID, strings.ToLower(addr), Target{ChannelID: channelID, Recipient: addr})
		}
	}
	for _, id := range route.ChannelIDs {
		ch := snap.Channel(id)
		if ch == nil || !ch.Enabled {
			continue
		}
		switch ch.Type {
		case ChannelTypeEmail:
			if explicit != nil && len(explicit.Emails) > 0 {
				for _, r := range explicit.Emails {
					email(id, r)
				}
				continue
			}
			for _, r := range route.Recipient.Fixed {
				// 固定收件里的手机号是给短信 / 语音渠道的，不当作邮箱地址。
				if !notifycontract.LooksLikePhone(r) {
					email(id, r)
				}
			}
			if route.Recipient.Subscription {
				for _, s := range subscribers {
					if v, ok := s.Prefs[ChannelTypeEmail].(bool); ok && v && s.Email != "" {
						email(id, s.Email)
					}
				}
			}
		case ChannelTypeSMS, ChannelTypeVoice:
			countryCode := ""
			if ch.Telecom != nil {
				countryCode = ch.Telecom.CountryCode
			}
			phone := func(number, userID string) {
				normalized, ok := notifycontract.NormalizePhone(number, countryCode)
				if !ok {
					invalidPhones = append(invalidPhones, notifycontract.MaskPhone(strings.TrimSpace(number)))
					return
				}
				add(ch.Type, normalized, Target{ChannelID: id, Recipient: normalized, UserID: userID})
			}
			if explicit != nil && explicit.Addressed {
				for _, p := range explicit.Phones {
					phone(p.Number, p.UserID)
				}
				continue
			}
			for _, r := range route.Recipient.Fixed {
				if notifycontract.LooksLikePhone(r) {
					phone(r, "")
				}
			}
			if route.Recipient.Subscription {
				for _, s := range subscribers {
					if v, ok := s.Prefs[ch.Type].(bool); ok && v && s.Phone != "" {
						phone(s.Phone, s.UserID)
					}
				}
			}
		case ChannelTypeWebhook:
			if ch.Webhook != nil {
				// webhook 的收件标识只用于展示与幂等键（发送用的是实例 URL）。列宽 recipient varchar(255)
				// 远小于 URL 上限（2048）：原样写入会以 22001 让整批路由事务回滚，该事件永远排在
				// 待路由队列最前，全局路由随之停摆——按列宽截断落库。
				plain(id, Truncate(ch.Webhook.URL, maxRecipientLen))
			}
		case ChannelTypeDingtalk, ChannelTypeWecom, ChannelTypeFeishu:
			plain(id, robotTarget)
		default: // 插件渠道：收件由显式群标识 / 路由固定收件 / 订阅者目标给出，否则是渠道配置决定的缺省目标
			if explicit != nil && len(explicit.Groups) > 0 {
				for _, r := range explicit.Groups {
					plain(id, r)
				}
				continue
			}
			if len(route.Recipient.Fixed) > 0 {
				for _, r := range route.Recipient.Fixed {
					plain(id, r)
				}
				continue
			}
			added := false
			if route.Recipient.Subscription {
				for _, s := range subscribers {
					if g, ok := s.Prefs[ch.Type].(string); ok && g != "" {
						plain(id, g)
						added = true
					} else if v, ok := s.Prefs[ch.Type].(bool); ok && v {
						plain(id, robotTarget)
						added = true
					}
				}
			}
			if !added {
				plain(id, robotTarget)
			}
		}
	}
	return out, invalidPhones
}
