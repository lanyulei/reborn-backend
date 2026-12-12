// Package service 实现 notify 域 proto 生成的服务接口：只做参数编排、模型转换
// 与错误透传，业务规则全部收敛在 biz/notify。
package service

import (
	"context"
	"fmt"
	"maps"
	"time"

	notifyv1 "github.com/lanyulei/reborn/backend/core/api/notify/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/kit/notifycontract"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// NotifyChannelService 实现 api/notify/v1 生成的 NotifyChannelServiceServer。
type NotifyChannelService struct {
	uc     *biz.ChannelUsecase
	health *biz.ChannelHealthUsecase
	guard  bizGuard
}

// NewNotifyChannelService new a NotifyChannelService.
func NewNotifyChannelService(uc *biz.ChannelUsecase, health *biz.ChannelHealthUsecase, scope biz.BizScopeResolver) *NotifyChannelService {
	return &NotifyChannelService{uc: uc, health: health, guard: newBizGuard(scope)}
}

// channelTypeEnum 是 proto 枚举 → 落库类型字符串映射。
var channelTypeEnum = map[notifyv1.NotifyChannelType]string{
	notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_EMAIL:    biz.ChannelTypeEmail,
	notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_WEBHOOK:  biz.ChannelTypeWebhook,
	notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_DINGTALK: biz.ChannelTypeDingtalk,
	notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_WECOM:    biz.ChannelTypeWecom,
	notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_FEISHU:   biz.ChannelTypeFeishu,
	notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_PLUGIN:   biz.ChannelTypePlugin,
	notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_SMS:      biz.ChannelTypeSMS,
	notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_VOICE:    biz.ChannelTypeVoice,
}

// channelTypeString 是落库类型字符串 → proto 枚举映射（与 channelTypeEnum 互逆）。
var channelTypeString = map[string]notifyv1.NotifyChannelType{
	biz.ChannelTypeEmail:    notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_EMAIL,
	biz.ChannelTypeWebhook:  notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_WEBHOOK,
	biz.ChannelTypeDingtalk: notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_DINGTALK,
	biz.ChannelTypeWecom:    notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_WECOM,
	biz.ChannelTypeFeishu:   notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_FEISHU,
	biz.ChannelTypePlugin:   notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_PLUGIN,
	biz.ChannelTypeSMS:      notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_SMS,
	biz.ChannelTypeVoice:    notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_VOICE,
}

// telecomFromProto 将 proto 短信 / 语音配置转为 DO。没有填写的限制项在这里补缺省值（显式填 0 = 不限，原样保留）：
// 每日上限 1000；同一号码每小时上限语音 10、短信 30；语音同一号码最小间隔 120 秒。只在语音渠道上有意义的项
// （播报次数、重拨间隔）由 biz 的缺省补全处理。
func telecomFromProto(channelType string, p *notifyv1.TelecomChannelConfig) *biz.TelecomConfig {
	if p == nil {
		return nil
	}
	voice := channelType == biz.ChannelTypeVoice
	out := &biz.TelecomConfig{
		Provider: p.GetProvider(), AccessKeyID: p.GetAccessKeyId(), Region: p.GetRegion(), AppID: p.GetAppId(),
		SignName: p.GetSignName(), TemplateCode: p.GetTemplateCode(), CountryCode: p.GetCountryCode(),
		ShowNumber: p.GetShowNumber(), PlayTimes: p.GetPlayTimes(), AckKey: p.GetAckKey(),
		Redial: p.GetRedial(), RedialIntervalS: p.GetRedialIntervalS(),
		DailyLimit: notifycontract.TelecomDefaultDailyLimit,
	}
	if p.DailyLimit != nil {
		out.DailyLimit = p.GetDailyLimit()
	}
	switch {
	case p.RecipientIntervalS != nil:
		out.RecipientIntervalS = p.GetRecipientIntervalS()
	case voice:
		out.RecipientIntervalS = notifycontract.TelecomDefaultVoiceInterval
	}
	switch {
	case p.RecipientHourlyLimit != nil:
		out.RecipientHourlyLimit = p.GetRecipientHourlyLimit()
	case voice:
		out.RecipientHourlyLimit = notifycontract.TelecomDefaultVoiceHourly
	default:
		out.RecipientHourlyLimit = notifycontract.TelecomDefaultSMSHourly
	}
	for _, param := range p.GetParams() {
		out.Params = append(out.Params, biz.TelecomParam{Name: param.GetName(), Source: param.GetSource(), MaxLen: param.GetMaxLen()})
	}
	return out
}

// telecomToProto 将 DO 短信 / 语音配置转为 proto（AccessKey ID 不是密钥，原样回显；密钥在 secret 列，不读出）。
func telecomToProto(c *biz.TelecomConfig) *notifyv1.TelecomChannelConfig {
	if c == nil {
		return nil
	}
	out := &notifyv1.TelecomChannelConfig{
		Provider: c.Provider, AccessKeyId: c.AccessKeyID, Region: c.Region, AppId: c.AppID,
		SignName: c.SignName, TemplateCode: c.TemplateCode, CountryCode: c.CountryCode,
		ShowNumber: c.ShowNumber, AckKey: c.AckKey, Redial: c.Redial,
		DailyLimit: &c.DailyLimit, RecipientIntervalS: &c.RecipientIntervalS, RecipientHourlyLimit: &c.RecipientHourlyLimit,
	}
	if c.PlayTimes > 0 {
		out.PlayTimes = &c.PlayTimes
	}
	if c.RedialIntervalS > 0 {
		out.RedialIntervalS = &c.RedialIntervalS
	}
	for _, param := range c.Params {
		out.Params = append(out.Params, &notifyv1.TelecomTemplateParam{Name: param.Name, Source: param.Source, MaxLen: param.MaxLen})
	}
	return out
}

// emailFromProto 将 proto 邮件配置转为 DO。
func emailFromProto(p *notifyv1.EmailChannelConfig) *biz.EmailConfig {
	if p == nil {
		return nil
	}
	return &biz.EmailConfig{
		Host:     p.GetHost(),
		Port:     p.GetPort(),
		Username: p.GetUsername(),
		FromAddr: p.GetFromAddr(),
		StartTLS: p.GetStarttls(),
	}
}

// webhookFromProto 将 proto Webhook 配置转为 DO；timeout_s 未指定时取缺省值。
func webhookFromProto(p *notifyv1.WebhookChannelConfig) *biz.WebhookConfig {
	if p == nil {
		return nil
	}
	timeout := biz.DefaultWebhookTimeoutS
	if p.TimeoutS != nil {
		timeout = p.GetTimeoutS()
	}
	// Headers 必须拷贝：后续 mergeWebhookHeaders 会把「提交的是掩码」的请求头就地回填为库内真实取值，
	// 与请求 proto 共用 map 会让真实取值进入访问日志（日志中间件在 handler 返回后才打印请求）。
	return &biz.WebhookConfig{
		URL:      p.GetUrl(),
		Method:   p.GetMethod(),
		Headers:  maps.Clone(p.GetHeaders()),
		TimeoutS: timeout,
	}
}

// robotFromProto 将 proto 群机器人配置转为 DO。
func robotFromProto(p *notifyv1.RobotChannelConfig) *biz.RobotConfig {
	if p == nil {
		return nil
	}
	return &biz.RobotConfig{AtMobiles: p.GetAtMobiles(), CardURL: p.GetCardUrl(), CardButton: p.GetCardButton()}
}

// emailToProto 将 DO 邮件配置转为 proto。
func emailToProto(c *biz.EmailConfig) *notifyv1.EmailChannelConfig {
	if c == nil {
		return nil
	}
	return &notifyv1.EmailChannelConfig{
		Host:     c.Host,
		Port:     c.Port,
		Username: c.Username,
		FromAddr: c.FromAddr,
		Starttls: c.StartTLS,
	}
}

// webhookToProto 将 DO Webhook 配置转为 proto；请求头取值只写不读，出参一律掩码（键名保留，前端据此
// 知道配了哪些头；原样提交掩码即保留原值）。
func webhookToProto(c *biz.WebhookConfig) *notifyv1.WebhookChannelConfig {
	if c == nil {
		return nil
	}
	return &notifyv1.WebhookChannelConfig{
		Url:      c.URL,
		Method:   c.Method,
		Headers:  biz.MaskWebhookHeaders(c.Headers),
		TimeoutS: &c.TimeoutS,
	}
}

// robotToProto 将 DO 群机器人配置转为 proto。
func robotToProto(c *biz.RobotConfig) *notifyv1.RobotChannelConfig {
	if c == nil {
		return nil
	}
	out := &notifyv1.RobotChannelConfig{AtMobiles: c.AtMobiles}
	if c.CardURL != "" {
		out.CardUrl = &c.CardURL
	}
	if c.CardButton != "" {
		out.CardButton = &c.CardButton
	}
	return out
}

// pluginFromProto 将 proto 渠道插件配置转为 DO：config Struct 序列化为原始 JSON（未提供留空，
// biz 按空对象处理）。
func pluginFromProto(p *notifyv1.PluginChannelConfig) (*biz.PluginChannelConfig, error) {
	if p == nil {
		return nil, nil
	}
	out := &biz.PluginChannelConfig{Plugin: p.GetPlugin()}
	if cfg := p.GetConfig(); cfg != nil {
		raw, err := protojson.Marshal(cfg)
		if err != nil {
			return nil, fmt.Errorf("%w: encode plugin config: %v", biz.ErrChannelConfigInvalid, err)
		}
		out.Config = raw
	}
	return out, nil
}

// pluginToProto 将 DO 渠道插件配置转为 proto（config 不含凭据，原样回显）。
func pluginToProto(c *biz.PluginChannelConfig) (*notifyv1.PluginChannelConfig, error) {
	if c == nil {
		return nil, nil
	}
	cfg := &structpb.Struct{}
	if len(c.Config) > 0 {
		if err := protojson.Unmarshal(c.Config, cfg); err != nil {
			return nil, fmt.Errorf("decode plugin channel config: %w", err)
		}
	}
	return &notifyv1.PluginChannelConfig{Plugin: c.Plugin, Config: cfg}, nil
}

// configFromCreateDetail 将创建请求的类型化 oneof 转为 DO 配置；
// 生成代码的 oneof 接口未导出，此处经 GetDetail 断言具体包装类型。
func configFromCreateDetail(req *notifyv1.CreateChannelRequest) (*biz.ChannelConfig, error) {
	switch v := req.GetDetail().(type) {
	case *notifyv1.CreateChannelRequest_Email:
		return &biz.ChannelConfig{Email: emailFromProto(v.Email)}, nil
	case *notifyv1.CreateChannelRequest_Webhook:
		return &biz.ChannelConfig{Webhook: webhookFromProto(v.Webhook)}, nil
	case *notifyv1.CreateChannelRequest_Robot:
		return &biz.ChannelConfig{Robot: robotFromProto(v.Robot)}, nil
	case *notifyv1.CreateChannelRequest_Telecom:
		return &biz.ChannelConfig{Telecom: telecomFromProto(channelTypeEnum[req.GetType()], v.Telecom)}, nil
	case *notifyv1.CreateChannelRequest_Plugin:
		plugin, err := pluginFromProto(v.Plugin)
		if err != nil {
			return nil, err
		}
		return &biz.ChannelConfig{Plugin: plugin}, nil
	}
	return nil, nil
}

// configFromUpdateDetail 将更新请求的类型化 oneof 转为 DO 配置；channelType 是渠道现有的类型
// （更新请求不带类型，短信 / 语音的缺省值按它区分）。
func configFromUpdateDetail(req *notifyv1.UpdateChannelRequest, channelType string) (*biz.ChannelConfig, error) {
	switch v := req.GetDetail().(type) {
	case *notifyv1.UpdateChannelRequest_Email:
		return &biz.ChannelConfig{Email: emailFromProto(v.Email)}, nil
	case *notifyv1.UpdateChannelRequest_Webhook:
		return &biz.ChannelConfig{Webhook: webhookFromProto(v.Webhook)}, nil
	case *notifyv1.UpdateChannelRequest_Robot:
		return &biz.ChannelConfig{Robot: robotFromProto(v.Robot)}, nil
	case *notifyv1.UpdateChannelRequest_Telecom:
		return &biz.ChannelConfig{Telecom: telecomFromProto(channelType, v.Telecom)}, nil
	case *notifyv1.UpdateChannelRequest_Plugin:
		plugin, err := pluginFromProto(v.Plugin)
		if err != nil {
			return nil, err
		}
		return &biz.ChannelConfig{Plugin: plugin}, nil
	}
	return nil, nil
}

// rateLimitFromProto 将可选 proto 限流转为 DO 指针；nil 表示本次不更新/不限。
func rateLimitFromProto(p *notifyv1.NotifyRateLimit) *biz.RateLimit {
	if p == nil {
		return nil
	}
	return &biz.RateLimit{QPS: p.GetQps(), Burst: p.GetBurst(), PerMinute: p.GetPerMinute()}
}

// toProtoChannel 将 DO 显式转换为 proto 实体（secret 不存在出参语义）。只有插件渠道可能出错
// （落库的插件配置解不成 Struct）。
func toProtoChannel(ch *biz.Channel) (*notifyv1.NotifyChannel, error) {
	out := &notifyv1.NotifyChannel{
		Id:            ch.ID,
		BizId:         ch.BizID,
		Type:          channelTypeString[ch.Type],
		Name:          ch.Name,
		RateLimit:     &notifyv1.NotifyRateLimit{Qps: ch.RateLimit.QPS, Burst: ch.RateLimit.Burst, PerMinute: ch.RateLimit.PerMinute},
		Enabled:       ch.Enabled,
		HasSignSecret: ch.HasSignSecret,
		CreateTime:    timestamppb.New(ch.CreateTime),
		UpdateTime:    timestamppb.New(ch.UpdateTime),
	}
	switch {
	case ch.Config == nil:
	case ch.Config.Email != nil:
		out.Detail = &notifyv1.NotifyChannel_Email{Email: emailToProto(ch.Config.Email)}
	case ch.Config.Webhook != nil:
		out.Detail = &notifyv1.NotifyChannel_Webhook{Webhook: webhookToProto(ch.Config.Webhook)}
	case ch.Config.Robot != nil:
		out.Detail = &notifyv1.NotifyChannel_Robot{Robot: robotToProto(ch.Config.Robot)}
	case ch.Config.Telecom != nil:
		out.Detail = &notifyv1.NotifyChannel_Telecom{Telecom: telecomToProto(ch.Config.Telecom)}
		if ch.Type == biz.ChannelTypeVoice {
			out.CallbackPath = notifycontract.VoiceCallbackPath(ch.Config.Telecom.Provider, ch.ID)
		}
	case ch.Config.Plugin != nil:
		plugin, err := pluginToProto(ch.Config.Plugin)
		if err != nil {
			return nil, err
		}
		out.Detail = &notifyv1.NotifyChannel_Plugin{Plugin: plugin}
	}
	return out, nil
}

// CreateChannel implements proto NotifyChannelService/CreateChannel。
func (s *NotifyChannelService) CreateChannel(ctx context.Context, req *notifyv1.CreateChannelRequest) (*notifyv1.CreateChannelResponse, error) {
	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	if err := s.guard.requireBiz(ctx, req.GetBizId()); err != nil {
		return nil, err
	}
	cfg, err := configFromCreateDetail(req)
	if err != nil {
		return nil, err
	}
	ch, err := s.uc.Create(ctx, &biz.Channel{
		BizID:      req.GetBizId(),
		Type:       channelTypeEnum[req.GetType()],
		Name:       req.GetName(),
		Config:     cfg,
		Secret:     req.GetSecret(),
		SignSecret: req.GetSignSecret(),
		RateLimit:  derefRateLimit(rateLimitFromProto(req.GetRateLimit())),
		Enabled:    enabled,
	})
	if err != nil {
		return nil, err
	}
	item, err := toProtoChannel(ch)
	if err != nil {
		return nil, err
	}
	return &notifyv1.CreateChannelResponse{Channel: item}, nil
}

// UpdateChannel implements proto NotifyChannelService/UpdateChannel；
// 未传的 detail 保持 nil（biz 不更新 config）。
func (s *NotifyChannelService) UpdateChannel(ctx context.Context, req *notifyv1.UpdateChannelRequest) (*notifyv1.UpdateChannelResponse, error) {
	upd := biz.ChannelUpdate{
		Name:       req.Name,
		RateLimit:  rateLimitFromProto(req.GetRateLimit()),
		Enabled:    req.Enabled,
		Secret:     req.Secret,
		SignSecret: req.SignSecret,
	}
	if err := s.guard.requireRow(ctx, s.bizOf(ctx, req.GetId())); err != nil {
		return nil, err
	}
	if req.GetDetail() != nil {
		channelType := ""
		if req.GetTelecom() != nil {
			// 短信 / 语音的缺省值按渠道现有类型区分，更新请求里没有类型：读一次（在数据范围守卫之后）。
			cur, err := s.uc.Get(ctx, req.GetId())
			if err != nil {
				return nil, err
			}
			channelType = cur.Type
		}
		cfg, err := configFromUpdateDetail(req, channelType)
		if err != nil {
			return nil, err
		}
		upd.Config = cfg
	}
	if err := s.uc.Update(ctx, req.GetId(), upd); err != nil {
		return nil, err
	}
	ch, err := s.uc.Get(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	item, err := toProtoChannel(ch)
	if err != nil {
		return nil, err
	}
	return &notifyv1.UpdateChannelResponse{Channel: item}, nil
}

// DeleteChannel implements proto NotifyChannelService/DeleteChannel。
func (s *NotifyChannelService) DeleteChannel(ctx context.Context, req *notifyv1.DeleteChannelRequest) (*notifyv1.DeleteChannelResponse, error) {
	if err := s.guard.requireRow(ctx, s.bizOf(ctx, req.GetId())); err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, req.GetId()); err != nil {
		return nil, err
	}
	return &notifyv1.DeleteChannelResponse{}, nil
}

// GetChannel implements proto NotifyChannelService/GetChannel。
func (s *NotifyChannelService) GetChannel(ctx context.Context, req *notifyv1.GetChannelRequest) (*notifyv1.GetChannelResponse, error) {
	ch, err := s.uc.Get(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	if err := s.guard.requireBiz(ctx, ch.BizID); err != nil {
		return nil, err
	}
	item, err := toProtoChannel(ch)
	if err != nil {
		return nil, err
	}
	return &notifyv1.GetChannelResponse{Channel: item}, nil
}

// ListChannels implements proto NotifyChannelService/ListChannels；
// type 过滤仅在显式指定（非 UNSPECIFIED）时生效。
func (s *NotifyChannelService) ListChannels(ctx context.Context, req *notifyv1.ListChannelsRequest) (*notifyv1.ListChannelsResponse, error) {
	bizID, err := s.guard.listBiz(ctx, req.BizId)
	if err != nil {
		return nil, err
	}
	filter := biz.ChannelFilter{BizID: bizID, Keyword: req.GetKeyword(), Enabled: req.Enabled}
	if req.Type != nil && *req.Type != notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_UNSPECIFIED {
		typ := channelTypeEnum[*req.Type]
		filter.Type = &typ
	}
	channels, total, err := s.uc.List(ctx, filter, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &notifyv1.ListChannelsResponse{
		Items: make([]*notifyv1.NotifyChannel, 0, len(channels)),
		Total: total,
	}
	for _, ch := range channels {
		item, err := toProtoChannel(ch)
		if err != nil {
			return nil, err
		}
		resp.Items = append(resp.Items, item)
	}
	return resp, nil
}

// derefRateLimit 解引用限流指针；nil 返回零值（qps=0/burst=0 即不限）。
func derefRateLimit(rl *biz.RateLimit) biz.RateLimit {
	if rl == nil {
		return biz.RateLimit{}
	}
	return *rl
}

// SendTestEvent implements proto NotifyChannelService/SendTestEvent：可覆盖项
// 透传 biz（空值在 biz 取缺省），payload Struct 序列化为原始 JSON 字节。
func (s *NotifyChannelService) SendTestEvent(ctx context.Context, req *notifyv1.SendTestEventRequest) (*notifyv1.SendTestEventResponse, error) {
	spec := biz.TestEventSpec{
		EventType:  req.GetEventType(),
		Title:      req.GetTitle(),
		Recipients: req.GetRecipients(),
	}
	if p := req.GetPayload(); p != nil {
		raw, err := protojson.Marshal(p)
		if err != nil {
			return nil, fmt.Errorf("encode payload: %w", err)
		}
		spec.Payload = raw
	}
	if err := s.guard.requireRow(ctx, s.bizOf(ctx, req.GetId())); err != nil {
		return nil, err
	}
	event, err := s.uc.SendTestEvent(ctx, req.GetId(), spec)
	if err != nil {
		return nil, err
	}
	item, err := toProtoEvent(event)
	if err != nil {
		return nil, err
	}
	return &notifyv1.SendTestEventResponse{Event: item}, nil
}

// bizOf 返回「读渠道取其 biz」的惰性回调（受限用户才执行）。
func (s *NotifyChannelService) bizOf(ctx context.Context, id string) func() (string, error) {
	return func() (string, error) {
		ch, err := s.uc.Get(ctx, id)
		if err != nil {
			return "", err
		}
		return ch.BizID, nil
	}
}

// ListChannelHealth implements proto NotifyChannelService/ListChannelHealth：受限
// 用户须携带 biz_id 且在范围内（与列表同口径）。
func (s *NotifyChannelService) ListChannelHealth(ctx context.Context, req *notifyv1.ListChannelHealthRequest) (*notifyv1.ListChannelHealthResponse, error) {
	bizID, err := s.guard.listBiz(ctx, req.BizId)
	if err != nil {
		return nil, err
	}
	items, err := s.health.List(ctx, bizID)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	resp := &notifyv1.ListChannelHealthResponse{Items: make([]*notifyv1.NotifyChannelHealth, 0, len(items))}
	for _, h := range items {
		item := &notifyv1.NotifyChannelHealth{
			ChannelId: h.ChannelID, ChannelName: h.ChannelName, ChannelType: h.ChannelType, BizId: h.BizID,
			Samples: h.Samples, Failures: h.Failures, Open: h.Open(now), Probing: h.Probing, UpdateTime: timestamppb.New(h.UpdateTime),
		}
		if h.OpenUntil != nil {
			item.OpenUntil = timestamppb.New(*h.OpenUntil)
		}
		resp.Items = append(resp.Items, item)
	}
	return resp, nil
}

// ListChannelPlugins implements proto NotifyChannelService/ListChannelPlugins：可用的渠道插件
// （notify 分组下已登记的全部插件，按插件名升序）；未接插件目录时为空列表。
func (s *NotifyChannelService) ListChannelPlugins(ctx context.Context, _ *notifyv1.ListChannelPluginsRequest) (*notifyv1.ListChannelPluginsResponse, error) {
	plugins, err := s.uc.ChannelPlugins(ctx)
	if err != nil {
		return nil, err
	}
	resp := &notifyv1.ListChannelPluginsResponse{Items: make([]*notifyv1.NotifyChannelPlugin, 0, len(plugins))}
	for i := range plugins {
		p := &plugins[i]
		resp.Items = append(resp.Items, &notifyv1.NotifyChannelPlugin{Name: p.Name, Title: p.Title, Enabled: p.Enabled})
	}
	return resp, nil
}
