package biz

// 权限目录的一部分：见 catalog.go 的 permissionCatalog（各模块的文件按同一顺序拼接）。

// catalogNotify 通知管理的菜单与元素。
var catalogNotify = []MenuSpec{
	{
		Code: "notify.channel",
		Name: "通知渠道",
		DefaultOps: []string{
			"/notify.v1.NotifyChannelService/ListChannels",
			"/notify.v1.NotifyChannelService/ListChannelHealth",
			"/notify.v1.NotifyChannelService/ListChannelPlugins",
		},
		Elements: []ElementSpec{
			{
				Code: "notify.channel.create",
				Name: "新建通知渠道",
				Ops:  []string{"/notify.v1.NotifyChannelService/CreateChannel"},
			},
			{
				Code: "notify.channel.edit",
				Name: "编辑通知渠道",
				Ops: []string{
					"/notify.v1.NotifyChannelService/GetChannel",
					"/notify.v1.NotifyChannelService/UpdateChannel",
				},
			},
			{
				Code: "notify.channel.delete",
				Name: "删除通知渠道",
				Ops:  []string{"/notify.v1.NotifyChannelService/DeleteChannel"},
			},
			{
				Code: "notify.channel.test",
				Name: "发送测试事件",
				Ops:  []string{"/notify.v1.NotifyChannelService/SendTestEvent"},
			},
		},
	},
	{
		Code: "notify.template",
		Name: "通知模板",
		DefaultOps: []string{
			"/notify.v1.NotifyTemplateService/ListTemplates",
			"/notify.v1.NotifyTemplateService/RenderTemplate",
		},
		Elements: []ElementSpec{
			{
				Code: "notify.template.create",
				Name: "新建通知模板",
				Ops:  []string{"/notify.v1.NotifyTemplateService/CreateTemplate"},
			},
			{
				Code: "notify.template.edit",
				Name: "编辑通知模板",
				Ops: []string{
					"/notify.v1.NotifyTemplateService/GetTemplate",
					"/notify.v1.NotifyTemplateService/UpdateTemplate",
				},
			},
			{
				Code: "notify.template.delete",
				Name: "删除通知模板",
				Ops:  []string{"/notify.v1.NotifyTemplateService/DeleteTemplate"},
			},
		},
	},
	{
		Code: "notify.route",
		Name: "通知路由",
		DefaultOps: []string{
			"/notify.v1.NotifyRouteService/ListRoutes",
			"/notify.v1.NotifyRouteService/PreviewRouting",
		},
		Elements: []ElementSpec{
			{
				Code: "notify.route.create",
				Name: "新建通知路由",
				Ops:  []string{"/notify.v1.NotifyRouteService/CreateRoute"},
			},
			{
				Code: "notify.route.edit",
				Name: "编辑通知路由",
				Ops: []string{
					"/notify.v1.NotifyRouteService/GetRoute",
					"/notify.v1.NotifyRouteService/UpdateRoute",
				},
			},
			{
				Code: "notify.route.delete",
				Name: "删除通知路由",
				Ops:  []string{"/notify.v1.NotifyRouteService/DeleteRoute"},
			},
		},
	},
	{
		Code: "notify.silence",
		Name: "通知静默",
		DefaultOps: []string{
			"/notify.v1.NotifySilenceService/ListSilences",
		},
		Elements: []ElementSpec{
			{
				Code: "notify.silence.create",
				Name: "新建通知静默",
				Ops:  []string{"/notify.v1.NotifySilenceService/CreateSilence"},
			},
			{
				Code: "notify.silence.edit",
				Name: "编辑通知静默",
				Ops: []string{
					"/notify.v1.NotifySilenceService/GetSilence",
					"/notify.v1.NotifySilenceService/UpdateSilence",
				},
			},
			{
				Code: "notify.silence.delete",
				Name: "删除通知静默",
				Ops:  []string{"/notify.v1.NotifySilenceService/DeleteSilence"},
			},
		},
	},
	{
		Code: "notify.subscription",
		Name: "订阅中心",
		// 自助页：目标用户缺省=本人（指定他人须 is_admin，service 层强制）；
		// 菜单可见性仍按角色授权，授予后用户可管理自己的订阅。
		DefaultOps: []string{
			"/notify.v1.NotifySubscriptionService/ListSubscriptions",
		},
		Elements: []ElementSpec{
			{
				Code: "notify.subscription.upsert",
				Name: "保存订阅",
				Ops:  []string{"/notify.v1.NotifySubscriptionService/UpsertSubscription"},
			},
			{
				Code: "notify.subscription.delete",
				Name: "删除订阅",
				Ops:  []string{"/notify.v1.NotifySubscriptionService/DeleteSubscription"},
			},
		},
	},
	{
		Code: "notify.producer",
		Name: "生产者管理",
		// 接入凭据页：token 明文仅创建/轮换响应出现一次，读接口不回显；
		// 轮换是敏感操作单独成元素，可独立授予。
		DefaultOps: []string{
			"/notify.v1.NotifyProducerService/ListProducers",
		},
		Elements: []ElementSpec{
			{
				Code: "notify.producer.create",
				Name: "新建生产者",
				Ops:  []string{"/notify.v1.NotifyProducerService/CreateProducer"},
			},
			{
				Code: "notify.producer.edit",
				Name: "编辑生产者",
				Ops: []string{
					"/notify.v1.NotifyProducerService/GetProducer",
					"/notify.v1.NotifyProducerService/UpdateProducer",
				},
			},
			{
				Code: "notify.producer.rotate",
				Name: "轮换令牌",
				Ops:  []string{"/notify.v1.NotifyProducerService/RotateProducerToken"},
			},
			{
				Code: "notify.producer.delete",
				Name: "删除生产者",
				Ops:  []string{"/notify.v1.NotifyProducerService/DeleteProducer"},
			},
		},
	},
	{
		Code: "notify.event",
		Name: "事件查询",
		// 排障查询页：事件是 append-only 运行数据（管道写 / core 读）；下钻为只读，
		// 事件级重发会真实再投递——单独元素授权（同 notify.dlq.replay 先例）。
		DefaultOps: []string{
			"/notify.v1.NotifyEventService/ListEvents",
			"/notify.v1.NotifyEventService/GetEvent",
		},
		Elements: []ElementSpec{
			{
				Code: "notify.event.replay",
				Name: "重发事件",
				Ops:  []string{"/notify.v1.NotifyEventService/ReplayEvent"},
			},
		},
	},
	{
		Code: "notify.dispatch",
		Name: "发送任务查询",
		// 纯排障查询页：发送任务是 append-only 运行数据（管道 router 生成 /
		// core 读），状态机由管道 sender 推进，无管理写接口，页内无功能
		// 元素（同 system.login_log / notify.event 先例）。
		DefaultOps: []string{
			"/notify.v1.NotifyDispatchService/ListDispatches",
			"/notify.v1.NotifyDispatchService/GetDispatch",
		},
	},
	{
		Code: "notify.delivery_log",
		Name: "投递明细查询",
		// 纯排障查询页：投递明细是 append-only 运行数据（管道 sender 每次
		// 尝试后追加 / core 读），无管理写接口，页内无功能元素（同
		// system.login_log / notify.event 先例）。
		DefaultOps: []string{
			"/notify.v1.NotifyDeliveryLogService/ListDeliveryLogs",
		},
	},
	{
		Code: "notify.dlq",
		Name: "死信重放",
		// 查询 + 标记重放：死信是运行数据（sender 在 dispatch 重试超限后
		// 写入），重放是触发实际重发的敏感操作——单独元素授权（同
		// notify.producer.rotate 先例），仅 none 状态可标记（§4.7 状态机）。
		DefaultOps: []string{
			"/notify.v1.NotifyDeadLetterService/ListDeadLetters",
			"/notify.v1.NotifyDeadLetterService/GetDeadLetter",
		},
		Elements: []ElementSpec{
			{
				Code: "notify.dlq.replay",
				Name: "标记重放",
				Ops:  []string{"/notify.v1.NotifyDeadLetterService/ReplayDeadLetter"},
			},
		},
	},
}
