package server

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	agentservice "github.com/lanyulei/reborn/backend/core/internal/service/agent"
	incidentservice "github.com/lanyulei/reborn/backend/core/internal/service/incident"

	corebiz "github.com/lanyulei/reborn/backend/core/internal/biz"
	bizassistant "github.com/lanyulei/reborn/backend/core/internal/biz/assistant"
	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	bizplugin "github.com/lanyulei/reborn/backend/core/internal/biz/plugin"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	assistantservice "github.com/lanyulei/reborn/backend/core/internal/service/assistant"
	cmdbservice "github.com/lanyulei/reborn/backend/core/internal/service/cmdb"
	fileservice "github.com/lanyulei/reborn/backend/core/internal/service/file"
	notifyservice "github.com/lanyulei/reborn/backend/core/internal/service/notify"
	pluginservice "github.com/lanyulei/reborn/backend/core/internal/service/plugin"
	service "github.com/lanyulei/reborn/backend/core/internal/service/system"
	"github.com/lanyulei/reborn/backend/core/internal/testfake"
	"github.com/lanyulei/reborn/backend/kit/kitconf"

	"google.golang.org/protobuf/types/known/durationpb"
)

// testServices 是 e2e 测试装配产物：十一个 service、授权用例与测试签发器
// （authSvc 供路由注册，signer 供测试直接签发访问令牌）。
type testServices struct {
	user          *service.UserService
	role          *service.RoleService
	dept          *service.DeptService
	file          *fileservice.FileService
	auth          *service.AuthService
	syscfg        *service.SystemConfigService
	loginLog      *service.LoginLogService
	notify        *notifyservice.NotifyChannelService
	template      *notifyservice.NotifyTemplateService
	route         *notifyservice.NotifyRouteService
	silence       *notifyservice.NotifySilenceService
	subscription  *notifyservice.NotifySubscriptionService
	producer      *notifyservice.NotifyProducerService
	pluginBundle  *pluginservice.PluginBundleService
	pluginStore   *testfake.PluginStore // 插件登记的内存仓储：e2e 经 SetDiscoveries 预置宿主发现的文件
	event         *notifyservice.NotifyEventService
	dispatch      *notifyservice.NotifyDispatchService
	deliveryLog   *notifyservice.NotifyDeliveryLogService
	deadLetter    *notifyservice.NotifyDeadLetterService
	assistant     *assistantservice.AssistantService
	assistantChat *assistantservice.AssistantChatService
	chatModel     *testfake.ChatModel
	loopback      *testfake.Loopback
	assistantData *testfake.AssistantStore
	cmdbModel     *cmdbservice.CmdbModelService
	cmdbCI        *cmdbservice.CmdbCIService
	cmdbRelation  *cmdbservice.CmdbRelationService
	cmdbScope     *cmdbservice.CmdbScopeService
	cmdbSync      *cmdbservice.CmdbSyncService
	cmdbInsight   *cmdbservice.CmdbInsightService
	syncData      *testfake.SyncStore
	cmdbData      *testfake.CmdbStore
	store         *testfake.Store
	monitor       monitorServices
	job           jobServices
	k8s           k8sServices
	authz         *biz.AuthzUsecase
	signer        *biz.TokenSigner
}

// newTestServices 组装真实依赖链（biz 用例 + 内存仓储）下的 service 与签发器。
// 授权中间件按 claims 里的 userID 实时查用户，既有 e2e 的固定操作者必须以
// is_admin 用户身份预置（否则全部既有用例被 authz 403 拦截）。
func newTestServices(t *testing.T) testServices {
	t.Helper()
	store := testfake.NewStore()
	pluginStore := testfake.NewPluginStore()
	hasher, err := testfake.NewHasher()
	if err != nil {
		t.Fatalf("testfake.NewHasher() error = %v", err)
	}
	signer, err := testfake.NewSigner()
	if err != nil {
		t.Fatalf("testfake.NewSigner() error = %v", err)
	}
	authorizer, err := testfake.NewAuthorizer(store, time.Minute)
	if err != nil {
		t.Fatalf("testfake.NewAuthorizer() error = %v", err)
	}
	actor := &biz.User{
		ID:       e2eActorID,
		Username: "e2e-actor",
		Nickname: "e2e-actor",
		Status:   biz.StatusEnabled,
		IsAdmin:  true,
	}
	if err := store.CreateUser(context.Background(), actor); err != nil {
		t.Fatalf("seed e2e actor: %v", err)
	}
	authUC, err := biz.NewAuthUsecase(biz.AuthDeps{
		UserReader:     store,
		Roles:          store,
		RefreshReader:  store,
		RefreshWriter:  store,
		Hasher:         hasher,
		Signer:         signer,
		LoginLogWriter: store,
		Logger:         testLogger(),
	})
	if err != nil {
		t.Fatalf("biz.NewAuthUsecase() error = %v", err)
	}
	userUC := biz.NewUserUsecase(store, store, store, store, hasher, store)
	deptUC := biz.NewDeptUsecase(store, store, store, store, store)
	fileUC, _, _, err := testfake.NewFileUsecase(nil)
	if err != nil {
		t.Fatalf("testfake.NewFileUsecase() error = %v", err)
	}
	authzUC := biz.NewAuthzUsecase(store, store, store, authorizer)
	// 插件登记：独立的内存仓储，未登记引用检查器；通知渠道经它校验渠道插件（与生产装配同一个适配器）。
	pluginBundleUC := bizplugin.NewBundleUsecase(pluginStore, nil)
	channelUC := biznotify.NewPluginChannelUsecase(store, store, store, corebiz.NewNotifyPluginCatalog(pluginBundleUC)).WithTestEventCooldown(0)
	// 智能助手：脚本模型桩 + 真实 HTTP 回环（地址在 httptest 启动后注入），
	// 工具调用真实经过 auth/authz 中间件链。
	chatModel := testfake.NewChatModel()
	loopback := testfake.NewLoopback()
	assistantData := testfake.NewAssistantStore()
	catalog, err := assistantservice.NewToolCatalog()
	if err != nil {
		t.Fatalf("assistantservice.NewToolCatalog() error = %v", err)
	}
	agentUC := bizassistant.NewAgentUsecase(bizassistant.AgentDeps{
		Convs:   assistantData.Conversations(),
		Msgs:    assistantData.Messages(),
		Calls:   assistantData.ToolCalls(),
		Model:   chatModel,
		Invoker: loopback,
		Perms:   authzUC,
		Actors:  userUC,
		Catalog: catalog,
		Cfg:     bizassistant.AgentConfig{Enabled: true, Timeout: 30 * time.Second, MaxSteps: 6, MaxConcurrentRuns: 4},
		Logger:  testLogger(),
	})
	conversationUC := bizassistant.NewConversationUsecase(assistantData.Conversations(), assistantData.Messages(), assistantData.ToolCalls())
	// CMDB：内存仓储，模型/资源/关系/历史语义对齐 data 层。
	cmdbData := testfake.NewCmdbStore()
	roleUC := biz.NewRoleUsecase(store, store, authorizer)
	cmdbModelUC := bizcmdb.NewModelUsecase(bizcmdb.ModelDeps{
		Models:      cmdbData.Models(),
		Fields:      cmdbData.Fields(),
		RelTypes:    cmdbData.RelationTypes(),
		Relations:   cmdbData.Relations(),
		Views:       cmdbData.Views(),
		Indexer:     &testfake.FakeIndexer{},
		Groups:      cmdbData.Groups(),
		Audits:      cmdbData.SchemaAudits(),
		UniqueRules: cmdbData.UniqueRules(),
	})
	cmdbRelationUC := bizcmdb.NewRelationUsecase(cmdbData.RelationTypes(), cmdbData.CIs(), cmdbData.Relations(), cmdbData.Fields())
	cmdbCIUC := bizcmdb.NewCIUsecase(bizcmdb.CIDeps{
		Models:     cmdbData.Models(),
		Fields:     cmdbData.Fields(),
		RelTypes:   cmdbData.RelationTypes(),
		Cis:        cmdbData.CIs(),
		Relations:  cmdbData.Relations(),
		History:    cmdbData.Histories(),
		RelationUC: cmdbRelationUC,
		Owners:     cmdbData.Owners(),
	})
	cmdbScopeUC := bizcmdb.NewScopeUsecase(cmdbData.Scopes(), authzUC, roleUC, cmdbData.Models())
	syncData := testfake.NewSyncStore()
	cmdbSyncUC := bizcmdb.NewSyncUsecase(syncData.Sources(), syncData.Tasks(), syncData.Runs(), &testfake.FakeSealer{Enabled: true}, nil)
	cmdbInsightUC := bizcmdb.NewInsightUsecase(cmdbData.Groups(), cmdbData.Favorites(), cmdbData.Overviews(), cmdbData.SchemaAudits(), cmdbData.Models(), cmdbData.CIViews())
	return testServices{
		cmdbModel:     cmdbservice.NewCmdbModelService(cmdbModelUC, cmdbScopeUC),
		cmdbCI:        cmdbservice.NewCmdbCIService(cmdbCIUC, cmdbScopeUC),
		cmdbRelation:  cmdbservice.NewCmdbRelationService(cmdbRelationUC, cmdbCIUC, cmdbScopeUC),
		cmdbScope:     cmdbservice.NewCmdbScopeService(cmdbScopeUC),
		cmdbSync:      cmdbservice.NewCmdbSyncService(cmdbSyncUC, cmdbCIUC, cmdbScopeUC),
		cmdbInsight:   cmdbservice.NewCmdbInsightService(cmdbInsightUC, cmdbScopeUC),
		syncData:      syncData,
		cmdbData:      cmdbData,
		assistant:     assistantservice.NewAssistantService(conversationUC),
		assistantChat: assistantservice.NewAssistantChatService(agentUC),
		chatModel:     chatModel,
		loopback:      loopback,
		assistantData: assistantData,
		user:          service.NewUserService(userUC, deptUC),
		dept:          service.NewDeptService(deptUC),
		file:          fileservice.NewFileService(fileUC),
		role:          service.NewRoleService(biz.NewRoleUsecase(store, store, authorizer), biz.NewPermissionUsecase(store, store, authorizer, biznotify.NewNotificationUsecase(store, nil), testfake.NewTxManager()), userUC),
		auth:          service.NewAuthService(authUC, authzUC, biz.NewAvatarUsecase(store, store, fileUC, testfake.NewAvatarStore()), userUC),
		syscfg:        service.NewSystemConfigService(biz.NewSystemConfigUsecase(store, fileUC)),
		loginLog:      service.NewLoginLogService(biz.NewLoginLogUsecase(store)),
		notify:        notifyservice.NewNotifyChannelService(channelUC, biznotify.NewChannelHealthUsecase(store), authzUC),
		template:      notifyservice.NewNotifyTemplateService(biznotify.NewTemplateUsecase(store), authzUC),
		route:         notifyservice.NewNotifyRouteService(biznotify.NewRouteUsecase(store, store), biznotify.NewPreviewUsecase(store, store, store, store), authzUC),
		silence:       notifyservice.NewNotifySilenceService(biznotify.NewSilenceUsecase(store), authzUC),
		// 订阅代管校验复用 system 用户用例（is_admin 直查 store）。
		subscription: notifyservice.NewNotifySubscriptionService(
			biznotify.NewSubscriptionUsecase(store), userUC, authzUC),
		producer: notifyservice.NewNotifyProducerService(biznotify.NewProducerUsecase(store), authzUC),
		event:    notifyservice.NewNotifyEventService(biznotify.NewEventUsecase(store, store), biznotify.NewDispatchUsecase(store), biznotify.NewDeliveryLogUsecase(store), authzUC),
		dispatch: notifyservice.NewNotifyDispatchService(biznotify.NewDispatchUsecase(store), channelUC, authzUC),
		deliveryLog: notifyservice.NewNotifyDeliveryLogService(
			biznotify.NewDeliveryLogUsecase(store), channelUC, authzUC),
		deadLetter: notifyservice.NewNotifyDeadLetterService(
			biznotify.NewDeadLetterUsecase(store), channelUC, authzUC),
		store:        store, // 事件/任务/明细/死信等运行数据用例经 Seed* 预置
		pluginBundle: pluginservice.NewPluginBundleService(pluginBundleUC),
		pluginStore:  pluginStore,
		authz:        authzUC,
		signer:       signer,

		// 监控告警域：内存仓储 + 真实的角色解析（数据范围随 system 域的角色绑定变化）。
		monitor: newMonitorServices(store, authzUC, roleUC),

		// 作业中心域：内存仓储 + 真实的 CMDB 目标主机适配器（数据范围随 CMDB 的角色范围变化）。
		job: newJobServices(store, cmdbScopeUC, cmdbModelUC, cmdbCIUC),

		// 容器平台域：内存仓储 + 真实的数据面客户端（指向测试里的假数据面）。
		k8s: newK8sServices(store, authzUC),
	}
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

// 验证 HTTP Server 在完整配置下可构造，且路由已注册。
func TestNewHTTPServerWithOptions(t *testing.T) {
	t.Parallel()
	svc := newTestServices(t)
	srv := NewHTTPServer(
		&conf.Server{Http: &kitconf.HTTP{
			Network: "tcp",
			Addr:    "127.0.0.1:0",
			Timeout: durationpb.New(time.Second),
		}},
		testLogger(),
		svc.user,
		svc.role,
		svc.dept,
		svc.auth,
		svc.syscfg,
		svc.loginLog,
		svc.notify,
		svc.template,
		svc.route,
		svc.silence,
		svc.subscription,
		svc.producer,
		svc.event,
		svc.dispatch,
		svc.deliveryLog,
		svc.deadLetter,
		svc.assistant,
		svc.assistantChat,
		svc.cmdbModel,
		svc.cmdbCI,
		svc.cmdbRelation,
		svc.cmdbScope,
		svc.cmdbSync,
		svc.cmdbInsight,
		nil, nil, nil, // 值班域服务：需要 PostgreSQL，由 data 集成测试覆盖
		svc.file,
		nil, nil, nil, nil, nil, // 流程引擎域服务：执行状态存取需要 PostgreSQL，由 data 集成测试覆盖
		nil, nil, // 工单域服务：依赖流程引擎，同样由 data 集成测试覆盖
		svc.monitor.datasource, svc.monitor.group, svc.monitor.rule, svc.monitor.alert, svc.monitor.mute, svc.monitor.subscription,
		svc.monitor.p2,
		svc.job.credential, svc.job.project, svc.job.template, svc.job.execution, svc.job.runner,
		svc.job.script, svc.job.policy, nil, nil, // 定时作业 / 触发器：触发队列与去重依赖 PostgreSQL，由 data 集成测试覆盖
		svc.k8s.cluster, svc.k8s.scope, svc.k8s.audit, svc.k8s.resource, svc.k8s.workload, svc.k8s.stream, nil, nil, svc.k8s.insight, nil, nil, svc.k8s.conf,
		nil, nil, nil, nil, // 知识库：检索与索引依赖 PostgreSQL，由 data 集成测试覆盖
		incidentservice.Services{}, // 故障管理：数据依赖 PostgreSQL，由 data 集成测试覆盖
		agentservice.Services{},    // 运维 Agent：同上
		svc.pluginBundle,
		svc.signer,
		svc.authz,
		AllRoles(), nil, nil, // 全部角色；探活不接数据库、不带指标
	)
	if srv == nil {
		t.Fatal("NewHTTPServer() = nil")
	}
	if ep, err := srv.Endpoint(); err != nil || ep == nil {
		t.Fatalf("http server endpoint = %v, err = %v", ep, err)
	}
}
