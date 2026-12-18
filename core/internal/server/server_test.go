package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	corebiz "github.com/lanyulei/reborn/backend/core/internal/biz"
	bizaiplane "github.com/lanyulei/reborn/backend/core/internal/biz/aiplane"
	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	bizplugin "github.com/lanyulei/reborn/backend/core/internal/biz/plugin"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	aiplaneservice "github.com/lanyulei/reborn/backend/core/internal/service/aiplane"
	assistantservice "github.com/lanyulei/reborn/backend/core/internal/service/assistant"
	cmdbservice "github.com/lanyulei/reborn/backend/core/internal/service/cmdb"
	fileservice "github.com/lanyulei/reborn/backend/core/internal/service/file"
	notifyservice "github.com/lanyulei/reborn/backend/core/internal/service/notify"
	pluginservice "github.com/lanyulei/reborn/backend/core/internal/service/plugin"
	service "github.com/lanyulei/reborn/backend/core/internal/service/system"
	"github.com/lanyulei/reborn/backend/core/internal/testfake"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/kit/secretbox"

	"google.golang.org/protobuf/types/known/durationpb"
)

// testAIInternalKey core 与 AI 数据面之间的身份头密钥（测试值，32 字节）。
const testAIInternalKey = "0123456789abcdef0123456789abcdef"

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
	operationLog  *service.OperationLogService
	opLogs        *opLogMem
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
	// aiPlane AI 数据面的桩（未配置：助手接口返回 503）；planeUC 网关用例（内部接口与委托令牌的 e2e 用）。
	aiPlane      *testfake.AIPlane
	planeUC      *bizaiplane.PlaneUsecase
	aiPlaneSvc   *aiplaneservice.PlaneService
	cmdbModel    *cmdbservice.CmdbModelService
	cmdbCI       *cmdbservice.CmdbCIService
	cmdbRelation *cmdbservice.CmdbRelationService
	cmdbScope    *cmdbservice.CmdbScopeService
	cmdbSync     *cmdbservice.CmdbSyncService
	cmdbInsight  *cmdbservice.CmdbInsightService
	syncData     *testfake.SyncStore
	cmdbData     *testfake.CmdbStore
	store        *testfake.Store
	// 登录二次验证：真实的用例 + 内存仓储；通行密钥协议以替身代替（"ok:<凭据 ID>" 通过）。
	mfa         *service.MfaService
	mfaUC       *biz.MfaUsecase
	mfaStore    *testfake.MfaStore
	mfaThrottle *testfake.MfaThrottle
	mfaPasskeys *testfake.MfaPasskeys
	monitor     monitorServices
	job         jobServices
	k8s         k8sServices
	authz       *biz.AuthzUsecase
	signer      *biz.TokenSigner
}

// newTestServices 组装真实依赖链（biz 用例 + 内存仓储）下的 service 与签发器。
// 授权中间件按 claims 里的 userID 实时查用户，既有 e2e 的固定操作者必须以
// is_admin 用户身份预置（否则全部既有用例被 authz 403 拦截）。
func newTestServices(t *testing.T) testServices {
	t.Helper()
	store := testfake.NewStore()
	opLogs := &opLogMem{}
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
	authzUC := biz.NewAuthzUsecase(store, store, store, authorizer)
	// 登录二次验证：缺省不强制（security.mfa.require=off）；没有开启的账号登录行为不变。
	mfaSettings, err := biz.NewMfaSettings(&conf.Security{})
	if err != nil {
		t.Fatalf("biz.NewMfaSettings() error = %v", err)
	}
	mfaStore, mfaThrottle, mfaPasskeys := testfake.NewMfaStore(), testfake.NewMfaThrottle(), &testfake.MfaPasskeys{Site: true}
	authUC, err := biz.NewAuthUsecase(biz.AuthDeps{
		Mfa:            biz.NewMfaGate(mfaSettings, mfaStore, mfaStore, mfaPasskeys, authzUC, store),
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
	mfaBox, err := secretbox.New("e2e-test-master-key")
	if err != nil {
		t.Fatalf("secretbox.New() error = %v", err)
	}
	mfaUC, err := biz.NewMfaUsecase(&biz.MfaDeps{
		Settings: mfaSettings, Factors: mfaStore, Challenges: mfaStore, Passkeys: mfaPasskeys, Box: mfaBox, Throttle: mfaThrottle,
		Auth: authUC, Users: store, Sessions: store, Logger: testLogger(),
	})
	if err != nil {
		t.Fatalf("biz.NewMfaUsecase() error = %v", err)
	}
	userUC := biz.NewUserUsecase(biz.UserDeps{Reader: store, Writer: store, Roles: store, RoleReader: store, Hasher: hasher, Tokens: store})
	deptUC := biz.NewDeptUsecase(store, store, store, store, store)
	fileUC, _, _, err := testfake.NewFileUsecase(nil)
	if err != nil {
		t.Fatalf("testfake.NewFileUsecase() error = %v", err)
	}
	// 插件登记：独立的内存仓储，未登记引用检查器；通知渠道经它校验渠道插件（与生产装配同一个适配器）。
	pluginBundleUC := bizplugin.NewBundleUsecase(pluginStore, nil)
	channelUC := biznotify.NewPluginChannelUsecase(store, store, store, corebiz.NewNotifyPluginCatalog(pluginBundleUC), netguard.Strict()).WithTestEventCooldown(0)
	// 智能助手：core 只做转发，数据面以桩代替（缺省未配置 → 503 AI_PLANE_UNAVAILABLE）；
	// 工具目录从真实的接口枚举生成，委托令牌经真实的签发器。
	catalog, err := aiplaneservice.NewToolCatalog()
	if err != nil {
		t.Fatalf("aiplaneservice.NewToolCatalog() error = %v", err)
	}
	aiPlane := testfake.NewAIPlane()
	planeUC := bizaiplane.NewPlaneUsecase(&bizaiplane.Deps{
		Plane: aiPlane, Delegator: signer, Authz: authzUC,
		Accounts: testAIAccounts{users: userUC},
		Catalog:  catalog, Logger: testLogger(),
	})
	// CMDB：内存仓储，模型/资源/关系/历史语义对齐 data 层。
	cmdbData := testfake.NewCmdbStore()
	roleUC := biz.NewRoleUsecase(store, store, authorizer, nil)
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
	cmdbPort, err := corebiz.NewCIPort(cmdbCIUC, cmdbRelationUC, cmdbScopeUC, &conf.Monitor{})
	if err != nil {
		t.Fatal(err)
	}
	syncData := testfake.NewSyncStore()
	cmdbSyncUC := bizcmdb.NewSyncUsecase(syncData.Sources(), syncData.Tasks(), syncData.Runs(), &testfake.FakeSealer{Enabled: true}, nil, nil)
	cmdbInsightUC := bizcmdb.NewInsightUsecase(bizcmdb.InsightDeps{Groups: cmdbData.Groups(), Favorites: cmdbData.Favorites(), Overview: cmdbData.Overviews(), Audits: cmdbData.SchemaAudits(), Models: cmdbData.Models(), CIViews: cmdbData.CIViews()})
	return testServices{
		cmdbModel:     cmdbservice.NewCmdbModelService(cmdbModelUC, cmdbScopeUC),
		cmdbCI:        cmdbservice.NewCmdbCIService(cmdbCIUC, cmdbScopeUC),
		cmdbRelation:  cmdbservice.NewCmdbRelationService(cmdbRelationUC, cmdbCIUC, cmdbScopeUC),
		cmdbScope:     cmdbservice.NewCmdbScopeService(cmdbScopeUC),
		cmdbSync:      cmdbservice.NewCmdbSyncService(cmdbSyncUC, cmdbCIUC, cmdbScopeUC),
		cmdbInsight:   cmdbservice.NewCmdbInsightService(cmdbInsightUC, bizcmdb.NewEnvUsecase(nil, nil, nil, bizcmdb.EnvPolicy{}), cmdbScopeUC, testLogger()),
		syncData:      syncData,
		cmdbData:      cmdbData,
		assistant:     assistantservice.NewAssistantService(planeUC),
		assistantChat: assistantservice.NewAssistantChatService(planeUC),
		aiPlane:       aiPlane,
		planeUC:       planeUC,
		aiPlaneSvc:    aiplaneservice.NewPlaneService(&conf.AI{InternalKey: testAIInternalKey}, planeUC, nil, testLogger()),
		user:          service.NewUserService(userUC, deptUC, mfaUC),
		dept:          service.NewDeptService(deptUC),
		file:          fileservice.NewFileService(fileUC),
		role:          service.NewRoleService(biz.NewRoleUsecase(store, store, authorizer, nil), biz.NewPermissionUsecase(store, store, authorizer, biznotify.NewNotificationUsecase(store, nil), testfake.NewTxManager()), userUC),
		auth:          service.NewAuthService(authUC, authzUC, biz.NewAvatarUsecase(store, store, fileUC, testfake.NewAvatarStore()), userUC),
		syscfg:        service.NewSystemConfigService(biz.NewSystemConfigUsecase(store, fileUC)),
		loginLog:      service.NewLoginLogService(biz.NewLoginLogUsecase(store)),
		operationLog:  service.NewOperationLogService(biz.NewOperationLogUsecase(opLogs)),
		opLogs:        opLogs,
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
		mfa:          service.NewMfaService(mfaUC),
		mfaUC:        mfaUC,
		mfaStore:     mfaStore,
		mfaThrottle:  mfaThrottle,
		mfaPasskeys:  mfaPasskeys,
		store:        store, // 事件/任务/明细/死信等运行数据用例经 Seed* 预置
		pluginBundle: pluginservice.NewPluginBundleService(pluginBundleUC),
		pluginStore:  pluginStore,
		authz:        authzUC,
		signer:       signer,

		// 监控告警域：内存仓储 + 真实的角色解析（数据范围随 system 域的角色绑定变化）。
		monitor: newMonitorServices(store, authzUC, roleUC),

		// 作业中心域：内存仓储 + 真实的 CMDB 目标主机适配器（数据范围随 CMDB 的角色范围变化）。
		job: newJobServices(store, cmdbPort, cmdbModelUC, cmdbCIUC),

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
		testLogger(), svc.services(), svc.signer, svc.authz,
		AllRoles(), nil, nil, nil, nil, // 全部角色；探活不接数据库、不带指标；无可信代理
	)
	if srv == nil {
		t.Fatal("NewHTTPServer() = nil")
	}
	if ep, err := srv.Endpoint(); err != nil || ep == nil {
		t.Fatalf("http server endpoint = %v, err = %v", ep, err)
	}
}

// services 把测试装配产物按域填进 Services（没装配的域留零值：那些接口由 data 集成测试覆盖）。
func (svc testServices) services() *Services {
	return &Services{
		System:    SystemServices{User: svc.user, Role: svc.role, Dept: svc.dept, Auth: svc.auth, Mfa: svc.mfa, Config: svc.syscfg, LoginLog: svc.loginLog, OperationLog: svc.operationLog},
		Notify:    NotifyServices{Channel: svc.notify, Template: svc.template, Route: svc.route, Silence: svc.silence, Subscription: svc.subscription, Producer: svc.producer, Event: svc.event, Dispatch: svc.dispatch, DeliveryLog: svc.deliveryLog, DeadLetter: svc.deadLetter},
		Assistant: AssistantServices{Assistant: svc.assistant, Chat: svc.assistantChat},
		Cmdb:      CmdbServices{Model: svc.cmdbModel, CI: svc.cmdbCI, Relation: svc.cmdbRelation, Scope: svc.cmdbScope, Sync: svc.cmdbSync, Insight: svc.cmdbInsight},
		File:      svc.file,
		Monitor:   MonitorServices{Datasource: svc.monitor.datasource, RuleGroup: svc.monitor.group, Rule: svc.monitor.rule, Alert: svc.monitor.alert, Mute: svc.monitor.mute, Subscription: svc.monitor.subscription, P2: svc.monitor.p2},
		Job:       JobServices{Credential: svc.job.credential, Project: svc.job.project, Template: svc.job.template, Execution: svc.job.execution, Runner: svc.job.runner, Script: svc.job.script, Policy: svc.job.policy},
		K8s:       K8sServices{Cluster: svc.k8s.cluster, Scope: svc.k8s.scope, Audit: svc.k8s.audit, Resource: svc.k8s.resource, Workload: svc.k8s.workload, Stream: svc.k8s.stream, Insight: svc.k8s.insight, Conf: svc.k8s.conf},
		Plugin:    svc.pluginBundle,
		AIPlane:   svc.aiPlaneSvc, Tools: svc.planeUC.Catalog(), // core 对数据面的内部接口；委托令牌只能调工具目录内的接口
	}
}

// testAIAccounts AI 网关的账号窄接口。
type testAIAccounts struct {
	users *biz.UserUsecase
}

func (a testAIAccounts) Describe(ctx context.Context, id string) (*bizaiplane.Account, error) {
	u, err := a.users.Get(ctx, id)
	if err != nil {
		if errors.Is(err, biz.ErrUserNotFound) {
			return nil, nil
		}
		return nil, err
	}
	return &bizaiplane.Account{ID: u.ID, Username: u.Username, Nickname: u.Nickname, IsAdmin: u.IsAdmin, Enabled: u.Status == biz.StatusEnabled, PasswordStamp: u.PasswordStamp}, nil
}
