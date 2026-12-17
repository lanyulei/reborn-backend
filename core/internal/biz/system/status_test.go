package biz_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/core/internal/testfake"
	"github.com/lanyulei/reborn/backend/core/migrations"
	"github.com/lanyulei/reborn/backend/kit/heartbeat"
)

// allInstances 每个服务各有在线实例（core 两个：一个只跑接口，一个兼跑后台循环；通知管道两个版本）。
func allInstances() []heartbeat.Instance {
	return []heartbeat.Instance{
		{Service: "core", Version: "1.2.0", Roles: []string{"api"}},
		{Service: "core", Version: "1.2.0", Roles: []string{"api", "worker"}},
		{Service: "notify", Version: "1.2.0"},
		{Service: "notify", Version: "1.1.9"},
		{Service: "cmdb", Version: "1.2.0"},
		{Service: "monitor", Version: "1.2.0"},
		{Service: "job", Version: "1.2.0", Roles: []string{"engine"}},
		{Service: "k8s", Version: "1.2.0"},
		{Service: "cicd", Version: "1.2.0", Roles: []string{"engine"}},
		{Service: "provision", Version: "1.2.0", Roles: []string{"engine"}},
		{Service: "ai", Version: "1.2.0"},
	}
}

func newStatusUsecase(t *testing.T, probe *testfake.StatusProbe, settings biz.StatusSettings, force bool) *biz.StatusUsecase {
	t.Helper()
	gate, err := biz.NewPasswordChangeGate(&conf.Security{ForcePasswordChange: strconv.FormatBool(force)}, testfake.NewStore())
	if err != nil {
		t.Fatalf("NewPasswordChangeGate() error = %v", err)
	}
	return biz.NewStatusUsecase(biz.StatusDeps{
		Infra: probe, Facts: probe, AI: probe, Telemetry: probe, Gate: gate, Settings: settings,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
}

func componentsByName(o *biz.StatusOverview) map[string]biz.SystemComponent {
	out := make(map[string]biz.SystemComponent, len(o.Components))
	for _, c := range o.Components {
		out[c.Name] = c
	}
	return out
}

func featuresByName(o *biz.StatusOverview) map[string]biz.SystemFeature {
	out := make(map[string]biz.SystemFeature, len(o.Features))
	for _, f := range o.Features {
		out[f.Name] = f
	}
	return out
}

func allFacts(v bool) map[string]bool {
	out := map[string]bool{}
	for _, k := range biz.StatusFactKeys() {
		out[k] = v
	}
	return out
}

// 全部就绪：组件 ok 并带上版本与在线实例数、能力 enabled，顺序固定。
func TestStatusUsecase_AllReady(t *testing.T) {
	t.Parallel()
	probe := &testfake.StatusProbe{
		BusConfigured: true, Facts: allFacts(true), DBVersion: "PostgreSQL 18.0", Instances: allInstances(),
		AI:        biz.AIPlaneState{Configured: true, Reachable: true, ModelEnabled: true},
		Telemetry: biz.TelemetryPlaneState{Configured: true, Reachable: true},
	}
	uc := newStatusUsecase(t, probe, biz.StatusSettings{K8sConfigured: true, EmbeddingConfigured: true, RerankConfigured: true, AppVersion: "1.2.0"}, true)
	o := uc.Overview(context.Background())

	wantOrder := []string{
		"core", "database", "event_bus", "notify", "cmdb", "monitor", "job", "job_runner", "k8s",
		"cicd", "cicd_runner", "provision", "provision_runner", "ai", "telemetry",
	}
	if len(o.Components) != len(wantOrder) {
		t.Fatalf("components = %+v, want %d entries", o.Components, len(wantOrder))
	}
	for i, c := range o.Components {
		if c.Name != wantOrder[i] {
			t.Fatalf("component[%d] = %s, want %s", i, c.Name, wantOrder[i])
		}
		if c.State != biz.ComponentOK || c.Reason != "" {
			t.Errorf("%s = %+v, want ok with an empty reason", c.Name, c)
		}
	}
	comps := componentsByName(o)
	if got := comps["core"]; got.Instances != 2 || got.Version != "1.2.0" {
		t.Errorf("core = %+v, want 2 instances of version 1.2.0", got)
	}
	// 实例之间版本不一致（滚动升级中）：都列出来。
	if got := comps["notify"]; got.Instances != 2 || got.Version != "1.2.0, 1.1.9" {
		t.Errorf("notify = %+v, want 2 instances and both versions", got)
	}
	if got := comps["database"]; got.Version != "PostgreSQL 18.0" || got.Instances != 0 {
		t.Errorf("database = %+v, want the server version", got)
	}
	if o.AppVersion != "1.2.0" || o.DatabaseVersion != "PostgreSQL 18.0" {
		t.Errorf("versions = %q / %q", o.AppVersion, o.DatabaseVersion)
	}
	for _, f := range o.Features {
		if f.State != biz.FeatureEnabled || f.Reason != "" {
			t.Errorf("feature %+v, want enabled", f)
		}
	}
	if len(o.Features) != 3 || o.Features[0].Name != biz.FeatureLLM {
		t.Fatalf("features = %+v", o.Features)
	}
	if o.Schema.State != migrations.StateOK || o.Schema.BinaryVersion != migrations.Latest() {
		t.Errorf("schema = %+v, want ok", o.Schema)
	}
	if !o.ForcePasswordChange {
		t.Error("ForcePasswordChange = false, want the configured switch")
	}
}

// 全新安装：什么都没配、什么都没建。各项给出能区分「没配置」与「没起来」的状态与原因码。
func TestStatusUsecase_FreshInstall(t *testing.T) {
	t.Parallel()
	probe := &testfake.StatusProbe{
		Facts:  allFacts(false),
		Schema: migrations.Evaluate(migrations.Versions()[0], false, true),
	}
	o := newStatusUsecase(t, probe, biz.StatusSettings{}, false).Overview(context.Background())
	comps := componentsByName(o)
	for name, want := range map[string]biz.SystemComponent{
		"database":  {State: biz.ComponentOK},
		"event_bus": {State: biz.ComponentNotConfigured, Reason: biz.ReasonURLMissing},
		"monitor":   {State: biz.ComponentDown, Reason: biz.ReasonNoLiveInstance},
		"k8s":       {State: biz.ComponentNotConfigured, Reason: biz.ReasonInternalKeyMiss},
		"ai":        {State: biz.ComponentNotConfigured, Reason: biz.ReasonAddrOrKeyMissing},
		"telemetry": {State: biz.ComponentNotConfigured, Reason: biz.ReasonAddrOrKeyMissing},
		// 只凭实例登记判定的数据面：没有在线实例就是 down；一个执行节点都没登记是「未配置」。
		"notify":      {State: biz.ComponentDown, Reason: biz.ReasonNoLiveInstance},
		"cicd":        {State: biz.ComponentDown, Reason: biz.ReasonNoLiveInstance},
		"job_runner":  {State: biz.ComponentNotConfigured, Reason: biz.ReasonNoRunnerRegister},
		"cicd_runner": {State: biz.ComponentNotConfigured, Reason: biz.ReasonNoRunnerRegister},
		// 没有任何 core 实例登记了 worker 角色：后台循环没人跑。
		"core": {State: biz.ComponentDown, Reason: biz.ReasonNoWorkerInstance},
	} {
		if got := comps[name]; got.State != want.State || got.Reason != want.Reason {
			t.Errorf("%s = %+v, want %s / %s", name, got, want.State, want.Reason)
		}
	}
	feats := featuresByName(o)
	for name, want := range map[string]biz.SystemFeature{
		biz.FeatureLLM:                {State: biz.FeatureDisabled, Reason: biz.ReasonAINotConfigured},
		biz.FeatureKnowledgeEmbedding: {State: biz.FeatureDisabled, Reason: biz.ReasonAPIKeyMissing},
		biz.FeatureKnowledgeRerank:    {State: biz.FeatureDisabled, Reason: biz.ReasonNotConfigured},
	} {
		if got := feats[name]; got.State != want.State || got.Reason != want.Reason {
			t.Errorf("%s = %+v, want %s / %s", name, got, want.State, want.Reason)
		}
	}
	if o.Schema.State != migrations.StateBehind || o.Schema.Pending == 0 {
		t.Errorf("schema = %+v, want behind", o.Schema)
	}
	if o.ForcePasswordChange {
		t.Error("ForcePasswordChange = true, want false")
	}
}

// 配置了但没起来 / 部分探不出来：down 与 unknown 分得开，缺的事实只影响它自己那一项。
func TestStatusUsecase_Degraded(t *testing.T) {
	t.Parallel()
	facts := allFacts(true)
	facts[biz.FactK8sPlaneLive] = false
	facts[biz.FactPgvectorInstalled] = false
	facts[biz.FactJobRunnerLive] = false
	delete(facts, biz.FactMonitorEngineLive)
	probe := &testfake.StatusProbe{
		// 登记表读不出来（迁移未执行）：凭登记判定的项是 unknown 而不是 down，core 仍报自己可用。
		InstancesErr:  errors.New(`relation "system_service_instance" does not exist`),
		BusConfigured: true, BusErr: errors.New("nats: connection closed to nats://10.0.0.5:4222"),
		Facts: facts, FactsErr: errors.New("status fact monitor_engine_live: relation does not exist"),
		AI:        biz.AIPlaneState{Configured: true},
		Telemetry: biz.TelemetryPlaneState{Configured: true},
	}
	o := newStatusUsecase(t, probe, biz.StatusSettings{K8sConfigured: true, EmbeddingConfigured: true}, false).Overview(context.Background())
	comps := componentsByName(o)
	for name, want := range map[string]biz.SystemComponent{
		"event_bus":  {State: biz.ComponentDown, Reason: biz.ReasonDisconnected},
		"monitor":    {State: biz.ComponentUnknown, Reason: biz.ReasonProbeFailed},
		"k8s":        {State: biz.ComponentDown, Reason: biz.ReasonNoLiveInstance},
		"ai":         {State: biz.ComponentDown, Reason: biz.ReasonUnreachable},
		"telemetry":  {State: biz.ComponentDown, Reason: biz.ReasonUnreachable},
		"core":       {State: biz.ComponentOK},
		"job":        {State: biz.ComponentUnknown, Reason: biz.ReasonProbeFailed},
		"job_runner": {State: biz.ComponentDown, Reason: biz.ReasonNoLiveInstance},
	} {
		if got := comps[name]; got.State != want.State || got.Reason != want.Reason {
			t.Errorf("%s = %+v, want %s / %s", name, got, want.State, want.Reason)
		}
	}
	feats := featuresByName(o)
	if got := feats[biz.FeatureLLM]; got.State != biz.FeatureUnknown || got.Reason != biz.ReasonAIUnreachable {
		t.Errorf("llm = %+v, want unknown / ai_unreachable", got)
	}
	if got := feats[biz.FeatureKnowledgeEmbedding]; got.State != biz.FeatureDisabled || got.Reason != biz.ReasonPgvectorMissing {
		t.Errorf("knowledge_embedding = %+v, want disabled / pgvector_missing", got)
	}
	// 模型未配置：数据面可达但报告没有模型。
	probe.AI = biz.AIPlaneState{Configured: true, Reachable: true}
	o = newStatusUsecase(t, probe, biz.StatusSettings{}, false).Overview(context.Background())
	if got := featuresByName(o)[biz.FeatureLLM]; got.State != biz.FeatureDisabled || got.Reason != biz.ReasonModelNotConfigure {
		t.Errorf("llm = %+v, want disabled / model_not_configured", got)
	}
	// 应答里只有固定的状态与原因码：底层错误原文（带地址）不出现在任何字段里。
	for _, c := range o.Components {
		if len(c.Reason) > 32 {
			t.Errorf("component %s leaks a free-form reason: %q", c.Name, c.Reason)
		}
	}
}

// 数据库不通：数据库报 down，结构版本与全部事实为 unknown，接口照常返回。
func TestStatusUsecase_DatabaseDown(t *testing.T) {
	t.Parallel()
	probe := &testfake.StatusProbe{PingErr: errors.New("dial tcp 10.0.0.9:5432: connect: connection refused"), FactsErr: errors.New("pool closed")}
	o := newStatusUsecase(t, probe, biz.StatusSettings{K8sConfigured: true, EmbeddingConfigured: true}, false).Overview(context.Background())
	comps := componentsByName(o)
	if got := comps["database"]; got.State != biz.ComponentDown || got.Reason != biz.ReasonUnreachable {
		t.Errorf("database = %+v, want down / unreachable", got)
	}
	if got := comps["k8s"]; got.State != biz.ComponentUnknown {
		t.Errorf("k8s = %+v, want unknown when the heartbeat fact is missing", got)
	}
	if o.Schema.State != migrations.StateUnknown {
		t.Errorf("schema = %+v, want unknown", o.Schema)
	}
	if got := featuresByName(o)[biz.FeatureKnowledgeEmbedding]; got.State != biz.FeatureUnknown {
		t.Errorf("knowledge_embedding = %+v, want unknown", got)
	}
}

// 依赖卡住：整体在时限内返回（约 3 秒的承诺），卡住的项报 unknown / down，不把请求拖死。
func TestStatusUsecase_BoundedByTimeout(t *testing.T) {
	t.Parallel()
	probe := &testfake.StatusProbe{Block: make(chan struct{}), AI: biz.AIPlaneState{Configured: true, Reachable: true, ModelEnabled: true}}
	t.Cleanup(func() { close(probe.Block) })
	uc := newStatusUsecase(t, probe, biz.StatusSettings{K8sConfigured: true}, false)
	start := time.Now()
	o := uc.Overview(context.Background())
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("Overview() took %v with stuck dependencies, want it bounded to about 3s", elapsed)
	}
	comps := componentsByName(o)
	if got := comps["database"]; got.State != biz.ComponentDown {
		t.Errorf("database = %+v, want down when the ping did not answer in time", got)
	}
	if got := comps["ai"]; got.State != biz.ComponentDown || got.Reason != biz.ReasonUnreachable {
		t.Errorf("ai = %+v, want down / unreachable when the probe timed out", got)
	}
}
