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
)

func newStatusUsecase(t *testing.T, probe *testfake.StatusProbe, settings biz.StatusSettings, force bool) *biz.StatusUsecase {
	t.Helper()
	gate, err := biz.NewPasswordChangeGate(&conf.Security{ForcePasswordChange: strconv.FormatBool(force)}, testfake.NewStore())
	if err != nil {
		t.Fatalf("NewPasswordChangeGate() error = %v", err)
	}
	return biz.NewStatusUsecase(biz.StatusDeps{
		Infra: probe, Facts: probe, AI: probe, Gate: gate, Settings: settings,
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

// 全部就绪：组件 ok（没有探测手段的三个恒为 unknown / no_probe）、能力 enabled、清单全部完成，顺序固定。
func TestStatusUsecase_AllReady(t *testing.T) {
	t.Parallel()
	probe := &testfake.StatusProbe{
		BusConfigured: true, Facts: allFacts(true),
		AI: biz.AIPlaneState{Configured: true, Reachable: true, ModelEnabled: true},
	}
	uc := newStatusUsecase(t, probe, biz.StatusSettings{K8sConfigured: true, EmbeddingConfigured: true, RerankConfigured: true}, true)
	o := uc.Overview(context.Background())

	wantOrder := []string{"database", "event_bus", "notify", "cmdb", "monitor", "job", "k8s", "ai"}
	if len(o.Components) != len(wantOrder) {
		t.Fatalf("components = %+v, want %d entries", o.Components, len(wantOrder))
	}
	for i, c := range o.Components {
		if c.Name != wantOrder[i] {
			t.Fatalf("component[%d] = %s, want %s", i, c.Name, wantOrder[i])
		}
		switch c.Name {
		case "notify", "cmdb", "job":
			if c.State != biz.ComponentUnknown || c.Reason != biz.ReasonNoProbe {
				t.Errorf("%s = %+v, want unknown / no_probe (core has no way to probe it)", c.Name, c)
			}
		default:
			if c.State != biz.ComponentOK || c.Reason != "" {
				t.Errorf("%s = %+v, want ok with an empty reason", c.Name, c)
			}
		}
	}
	for _, f := range o.Features {
		if f.State != biz.FeatureEnabled || f.Reason != "" {
			t.Errorf("feature %+v, want enabled", f)
		}
	}
	if len(o.Features) != 3 || o.Features[0].Name != biz.FeatureLLM {
		t.Fatalf("features = %+v", o.Features)
	}
	wantKeys := []string{
		"admin_password_changed", "users_created", "dept_created", "notify_channel_enabled", "notify_delivered",
		"monitor_datasource_added", "k8s_cluster_added", "cmdb_populated", "oncall_schedule_created",
	}
	if len(o.Onboarding) != len(wantKeys) {
		t.Fatalf("onboarding = %+v, want %d items", o.Onboarding, len(wantKeys))
	}
	for i, it := range o.Onboarding {
		if it.Key != wantKeys[i] || !it.Done || it.Unknown {
			t.Errorf("onboarding[%d] = %+v, want %s done", i, it, wantKeys[i])
		}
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
	for _, it := range o.Onboarding {
		if it.Done || it.Unknown {
			t.Errorf("onboarding %+v, want not done", it)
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
	delete(facts, biz.FactMonitorEngineLive)
	delete(facts, biz.OnboardingOncallScheduleCreated)
	probe := &testfake.StatusProbe{
		BusConfigured: true, BusErr: errors.New("nats: connection closed to nats://10.0.0.5:4222"),
		Facts: facts, FactsErr: errors.New("status fact oncall_schedule_created: relation does not exist"),
		AI: biz.AIPlaneState{Configured: true},
	}
	o := newStatusUsecase(t, probe, biz.StatusSettings{K8sConfigured: true, EmbeddingConfigured: true}, false).Overview(context.Background())
	comps := componentsByName(o)
	for name, want := range map[string]biz.SystemComponent{
		"event_bus": {State: biz.ComponentDown, Reason: biz.ReasonDisconnected},
		"monitor":   {State: biz.ComponentUnknown, Reason: biz.ReasonProbeFailed},
		"k8s":       {State: biz.ComponentDown, Reason: biz.ReasonNoLiveInstance},
		"ai":        {State: biz.ComponentDown, Reason: biz.ReasonUnreachable},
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
	for _, it := range o.Onboarding {
		wantUnknown := it.Key == biz.OnboardingOncallScheduleCreated
		if it.Unknown != wantUnknown || it.Done == wantUnknown {
			t.Errorf("onboarding %+v, want unknown=%v", it, wantUnknown)
		}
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
	for _, it := range o.Onboarding {
		if !it.Unknown || it.Done {
			t.Errorf("onboarding %+v, want unknown", it)
		}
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
	for _, it := range o.Onboarding {
		if !it.Unknown {
			t.Errorf("onboarding %+v, want unknown on timeout", it)
		}
	}
}
