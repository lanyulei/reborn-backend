package biz

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// collectDocs 把一个清单文件解析成 YAML 文档列表；解析不了即失败。
func collectDocs(t *testing.T, f CollectFile) []any {
	t.Helper()
	var docs []any
	dec := yaml.NewDecoder(bytes.NewReader([]byte(f.Content)))
	for {
		var doc any
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			return docs
		}
		if err != nil {
			t.Fatalf("%s is not valid YAML: %v\n%s", f.Name, err, f.Content)
		}
		if doc != nil {
			docs = append(docs, doc)
		}
	}
}

// collectShape 去掉标量取值，只留结构（键与层级），用来比较两份清单的结构是否一致。
func collectShape(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, item := range x {
			out[k] = collectShape(item)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = collectShape(item)
		}
		return out
	default:
		return "scalar"
	}
}

// collectScalars 收集文档里所有字符串标量。
func collectScalars(v any, into map[string]bool) {
	switch x := v.(type) {
	case map[string]any:
		for _, item := range x {
			collectScalars(item, into)
		}
	case []any:
		for _, item := range x {
			collectScalars(item, into)
		}
	case string:
		into[x] = true
	}
}

func collectKinds(docs []any) []string {
	var kinds []string
	for _, d := range docs {
		if m, ok := d.(map[string]any); ok {
			kind, _ := m["kind"].(string)
			kinds = append(kinds, kind)
		}
	}
	return kinds
}

func collectFile(t *testing.T, m *CollectManifest, name string) CollectFile {
	t.Helper()
	for _, f := range m.Files {
		if f.Name == name {
			return f
		}
	}
	t.Fatalf("file %s not generated", name)
	return CollectFile{}
}

func TestRenderCollectManifest(t *testing.T) {
	t.Parallel()
	ratio := 0.25
	req := CollectRequest{
		Mode: CollectModeOTelOperator, Namespace: "observability", ClusterName: "prod-1",
		TracesEndpoint: "tempo.tracing.svc:4317", LogsEndpoint: "https://loki.example.com/otlp/",
		MetricsRemoteWrite: "https://prom.example.com/api/v1/write", SamplingRatio: &ratio,
		Languages: []string{"python", "java"},
	}
	m, err := RenderCollectManifest(req)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, f := range m.Files {
		names = append(names, f.Name)
		if f.Kind != CollectKindCommand {
			collectDocs(t, f)
		}
	}
	if want := []string{"install.sh", "collector.yaml", "instrumentation.yaml", "annotations-java.yaml", "annotations-python.yaml"}; !reflect.DeepEqual(names, want) {
		t.Fatalf("files %v, want %v", names, want)
	}
	if kinds := collectKinds(collectDocs(t, collectFile(t, m, "collector.yaml"))); !slices.Contains(kinds, "OpenTelemetryCollector") {
		t.Fatalf("collector kinds %v", kinds)
	}
	if kinds := collectKinds(collectDocs(t, collectFile(t, m, "instrumentation.yaml"))); !reflect.DeepEqual(kinds, []string{"Instrumentation"}) {
		t.Fatalf("instrumentation kinds %v", kinds)
	}
	scalars := map[string]bool{}
	for _, d := range collectDocs(t, collectFile(t, m, "collector.yaml")) {
		collectScalars(d, scalars)
	}
	for _, want := range []string{"tempo.tracing.svc:4317", "https://loki.example.com/otlp", "https://prom.example.com/api/v1/write", "prod-1"} {
		if !scalars[want] {
			t.Errorf("collector.yaml lacks %q", want)
		}
	}
	if !strings.Contains(collectFile(t, m, "install.sh").Content, "helm ") {
		t.Error("install.sh lacks the helm command")
	}

	// eBPF：Beyla DaemonSet 连同 RBAC；日志端点 / Remote Write / 语言被忽略并给出提示。
	req.Mode = CollectModeEBPF
	m, err = RenderCollectManifest(req)
	if err != nil {
		t.Fatal(err)
	}
	kinds := collectKinds(collectDocs(t, collectFile(t, m, "beyla.yaml")))
	for _, want := range []string{"ServiceAccount", "ClusterRole", "ClusterRoleBinding", "DaemonSet"} {
		if !strings.Contains(strings.Join(kinds, ","), want) {
			t.Errorf("beyla.yaml lacks %s (got %v)", want, kinds)
		}
	}
	for _, want := range []string{NotePrivilegedRequired, NoteEBPFLogsIgnored, NoteEBPFRemoteWriteIgnored, NoteEBPFLanguagesIgnored} {
		if !strings.Contains(strings.Join(m.Notes, ","), want) {
			t.Errorf("notes %v lack %s", m.Notes, want)
		}
	}
}

// 恶意输入先被校验拒绝；就算绕过校验直接进模板，也只能是一个标量的内容，改不了清单的结构。
func TestCollectManifestInjection(t *testing.T) {
	t.Parallel()
	evil := "x\nkind: Pod\nspec: {hostNetwork: true}\n---\na: b # {{ .Namespace }} ' \" \\ `id` $(id)"
	base := CollectRequest{Mode: CollectModeOTelOperator, Namespace: "obs", TracesEndpoint: "tempo:4317"}
	rejected := []func(*CollectRequest){
		func(r *CollectRequest) { r.Mode = evil },
		func(r *CollectRequest) { r.Namespace = "obs\nkind: Pod" },
		func(r *CollectRequest) { r.Namespace = "{{.Name}}" },
		func(r *CollectRequest) { r.ClusterName = "prod: true" },
		func(r *CollectRequest) { r.ClusterName = "prod\n- x" },
		func(r *CollectRequest) { r.TracesEndpoint = "" },
		func(r *CollectRequest) { r.TracesEndpoint = "tempo:4317\nfoo: bar" },
		func(r *CollectRequest) { r.TracesEndpoint = "http://tempo:4318/\"}, x: {" },
		func(r *CollectRequest) { r.TracesEndpoint = "http://u:p@tempo:4318" },
		func(r *CollectRequest) { r.LogsEndpoint = "loki: 3100" },
		func(r *CollectRequest) { r.MetricsRemoteWrite = "https://prom/write\n  evil: 1" },
		func(r *CollectRequest) { r.MetricsRemoteWrite = "ftp://prom/write" },
		func(r *CollectRequest) {
			r.Languages = []string{"java\ninstrumentation.opentelemetry.io/inject-sdk: x"}
		},
		func(r *CollectRequest) { r.CPULimit = "1\n    memory: 64Gi" },
		func(r *CollectRequest) { r.MemoryRequest = "1Gi" }, // 超过缺省 limit
		func(r *CollectRequest) { v := 1.5; r.SamplingRatio = &v },
	}
	for i, mutate := range rejected {
		req := base
		mutate(&req)
		if _, err := RenderCollectManifest(req); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("case %d: got %v, want ErrInvalidArgument", i, err)
		}
	}

	for _, mode := range []string{CollectModeOTelOperator, CollectModeEBPF} {
		good, err := normalizeCollect(CollectRequest{
			Mode: mode, Namespace: "obs", ClusterName: "prod", TracesEndpoint: "http://tempo:4318",
			LogsEndpoint: "http://loki:3100/otlp", MetricsRemoteWrite: "http://prom/write",
		})
		if err != nil {
			t.Fatal(err)
		}
		bad := good
		bad.Namespace, bad.ClusterName, bad.RemoteWrite, bad.SamplingRatio = evil, evil, evil, evil
		bad.Traces.Endpoint, bad.Logs.Endpoint = evil, evil
		bad.CPURequest, bad.CPULimit, bad.MemoryRequest, bad.MemoryLimit = evil, evil, evil, evil
		bad.Languages = append([]string{evil}, good.Languages...)
		want, err := renderCollect(good)
		if err != nil {
			t.Fatal(err)
		}
		got, err := renderCollect(bad)
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Files) != len(want.Files) {
			t.Fatalf("%s: %d files, want %d", mode, len(got.Files), len(want.Files))
		}
		for i, f := range got.Files {
			if f.Name != want.Files[i].Name {
				t.Fatalf("%s: file %q, want %q", mode, f.Name, want.Files[i].Name)
			}
			if f.Kind == CollectKindCommand {
				continue
			}
			if !reflect.DeepEqual(collectShape(collectDocs(t, f)), collectShape(collectDocs(t, want.Files[i]))) {
				t.Errorf("%s: structure of %s changed by malicious values:\n%s", mode, f.Name, f.Content)
			}
		}
	}
}
