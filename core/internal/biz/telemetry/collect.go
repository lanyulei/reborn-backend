package biz

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"net"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"text/template"
)

// CollectUsecase 采集接入清单生成（管理面）。纯生成，不访问任何集群，也不读库。
type CollectUsecase struct{}

// NewCollectUsecase new a CollectUsecase.
func NewCollectUsecase() *CollectUsecase { return &CollectUsecase{} }

// 接入方式。
const (
	CollectModeOTelOperator = "otel_operator"
	CollectModeEBPF         = "ebpf"
)

// 生成文件的类型（CollectFile.Kind）。
const (
	CollectKindManifest   = "manifest"
	CollectKindAnnotation = "annotation"
	CollectKindCommand    = "command"
)

// 提示的文案键（CollectManifest.Notes），由前端翻译。
const (
	NoteVerifyNonProd          = "verify_non_prod"           // 先在非生产环境验证
	NoteCertManagerRequired    = "cert_manager_required"     // Operator 的准入 Webhook 依赖 cert-manager
	NoteRestartRequired        = "restart_required"          // 加注解后要重启工作负载才会注入
	NoteOverhead               = "overhead"                  // 探针 / eBPF 有资源开销，按采样率与负载评估
	NoteLogsOTLPOnly           = "logs_otlp_only"            // 只转发应用经 OTLP 上报的日志，标准输出日志需另装节点级采集
	NoteClusterNameRecommended = "cluster_name_recommended"  // 没填集群名：数据里没有 k8s.cluster.name，按集群划范围 / 关联用不了
	NotePrivilegedRequired     = "privileged_required"       // Beyla 需要特权容器与 hostPID
	NoteKernelRequirement      = "kernel_requirement"        // 节点内核 5.8+ 且开启 BTF
	NoteEBPFLogsIgnored        = "ebpf_logs_ignored"         // eBPF 方式不采集日志，logs_endpoint 被忽略
	NoteEBPFRemoteWriteIgnored = "ebpf_remote_write_ignored" // eBPF 方式不做 Remote Write，metrics_remote_write 被忽略
	NoteEBPFLanguagesIgnored   = "ebpf_languages_ignored"    // eBPF 方式不分语言，languages 被忽略
)

const (
	// collectName 生成的各资源的名字前缀。
	collectName = "reborn"
	// beylaImage Beyla 镜像。清单里提示使用者固定为自己验证过的版本。
	beylaImage = "grafana/beyla:2.0.4"
	// defaultSamplingRatio 采样比例的缺省值。
	defaultSamplingRatio = 0.1
	maxEndpointLen       = 512
)

// collectLanguages 支持自动注入的语言（固定顺序 = 输出顺序）。
var collectLanguages = []string{"java", "python", "nodejs", "dotnet"}

var (
	// dnsLabelRe Kubernetes 命名空间（DNS 标签）。
	dnsLabelRe = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)
	// hostNameRe 主机名（各段是 DNS 标签，允许大写与下划线以外的常见写法）。
	hostNameRe = regexp.MustCompile(`^[A-Za-z0-9]([-A-Za-z0-9]{0,61}[A-Za-z0-9])?(\.[A-Za-z0-9]([-A-Za-z0-9]{0,61}[A-Za-z0-9])?)*$`)
	// cpuQuantityRe / memQuantityRe 资源量的写法（Kubernetes quantity 的常用子集）。
	cpuQuantityRe = regexp.MustCompile(`^([0-9]{1,6}m|[0-9]{1,4}(\.[0-9]{1,3})?)$`)
	memQuantityRe = regexp.MustCompile(`^[0-9]{1,12}(Ki|Mi|Gi|K|M|G)?$`)
)

//go:embed templates/*.tmpl
var collectTemplateFS embed.FS

// collectTemplates 清单模板。q：把值写成 YAML 双引号标量；sh：写成 shell 单引号字面量；has：切片里有没有某个值。
var collectTemplates = template.Must(template.New("collect").Funcs(template.FuncMap{
	"q":   yamlQuote,
	"sh":  shellQuote,
	"has": func(list []string, v string) bool { return slices.Contains(list, v) },
}).ParseFS(collectTemplateFS, "templates/*.tmpl"))

// yamlQuote 把任意字符串写成 YAML 双引号标量。JSON 字符串是合法的 YAML 双引号标量：换行、引号、反斜杠与控制
// 字符都被转义成单行，所以值里不管有什么（换行、`: `、`#`、`{{`、`---`）都只能是这一个标量的内容，成不了结构。
func yamlQuote(s string) string {
	raw, err := json.Marshal(s)
	if err != nil { // 字符串的编码不会失败；兜底也给一个合法的空标量
		return `""`
	}
	return string(raw)
}

// shellQuote 把字符串写成 POSIX shell 的单引号字面量。
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// otlpTarget 一个 OTLP 接收地址。
type otlpTarget struct {
	// Set 是否配置了这个地址。
	Set bool
	// HTTP true = 带 http(s):// 的地址，走 OTLP/HTTP；false = host:port，走 OTLP/gRPC（明文）。
	HTTP bool
	// Endpoint 写进 Collector 导出器的地址：HTTP 是不带末尾斜杠的根地址，gRPC 是 host:port。
	Endpoint string
}

// Exporter Collector 里用哪种导出器。
func (t otlpTarget) Exporter() string {
	if t.HTTP {
		return "otlphttp"
	}
	return "otlp"
}

// BeylaEndpoint Beyla 的 OTEL_EXPORTER_OTLP_TRACES_ENDPOINT：按信号的地址不会再补路径，HTTP 要写全 /v1/traces；
// gRPC 用 http:// 表示明文。
func (t otlpTarget) BeylaEndpoint() string {
	if t.HTTP {
		return t.Endpoint + "/v1/traces"
	}
	return "http://" + t.Endpoint
}

// BeylaProtocol Beyla 的 OTEL_EXPORTER_OTLP_TRACES_PROTOCOL。
func (t otlpTarget) BeylaProtocol() string {
	if t.HTTP {
		return "http/protobuf"
	}
	return "grpc"
}

// collectParams 规整后的模板输入。
type collectParams struct {
	Mode          string
	Name          string
	BeylaImage    string
	Namespace     string
	ClusterName   string
	Traces        otlpTarget
	Logs          otlpTarget
	RemoteWrite   string
	SamplingRatio string
	Languages     []string
	CPURequest    string
	CPULimit      string
	MemoryRequest string
	MemoryLimit   string
}

// CollectorHTTP / CollectorGRPC 生成的 Collector 在集群内的 OTLP 地址（Operator 给名为 X 的 Collector 建的
// Service 叫 X-collector）。
func (p collectParams) CollectorHTTP() string { return p.collectorAddr("4318") }

// CollectorGRPC 见 CollectorHTTP。
func (p collectParams) CollectorGRPC() string { return p.collectorAddr("4317") }

func (p collectParams) collectorAddr(port string) string {
	return "http://" + p.Name + "-collector." + p.Namespace + ".svc:" + port
}

// validHost 主机名或 IP 字面量。
func validHost(host string) bool {
	if host == "" || len(host) > 253 {
		return false
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return true
	}
	return hostNameRe.MatchString(host)
}

func validPort(port string) bool {
	n, err := strconv.Atoi(port)
	return err == nil && n >= 1 && n <= 65535 && strconv.Itoa(n) == port
}

// parseHTTPURL 解析并校验一个 http(s) 地址：主机合法、端口合法、不带凭据与 fragment；allowQuery 控制能否带 query。
func parseHTTPURL(raw string, allowQuery bool) (*url.URL, bool) {
	if raw == "" || len(raw) > maxEndpointLen || hasControl(raw) || strings.ContainsAny(raw, " \t\"'`\\") {
		return nil, false
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Opaque != "" || u.User != nil || u.Fragment != "" {
		return nil, false
	}
	if !validHost(u.Hostname()) || (u.Port() != "" && !validPort(u.Port())) {
		return nil, false
	}
	if !allowQuery && (u.RawQuery != "" || u.ForceQuery) {
		return nil, false
	}
	return u, true
}

// parseOTLPEndpoint 解析 OTLP 接收地址。两种写法：http(s)://host[:port][/前缀]（OTLP/HTTP，各信号的路径由导出器
// 补上）或 host:port（OTLP/gRPC，明文）。空串返回未配置。
func parseOTLPEndpoint(what, raw string) (otlpTarget, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return otlpTarget{}, nil
	}
	if strings.Contains(raw, "://") {
		if _, ok := parseHTTPURL(raw, false); !ok {
			return otlpTarget{}, invalid("%s must be http(s)://host[:port][/prefix] or host:port", what)
		}
		return otlpTarget{Set: true, HTTP: true, Endpoint: strings.TrimRight(raw, "/")}, nil
	}
	host, port, err := net.SplitHostPort(raw)
	if err != nil || len(raw) > maxEndpointLen || !validHost(host) || !validPort(port) {
		return otlpTarget{}, invalid("%s must be http(s)://host[:port][/prefix] or host:port", what)
	}
	return otlpTarget{Set: true, Endpoint: net.JoinHostPort(host, port)}, nil
}

// cpuMillis / memBytes 把资源量换成可比较的数（写法已由正则校验过）。
func cpuMillis(q string) float64 {
	if s, ok := strings.CutSuffix(q, "m"); ok {
		n, _ := strconv.ParseFloat(s, 64)
		return n
	}
	n, _ := strconv.ParseFloat(q, 64)
	return n * 1000
}

func memBytes(q string) float64 {
	units := []struct {
		suffix string
		factor float64
	}{{"Ki", 1 << 10}, {"Mi", 1 << 20}, {"Gi", 1 << 30}, {"K", 1e3}, {"M", 1e6}, {"G", 1e9}}
	for _, u := range units {
		if s, ok := strings.CutSuffix(q, u.suffix); ok {
			n, _ := strconv.ParseFloat(s, 64)
			return n * u.factor
		}
	}
	n, _ := strconv.ParseFloat(q, 64)
	return n
}

// resourcePair 校验一组 request / limit：写法合法、大于 0、request 不超过 limit；空取缺省。
func resourcePair(what, request, limit, defRequest, defLimit string, re *regexp.Regexp, amount func(string) float64) (string, string, error) {
	request, limit = strings.TrimSpace(request), strings.TrimSpace(limit)
	if request == "" {
		request = defRequest
	}
	if limit == "" {
		limit = defLimit
	}
	if !re.MatchString(request) || !re.MatchString(limit) {
		return "", "", invalid("%s request / limit must be a Kubernetes quantity such as %s", what, defRequest)
	}
	if amount(request) <= 0 || amount(limit) <= 0 || amount(request) > amount(limit) {
		return "", "", invalid("%s request must be greater than 0 and not exceed the limit", what)
	}
	return request, limit, nil
}

// normalizeCollect 校验并规整生成清单的输入（纯函数）：接入方式、命名空间（DNS 标签）、集群名、端点
// （见 parseOTLPEndpoint）、Remote Write 地址（http(s)）、采样率 0–1（缺省 0.1）、语言（不传 = 全部四种）、
// 资源量（缺省 request 100m / 128Mi，limit 500m / 512Mi）。
func normalizeCollect(req CollectRequest) (collectParams, error) {
	p := collectParams{Mode: req.Mode, Name: collectName, BeylaImage: beylaImage}
	if req.Mode != CollectModeOTelOperator && req.Mode != CollectModeEBPF {
		return p, invalid("mode must be %s or %s", CollectModeOTelOperator, CollectModeEBPF)
	}
	if p.Namespace = strings.TrimSpace(req.Namespace); !dnsLabelRe.MatchString(p.Namespace) {
		return p, invalid("namespace must be a DNS label (lowercase letters, digits and -, at most 63 characters)")
	}
	if p.ClusterName = strings.TrimSpace(req.ClusterName); p.ClusterName != "" && !k8sClusterRe.MatchString(p.ClusterName) {
		return p, invalid("cluster_name may only contain letters, digits and - _ ., at most 63 characters")
	}
	var err error
	if p.Traces, err = parseOTLPEndpoint("traces_endpoint", req.TracesEndpoint); err != nil {
		return p, err
	}
	if !p.Traces.Set {
		return p, invalid("traces_endpoint is required")
	}
	if p.Logs, err = parseOTLPEndpoint("logs_endpoint", req.LogsEndpoint); err != nil {
		return p, err
	}
	if p.RemoteWrite = strings.TrimSpace(req.MetricsRemoteWrite); p.RemoteWrite != "" {
		if _, ok := parseHTTPURL(p.RemoteWrite, true); !ok {
			return p, invalid("metrics_remote_write must be an http(s) address")
		}
	}
	ratio := defaultSamplingRatio
	if req.SamplingRatio != nil {
		ratio = *req.SamplingRatio
	}
	if !(ratio >= 0 && ratio <= 1) { // 这样写连 NaN 一起拒绝
		return p, invalid("sampling_ratio must be between 0 and 1")
	}
	p.SamplingRatio = strconv.FormatFloat(ratio, 'f', -1, 64)
	for _, lang := range req.Languages {
		if !slices.Contains(collectLanguages, lang) {
			return p, invalid("languages must be among %s", strings.Join(collectLanguages, ", "))
		}
	}
	// 按固定顺序输出并去重；不传 = 全部。
	for _, lang := range collectLanguages {
		if len(req.Languages) == 0 || slices.Contains(req.Languages, lang) {
			p.Languages = append(p.Languages, lang)
		}
	}
	if p.CPURequest, p.CPULimit, err = resourcePair("cpu", req.CPURequest, req.CPULimit, "100m", "500m", cpuQuantityRe, cpuMillis); err != nil {
		return p, err
	}
	if p.MemoryRequest, p.MemoryLimit, err = resourcePair("memory", req.MemoryRequest, req.MemoryLimit, "128Mi", "512Mi", memQuantityRe, memBytes); err != nil {
		return p, err
	}
	return p, nil
}

func renderCollectTemplate(name string, data any) (string, error) {
	var buf bytes.Buffer
	if err := collectTemplates.ExecuteTemplate(&buf, name, data); err != nil {
		return "", err
	}
	return buf.String(), nil
}

// renderCollect 按规整好的参数渲染各文件（纯函数）。使用者给的值只经 q / sh 写入模板；语言不在清单里的直接跳过
// （它会进注解的键名，不能靠转义）。
func renderCollect(p collectParams) (*CollectManifest, error) {
	type fileSpec struct {
		name, tmpl, kind string
		data             any
	}
	var specs []fileSpec
	out := &CollectManifest{Notes: []string{NoteVerifyNonProd}}
	if p.ClusterName == "" {
		out.Notes = append(out.Notes, NoteClusterNameRecommended)
	}
	switch p.Mode {
	case CollectModeOTelOperator:
		specs = append(specs,
			fileSpec{"install.sh", "otel_install.sh.tmpl", CollectKindCommand, p},
			fileSpec{"collector.yaml", "otel_collector.yaml.tmpl", CollectKindManifest, p},
			fileSpec{"instrumentation.yaml", "otel_instrumentation.yaml.tmpl", CollectKindManifest, p},
		)
		for _, lang := range collectLanguages {
			if !slices.Contains(p.Languages, lang) {
				continue
			}
			specs = append(specs, fileSpec{
				"annotations-" + lang + ".yaml", "otel_annotation.yaml.tmpl", CollectKindAnnotation,
				struct{ Language, Target string }{lang, p.Namespace + "/" + p.Name},
			})
		}
		out.Notes = append(out.Notes, NoteCertManagerRequired, NoteRestartRequired, NoteOverhead)
		if p.Logs.Set {
			out.Notes = append(out.Notes, NoteLogsOTLPOnly)
		}
	case CollectModeEBPF:
		specs = append(specs,
			fileSpec{"install.sh", "ebpf_install.sh.tmpl", CollectKindCommand, p},
			fileSpec{"beyla.yaml", "ebpf_beyla.yaml.tmpl", CollectKindManifest, p},
		)
		out.Notes = append(out.Notes, NotePrivilegedRequired, NoteKernelRequirement, NoteOverhead)
		if p.Logs.Set {
			out.Notes = append(out.Notes, NoteEBPFLogsIgnored)
		}
		if p.RemoteWrite != "" {
			out.Notes = append(out.Notes, NoteEBPFRemoteWriteIgnored)
		}
	default:
		return nil, invalid("mode must be %s or %s", CollectModeOTelOperator, CollectModeEBPF)
	}
	for _, s := range specs {
		content, err := renderCollectTemplate(s.tmpl, s.data)
		if err != nil {
			return nil, err
		}
		out.Files = append(out.Files, CollectFile{Name: s.name, Content: content, Kind: s.kind})
	}
	return out, nil
}

// RenderCollectManifest 生成采集接入清单（纯函数）：校验并规整输入，再渲染模板。
func RenderCollectManifest(req CollectRequest) (*CollectManifest, error) {
	p, err := normalizeCollect(req)
	if err != nil {
		return nil, err
	}
	out, err := renderCollect(p)
	if err != nil {
		return nil, err
	}
	if req.Mode == CollectModeEBPF && len(req.Languages) > 0 {
		out.Notes = append(out.Notes, NoteEBPFLanguagesIgnored)
	}
	return out, nil
}

// Render 按参数生成采集接入清单。otel_operator：OpenTelemetry Collector + 自动注入（Instrumentation）+ 各语言的
// 注入注解 + Helm 安装命令；ebpf：Grafana Beyla DaemonSet（含 RBAC 与安全上下文）。所有输入只作为 YAML 标量写入
// （做转义），不得拼成结构。Notes 是文案键（Note* 常量）。
func (uc *CollectUsecase) Render(_ context.Context, req CollectRequest) (*CollectManifest, error) {
	return RenderCollectManifest(req)
}
