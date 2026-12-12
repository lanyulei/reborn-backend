package biz

import (
	"net/url"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/lanyulei/reborn/backend/kit/netguard"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 数据源输入的校验与规整（纯函数，不读库、不发请求）。接口层（proto 校验）已经拦过一遍形态；这里是唯一可信的
// 一道：内部调用方（AI 工具、以后的导入）不经过 proto 校验。

// 数据源各项的边界（与 proto 的注释一致）。
const (
	maxDatasourceNameRunes = 64
	maxDescriptionRunes    = 255
	maxEnvRunes            = 32
	maxURLLen              = 512
	maxUsernameLen         = 128
	maxSecretLen           = 4096
	maxHeaderNameLen       = 64
	maxHeaderValueLen      = 1024
	minTimeoutMs           = 1000
	maxRangeHoursCap       = 8760
	maxRowsCap             = 100000
	maxConcurrencyCap      = 100
	maxESIndexLen          = 255
	maxTenantLen           = 128
	maxCHIdentLen          = 64
	maxLinkTemplateLen     = 2048
	maxK8sClusterLen       = 63
)

var (
	// k8sClusterRe 容器平台里登记的集群名称（与采集清单的 cluster_name 同一形态）。
	k8sClusterRe = regexp.MustCompile(`^[A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?$`)
	esIndexRe    = regexp.MustCompile(`^[A-Za-z0-9_.*,:<>{}+\-]+$`)
	tenantRe     = regexp.MustCompile(`^[A-Za-z0-9_.|\-]*$`)
	chIdentRe    = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	// headerNameRe RFC 7230 的 token。
	headerNameRe = regexp.MustCompile("^[A-Za-z0-9!#$%&'*+.^_`|~-]+$")
)

// forbiddenHeaders 不允许自定义的请求头（小写）：凭据类走认证方式（secret），逐跳头与由客户端自己决定的头
// 交给出站客户端——放开它们等于让配置者改写请求的语义（Host 走私、请求体长度欺骗）。
var forbiddenHeaders = map[string]struct{}{
	"authorization": {}, "proxy-authorization": {}, "cookie": {}, "set-cookie": {},
	"host": {}, "content-type": {}, "content-length": {}, "content-encoding": {}, "accept-encoding": {},
	"connection": {}, "keep-alive": {}, "proxy-connection": {}, "transfer-encoding": {}, "te": {}, "trailer": {},
	"upgrade": {}, "expect": {},
}

func invalid(format string, args ...any) error { return Detail(ErrInvalidArgument, format, args...) }

// hasControl 报告 s 是否含控制字符（含换行）：名称、说明、凭据头这类单行文本一律不接受。
func hasControl(s string) bool {
	return strings.ContainsFunc(s, unicode.IsControl)
}

// checkText 规整单行文本：去首尾空白，校验长度（按字符）与控制字符。
func checkText(what string, s *string, minRunes, maxRunes int) error {
	*s = strings.TrimSpace(*s)
	if n := utf8.RuneCountInString(*s); n < minRunes || n > maxRunes || hasControl(*s) || !utf8.ValidString(*s) {
		if minRunes > 0 {
			return invalid("%s must be %d-%d characters on a single line", what, minRunes, maxRunes)
		}
		return invalid("%s must be at most %d characters on a single line", what, maxRunes)
	}
	return nil
}

// normalizeDatasource 规整并校验新建 / 编辑 / 测试数据源的输入，返回由 kind 决定的信号类型。
// hasSecret 表示保存后凭据是否存在（这次传入的，或沿用已保存的）；请求头的值允许是 HeaderMask（能否沿用由
// planCredentials 判定）。outbound 是出站地址策略：地址里的字面 IP / localhost 保存时就按它拒绝
// （ErrDatasourceAddressBlocked），主机名解析出的真实地址由数据面在每次建立连接时再查。
//
// 规整：去首尾空白；与 kind 无关的专属配置清掉；限额与超时填上缺省值；认证方式为「无」时清掉用户名与凭据；
// 外链型清掉连接、映射、限额与容器平台范围（它们对外链没有意义）；请求头的键名排序后写进 spec。
func normalizeDatasource(in *DatasourceInput, hasSecret bool, outbound netguard.Policy) (int32, error) {
	if err := checkText("name", &in.Name, 1, maxDatasourceNameRunes); err != nil {
		return 0, err
	}
	if err := checkText("description", &in.Description, 0, maxDescriptionRunes); err != nil {
		return 0, err
	}
	signal, ok := tc.KindSignal(in.Kind)
	if !ok {
		return 0, invalid("kind must be one of %s", strings.Join(tc.Kinds(), ", "))
	}
	spec := &in.Spec
	if err := checkText("env", &spec.Env, 0, maxEnvRunes); err != nil {
		return 0, err
	}
	if err := normalizeKindSpec(in.Kind, spec); err != nil {
		return 0, err
	}
	if signal == tc.SignalLink {
		// 外链型只渲染跳转地址：没有后端可连，也没有数据可授权。
		spec.Connection, spec.Mapping, spec.Limits = tc.Connection{}, tc.Mapping{}, tc.Limits{}
		spec.K8sScope, spec.K8sCluster = false, ""
		in.Secret, in.Headers = nil, nil
		return signal, nil
	}
	if err := normalizeConnection(in, hasSecret, outbound); err != nil {
		return 0, err
	}
	if err := checkMapping(in.Kind, spec); err != nil {
		return 0, err
	}
	if err := normalizeLimits(&spec.Limits); err != nil {
		return 0, err
	}
	return signal, checkK8sScope(in.Kind, spec)
}

// normalizeConnection 连接配置：地址形态与出站策略、认证方式与凭据是否齐全、请求头、超时。
func normalizeConnection(in *DatasourceInput, hasSecret bool, outbound netguard.Policy) error {
	conn := &in.Spec.Connection
	conn.URL = strings.TrimSpace(conn.URL)
	if err := checkBackendURL(conn.URL, outbound); err != nil {
		return err
	}
	conn.Username = strings.TrimSpace(conn.Username)
	switch conn.AuthType {
	case tc.AuthNone:
		conn.Username, in.Secret = "", nil
	case tc.AuthBasic:
		if conn.Username == "" || len(conn.Username) > maxUsernameLen || hasControl(conn.Username) || strings.Contains(conn.Username, ":") {
			return invalid("basic auth needs a username of at most %d characters without ':'", maxUsernameLen)
		}
	case tc.AuthBearer:
		conn.Username = ""
		// 令牌会原样进 Authorization 请求头：控制字符与空白在这里就拒绝，不留到发请求时才失败。
		if in.Secret != nil && strings.ContainsFunc(*in.Secret, func(r rune) bool { return unicode.IsControl(r) || unicode.IsSpace(r) }) {
			return invalid("bearer token must not contain whitespace or control characters")
		}
	default:
		return invalid("auth_type must be 1 (none), 2 (basic) or 3 (bearer)")
	}
	if in.Secret != nil && (*in.Secret == "" || len(*in.Secret) > maxSecretLen) {
		return invalid("secret must be 1-%d characters", maxSecretLen)
	}
	if conn.AuthType != tc.AuthNone && !hasSecret {
		return Detail(ErrSecretRequired, "this auth type needs a password or token")
	}
	names, err := checkHeaders(in.Headers)
	if err != nil {
		return err
	}
	conn.HeaderNames = names
	if conn.TimeoutMs == 0 {
		conn.TimeoutMs = tc.DefaultTimeoutMs
	}
	if conn.TimeoutMs < minTimeoutMs || conn.TimeoutMs > tc.MaxTimeoutMs {
		return invalid("timeout_ms must be between %d and %d", minTimeoutMs, tc.MaxTimeoutMs)
	}
	return nil
}

// checkBackendURL 后端根地址：不带凭据、不带 query / fragment 的 http(s) 地址（可带路径前缀）。地址原样落库并随
// 详情接口返回，userinfo / query 里夹带的令牌就成了任何能看数据源的人都读得到的明文凭据，所以从严。
func checkBackendURL(raw string, outbound netguard.Policy) error {
	if raw == "" || len(raw) > maxURLLen || hasControl(raw) || strings.ContainsFunc(raw, unicode.IsSpace) {
		return invalid("url is required, at most %d characters, without whitespace", maxURLLen)
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.Opaque != "" {
		return invalid("url must be an http(s) address")
	}
	if u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return invalid("url must not contain credentials, query or fragment")
	}
	if outbound.UnsafeHost(u.Hostname()) {
		return Detail(ErrDatasourceAddressBlocked, "the address is blocked by the outbound policy (loopback, link-local, metadata or private address); allow it in the outbound settings if it is intended")
	}
	return nil
}

// checkHeaders 自定义请求头：个数、键名（token，不区分大小写去重）、黑名单、值的长度与控制字符。返回排序后的键名。
func checkHeaders(headers map[string]string) ([]string, error) {
	if len(headers) > tc.MaxHeaders {
		return nil, invalid("at most %d custom headers are supported", tc.MaxHeaders)
	}
	names := make([]string, 0, len(headers))
	seen := make(map[string]struct{}, len(headers))
	for name, value := range headers {
		if len(name) > maxHeaderNameLen || !headerNameRe.MatchString(name) {
			return nil, invalid("header name %q is not a valid HTTP header name", name)
		}
		lower := strings.ToLower(name)
		if _, bad := forbiddenHeaders[lower]; bad {
			return nil, invalid("header %q cannot be customized: credentials go to the auth settings, hop-by-hop headers are managed by the client", name)
		}
		if _, dup := seen[lower]; dup {
			return nil, invalid("header %q appears more than once (names are case-insensitive)", name)
		}
		seen[lower] = struct{}{}
		if value == "" || len(value) > maxHeaderValueLen || hasControl(value) || strings.TrimSpace(value) != value {
			return nil, invalid("the value of header %q must be 1-%d characters on a single line without surrounding spaces", name, maxHeaderValueLen)
		}
		names = append(names, name)
	}
	slices.Sort(names)
	if len(names) == 0 {
		names = nil
	}
	return names, nil
}

// normalizeKindSpec 各类型的专属配置：只保留与 kind 对应的那一段，校验必填项并填缺省值。
func normalizeKindSpec(kind string, spec *tc.DatasourceSpec) error {
	es, loki, ch, tempo, link := spec.ES, spec.Loki, spec.ClickHouse, spec.Tempo, spec.Link
	spec.ES, spec.Loki, spec.ClickHouse, spec.Jaeger, spec.Tempo, spec.Link = nil, nil, nil, nil, nil, nil
	switch kind {
	case tc.KindElasticsearch:
		if es == nil {
			return invalid("es settings are required for kind elasticsearch")
		}
		es.Index = strings.TrimSpace(es.Index)
		if es.Index == "" || len(es.Index) > maxESIndexLen || !esIndexRe.MatchString(es.Index) || strings.HasPrefix(es.Index, "_") {
			return invalid("es.index must be an index pattern such as logs-*")
		}
		switch es.Flavor {
		case "":
			es.Flavor = tc.ESFlavorElasticsearch
		case tc.ESFlavorElasticsearch, tc.ESFlavorOpenSearch:
		default:
			return invalid("es.flavor must be elasticsearch or opensearch")
		}
		spec.ES = es
	case tc.KindLoki:
		if loki == nil {
			loki = &tc.LokiSpec{}
		}
		switch loki.Parser {
		case "":
			loki.Parser = tc.LokiParserNone
		case tc.LokiParserNone, tc.LokiParserJSON, tc.LokiParserLogfmt:
		default:
			return invalid("loki.parser must be none, json or logfmt")
		}
		if err := checkTenant("loki.tenant", &loki.Tenant); err != nil {
			return err
		}
		spec.Loki = loki
	case tc.KindClickHouse:
		if ch == nil {
			return invalid("clickhouse settings are required for kind clickhouse")
		}
		if err := normalizeClickHouse(ch); err != nil {
			return err
		}
		spec.ClickHouse = ch
	case tc.KindJaeger:
		spec.Jaeger = &tc.JaegerSpec{}
	case tc.KindTempo:
		if tempo == nil {
			tempo = &tc.TempoSpec{}
		}
		if err := checkTenant("tempo.tenant", &tempo.Tenant); err != nil {
			return err
		}
		spec.Tempo = tempo
	case tc.KindLink:
		if link == nil {
			return invalid("link settings are required for kind link")
		}
		link.LogURLTemplate, link.TraceURLTemplate = strings.TrimSpace(link.LogURLTemplate), strings.TrimSpace(link.TraceURLTemplate)
		if link.LogURLTemplate == "" && link.TraceURLTemplate == "" {
			return invalid("a link datasource needs at least one of log_url_template and trace_url_template")
		}
		for what, tpl := range map[string]string{"link.log_url_template": link.LogURLTemplate, "link.trace_url_template": link.TraceURLTemplate} {
			if err := ValidateLinkTemplate(tpl); err != nil {
				return invalid("%s: %s", what, err.Error())
			}
		}
		spec.Link = link
	}
	return nil
}

func checkTenant(what string, tenant *string) error {
	*tenant = strings.TrimSpace(*tenant)
	if len(*tenant) > maxTenantLen || !tenantRe.MatchString(*tenant) {
		return invalid("%s may only contain letters, digits and _ . | -, at most %d characters", what, maxTenantLen)
	}
	return nil
}

func normalizeClickHouse(ch *tc.ClickHouseSpec) error {
	ident := func(what, s string, required bool) error {
		if s == "" && !required {
			return nil
		}
		if len(s) > maxCHIdentLen || !chIdentRe.MatchString(s) {
			return invalid("%s must be an identifier (letters, digits, underscore; at most %d characters)", what, maxCHIdentLen)
		}
		return nil
	}
	ch.Database, ch.Table = strings.TrimSpace(ch.Database), strings.TrimSpace(ch.Table)
	ch.AttrsColumn, ch.ResourceColumn = strings.TrimSpace(ch.AttrsColumn), strings.TrimSpace(ch.ResourceColumn)
	switch ch.Schema {
	case "":
		ch.Schema = tc.CHSchemaOTel
	case tc.CHSchemaOTel, tc.CHSchemaCustom:
	default:
		return invalid("clickhouse.schema must be otel or custom")
	}
	for _, c := range []struct {
		what, value string
		required    bool
	}{
		{"clickhouse.database", ch.Database, true},
		{"clickhouse.table", ch.Table, true},
		{"clickhouse.attrs_column", ch.AttrsColumn, false},
		{"clickhouse.resource_column", ch.ResourceColumn, false},
	} {
		if err := ident(c.what, c.value, c.required); err != nil {
			return err
		}
	}
	return nil
}

// checkMapping 字段映射：每项为空或合法的字段名，不同标准字段不得映射到同一个后端字段（反查会有歧义）；
// 没有固定表结构的日志后端（Elasticsearch、自建表的 ClickHouse）必须映射时间与正文。
func checkMapping(kind string, spec *tc.DatasourceSpec) error {
	used := map[string]string{}
	for _, std := range tc.StdKeys() {
		field := spec.Mapping.Field(std)
		if field == "" {
			continue
		}
		if !tc.ValidFieldName(field) {
			return invalid("mapping.%s is not a valid field name", std)
		}
		if other, dup := used[field]; dup {
			return invalid("mapping.%s and mapping.%s point to the same field %q", other, std, field)
		}
		used[field] = std
	}
	needsTimeAndMessage := kind == tc.KindElasticsearch ||
		(kind == tc.KindClickHouse && spec.ClickHouse != nil && spec.ClickHouse.Schema == tc.CHSchemaCustom)
	if needsTimeAndMessage && (spec.Mapping.Time == "" || spec.Mapping.Message == "") {
		return invalid("mapping.time and mapping.message are required for this datasource kind")
	}
	return nil
}

// normalizeLimits 查询限额：零值填缺省，其余须在范围内；一次检索能取到的行数不得小于一页。
func normalizeLimits(l *tc.Limits) error {
	if l.MaxRangeHours < 0 || l.MaxRangeHours > maxRangeHoursCap {
		return invalid("limits.max_range_hours must be between 1 and %d", maxRangeHoursCap)
	}
	if l.PageSize < 0 || l.PageSize > tc.MaxPageSize {
		return invalid("limits.page_size must be between 1 and %d", tc.MaxPageSize)
	}
	if l.MaxRows < 0 || l.MaxRows > maxRowsCap {
		return invalid("limits.max_rows must be between 1 and %d", maxRowsCap)
	}
	if l.Concurrency < 0 || l.Concurrency > maxConcurrencyCap {
		return invalid("limits.concurrency must be between 1 and %d", maxConcurrencyCap)
	}
	*l = l.WithDefaults()
	if l.MaxRows < l.PageSize {
		return invalid("limits.max_rows must not be smaller than limits.page_size")
	}
	return nil
}

// checkK8sScope 容器平台范围：k8s_cluster 是合法的集群名称；并入容器平台范围要求映射了 namespace，
// 没有声明「只装一个集群」时还要求映射 cluster——否则算出来的授权无法在这个数据源上强制，等于谁也查不到。
// 「映射了」按生效的映射算（tc.EffectiveMapping），与范围计算同一口径。
func checkK8sScope(kind string, spec *tc.DatasourceSpec) error {
	spec.K8sCluster = strings.TrimSpace(spec.K8sCluster)
	if spec.K8sCluster != "" && (len(spec.K8sCluster) > maxK8sClusterLen || !k8sClusterRe.MatchString(spec.K8sCluster)) {
		return invalid("k8s_cluster must be a cluster name (letters, digits and - _ ., at most %d characters)", maxK8sClusterLen)
	}
	if !spec.K8sScope {
		return nil
	}
	// 生效的映射：OTel 表结构的 ClickHouse 没填的键有缺省来源，不必再填一遍。
	m := tc.EffectiveMapping(kind, *spec)
	if m.Namespace == "" {
		return invalid("k8s_scope needs mapping.namespace")
	}
	if spec.K8sCluster == "" && m.Cluster == "" {
		return invalid("k8s_scope needs mapping.cluster, or k8s_cluster when this datasource holds a single cluster")
	}
	return nil
}

// credentialPlan 编辑（或以已保存的数据源为底测试）时哪些凭据沿用已保存的。
type credentialPlan struct {
	// KeepSecret 沿用已保存的密码 / 令牌（不传 = 保留）。
	KeepSecret bool
	// KeepHeaders 沿用已保存值的请求头名（值为掩码的那些；已排序）。
	KeepHeaders []string
}

// reuses 是否沿用了任何已保存的凭据。
func (p credentialPlan) reuses() bool { return p.KeepSecret || len(p.KeepHeaders) > 0 }

// hasMaskedHeader 请求头里是否有值为掩码的（表示沿用已保存的值）。
func hasMaskedHeader(headers map[string]string) bool {
	for _, v := range headers {
		if v == HeaderMask {
			return true
		}
	}
	return false
}

// errOriginChanged 地址换了目标：已保存的凭据 / 请求头值只属于原来那个地址，不能带到别处。
var errOriginChanged = Detail(ErrSecretRequired,
	"the address differs from the saved one (scheme, host or port): please enter the credential and the header values again")

// planCredentials 判定编辑（或以已保存的数据源为底测试）时哪些凭据沿用已保存的。in 须已规整。
//
//   - 密码 / 令牌：认证方式为「无」→ 清除；传了 → 用新的；没传 → 沿用，要求已保存过、且认证方式没变
//     （Basic 的密码不能当 Bearer 令牌用）。
//   - 请求头：逐个判定——值是掩码 → 沿用该请求头已保存的值，要求它确实保存过；否则用新值。没出现的请求头即删除。
//     请求头的值按键分别加密（tc.SealedHeaders），所以可以只改 / 增 / 删其中几个。
//   - 沿用任何一项都要求地址的协议、主机、端口与已保存的一致——否则「只改地址、不重输密码」就能把已保存的
//     凭据发到任意主机。保存与测试未保存的配置走的是同一个判定。
func planCredentials(saved *Datasource, in *DatasourceInput) (credentialPlan, error) {
	var plan credentialPlan
	conn, old := in.Spec.Connection, saved.Spec.Connection
	if conn.AuthType != tc.AuthNone && in.Secret == nil {
		if !saved.HasSecret || old.AuthType != conn.AuthType {
			return plan, Detail(ErrSecretRequired, "no saved credential matches this auth type: please enter the password or token")
		}
		plan.KeepSecret = true
	}
	for name, v := range in.Headers {
		if v != HeaderMask {
			continue
		}
		if !slices.Contains(old.HeaderNames, name) {
			return plan, Detail(ErrSecretRequired, "header %q has no saved value: please enter it", name)
		}
		plan.KeepHeaders = append(plan.KeepHeaders, name)
	}
	slices.Sort(plan.KeepHeaders)
	if plan.reuses() && !netguard.SameOrigin(old.URL, conn.URL) {
		return plan, errOriginChanged
	}
	// 关掉证书校验等于不再确认对端是谁：与换地址同理，已保存的凭据不能跟着发出去（否则有数据源管理权限的人
	// 配合中间人就能把它套出来）。反方向（重新开启校验）不受限。
	if plan.reuses() && conn.TLSSkipVerify && !old.TLSSkipVerify {
		return plan, Detail(ErrSecretRequired,
			"certificate verification is being turned off: please enter the password, token and header values again")
	}
	return plan, nil
}

// effectiveMapping 数据源生效的字段映射（tc.EffectiveMapping）：范围计算、范围规则与关联规则的校验、下拉选项里
// 「已映射的字段」都用它，不直接读 Spec.Mapping。
func effectiveMapping(ds *Datasource) tc.Mapping { return tc.EffectiveMapping(ds.Kind, ds.Spec) }

// mappedFields 数据源已映射的标准字段键（固定顺序）。
func mappedFields(m tc.Mapping) []string {
	out := make([]string, 0, 9)
	for _, std := range tc.StdKeys() {
		if m.Field(std) != "" {
			out = append(out, std)
		}
	}
	return out
}
