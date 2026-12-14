package data

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/lanyulei/reborn/backend/kit/netguard"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
)

// Client 各适配器共用的出站工具：对数据源后端发 HTTP 请求。它负责的事——
//   - 出站地址策略（kit/netguard）：解析后的地址不在允许范围内时拒绝建连（防 SSRF / DNS 重绑定）；
//   - 认证：按数据源的 auth_type 加 Basic / Bearer，再加自定义请求头；
//   - 不跟随跳转（跳转目标可能换主机，凭据会被带走）、不读环境变量代理；
//   - 响应体上限 tc.MaxResponseBytes，超了报错而不是截断后当成完整结果；
//   - 错误归成契约错误（*tc.Error）且不含凭据、URL 与后端地址：适配器直接向上返回即可。传输层失败的说明只有
//     错误类别（连接被拒、超时、DNS 解析失败、TLS 校验失败……），原文连同地址只进数据面日志。
//
// 超时不在这里设：用例层给的 ctx 已带截止时间。
type Client struct {
	// verified / insecure 校验 / 跳过校验服务端证书的两个客户端（连接池各自复用）。
	verified *http.Client
	insecure *http.Client
	// log 传输层失败的原文（带后端地址）只写到这里，不进返回的错误。
	log *slog.Logger
	// slots 全进程同时在途的出站请求数上限。每数据源的并发闸数的是查询，而一次查询可以扇出多个后端请求
	// （Loki 分片、Jaeger 多服务），每个响应整体读进内存、至多 tc.MaxResponseBytes（链路详情流式解码、不整段进内存）：
	// 不设总闸的话，几个数据源同时被大查询打满就可能把进程的内存撑爆。满了就等（受 ctx 的超时约束），不报错。
	slots chan struct{}
}

// maxInFlight 全进程同时在途的出站请求数（× tc.MaxResponseBytes 即响应缓冲的内存上界）。
const maxInFlight = 24

// NewClient new a Client。logger 为 nil 时不记日志（测试用）。
func NewClient(policy netguard.Policy, logger *slog.Logger) *Client {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &Client{
		verified: newHTTPClient(policy, false), insecure: newHTTPClient(policy, true), log: logger,
		slots: make(chan struct{}, maxInFlight),
	}
}

func newHTTPClient(policy netguard.Policy, skipVerify bool) *http.Client {
	base := &http.Transport{
		Proxy:               nil,
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 8,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: netguard.DefaultDialTimeout,
		ForceAttemptHTTP2:   true,
	}
	if skipVerify {
		// 数据源上显式勾选了「跳过证书校验」（自签证书的内网后端）。
		base.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec // 由数据源配置显式开启
	}
	return &http.Client{
		Transport:     netguard.Transport(policy, base),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// Call 一次后端请求。
type Call struct {
	// Method 缺省 GET。
	Method string
	// Path 接在数据源根地址后面的路径（如 "/_search"、"/loki/api/v1/query_range"）。
	Path string
	// Query 查询串参数。
	Query url.Values
	// Header 额外的请求头（Content-Type、Accept、X-Scope-OrgID 之类）；认证头与数据源的自定义请求头由 Client 加。
	Header http.Header
	// Body 请求体；JSON 非 nil 时忽略 Body，把它序列化成 JSON 并设 Content-Type。
	Body []byte
	JSON any
}

// Do 发一次请求，返回状态码与（不超过上限的）响应体。只有传输层失败才返回错误；非 2xx 的状态码由调用方
// 自己判断，或交给 StatusError 换成契约错误。响应体超过 tc.MaxResponseBytes 返回 biz.ErrResponseTooLarge。
func (c *Client) Do(ctx context.Context, t *biz.Target, call Call) (int, []byte, error) {
	resp, host, release, err := c.open(ctx, t, call)
	if err != nil {
		return 0, nil, err
	}
	defer release()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, tc.MaxResponseBytes+1))
	if err != nil {
		return 0, nil, c.transportError(ctx, t, host, err)
	}
	if len(raw) > tc.MaxResponseBytes {
		// 结果太大是这条查询的问题，不是数据源的故障：按查询不合法返回（熔断不计）。
		return 0, nil, biz.ErrResponseTooLarge
	}
	return resp.StatusCode, raw, nil
}

// Stream 发一次请求，返回状态码与可流式读取的响应体：至多 limit 字节，超出时 Read 返回 tooLarge；读取中的传输层
// 失败由 Read 以 Do 同样的契约错误返回。调用方必须 Close：响应体与出站额度在那时才释放。
func (c *Client) Stream(ctx context.Context, t *biz.Target, call Call, limit int64, tooLarge error) (int, io.ReadCloser, error) {
	resp, host, release, err := c.open(ctx, t, call)
	if err != nil {
		return 0, nil, err
	}
	body := &streamBody{c: c, ctx: ctx, t: t, host: host, r: io.LimitReader(resp.Body, limit+1), limit: limit, tooLarge: tooLarge, release: release}
	return resp.StatusCode, body, nil
}

// Logger 数据面日志（适配器记运维告警用；凭据与地址的处理规则同本文件）。
func (c *Client) Logger() *slog.Logger { return c.log }

// InFlight 此刻在途的出站请求数（含还没 Close 的流式响应）。
func (c *Client) InFlight() int { return len(c.slots) }

// ReadSnippet 读响应体的开头一段（错误信息摘要用），最多 64 KiB。
func ReadSnippet(r io.Reader) []byte {
	raw, _ := io.ReadAll(io.LimitReader(r, 64<<10))
	return raw
}

// streamBody Stream 返回的响应体：计数、超限报错、传输层错误归类、Close 时归还额度。
type streamBody struct {
	c        *Client
	ctx      context.Context
	t        *biz.Target
	host     string
	r        io.Reader
	limit    int64
	read     int64
	tooLarge error
	release  func()
	once     sync.Once
}

func (b *streamBody) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	b.read += int64(n)
	if b.read > b.limit {
		return 0, b.tooLarge
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return n, b.c.transportError(b.ctx, b.t, b.host, err)
	}
	return n, err
}

func (b *streamBody) Close() error {
	b.once.Do(b.release)
	return nil
}

// open 发请求、等到响应头。只有传输层失败才返回错误。release 关闭响应体并归还出站额度，调用方读完必须调用。
func (c *Client) open(ctx context.Context, t *biz.Target, call Call) (resp *http.Response, host string, release func(), err error) {
	u, err := url.Parse(t.Spec.Connection.URL)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, "", nil, tc.Errorf(tc.ReasonDatasourceUnreachable, "datasource url is not a valid http(s) address")
	}
	// 凭据只走请求头；地址里即便带了 userinfo 也不用。
	u.User = nil
	if call.Path != "" {
		u = u.JoinPath(call.Path)
	}
	if len(call.Query) > 0 {
		u.RawQuery = call.Query.Encode()
	}
	body := call.Body
	if call.JSON != nil {
		if body, err = json.Marshal(call.JSON); err != nil {
			return nil, "", nil, fmt.Errorf("encode request body: %w", err)
		}
	}
	method := call.Method
	if method == "" {
		method = http.MethodGet
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(body))
	if err != nil {
		return nil, "", nil, tc.Errorf(tc.ReasonDatasourceUnreachable, "datasource url is not a valid http(s) address")
	}
	if call.JSON != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, vs := range call.Header {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	// 数据源的自定义请求头与认证头后加：适配器给的同名头被覆盖，凭据以数据源配置为准。
	for k, v := range t.Headers {
		req.Header.Set(k, v)
	}
	switch t.Spec.Connection.AuthType {
	case tc.AuthBasic:
		req.SetBasicAuth(t.Spec.Connection.Username, t.Secret)
	case tc.AuthBearer:
		req.Header.Set("Authorization", "Bearer "+t.Secret)
	}
	hc := c.verified
	if t.Spec.Connection.TLSSkipVerify {
		hc = c.insecure
	}
	// ctx 已经到期（调用方的超时在排队前就用完了）：按 ctx 的错误返回，由用例层归成超时。不能进下面的 select——
	// 额度恰好有空时它会随机选中哪个分支，到期的请求可能被报成「数据面忙」。
	if err := ctx.Err(); err != nil {
		return nil, "", nil, err
	}
	select {
	case c.slots <- struct{}{}:
	case <-ctx.Done():
		// 没等到额度：是数据面自己忙，不是这个数据源的故障（按超时报的话会记到它的熔断上）。
		return nil, "", nil, tc.Errorf(tc.ReasonBusy, "the telemetry data plane is busy, retry later")
	}
	resp, err = hc.Do(req)
	if err != nil {
		<-c.slots
		return nil, "", nil, c.transportError(ctx, t, u.Host, err)
	}
	return resp, u.Host, func() {
		_ = resp.Body.Close()
		<-c.slots
	}, nil
}

// DoJSON 发请求并把 2xx 的响应体解码进 out（out 为 nil 时不解码）；非 2xx 返回 StatusError 的结果。
func (c *Client) DoJSON(ctx context.Context, t *biz.Target, call Call, out any) error {
	status, raw, err := c.Do(ctx, t, call)
	if err != nil {
		return err
	}
	if status < 200 || status > 299 {
		return StatusError(status, raw)
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return tc.Errorf(tc.ReasonDatasourceUnreachable, "datasource returned a response that cannot be parsed")
	}
	return nil
}

// StatusError 把后端的非 2xx 状态码换成契约错误：
//
//	400 / 422        → TELEMETRY_QUERY_INVALID（附后端给的原因摘要：用户要靠它改查询）
//	408 / 504        → TELEMETRY_QUERY_TIMEOUT
//	429              → TELEMETRY_BUSY
//	401 / 403        → TELEMETRY_DATASOURCE_UNREACHABLE（认证失败：是数据源配置的问题，不是用户的）
//	其余（404、5xx…）→ TELEMETRY_DATASOURCE_UNREACHABLE
//
// 后端的 400 另有含义时（例如把「索引不存在」报成 400），适配器自己先判断、不要交给本函数。
func StatusError(status int, body []byte) error {
	switch status {
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		if s := snippet(body); s != "" {
			return tc.Errorf(tc.ReasonQueryInvalid, "datasource rejected the query: %s", s)
		}
		return tc.Errorf(tc.ReasonQueryInvalid, "datasource rejected the query")
	case http.StatusRequestTimeout, http.StatusGatewayTimeout:
		return tc.SlowQueryf("datasource did not answer in time")
	case http.StatusTooManyRequests:
		return tc.Errorf(tc.ReasonBusy, "datasource is rate limiting requests, retry later")
	case http.StatusUnauthorized, http.StatusForbidden:
		return tc.Errorf(tc.ReasonDatasourceUnreachable, "datasource rejected the credentials (HTTP %d)", status)
	}
	return tc.Errorf(tc.ReasonDatasourceUnreachable, "datasource returned HTTP %d", status)
}

// snippetBytes 错误摘要的长度上限。
const snippetBytes = 300

// snippet 后端错误体的单行摘要（给用户看查询哪里写错了）。
func snippet(body []byte) string {
	s := strings.Join(strings.Fields(string(body)), " ")
	if len(s) > snippetBytes {
		s = s[:snippetBytes]
		for !utf8.ValidString(s) {
			s = s[:len(s)-1]
		}
		s += "…"
	}
	return strings.ToValidUTF8(s, "")
}

// transportError 传输层失败 → 契约错误。返回的说明只有错误类别（transportCategory）：原文（如
// "dial tcp 10.1.2.3:9200: connect: connection refused"）带后端的地址与端口，而连接测试的结果、查询的错误会一路
// 回到浏览器——能测试数据源的人不该借此探测内网。原文连同主机只写进数据面日志，给运维排查用；
// *url.Error 的文本带完整 URL（可能含查询内容），日志里也只取里层原因。调用方取消与超时原样返回 ctx 的错误，
// 由用例层归类。
func (c *Client) transportError(ctx context.Context, t *biz.Target, host string, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if errors.Is(err, netguard.ErrHostBlocked) {
		return tc.Errorf(tc.ReasonDatasourceAddressBlocked, "datasource address is not allowed by the outbound policy")
	}
	cause := err
	var ue *url.Error
	if errors.As(err, &ue) {
		cause = ue.Err
	}
	c.log.WarnContext(ctx, "telemetry datasource request failed", "datasource", t.ID, "kind", t.Kind, "host", host, "error", cause)
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		// 传输层自己的超时（建连 / 握手 / 等响应头）而不是调用方的期限：按连接失败计入熔断。
		return &tc.Error{Reason: tc.ReasonQueryTimeout, Message: "datasource did not answer in time", Connectivity: true}
	}
	return tc.Unreachablef("cannot reach the datasource: %s", transportCategory(cause))
}

// transportCategory 传输层错误的类别：一句不含地址、主机名与端口的固定说明。认不出的归为「连接失败」，
// 绝不回退到错误原文。
func transportCategory(err error) string {
	var (
		dnsErr      *net.DNSError
		certErr     *tls.CertificateVerificationError
		unknownCA   x509.UnknownAuthorityError
		hostnameErr x509.HostnameError
		invalidCert x509.CertificateInvalidError
		recordErr   tls.RecordHeaderError
		alertErr    tls.AlertError
	)
	switch {
	case errors.As(err, &dnsErr):
		return "host name cannot be resolved (DNS lookup failed)"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "connection refused"
	case errors.Is(err, syscall.EHOSTUNREACH), errors.Is(err, syscall.ENETUNREACH):
		return "host or network is unreachable"
	case errors.As(err, &certErr), errors.As(err, &unknownCA), errors.As(err, &hostnameErr), errors.As(err, &invalidCert):
		return "TLS certificate verification failed"
	case errors.As(err, &recordErr), errors.As(err, &alertErr),
		strings.Contains(err.Error(), "HTTP response to HTTPS client"), strings.HasPrefix(err.Error(), "tls: "):
		return "TLS handshake failed (check that the address uses the right scheme)"
	case errors.Is(err, syscall.ECONNRESET), errors.Is(err, syscall.EPIPE), errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return "connection closed by the datasource"
	}
	return "connection failed"
}
