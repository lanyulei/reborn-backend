package data

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	"github.com/lanyulei/reborn/backend/ai/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

var _ biz.ToolInvoker = (*LoopbackInvoker)(nil)

// 回环执行器缺省参数。
const (
	defaultLoopbackAddr   = "http://127.0.0.1:8010"
	defaultToolTimeout    = 5 * time.Second
	loopbackConnectTimout = 3 * time.Second
	// maxLoopbackBodyBytes 回环响应体读取上限（防异常接口撑爆内存）。
	maxLoopbackBodyBytes = 4 << 20
)

// pathVarPattern 路径模板占位 {field} / {field=**}。
var pathVarPattern = regexp.MustCompile(`\{[a-zA-Z0-9_.]+(?:=[^}]*)?\}`)

// LoopbackInvoker 是 biz.ToolInvoker 的 HTTP 回环实现：以委托令牌（对话）或机器令牌（智能体）调用 core 的公开
// 接口，权限由 core 既有的 auth/authz/bizGuard 判定；不重试（写操作不可重放）、禁跳转、固定超时。
type LoopbackInvoker struct {
	client  *http.Client
	baseURL func() string
	// timeout 单次调用的缺省超时；overrides 按 proto full method 覆盖（日志 / 诊断类接口更长）。
	// http.Client.Timeout 取二者的最大值做兜底，逐次调用的时限由 ctx 控制。
	timeout   time.Duration
	overrides map[string]time.Duration
}

// NewLoopbackInvoker new a LoopbackInvoker：回环地址是 core 的地址（plane.core_addr）；按工具的超时覆盖来自 agent 段，
// 助手与 Agent 共用执行器。
func NewLoopbackInvoker(p *conf.Plane, c *conf.LLM, a *conf.Agent) *LoopbackInvoker {
	base := strings.TrimRight(strings.TrimSpace(p.GetCoreAddr()), "/")
	if base == "" {
		base = defaultLoopbackAddr
	}
	timeout := defaultToolTimeout
	if d := c.GetToolTimeout(); d != nil && d.AsDuration() > 0 {
		timeout = d.AsDuration()
	}
	inv := NewLoopbackInvokerWithResolver(func() string { return base }, timeout)
	for op, d := range a.GetToolTimeoutOverrides() {
		if d == nil || d.AsDuration() <= 0 {
			continue
		}
		inv.WithToolTimeout(op, d.AsDuration())
	}
	return inv
}

// WithToolTimeout 为一个接口（proto full method）设置单独的调用超时，返回自身。
func (l *LoopbackInvoker) WithToolTimeout(operation string, d time.Duration) *LoopbackInvoker {
	if l.overrides == nil {
		l.overrides = make(map[string]time.Duration, 4)
	}
	l.overrides[operation] = d
	if d > l.client.Timeout {
		l.client.Timeout = d
	}
	return l
}

// toolTimeout 一次调用的时限：按接口覆盖，否则缺省。
func (l *LoopbackInvoker) toolTimeout(operation string) time.Duration {
	if d, ok := l.overrides[operation]; ok {
		return d
	}
	return l.timeout
}

// NewLoopbackInvokerWithResolver 以动态地址解析器构造（测试脚手架：httptest
// 地址在服务器启动后才可知）。
func NewLoopbackInvokerWithResolver(baseURL func() string, timeout time.Duration) *LoopbackInvoker {
	return &LoopbackInvoker{
		baseURL: baseURL,
		timeout: timeout,
		client: &http.Client{
			Timeout: timeout,
			Transport: &http.Transport{
				MaxIdleConns: 32, MaxIdleConnsPerHost: 16, IdleConnTimeout: 90 * time.Second,
				DialContext: (&net.Dialer{Timeout: loopbackConnectTimout}).DialContext,
			},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

// Invoke implements biz.ToolInvoker。
func (l *LoopbackInvoker) Invoke(ctx context.Context, spec biz.ToolSpec, input json.RawMessage, bearer string) (*biz.InvokeResult, error) {
	fields := map[string]json.RawMessage{}
	if len(bytes.TrimSpace(input)) > 0 {
		if err := json.Unmarshal(input, &fields); err != nil {
			return &biz.InvokeResult{StatusCode: http.StatusBadRequest, Reason: "INVALID_ARGUMENT", Message: "工具参数不是合法的 JSON 对象"}, nil
		}
	}
	path, err := bindPath(spec, fields)
	if err != nil {
		return &biz.InvokeResult{StatusCode: http.StatusBadRequest, Reason: "INVALID_ARGUMENT", Message: err.Error()}, nil
	}
	target := strings.TrimRight(l.baseURL(), "/") + path
	var body io.Reader
	if spec.BodyAll {
		if len(bytes.TrimSpace(input)) == 0 {
			input = json.RawMessage("{}")
		}
		body = bytes.NewReader(input)
	} else if q := encodeQuery(fields); q != "" {
		target += "?" + q
	}
	ctx, cancel := context.WithTimeout(ctx, l.toolTimeout(spec.Operation))
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, spec.HTTPMethod, target, body)
	if err != nil {
		return nil, fmt.Errorf("build loopback request: %w", err)
	}
	if bearer != "" {
		req.Header.Set("Authorization", bearer)
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	// 本请求来自回环地址，服务端据 X-Forwarded-For 取来源：透传发起对话的客户端 IP，
	// 既有审计记录的才是真实来源而不是 127.0.0.1。
	if ip := biz.ClientIPFromContext(ctx); ip != "" {
		req.Header.Set("X-Forwarded-For", ip)
	}
	if rid, err := idgen.NewID(); err == nil {
		req.Header.Set("X-Request-Id", "assistant-"+rid)
	}
	resp, err := l.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("loopback %s %s: %w", spec.HTTPMethod, spec.PathTemplate, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxLoopbackBodyBytes))
	if err != nil {
		return nil, fmt.Errorf("read loopback response: %w", err)
	}
	res := &biz.InvokeResult{StatusCode: resp.StatusCode}
	if json.Valid(raw) {
		res.Body = json.RawMessage(raw)
	} else if len(raw) > 0 {
		b, _ := json.Marshal(map[string]string{"raw": string(raw)})
		res.Body = b
	} else {
		res.Body = json.RawMessage("{}")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var ke struct {
			Reason  string `json:"reason"`
			Message string `json:"message"`
		}
		_ = json.Unmarshal(raw, &ke)
		res.Reason, res.Message = ke.Reason, ke.Message
		if res.Reason == "" {
			res.Reason = http.StatusText(resp.StatusCode)
		}
	}
	return res, nil
}

// bindPath 以入参填充路径占位（按出现顺序对应 spec.PathFields），已用字段从
// fields 删除（query 绑定不再重复）。占位值缺失报错。
func bindPath(spec biz.ToolSpec, fields map[string]json.RawMessage) (string, error) {
	idx := 0
	var bindErr error
	path := pathVarPattern.ReplaceAllStringFunc(spec.PathTemplate, func(string) string {
		if idx >= len(spec.PathFields) {
			bindErr = fmt.Errorf("路径参数数量不匹配：%s", spec.PathTemplate)
			return ""
		}
		name := spec.PathFields[idx]
		idx++
		raw, ok := fields[name]
		val := scalarString(raw)
		if !ok || val == "" {
			bindErr = fmt.Errorf("缺少路径参数 %s", name)
			return ""
		}
		// "." / ".." 转义后仍是点段：会被路由规整到别的路径上，一律拒绝。
		if val == "." || val == ".." {
			bindErr = fmt.Errorf("路径参数 %s 的取值不合法", name)
			return ""
		}
		delete(fields, name)
		return url.PathEscape(val)
	})
	if bindErr != nil {
		return "", bindErr
	}
	return path, nil
}

// encodeQuery 把非路径字段编码为 query：标量直出；数组逐项重复键；对象按
// 点路径展开（kratos form 解码支持 a.b=c）；null 跳过。
func encodeQuery(fields map[string]json.RawMessage) string {
	q := url.Values{}
	for k, raw := range fields {
		addQuery(q, k, raw)
	}
	return q.Encode()
}

func addQuery(q url.Values, key string, raw json.RawMessage) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return
	}
	switch trimmed[0] {
	case '[':
		var items []json.RawMessage
		if json.Unmarshal(trimmed, &items) == nil {
			for _, item := range items {
				addQuery(q, key, item)
			}
		}
	case '{':
		var obj map[string]json.RawMessage
		if json.Unmarshal(trimmed, &obj) == nil {
			for sub, item := range obj {
				addQuery(q, key+"."+sub, item)
			}
		}
	default:
		q.Add(key, scalarString(trimmed))
	}
}

// scalarString JSON 标量转字符串：字符串去引号，其它原样（数字/布尔）。
func scalarString(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return ""
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			return s
		}
	}
	return string(trimmed)
}
