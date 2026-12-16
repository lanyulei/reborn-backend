package runner

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

const (
	// 引擎请求超时：心跳是小请求；上报带日志；领取应答与结束请求可能带计划文件（至多 32MiB，base64 后约 43MiB），
	// 状态读写至多 32MiB——慢链路上要给足时间。
	controlTimeout = 5 * time.Second
	reportTimeout  = 20 * time.Second
	bulkTimeout    = 90 * time.Second
	// maxResponseBytes 应答体上限：领取应答 = 模板文件 + 变量 + 计划文件的 base64。
	maxResponseBytes = 64 << 20
)

// 引擎明确答复的协议错误（其余错误一律按可重试处理）。
var (
	// errLeaseLost 租约或围栏令牌已失效（409）：向执行器发中断并丢弃该运行，不再上报。
	errLeaseLost = errors.New("engine: run lease lost")
	// errUnauthorized 接入令牌无效（401）。
	errUnauthorized = errors.New("engine: runner token rejected")
	// errDisabled 节点已停用（403）：不再领取；在途运行的上报仍被接受。
	errDisabled = errors.New("engine: runner disabled")
	// errRejected 内容不被接受（422）：不得重试。状态写入遇到它改为上传未采纳状态。
	errRejected = errors.New("engine: content rejected")
)

// statusError 引擎返回的其它非 200 状态；错误信息只含状态码，不含应答体与请求内容。
type statusError struct {
	code int
}

func (e *statusError) Error() string { return fmt.Sprintf("engine: unexpected status %d", e.code) }

// permanent 报告错误是否不会因重试而好转：令牌被拒、节点停用、内容被拒，或引擎认定请求本身不合法
// （4xx，408 / 429 除外）。租约失效另行处理（errLeaseLost）。
func permanent(err error) bool {
	if errors.Is(err, errUnauthorized) || errors.Is(err, errDisabled) || errors.Is(err, errRejected) {
		return true
	}
	var se *statusError
	if errors.As(err, &se) {
		return se.code >= 400 && se.code < 500 && se.code != http.StatusRequestTimeout && se.code != http.StatusTooManyRequests
	}
	return false
}

// lease 一次运行的身份：运行、领取令牌、围栏令牌。上报、结束、读写状态时原样带回。
type lease struct {
	runID string
	token string
	fence int64
}

// client 引擎协议的 HTTP 客户端。错误信息里不出现接入令牌、领取令牌与请求内容。
type client struct {
	base  string
	token string
	http  *http.Client
}

// newClient 构造客户端：TLS 1.2+，可选自定义 CA；不跟随重定向（接入令牌不随重定向发往别处）。
func newClient(cfg *Config) (*client, error) {
	tlsConf := &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: cfg.InsecureSkipVerify} //nolint:gosec // 仅开发环境经配置显式开启
	if cfg.CAFile != "" {
		pem, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("runner: read ca file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("runner: ca file contains no PEM certificate")
		}
		tlsConf.RootCAs = pool
	}
	tr := &http.Transport{
		TLSClientConfig:       tlsConf,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: bulkTimeout, // 只管等到应答头；整个请求的时限由各请求的超时决定
		IdleConnTimeout:       90 * time.Second,
		MaxIdleConnsPerHost:   4,
		ForceAttemptHTTP2:     true,
	}
	return &client{
		base:  cfg.EngineURL,
		token: cfg.Token,
		http: &http.Client{
			Transport:     tr,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

// send 发送一次请求，返回状态码与应答体（至多 limit 字节）。只有传输层失败才返回错误。
func (c *client) send(ctx context.Context, method, path string, timeout time.Duration, id *lease, contentType string, body []byte, limit int64) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, fmt.Errorf("engine request %s: build request failed", path)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if id != nil {
		req.Header.Set(pc.HeaderRunID, id.runID)
		req.Header.Set(pc.HeaderLeaseToken, id.token)
		req.Header.Set(pc.HeaderFenceToken, strconv.FormatInt(id.fence, 10))
	}
	resp, err := c.http.Do(req)
	if err != nil {
		// *url.Error 带请求地址（不含令牌：令牌只在请求头里）。
		return 0, nil, fmt.Errorf("engine request %s: %w", path, err)
	}
	defer func() {
		// 读尽（有上限）再关闭，连接才能复用。
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, nil, nil
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return 0, nil, fmt.Errorf("engine response %s: %w", path, err)
	}
	if int64(len(data)) > limit {
		return 0, nil, fmt.Errorf("engine response %s: body exceeds %d bytes", path, limit)
	}
	return resp.StatusCode, data, nil
}

// statusErr 把非 200 状态映射为协议错误。
func statusErr(code int) error {
	switch code {
	case http.StatusOK:
		return nil
	case http.StatusUnauthorized:
		return errUnauthorized
	case http.StatusForbidden:
		return errDisabled
	case pc.StateStatusConflict:
		return errLeaseLost
	case pc.StateStatusRejected:
		return errRejected
	default:
		return &statusError{code: code}
	}
}

// call 发送一次 JSON POST 并解码应答。
func (c *client) call(ctx context.Context, path string, timeout time.Duration, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return fmt.Errorf("engine request %s: encode failed", path)
	}
	code, data, err := c.send(ctx, http.MethodPost, path, timeout, nil, "application/json", body, maxResponseBytes)
	if err != nil {
		return err
	}
	if err := statusErr(code); err != nil {
		return err
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("engine response %s: malformed body", path)
	}
	return nil
}

func (c *client) heartbeat(ctx context.Context, req *pc.HeartbeatRequest) (*pc.HeartbeatResponse, error) {
	out := &pc.HeartbeatResponse{}
	if err := c.call(ctx, pc.RunnerPathHeartbeat, controlTimeout, req, out); err != nil {
		return nil, err
	}
	return out, nil
}

// claim 领取一次运行；没有任务返回 (nil, nil)。
func (c *client) claim(ctx context.Context) (*pc.Task, error) {
	out := &pc.ClaimResponse{}
	if err := c.call(ctx, pc.RunnerPathClaim, bulkTimeout, struct{}{}, out); err != nil {
		return nil, err
	}
	return out.Task, nil
}

func (c *client) report(ctx context.Context, req *pc.ReportRequest) (*pc.ReportResponse, error) {
	out := &pc.ReportResponse{}
	if err := c.call(ctx, pc.RunnerPathReport, reportTimeout, req, out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *client) finish(ctx context.Context, req *pc.FinishRequest) error {
	return c.call(ctx, pc.RunnerPathFinish, bulkTimeout, req, nil)
}

// getState 读当前状态。empty 为真表示引擎明确答复该栈从未写过状态（204）；其余任何情况都是错误——
// 读不到绝不当作空。
func (c *client) getState(ctx context.Context, id lease) (body []byte, empty bool, err error) {
	code, data, err := c.send(ctx, http.MethodGet, pc.RunnerPathState, bulkTimeout, &id, "", nil, pc.MaxStateBytes)
	if err != nil {
		return nil, false, err
	}
	switch code {
	case http.StatusOK:
		if len(data) == 0 {
			// 200 而没有内容不是「没有状态」：只有 204 才是。
			return nil, false, errors.New("engine: state response is empty")
		}
		return data, false, nil
	case pc.StateStatusEmpty:
		return nil, true, nil
	}
	return nil, false, statusErr(code)
}

// putState 写入新状态（请求体即状态文件原文）。
func (c *client) putState(ctx context.Context, id lease, body []byte) error {
	code, _, err := c.send(ctx, http.MethodPost, pc.RunnerPathState, bulkTimeout, &id, "application/json", body, 64<<10)
	if err != nil {
		return err
	}
	return statusErr(code)
}

// putPendingState 上传未采纳状态。
func (c *client) putPendingState(ctx context.Context, id lease, body []byte) error {
	code, _, err := c.send(ctx, http.MethodPost, pc.RunnerPathPendingState, bulkTimeout, &id, "application/json", body, 64<<10)
	if err != nil {
		return err
	}
	return statusErr(code)
}
