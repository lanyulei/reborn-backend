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
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"

	"github.com/coder/websocket"
)

const (
	controlTimeout = 5 * time.Second
	reportTimeout  = 20 * time.Second
	// claimTimeout 领取的超时：长轮询至多 30 秒，再给网络余量。
	claimTimeout     = (cc.MaxClaimWaitSeconds + 15) * time.Second
	maxResponseBytes = 8 << 20
	// cacheTransferTimeout 一次缓存归档传输（取或存，至多 MaxCacheEntryBytes）的总时限。
	cacheTransferTimeout = 10 * time.Minute
)

// 引擎明确答复的协议错误（其余错误一律按可重试处理）。
var (
	errLeaseLost    = errors.New("engine: job lease lost")
	errUnauthorized = errors.New("engine: runner token rejected")
	errDisabled     = errors.New("engine: runner disabled")
	// errCacheRejected 引擎拒绝缓存操作（413：缓存已停用、超过单条上限或项目配额）。调用方按软失败处理：记日志，不让步骤失败。
	errCacheRejected = errors.New("engine: cache rejected")
)

type statusError struct {
	code int
}

func (e *statusError) Error() string { return fmt.Sprintf("engine: unexpected status %d", e.code) }

// permanent 报告错误是否不会因重试而好转。
func permanent(err error) bool {
	if errors.Is(err, errUnauthorized) || errors.Is(err, errDisabled) {
		return true
	}
	var se *statusError
	if errors.As(err, &se) {
		return se.code >= 400 && se.code < 500 && se.code != http.StatusRequestTimeout && se.code != http.StatusTooManyRequests
	}
	return false
}

// engine 引擎协议客户端的最小接口。
type engine interface {
	Heartbeat(ctx context.Context, req *cc.HeartbeatRequest) (*cc.HeartbeatResponse, error)
	Claim(ctx context.Context, wait int32) (*cc.Task, error)
	Report(ctx context.Context, req *cc.ReportRequest) (*cc.ReportResponse, error)
	Finish(ctx context.Context, req *cc.FinishRequest) error
	// CacheGet 按键取一条缓存归档（tar.gz）：精确键未命中时引擎按 restoreKeys 的顺序取前缀匹配、最近使用的条目。
	// 命中时 hit=true、matched 为实际命中的键，rc 由调用方读完并关闭；未命中 hit=false。
	CacheGet(ctx context.Context, jobID, lease, key string, restoreKeys []string) (rc io.ReadCloser, size int64, sha, matched string, hit bool, err error)
	// CachePut 按键存一条缓存归档：body 共 size 字节、sha 是其 sha256 十六进制。
	CachePut(ctx context.Context, jobID, lease, key string, size int64, sha string, body io.Reader) error
	// ArtifactGet 取同一运行里的制品（tar.gz）：存在时 found=true，rc 由调用方读完并关闭；不存在 found=false。
	ArtifactGet(ctx context.Context, jobID, lease, name string) (rc io.ReadCloser, size int64, sha string, found bool, err error)
	// ArtifactPut 存一个制品：body 共 size 字节、sha 是其 sha256 十六进制、entries 归档条目数（只作展示）。
	ArtifactPut(ctx context.Context, jobID, lease, name string, size int64, sha string, entries int, body io.Reader) error
}

type client struct {
	base  string
	token string
	http  *http.Client
	// ws 调试终端接入用的客户端：WebSocket 只能跑在 HTTP/1.1 上，TLS 下不能让 ALPN 协商到 h2。
	ws *http.Client
}

var _ engine = (*client)(nil)

func newClient(cfg *Config) (*client, error) {
	tlsConf := &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: cfg.InsecureSkipVerify} //nolint:gosec // 仅开发环境经配置显式开启
	if cfg.CAFile != "" {
		pem, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read runner.ca_file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("runner.ca_file contains no PEM certificate")
		}
		tlsConf.RootCAs = pool
	}
	tr := &http.Transport{
		TLSClientConfig: tlsConf, TLSHandshakeTimeout: 5 * time.Second, ResponseHeaderTimeout: claimTimeout,
		IdleConnTimeout: 90 * time.Second, MaxIdleConnsPerHost: 4, ForceAttemptHTTP2: true,
	}
	wsTr := tr.Clone()
	wsTr.ForceAttemptHTTP2 = false
	wsTr.TLSClientConfig.NextProtos = []string{"http/1.1"}
	noRedirect := func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &client{
		base: cfg.EngineURL, token: cfg.Token,
		http: &http.Client{Transport: tr, CheckRedirect: noRedirect},
		ws:   &http.Client{Transport: wsTr, CheckRedirect: noRedirect},
	}, nil
}

// dialDebug 接入一条调试会话（GET RunnerPathDebugAttach?session= → WebSocket，Bearer 接入令牌）。引擎拒绝时返回其状态码
// （404 = 会话已不存在 / 不归本节点，调用方只记日志）。
func (c *client) dialDebug(ctx context.Context, sessionID string) (*websocket.Conn, int, error) {
	url := "ws" + strings.TrimPrefix(c.base, "http") + cc.RunnerPathDebugAttach + "?session=" + sessionID
	hdr := http.Header{}
	hdr.Set("Authorization", "Bearer "+c.token)
	conn, resp, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPClient: c.ws, HTTPHeader: hdr, CompressionMode: websocket.CompressionDisabled})
	status := 0
	if resp != nil {
		status = resp.StatusCode
	}
	if err != nil {
		return nil, status, fmt.Errorf("engine debug attach: %w", err)
	}
	return conn, status, nil
}

func (c *client) do(ctx context.Context, path string, timeout time.Duration, in, out any) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	body, err := json.Marshal(in)
	if err != nil {
		return fmt.Errorf("encode request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("engine request %s: %w", path, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		_ = resp.Body.Close()
	}()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized:
		return errUnauthorized
	case http.StatusForbidden:
		return errDisabled
	case http.StatusConflict:
		return errLeaseLost
	default:
		return &statusError{code: resp.StatusCode}
	}
	if out == nil {
		return nil
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxResponseBytes)).Decode(out); err != nil {
		return fmt.Errorf("decode engine response %s: %w", path, err)
	}
	return nil
}

// Heartbeat implements engine.
func (c *client) Heartbeat(ctx context.Context, req *cc.HeartbeatRequest) (*cc.HeartbeatResponse, error) {
	out := &cc.HeartbeatResponse{}
	if err := c.do(ctx, cc.RunnerPathHeartbeat, controlTimeout, req, out); err != nil {
		return nil, err
	}
	return out, nil
}

// Claim implements engine；没有任务返回 (nil, nil)。
func (c *client) Claim(ctx context.Context, wait int32) (*cc.Task, error) {
	out := &cc.ClaimResponse{}
	if err := c.do(ctx, cc.RunnerPathClaim, claimTimeout, &cc.ClaimRequest{WaitSeconds: wait}, out); err != nil {
		return nil, err
	}
	return out.Task, nil
}

// Report implements engine.
func (c *client) Report(ctx context.Context, req *cc.ReportRequest) (*cc.ReportResponse, error) {
	out := &cc.ReportResponse{}
	if err := c.do(ctx, cc.RunnerPathReport, reportTimeout, req, out); err != nil {
		return nil, err
	}
	return out, nil
}

// Finish implements engine.
func (c *client) Finish(ctx context.Context, req *cc.FinishRequest) error {
	return c.do(ctx, cc.RunnerPathFinish, reportTimeout, req, nil)
}

// cacheRequest 构造缓存接口的请求：作业、租约与键放在请求头，请求体是归档本身（取时为空）。
func (c *client) cacheRequest(ctx context.Context, path, jobID, lease, key string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, body)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set(cc.CacheHeaderJobID, jobID)
	req.Header.Set(cc.CacheHeaderLease, lease)
	req.Header.Set(cc.CacheHeaderKey, key)
	return req, nil
}

// cacheStatusError 把缓存接口的非 200 状态码映射为协议错误。
func cacheStatusError(code int) error {
	switch code {
	case http.StatusUnauthorized:
		return errUnauthorized
	case http.StatusForbidden:
		return errDisabled
	case http.StatusConflict:
		return errLeaseLost
	case http.StatusRequestEntityTooLarge:
		return errCacheRejected
	}
	return &statusError{code: code}
}

func drainClose(resp *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	_ = resp.Body.Close()
}

// cacheBody 命中的缓存归档：关闭时一并释放传输超时。
type cacheBody struct {
	io.Reader
	body   io.Closer
	cancel context.CancelFunc
}

func (b *cacheBody) Close() error {
	b.cancel()
	return b.body.Close()
}

// CacheGet implements engine。
func (c *client) CacheGet(ctx context.Context, jobID, lease, key string, restoreKeys []string) (rc io.ReadCloser, size int64, sha, matched string, hit bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, cacheTransferTimeout)
	req, err := c.cacheRequest(ctx, cc.RunnerPathCacheGet, jobID, lease, key, nil)
	if err != nil {
		cancel()
		return nil, 0, "", "", false, err
	}
	if len(restoreKeys) > 0 {
		req.Header.Set(cc.CacheHeaderRestoreKeys, strings.Join(restoreKeys, ","))
	}
	resp, err := c.http.Do(req)
	if err != nil {
		cancel()
		return nil, 0, "", "", false, fmt.Errorf("engine request %s: %w", cc.RunnerPathCacheGet, err)
	}
	if resp.StatusCode != http.StatusOK {
		drainClose(resp)
		cancel()
		if resp.StatusCode == http.StatusNoContent {
			return nil, 0, "", "", false, nil
		}
		return nil, 0, "", "", false, cacheStatusError(resp.StatusCode)
	}
	size = resp.ContentLength
	sha = strings.ToLower(strings.TrimSpace(resp.Header.Get(cc.CacheHeaderSha256)))
	if size < 0 || size > cc.MaxCacheEntryBytes || len(sha) != sha256HexLen {
		drainClose(resp)
		cancel()
		return nil, 0, "", "", false, fmt.Errorf("engine response %s: missing or invalid Content-Length / %s", cc.RunnerPathCacheGet, cc.CacheHeaderSha256)
	}
	if matched = strings.TrimSpace(resp.Header.Get(cc.CacheHeaderKey)); matched == "" {
		matched = key
	}
	return &cacheBody{Reader: resp.Body, body: resp.Body, cancel: cancel}, size, sha, matched, true, nil
}

// sha256HexLen sha256 十六进制摘要的长度。
const sha256HexLen = 64

// CachePut implements engine。
func (c *client) CachePut(ctx context.Context, jobID, lease, key string, size int64, sha string, body io.Reader) error {
	ctx, cancel := context.WithTimeout(ctx, cacheTransferTimeout)
	defer cancel()
	req, err := c.cacheRequest(ctx, cc.RunnerPathCachePut, jobID, lease, key, body)
	if err != nil {
		return err
	}
	req.ContentLength = size
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set(cc.CacheHeaderSha256, sha)
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("engine request %s: %w", cc.RunnerPathCachePut, err)
	}
	defer drainClose(resp)
	if resp.StatusCode != http.StatusOK {
		return cacheStatusError(resp.StatusCode)
	}
	return nil
}

// artifactError 引擎明确拒绝制品操作（400 参数不合法 / 413 超限 / 503 未配置存储等），消息取自引擎应答，直接给步骤日志。
type artifactError struct {
	code int
	msg  string
}

func (e *artifactError) Error() string {
	if e.msg == "" {
		return fmt.Sprintf("engine: artifact request failed with status %d", e.code)
	}
	return fmt.Sprintf("engine: %s (HTTP %d)", e.msg, e.code)
}

// artifactStatusError 把制品接口的非 200 状态码映射为协议错误；4xx / 503 附带引擎应答里的说明。
func artifactStatusError(resp *http.Response) error {
	switch resp.StatusCode {
	case http.StatusUnauthorized:
		return errUnauthorized
	case http.StatusForbidden:
		return errDisabled
	case http.StatusConflict:
		return errLeaseLost
	}
	if resp.StatusCode >= 500 && resp.StatusCode != http.StatusServiceUnavailable {
		return &statusError{code: resp.StatusCode}
	}
	var body struct {
		Error string `json:"error"`
	}
	_ = json.NewDecoder(io.LimitReader(resp.Body, 4<<10)).Decode(&body)
	return &artifactError{code: resp.StatusCode, msg: strings.TrimSpace(body.Error)}
}

// artifactRequest 构造制品接口的请求：作业、租约与制品名放在请求头。
func (c *client) artifactRequest(ctx context.Context, path, jobID, lease, name string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, body)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set(cc.CacheHeaderJobID, jobID)
	req.Header.Set(cc.CacheHeaderLease, lease)
	req.Header.Set(cc.ArtifactHeaderName, name)
	return req, nil
}

// ArtifactGet implements engine。
func (c *client) ArtifactGet(ctx context.Context, jobID, lease, name string) (rc io.ReadCloser, size int64, sha string, found bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, cacheTransferTimeout)
	req, err := c.artifactRequest(ctx, cc.RunnerPathArtifactGet, jobID, lease, name, nil)
	if err != nil {
		cancel()
		return nil, 0, "", false, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		cancel()
		return nil, 0, "", false, fmt.Errorf("engine request %s: %w", cc.RunnerPathArtifactGet, err)
	}
	if resp.StatusCode != http.StatusOK {
		defer cancel()
		defer drainClose(resp)
		if resp.StatusCode == http.StatusNoContent {
			return nil, 0, "", false, nil
		}
		return nil, 0, "", false, artifactStatusError(resp)
	}
	size = resp.ContentLength
	sha = strings.ToLower(strings.TrimSpace(resp.Header.Get(cc.CacheHeaderSha256)))
	if size < 0 || size > cc.MaxArtifactBytes || len(sha) != sha256HexLen {
		drainClose(resp)
		cancel()
		return nil, 0, "", false, fmt.Errorf("engine response %s: missing or invalid Content-Length / %s", cc.RunnerPathArtifactGet, cc.CacheHeaderSha256)
	}
	return &cacheBody{Reader: resp.Body, body: resp.Body, cancel: cancel}, size, sha, true, nil
}

// ArtifactPut implements engine。
func (c *client) ArtifactPut(ctx context.Context, jobID, lease, name string, size int64, sha string, entries int, body io.Reader) error {
	ctx, cancel := context.WithTimeout(ctx, cacheTransferTimeout)
	defer cancel()
	req, err := c.artifactRequest(ctx, cc.RunnerPathArtifactPut, jobID, lease, name, body)
	if err != nil {
		return err
	}
	req.ContentLength = size
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set(cc.CacheHeaderSha256, sha)
	req.Header.Set(cc.ArtifactHeaderEntries, fmt.Sprint(entries))
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("engine request %s: %w", cc.RunnerPathArtifactPut, err)
	}
	defer drainClose(resp)
	if resp.StatusCode != http.StatusOK {
		return artifactStatusError(resp)
	}
	return nil
}
