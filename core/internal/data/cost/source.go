package data

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/netguard"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
)

const (
	// sourceRequestTimeout 一次账单接口调用的上界。
	sourceRequestTimeout = 30 * time.Second
	// sourceMaxBody 应答体的上限（一页至多几百条计费项，远小于此）。
	sourceMaxBody = 16 << 20
	// sourceAttempts 一次调用遇到暂时性失败（限流、5xx、网络）时的尝试次数；sourceBackoff 首次等待，逐次翻倍。
	sourceAttempts = 3
	sourceBackoff  = time.Second
	// maxSourcePages 拉取一个计费日至多翻的页数（防止云厂商的翻页游标出问题时无限循环）。
	maxSourcePages = 20000
)

// NewBillSources 全部内置的账单来源（接口拉取的云厂商）。接入域名是各家固定的公网地址，不取自用户配置；连接仍按
// 部署的出站地址策略拨号（域名被解析到策略禁止的地址时拒绝）。代理按环境变量（HTTPS_PROXY）。
func NewBillSources(outbound netguard.Policy) []biz.BillSource {
	client := newSourceClient(outbound)
	return []biz.BillSource{
		&aliyunSource{endpoint: aliyunBillingEndpoint, client: client, now: time.Now},
		&tencentSource{endpoint: tencentBillingEndpoint, host: tencentBillingHost, client: client, now: time.Now},
		&awsSource{endpoint: awsCostExplorerEndpoint, host: awsCostExplorerHost, client: client, now: time.Now},
		&huaweiSource{endpoint: huaweiBillingEndpoint, client: client, now: time.Now},
	}
}

// newSourceClient 不跟随跳转（跟过去会把签名过的请求发到别处）。
func newSourceClient(outbound netguard.Policy) *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.ResponseHeaderTimeout = sourceRequestTimeout
	tr.MaxIdleConnsPerHost = 4
	client := netguard.NewClient(outbound, sourceRequestTimeout)
	client.Transport = netguard.Transport(outbound, tr)
	return client
}

// rejected / unavailable 把云厂商的失败归成两类（见 biz.BillSource 的错误口径）。说明里只有厂商的错误码与说明，
// 不带请求内容（请求里有 AccessKey ID 与签名）。
func rejected(provider, code, message string) error {
	return biz.Detail(biz.ErrProviderRejected, "%s: %s: %s", provider, code, clip(message))
}

func unavailable(provider, reason string) error {
	return biz.Detail(biz.ErrProviderUnavailable, "%s: %s", provider, clip(reason))
}

// clip 截短厂商返回的说明。
func clip(s string) string {
	s = strings.TrimSpace(s)
	const limit = 300
	if len(s) <= limit {
		return s
	}
	return strings.ToValidUTF8(s[:limit], "") + "…"
}

// postJSON 发一次 POST 并把应答体（限长）读出来。网络失败、超时归为暂时不可用；HTTP 状态交给调用方按各家的
// 错误体判断。
func postJSON(ctx context.Context, client *http.Client, provider, url string, header http.Header, body []byte) (int, []byte, error) {
	return doRequest(ctx, client, provider, http.MethodPost, url, header, body)
}

// doRequest 发一次请求并把应答体（限长）读出来（postJSON 的通用形式；GET 的 body 为空）。
func doRequest(ctx context.Context, client *http.Client, provider, method, url string, header http.Header, body []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return 0, nil, fmt.Errorf("build %s billing request: %w", provider, err)
	}
	req.Header = header
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return 0, nil, ctx.Err()
		}
		// *url.Error 的文本带请求地址（不含查询串里的密钥——凭据都在请求体与头里），可以进说明。
		return 0, nil, unavailable(provider, "request failed: "+err.Error())
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, sourceMaxBody+1))
	if err != nil {
		if ctx.Err() != nil {
			return 0, nil, ctx.Err()
		}
		return 0, nil, unavailable(provider, "read response failed: "+err.Error())
	}
	if len(raw) > sourceMaxBody {
		return 0, nil, unavailable(provider, "response is too large")
	}
	return resp.StatusCode, raw, nil
}

// withRetry 执行 call；暂时不可用的失败按退避重试几次（一个计费日要翻很多页，单页的抖动不该让整天重来）。
func withRetry(ctx context.Context, call func() error) error {
	var err error
	wait := sourceBackoff
	for attempt := 1; ; attempt++ {
		if err = call(); err == nil || !errors.Is(err, biz.ErrProviderUnavailable) || attempt == sourceAttempts {
			return err
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		wait *= 2
	}
}

// decodeJSON 解码应答体；数字保留原文（json.Number），金额不经 float64。
func decodeJSON(provider string, status int, raw []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(v); err != nil {
		if status >= 500 || status == http.StatusTooManyRequests {
			return unavailable(provider, fmt.Sprintf("HTTP %d", status))
		}
		return unavailable(provider, fmt.Sprintf("HTTP %d with an unreadable body", status))
	}
	return nil
}

// amountOf 把应答里的金额（数字或字符串原文）解析成 Amount；空 = 0。
func amountOf(provider, field string, v string) (biz.Amount, error) {
	a, err := biz.ParseAmount(v)
	if err != nil {
		return 0, unavailable(provider, fmt.Sprintf("field %s is not an amount", field))
	}
	return a, nil
}
