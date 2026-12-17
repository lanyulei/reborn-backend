package data

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/cloudsign"
	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
)

// 云厂商 STS 的接入点与协议版本。地址是固定的公网域名，不来自用户输入。
const (
	aliyunSTSEndpoint  = "https://sts.aliyuncs.com/"
	aliyunSTSVersion   = "2015-04-01"
	tencentSTSHost     = "sts.tencentcloudapi.com"
	tencentSTSVersion  = "2018-08-13"
	tencentContentType = "application/json; charset=utf-8"
	stsAction          = "AssumeRole"

	// stsTimeout 单次签发请求的超时（AGENTS.md §7：出站请求 ≤ 3s）；重试上限在 biz（RunnerUsecase.issue）。
	stsTimeout = 3 * time.Second
	// stsMaxBody 应答体上限：正常应答一两千字节。
	stsMaxBody = 64 << 10
	// stsMaxDetail 进错误说明的云端文字上限。
	stsMaxDetail = 300
)

// CredentialIssuer implements biz.CredentialIssuer：以云账号写凭据里的长期密钥调云厂商的 STS AssumeRole。
// 请求里的长期密钥只用于签名；错误里只带云返回的错误码与说明（调用方还会再按密钥值打码一遍）。
type CredentialIssuer struct {
	client *http.Client
	// aliyunURL / tencentURL 接入点；只有测试会改。
	aliyunURL  string
	tencentURL string
	now        func() time.Time
}

var _ biz.CredentialIssuer = (*CredentialIssuer)(nil)

// NewCredentialIssuer new a CredentialIssuer。不跟随重定向：签名请求只发往固定的 STS 域名。
// 出站经 kit/netguard 的拨号器：目标是代码里固定的云厂商公网域名、不来自配置，所以用零值策略
// （只拒绝任何策略下都不允许的地址：未指定、组播、保留段、云元数据）。
func NewCredentialIssuer() *CredentialIssuer {
	return &CredentialIssuer{
		client: &http.Client{
			Timeout:       stsTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			Transport:     netguard.NewDialer(netguard.Policy{}, stsTimeout).Transport(nil),
		},
		aliyunURL:  aliyunSTSEndpoint,
		tencentURL: "https://" + tencentSTSHost + "/",
		now:        time.Now,
	}
}

// Issue implements biz.CredentialIssuer.
func (i *CredentialIssuer) Issue(ctx context.Context, req biz.CredentialRequest) (biz.TempCredential, error) {
	switch req.Config.Kind {
	case provisioncontract.STSAliyun:
		return i.issueAliyun(ctx, req)
	case provisioncontract.STSTencent:
		return i.issueTencent(ctx, req)
	}
	return biz.TempCredential{}, fmt.Errorf("%w: unknown kind %q", biz.ErrCredentialRejected, req.Config.Kind)
}

// issueAliyun 阿里云 STS AssumeRole（RPC 风格，表单体：密钥 ID 与签名都不进 URL）。
func (i *CredentialIssuer) issueAliyun(ctx context.Context, req biz.CredentialRequest) (biz.TempCredential, error) {
	nonce, err := stsNonce()
	if err != nil {
		return biz.TempCredential{}, err
	}
	params := map[string]string{
		"Action": stsAction, "Version": aliyunSTSVersion, "Format": "JSON",
		"AccessKeyId": req.KeyID, "SignatureMethod": "HMAC-SHA1", "SignatureVersion": "1.0",
		"SignatureNonce": nonce, "Timestamp": i.now().UTC().Format("2006-01-02T15:04:05Z"),
		"RoleArn": req.Config.RoleARN, "RoleSessionName": req.SessionName,
		"DurationSeconds": strconv.Itoa(int(req.DurationSeconds)),
	}
	params["Signature"] = cloudsign.AliyunRPC(http.MethodPost, params, req.Secret)
	header := http.Header{"Content-Type": {"application/x-www-form-urlencoded"}, "Accept": {"application/json"}}
	status, raw, err := i.post(ctx, i.aliyunURL, header, []byte(cloudsign.AliyunQuery(params)))
	if err != nil {
		return biz.TempCredential{}, err
	}
	var out struct {
		Code        string `json:"Code"`
		Message     string `json:"Message"`
		Credentials *struct {
			AccessKeyID     string `json:"AccessKeyId"`
			AccessKeySecret string `json:"AccessKeySecret"`
			SecurityToken   string `json:"SecurityToken"`
		} `json:"Credentials"`
	}
	if jerr := json.Unmarshal(raw, &out); jerr != nil {
		return biz.TempCredential{}, stsUndecodable(status)
	}
	if status >= 300 || out.Code != "" {
		return biz.TempCredential{}, stsFailure(status, out.Code, out.Message, aliyunTransient(out.Code))
	}
	if out.Credentials == nil {
		return biz.TempCredential{}, stsUndecodable(status)
	}
	return biz.TempCredential{
		KeyID: out.Credentials.AccessKeyID, Secret: out.Credentials.AccessKeySecret, Token: out.Credentials.SecurityToken,
	}, nil
}

// issueTencent 腾讯云 STS AssumeRole（API 3.0，TC3-HMAC-SHA256）。
func (i *CredentialIssuer) issueTencent(ctx context.Context, req biz.CredentialRequest) (biz.TempCredential, error) {
	body, err := json.Marshal(map[string]any{
		"RoleArn": req.Config.RoleARN, "RoleSessionName": req.SessionName, "DurationSeconds": req.DurationSeconds,
	})
	if err != nil {
		return biz.TempCredential{}, fmt.Errorf("encode sts request: %w", err)
	}
	now := i.now()
	sign := cloudsign.TC3{
		SecretID: req.KeyID, SecretKey: req.Secret, Service: "sts", Host: tencentSTSHost,
		ContentType: tencentContentType, Action: stsAction,
	}
	header := http.Header{
		"Content-Type":   {tencentContentType},
		"X-TC-Action":    {stsAction},
		"X-TC-Version":   {tencentSTSVersion},
		"X-TC-Region":    {req.Config.Region},
		"X-TC-Timestamp": {strconv.FormatInt(now.Unix(), 10)},
		"Authorization":  {sign.Authorization(body, now)},
	}
	status, raw, err := i.post(ctx, i.tencentURL, header, body)
	if err != nil {
		return biz.TempCredential{}, err
	}
	var out struct {
		Response *struct {
			Error *struct {
				Code    string `json:"Code"`
				Message string `json:"Message"`
			} `json:"Error"`
			Credentials *struct {
				Token        string `json:"Token"`
				TmpSecretID  string `json:"TmpSecretId"`
				TmpSecretKey string `json:"TmpSecretKey"`
			} `json:"Credentials"`
		} `json:"Response"`
	}
	if jerr := json.Unmarshal(raw, &out); jerr != nil || out.Response == nil {
		return biz.TempCredential{}, stsUndecodable(status)
	}
	if e := out.Response.Error; e != nil {
		return biz.TempCredential{}, stsFailure(status, e.Code, e.Message, tencentTransient(e.Code))
	}
	if status >= 300 {
		return biz.TempCredential{}, stsFailure(status, "", "", false)
	}
	if out.Response.Credentials == nil {
		return biz.TempCredential{}, stsUndecodable(status)
	}
	c := out.Response.Credentials
	return biz.TempCredential{KeyID: c.TmpSecretID, Secret: c.TmpSecretKey, Token: c.Token}, nil
}

// post 发一次请求并把应答体（限长）读出来。网络失败与超时是暂时性错误；说明里只留错误的种类，
// 不带请求内容（*url.Error 的文本含地址，不含请求体与头，这里仍只取最内层的原因）。
func (i *CredentialIssuer) post(ctx context.Context, endpoint string, header http.Header, body []byte) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, stsTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return 0, nil, fmt.Errorf("build sts request: %w", err)
	}
	req.Header = header
	resp, err := i.client.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return 0, nil, fmt.Errorf("sts request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, stsMaxBody+1))
	if err != nil {
		return 0, nil, fmt.Errorf("read sts response: %w", err)
	}
	if len(raw) > stsMaxBody {
		return 0, nil, errors.New("sts response is too large")
	}
	return resp.StatusCode, raw, nil
}

// stsNonce 阿里云签名的一次性随机串。
func stsNonce() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate sts nonce: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// stsUndecodable 应答读不懂：5xx / 429 当作暂时性的（网关的错误页），其余视为拒绝。
func stsUndecodable(status int) error {
	return stsFailure(status, "", "unexpected response", false)
}

// stsFailure 组出签发失败的错误：HTTP 5xx / 429 或云标明的暂时性错误码可以重试，其余包装 ErrCredentialRejected。
// 云端的说明文字截断并去掉控制字符后才进错误。
func stsFailure(status int, code, message string, transient bool) error {
	detail := "HTTP " + strconv.Itoa(status)
	if code != "" {
		detail += " " + stsText(code)
	}
	if message != "" {
		detail += ": " + stsText(message)
	}
	if transient || status >= 500 || status == http.StatusTooManyRequests {
		return errors.New("sts temporarily unavailable: " + detail)
	}
	return fmt.Errorf("%w: %s", biz.ErrCredentialRejected, detail)
}

// stsText 把云端返回的文字收成一行、限长。
func stsText(s string) string {
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return ' '
		}
		return r
	}, s)
	if r := []rune(s); len(r) > stsMaxDetail {
		s = string(r[:stsMaxDetail]) + "…"
	}
	return s
}

// aliyunTransient 报告阿里云错误码是否属于暂时性失败。
func aliyunTransient(code string) bool {
	return strings.HasPrefix(code, "Throttling") || code == "ServiceUnavailable" || code == "InternalError"
}

// tencentTransient 报告腾讯云错误码是否属于暂时性失败。
func tencentTransient(code string) bool {
	for _, p := range []string{"RequestLimitExceeded", "InternalError", "ResourceUnavailable", "ServiceUnavailable", "FailedOperation.GatewayError"} {
		if strings.HasPrefix(code, p) {
			return true
		}
	}
	return false
}
