package data

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/lanyulei/reborn/backend/kit/cloudsign"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
)

// 云账号连通性检查用的「当前身份」查询：两家云的 STS GetCallerIdentity。它不需要任何资源权限、不改动任何东西，
// 只回答「这对密钥是谁」。与签发临时凭据走同一个接入点，所以挂在 CredentialIssuer 上（同一个客户端、同样的
// 超时与限长）。请求与应答字段按云厂商的公开文档写，没有用真实账号验证过：解析从宽，缺字段只是少一项信息。
const identityAction = "GetCallerIdentity"

var _ biz.CloudIdentity = (*CredentialIssuer)(nil)

// CallerIdentity implements biz.CloudIdentity。云明确拒绝的错误包装 biz.ErrCredentialRejected（同 Issue）。
func (i *CredentialIssuer) CallerIdentity(ctx context.Context, q biz.IdentityQuery) (biz.CallerIdentity, error) {
	switch q.Kind {
	case provisioncontract.STSAliyun:
		return i.identityAliyun(ctx, q)
	case provisioncontract.STSTencent:
		return i.identityTencent(ctx, q)
	}
	return biz.CallerIdentity{}, stsFailure(http.StatusBadRequest, "", "unknown vendor", false)
}

// identityAliyun 阿里云 STS GetCallerIdentity（RPC 风格，表单体）。
func (i *CredentialIssuer) identityAliyun(ctx context.Context, q biz.IdentityQuery) (biz.CallerIdentity, error) {
	nonce, err := stsNonce()
	if err != nil {
		return biz.CallerIdentity{}, err
	}
	params := map[string]string{
		"Action": identityAction, "Version": aliyunSTSVersion, "Format": "JSON",
		"AccessKeyId": q.KeyID, "SignatureMethod": "HMAC-SHA1", "SignatureVersion": "1.0",
		"SignatureNonce": nonce, "Timestamp": i.now().UTC().Format("2006-01-02T15:04:05Z"),
	}
	if q.Token != "" {
		params["SecurityToken"] = q.Token
	}
	params["Signature"] = cloudsign.AliyunRPC(http.MethodPost, params, q.Secret)
	header := http.Header{"Content-Type": {"application/x-www-form-urlencoded"}, "Accept": {"application/json"}}
	status, raw, err := i.post(ctx, i.aliyunURL, header, []byte(cloudsign.AliyunQuery(params)))
	if err != nil {
		return biz.CallerIdentity{}, err
	}
	var out struct {
		Code      string `json:"Code"`
		Message   string `json:"Message"`
		AccountID string `json:"AccountId"`
		Arn       string `json:"Arn"`
	}
	if jerr := json.Unmarshal(raw, &out); jerr != nil {
		return biz.CallerIdentity{}, stsUndecodable(status)
	}
	if status >= 300 || out.Code != "" {
		return biz.CallerIdentity{}, stsFailure(status, out.Code, out.Message, aliyunTransient(out.Code))
	}
	if out.AccountID == "" && out.Arn == "" {
		return biz.CallerIdentity{}, stsUndecodable(status)
	}
	return biz.CallerIdentity{AccountID: stsText(out.AccountID), Principal: stsText(out.Arn)}, nil
}

// identityTencent 腾讯云 STS GetCallerIdentity（API 3.0，TC3-HMAC-SHA256）。
func (i *CredentialIssuer) identityTencent(ctx context.Context, q biz.IdentityQuery) (biz.CallerIdentity, error) {
	body := []byte("{}")
	now := i.now()
	sign := cloudsign.TC3{
		SecretID: q.KeyID, SecretKey: q.Secret, Service: "sts", Host: tencentSTSHost,
		ContentType: tencentContentType, Action: identityAction,
	}
	header := http.Header{
		"Content-Type":   {tencentContentType},
		"X-TC-Action":    {identityAction},
		"X-TC-Version":   {tencentSTSVersion},
		"X-TC-Region":    {q.Region},
		"X-TC-Timestamp": {strconv.FormatInt(now.Unix(), 10)},
		"Authorization":  {sign.Authorization(body, now)},
	}
	if q.Token != "" {
		header.Set("X-TC-Token", q.Token)
	}
	status, raw, err := i.post(ctx, i.tencentURL, header, body)
	if err != nil {
		return biz.CallerIdentity{}, err
	}
	var out struct {
		Response *struct {
			Error *struct {
				Code    string `json:"Code"`
				Message string `json:"Message"`
			} `json:"Error"`
			AccountID string `json:"AccountId"`
			Arn       string `json:"Arn"`
		} `json:"Response"`
	}
	if jerr := json.Unmarshal(raw, &out); jerr != nil || out.Response == nil {
		return biz.CallerIdentity{}, stsUndecodable(status)
	}
	if e := out.Response.Error; e != nil {
		return biz.CallerIdentity{}, stsFailure(status, e.Code, e.Message, tencentTransient(e.Code))
	}
	if status >= 300 {
		return biz.CallerIdentity{}, stsFailure(status, "", "", false)
	}
	if out.Response.AccountID == "" && out.Response.Arn == "" {
		return biz.CallerIdentity{}, stsUndecodable(status)
	}
	return biz.CallerIdentity{AccountID: stsText(out.Response.AccountID), Principal: stsText(out.Response.Arn)}, nil
}
