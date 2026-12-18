package biz

import (
	"context"
	"errors"
	"log/slog"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/secretmask"
)

// ---------------------------------------------------------------------------
// 云账号连通性检查
//
// 保存云账号时 core 只校验格式，凭据对不对要到第一次运行才知道。这里用两组凭据各问一次云「我是谁」
// （两家云的 STS GetCallerIdentity：不需要任何资源权限，也不改动任何东西），把结论告诉 core。
// 凭据密文只有引擎解得开，所以由 core 来问引擎（kit/provisioncontract 的 InternalAccountVerifyPath）。
// 不缓存：这是人点的「测试连接」，要的就是此刻的结论；并发与频度由 core 按用户收口。
// ---------------------------------------------------------------------------

// verifyDefaultTencentRegion 腾讯云查身份时的接入地域：账号没有配置临时凭据签发（没有登记地域）时用它。
// 查身份的结果与地域无关，只是公共参数里必须带一个。
const verifyDefaultTencentRegion = "ap-guangzhou"

// IdentityQuery 一次「当前身份」查询。Token 非空 = 这组凭据本身是临时凭据。
type IdentityQuery struct {
	// Kind 云厂商（provisioncontract.STSAliyun / STSTencent）；Region 只有腾讯云用。
	Kind, Region         string
	KeyID, Secret, Token string
}

// CallerIdentity 凭据对应的身份。
type CallerIdentity struct {
	// AccountID 所属的云账号（主账号）标识；Principal 身份的 ARN。
	AccountID, Principal string
}

// CloudIdentity 查凭据对应的身份（data 层以各云的 STS 接口实现）。实现必须带超时、不重试；云明确拒绝凭据时
// 以 %w 包装 ErrCredentialRejected，其余错误视为没有结论；错误文字里不得带凭据。
type CloudIdentity interface {
	CallerIdentity(ctx context.Context, q IdentityQuery) (CallerIdentity, error)
}

// AccountCredentials 云账号的厂商标识与两组凭据密文。
type AccountCredentials struct {
	// Provider 云账号的 provider 标识（自由文本，经 provisioncontract.AuditKind 对到云厂商）。
	Provider string
	// ReadEnv / WriteEnv 凭据密文（环境变量名到取值的 JSON）。
	ReadEnv, WriteEnv []byte
	// WriteSTS 临时凭据签发配置（jsonb 原文）；没有配置为空。
	WriteSTS []byte
}

// VerifyRepo 连通性检查要读的配置行。
type VerifyRepo interface {
	// Credentials 云账号的两组凭据密文；账号不存在或已删除返回 ErrNotFound。
	Credentials(ctx context.Context, accountID string) (AccountCredentials, error)
}

// VerifyUsecase 云账号连通性检查。
type VerifyUsecase struct {
	repo   VerifyRepo
	cipher Cipher
	cloud  CloudIdentity
	log    *slog.Logger
}

// NewVerifyUsecase new a VerifyUsecase。
func NewVerifyUsecase(repo VerifyRepo, cipher Cipher, cloud CloudIdentity, logger *slog.Logger) *VerifyUsecase {
	return &VerifyUsecase{repo: repo, cipher: cipher, cloud: cloud, log: logger}
}

// Verify 检查云账号的两组凭据。账号不存在返回 ErrNotFound；其余情形都返回应答，结论在每组凭据的 Status 里
// （云不认这组凭据、云暂时问不到、不支持检查都不是这次调用的错误）。
func (uc *VerifyUsecase) Verify(ctx context.Context, accountID string) (*provisioncontract.AccountVerifyResponse, error) {
	creds, err := uc.repo.Credentials(ctx, accountID)
	if err != nil {
		return nil, err
	}
	kind := provisioncontract.AuditKind(creds.Provider)
	names, ok := provisioncontract.STSEnvNames(kind)
	if !ok {
		// 不带说明：这家云不支持检查是前端自己能讲清楚的结论，没有云的原文可给
		unsupported := provisioncontract.CredentialCheck{Status: provisioncontract.VerifyUnsupported}
		return &provisioncontract.AccountVerifyResponse{Read: unsupported, Write: unsupported}, nil
	}
	region := verifyDefaultTencentRegion
	var sts provisioncontract.WriteSTS
	if len(creds.WriteSTS) > 0 && decodeJSON(creds.WriteSTS, &sts) == nil && sts.Region != "" {
		region = sts.Region
	}
	resp := &provisioncontract.AccountVerifyResponse{
		Read:  uc.check(ctx, kind, region, names, creds.ReadEnv),
		Write: uc.check(ctx, kind, region, names, creds.WriteEnv),
	}
	uc.log.InfoContext(ctx, "provision account verified", "account", accountID, "vendor", kind,
		"read", resp.Read.Status, "write", resp.Write.Status)
	return resp, nil
}

// check 检查一组凭据：解密 → 取出那一对访问密钥 → 问云。说明文字再按密钥值打码一遍（云的报错偶尔会回显密钥 ID）。
func (uc *VerifyUsecase) check(ctx context.Context, kind, region string, names provisioncontract.STSEnv, sealed []byte) provisioncontract.CredentialCheck {
	plain, err := uc.cipher.Open(sealed)
	env := map[string]string{}
	if err != nil || decodeJSON([]byte(plain), &env) != nil {
		return provisioncontract.CredentialCheck{Status: provisioncontract.VerifyUnknown, Message: "the saved credential cannot be decrypted"}
	}
	keyID, secret := env[names.KeyID], env[names.Secret]
	if keyID == "" || secret == "" {
		return provisioncontract.CredentialCheck{
			Status:  provisioncontract.VerifyUnsupported,
			Message: "the credential does not set " + names.KeyID + " and " + names.Secret,
		}
	}
	id, err := uc.cloud.CallerIdentity(ctx, IdentityQuery{Kind: kind, Region: region, KeyID: keyID, Secret: secret, Token: env[names.Token]})
	if err == nil {
		return provisioncontract.CredentialCheck{Status: provisioncontract.VerifyOK, AccountID: id.AccountID, Principal: id.Principal}
	}
	status := provisioncontract.VerifyUnknown
	if errors.Is(err, ErrCredentialRejected) {
		status = provisioncontract.VerifyFailed
	}
	message := secretmask.New(keyID, secret, env[names.Token]).Mask(err.Error())
	return provisioncontract.CredentialCheck{Status: status, Message: clipRunes(message, provisioncontract.MaxOptionText)}
}
