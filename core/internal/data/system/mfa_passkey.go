package data

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"

	"github.com/go-webauthn/webauthn/protocol"
	"github.com/go-webauthn/webauthn/webauthn"
	"github.com/google/uuid"
)

// 编译期断言锁住 biz 契约。
var _ biz.PasskeyEngine = (*passkeyEngine)(nil)

// passkeyCeremonyTimeout 一次通行密钥仪式（浏览器弹窗到提交）的时限：写进下发的选项，并在校验时强制（会话过期即拒绝）。
// 与票据的有效期（biz 的 mfaCeremonyTTL）同为五分钟。
const passkeyCeremonyTimeout = 5 * time.Minute

// passkeyEngine biz.PasskeyEngine 的实现：WebAuthn 协议的报文解析与校验交给 go-webauthn 库。
// 没有配置站点（security.mfa.rp_id）时 w 为 nil：Available 返回 false，其余方法返回错误。
type passkeyEngine struct {
	w *webauthn.WebAuthn
}

// NewPasskeyEngine new a passkeyEngine。
//
// 作为第二因子使用：不要求可发现凭据（验证时账号已知，按允许列表断言），用户验证取 preferred（验证器支持就做，
// 不支持的安全密钥也能用——第一因子已经是口令 / 身份源），不索取证明（不按厂商型号筛选验证器）。来源只认配置里的
// 清单，不接受跨来源的嵌入页面。
func NewPasskeyEngine(s *biz.MfaSettings) (*passkeyEngine, error) {
	rpID, origins := s.PasskeySite()
	if rpID == "" {
		return &passkeyEngine{}, nil
	}
	timeout := webauthn.TimeoutConfig{Enforce: true, Timeout: passkeyCeremonyTimeout, TimeoutUVD: passkeyCeremonyTimeout}
	w, err := webauthn.New(&webauthn.Config{
		RPID:                  rpID,
		RPDisplayName:         s.Issuer(),
		RPOrigins:             origins,
		AttestationPreference: protocol.PreferNoAttestation,
		AuthenticatorSelection: protocol.AuthenticatorSelection{
			ResidentKey:      protocol.ResidentKeyRequirementDiscouraged,
			UserVerification: protocol.VerificationPreferred,
		},
		Timeouts: webauthn.TimeoutsConfig{Login: timeout, Registration: timeout},
	})
	if err != nil {
		return nil, fmt.Errorf("security.mfa: invalid webauthn site: %w", err)
	}
	return &passkeyEngine{w: w}, nil
}

// errPasskeyUnconfigured 没有配置 WebAuthn 站点时调用了仪式方法（biz 先看 Available，正常走不到）。
var errPasskeyUnconfigured = errors.New("webauthn is not configured")

// Available implements biz.PasskeyEngine.
func (e *passkeyEngine) Available() bool { return e != nil && e.w != nil }

// passkeyAccount 把 biz 的用户与通行密钥适配成库的 webauthn.User。
type passkeyAccount struct {
	handle      []byte
	name        string
	displayName string
	credentials []webauthn.Credential
}

func (a *passkeyAccount) WebAuthnID() []byte                         { return a.handle }
func (a *passkeyAccount) WebAuthnName() string                       { return a.name }
func (a *passkeyAccount) WebAuthnDisplayName() string                { return a.displayName }
func (a *passkeyAccount) WebAuthnCredentials() []webauthn.Credential { return a.credentials }

// account 组装仪式里的用户：user handle 取用户 ID 的 16 个原始字节（不透明、不含个人信息、对同一账号恒定）。
func (e *passkeyEngine) account(user biz.PasskeyUser, passkeys []*biz.Passkey) (*passkeyAccount, error) {
	if !e.Available() {
		return nil, errPasskeyUnconfigured
	}
	id, err := uuid.Parse(user.ID)
	if err != nil {
		return nil, fmt.Errorf("passkey user id %q is not a uuid", user.ID)
	}
	a := &passkeyAccount{handle: id[:], name: user.Name, displayName: user.DisplayName, credentials: make([]webauthn.Credential, 0, len(passkeys))}
	for _, p := range passkeys {
		var c webauthn.Credential
		if err := json.Unmarshal(p.Data, &c); err != nil {
			return nil, fmt.Errorf("decode passkey %s: %w", p.ID, err)
		}
		a.credentials = append(a.credentials, c)
	}
	return a, nil
}

// decodePasskeySession 还原两步之间的仪式状态。解码到全新的值上（库的要求：复用会残留上一次的扩展状态）。
func decodePasskeySession(raw []byte) (webauthn.SessionData, error) {
	var session webauthn.SessionData
	if err := json.Unmarshal(raw, &session); err != nil {
		return webauthn.SessionData{}, fmt.Errorf("decode passkey session: %w", err)
	}
	return session, nil
}

// BeginRegistration implements biz.PasskeyEngine.
func (e *passkeyEngine) BeginRegistration(user biz.PasskeyUser, existing []*biz.Passkey) (options, session []byte, err error) {
	account, err := e.account(user, existing)
	if err != nil {
		return nil, nil, err
	}
	creation, data, err := e.w.BeginRegistration(account,
		webauthn.WithExclusions(webauthn.Credentials(account.credentials).CredentialDescriptors()))
	if err != nil {
		return nil, nil, err
	}
	return marshalPasskeyCeremony(creation, data)
}

// FinishRegistration implements biz.PasskeyEngine.
func (e *passkeyEngine) FinishRegistration(user biz.PasskeyUser, existing []*biz.Passkey, session, response []byte) (credentialID, data []byte, err error) {
	account, err := e.account(user, existing)
	if err != nil {
		return nil, nil, err
	}
	state, err := decodePasskeySession(session)
	if err != nil {
		return nil, nil, err
	}
	parsed, err := protocol.ParseCredentialCreationResponseBytes(response)
	if err != nil {
		return nil, nil, passkeyError(err)
	}
	credential, err := e.w.CreateCredential(account, state, parsed)
	if err != nil {
		return nil, nil, passkeyError(err)
	}
	data, err = json.Marshal(credential)
	if err != nil {
		return nil, nil, fmt.Errorf("encode passkey credential: %w", err)
	}
	return credential.ID, data, nil
}

// BeginAssertion implements biz.PasskeyEngine.
func (e *passkeyEngine) BeginAssertion(user biz.PasskeyUser, passkeys []*biz.Passkey) (options, session []byte, err error) {
	account, err := e.account(user, passkeys)
	if err != nil {
		return nil, nil, err
	}
	assertion, data, err := e.w.BeginLogin(account)
	if err != nil {
		return nil, nil, err
	}
	return marshalPasskeyCeremony(assertion, data)
}

// FinishAssertion implements biz.PasskeyEngine。签名计数没有前进（库置 CloneWarning）按失败处理：同一把私钥可能
// 存在两份在并行使用，放行等于把克隆出来的那一份也当作有效。计数恒为 0 的验证器（多数平台通行密钥）不受影响。
func (e *passkeyEngine) FinishAssertion(user biz.PasskeyUser, passkeys []*biz.Passkey, session, response []byte) (passkeyID string, data []byte, err error) {
	account, err := e.account(user, passkeys)
	if err != nil {
		return "", nil, err
	}
	state, err := decodePasskeySession(session)
	if err != nil {
		return "", nil, err
	}
	parsed, err := protocol.ParseCredentialRequestResponseBytes(response)
	if err != nil {
		return "", nil, passkeyError(err)
	}
	credential, err := e.w.ValidateLogin(account, state, parsed)
	if err != nil {
		return "", nil, passkeyError(err)
	}
	if credential.Authenticator.CloneWarning {
		return "", nil, errors.New("passkey signature counter did not advance: the credential may have been cloned")
	}
	for _, p := range passkeys {
		if bytes.Equal(p.CredentialID, credential.ID) {
			data, err = json.Marshal(credential)
			if err != nil {
				return "", nil, fmt.Errorf("encode passkey credential: %w", err)
			}
			return p.ID, data, nil
		}
	}
	return "", nil, errors.New("asserted credential is not one of the user's passkeys")
}

// marshalPasskeyCeremony 把下发给浏览器的选项与服务端的仪式状态各编码成 JSON。
func marshalPasskeyCeremony(options any, session *webauthn.SessionData) (optionsJSON, sessionJSON []byte, err error) {
	optionsJSON, err = json.Marshal(options)
	if err != nil {
		return nil, nil, fmt.Errorf("encode passkey options: %w", err)
	}
	sessionJSON, err = json.Marshal(session)
	if err != nil {
		return nil, nil, fmt.Errorf("encode passkey session: %w", err)
	}
	return optionsJSON, sessionJSON, nil
}

// passkeyError 展开库的协议错误：它的 Error() 只有笼统的一句，具体原因在 DevInfo 里（只进服务端日志，不对外）。
func passkeyError(err error) error {
	var perr *protocol.Error
	if errors.As(err, &perr) && perr.DevInfo != "" {
		return fmt.Errorf("%w (%s)", err, perr.DevInfo)
	}
	return err
}
