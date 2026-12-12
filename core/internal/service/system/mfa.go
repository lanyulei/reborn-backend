package service

import (
	"context"
	"errors"

	"github.com/lanyulei/reborn/backend/kit/throttle"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
)

// mfaInvalidTokensPerMinute 一个来源一分钟内允许出示无效登录票据的次数（票据是 256 位随机数，猜不中；这里只挡
// 探测脚本，纯内存、单实例口径，与刷新令牌的限量同一量级）。验证码猜测的限量在 biz 层按用户计（共享存储）。
const mfaInvalidTokensPerMinute = 20

// MfaService 实现 api/system/v1 生成的 MfaServiceHTTPServer。
type MfaService struct {
	uc *biz.MfaUsecase
	// invalid 登录第二步出示无效票据的来源窗口。
	invalid *throttle.Window
}

// NewMfaService new a MfaService.
func NewMfaService(uc *biz.MfaUsecase) *MfaService {
	return &MfaService{uc: uc, invalid: throttle.NewWindow(throttle.WindowOptions{MaxFailures: mfaInvalidTokensPerMinute})}
}

// guard 登录第二步的入口限量：先过来源窗口，再把「票据无效」记为该来源的一次失败。
func (s *MfaService) guard(ctx context.Context, call func(ip string) error) error {
	ip := clientIP(ctx)
	if !s.invalid.Allow(ip) {
		return biz.ErrLoginThrottled
	}
	err := call(ip)
	if errors.Is(err, biz.ErrMfaChallengeInvalid) {
		s.invalid.Fail(ip)
	}
	return err
}

// StartMfaLoginPasskey implements proto MfaService/StartMfaLoginPasskey.
func (s *MfaService) StartMfaLoginPasskey(ctx context.Context, req *v1.StartMfaLoginPasskeyRequest) (*v1.StartMfaLoginPasskeyResponse, error) {
	var options []byte
	if err := s.guard(ctx, func(string) (err error) {
		options, err = s.uc.StartLoginPasskey(ctx, req.GetMfaToken())
		return err
	}); err != nil {
		return nil, err
	}
	return &v1.StartMfaLoginPasskeyResponse{Options: string(options)}, nil
}

// CompleteMfaLogin implements proto MfaService/CompleteMfaLogin。
func (s *MfaService) CompleteMfaLogin(ctx context.Context, req *v1.CompleteMfaLoginRequest) (*v1.CompleteMfaLoginResponse, error) {
	var (
		user *biz.User
		pair *biz.TokenPair
		left int
	)
	if err := s.guard(ctx, func(ip string) (err error) {
		user, pair, left, err = s.uc.CompleteLogin(ctx, req.GetMfaToken(), req.GetCode(), req.GetCredential(), ip, userAgent(ctx))
		return err
	}); err != nil {
		return nil, err
	}
	return &v1.CompleteMfaLoginResponse{
		AccessToken: pair.AccessToken, ExpiresIn: pair.ExpiresIn, RefreshToken: pair.RefreshToken, User: toProtoUser(user),
		PasswordChangeRequired: user.PasswordChangeRequired,
		RecoveryCodesLeft:      int32(left), //nolint:gosec // G115：至多 10
	}, nil
}

func toProtoPasskey(p *biz.Passkey) *v1.Passkey {
	out := &v1.Passkey{Id: p.ID, Name: p.Name, CreateTime: timestamppb.New(p.CreateTime)}
	if p.LastUsedTime != nil {
		out.LastUsedTime = timestamppb.New(*p.LastUsedTime)
	}
	return out
}

// GetMyMfa implements proto MfaService/GetMyMfa.
func (s *MfaService) GetMyMfa(ctx context.Context, _ *v1.GetMyMfaRequest) (*v1.GetMyMfaResponse, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	st, err := s.uc.Status(ctx, userID)
	if err != nil {
		return nil, err
	}
	resp := &v1.GetMyMfaResponse{
		Enabled:           st.Summary.Enabled(),
		TotpEnabled:       st.Summary.TotpTime != nil,
		Passkeys:          make([]*v1.Passkey, 0, len(st.Passkeys)),
		RecoveryCodesLeft: int32(st.Summary.RecoveryLeft), //nolint:gosec // G115：至多 10
		Required:          st.Required,
		TotpAvailable:     st.TotpAvailable,
		PasskeyAvailable:  st.PasskeyAvailable,
	}
	if st.Summary.TotpTime != nil {
		resp.TotpTime = timestamppb.New(*st.Summary.TotpTime)
	}
	for _, p := range st.Passkeys {
		resp.Passkeys = append(resp.Passkeys, toProtoPasskey(p))
	}
	return resp, nil
}

// StartMfaVerification implements proto MfaService/StartMfaVerification.
func (s *MfaService) StartMfaVerification(ctx context.Context, _ *v1.StartMfaVerificationRequest) (*v1.StartMfaVerificationResponse, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	challenge, options, err := s.uc.StartVerification(ctx, userID)
	if err != nil {
		return nil, err
	}
	return &v1.StartMfaVerificationResponse{Challenge: challenge, Options: string(options)}, nil
}

// VerifyMyMfa implements proto MfaService/VerifyMyMfa.
func (s *MfaService) VerifyMyMfa(ctx context.Context, req *v1.VerifyMyMfaRequest) (*v1.VerifyMyMfaResponse, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	ticket, ttl, err := s.uc.Verify(ctx, userID, req.GetCode(), req.GetChallenge(), req.GetCredential())
	if err != nil {
		return nil, err
	}
	return &v1.VerifyMyMfaResponse{Ticket: ticket, ExpiresIn: int64(ttl.Seconds())}, nil
}

// StartTotpEnrollment implements proto MfaService/StartTotpEnrollment.
func (s *MfaService) StartTotpEnrollment(ctx context.Context, req *v1.StartTotpEnrollmentRequest) (*v1.StartTotpEnrollmentResponse, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	secret, uri, err := s.uc.StartTotp(ctx, userID, req.GetTicket())
	if err != nil {
		return nil, err
	}
	return &v1.StartTotpEnrollmentResponse{Secret: secret, Uri: uri}, nil
}

// ConfirmTotpEnrollment implements proto MfaService/ConfirmTotpEnrollment.
func (s *MfaService) ConfirmTotpEnrollment(ctx context.Context, req *v1.ConfirmTotpEnrollmentRequest) (*v1.ConfirmTotpEnrollmentResponse, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	codes, err := s.uc.ConfirmTotp(ctx, userID, req.GetCode())
	if err != nil {
		return nil, err
	}
	return &v1.ConfirmTotpEnrollmentResponse{RecoveryCodes: codes}, nil
}

// RemoveTotp implements proto MfaService/RemoveTotp.
func (s *MfaService) RemoveTotp(ctx context.Context, req *v1.RemoveTotpRequest) (*v1.RemoveTotpResponse, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.RemoveTotp(ctx, userID, req.GetTicket()); err != nil {
		return nil, err
	}
	return &v1.RemoveTotpResponse{}, nil
}

// StartPasskeyRegistration implements proto MfaService/StartPasskeyRegistration.
func (s *MfaService) StartPasskeyRegistration(ctx context.Context, req *v1.StartPasskeyRegistrationRequest) (*v1.StartPasskeyRegistrationResponse, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	challenge, options, err := s.uc.StartPasskey(ctx, userID, req.GetTicket())
	if err != nil {
		return nil, err
	}
	return &v1.StartPasskeyRegistrationResponse{Challenge: challenge, Options: string(options)}, nil
}

// ConfirmPasskeyRegistration implements proto MfaService/ConfirmPasskeyRegistration.
func (s *MfaService) ConfirmPasskeyRegistration(ctx context.Context, req *v1.ConfirmPasskeyRegistrationRequest) (*v1.ConfirmPasskeyRegistrationResponse, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	passkey, codes, err := s.uc.ConfirmPasskey(ctx, userID, req.GetChallenge(), req.GetCredential(), req.GetName())
	if err != nil {
		return nil, err
	}
	return &v1.ConfirmPasskeyRegistrationResponse{Passkey: toProtoPasskey(passkey), RecoveryCodes: codes}, nil
}

// RemovePasskey implements proto MfaService/RemovePasskey.
func (s *MfaService) RemovePasskey(ctx context.Context, req *v1.RemovePasskeyRequest) (*v1.RemovePasskeyResponse, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.RemovePasskey(ctx, userID, req.GetId(), req.GetTicket()); err != nil {
		return nil, err
	}
	return &v1.RemovePasskeyResponse{}, nil
}

// RegenerateRecoveryCodes implements proto MfaService/RegenerateRecoveryCodes.
func (s *MfaService) RegenerateRecoveryCodes(ctx context.Context, req *v1.RegenerateRecoveryCodesRequest) (*v1.RegenerateRecoveryCodesResponse, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	codes, err := s.uc.RegenerateRecoveryCodes(ctx, userID, req.GetTicket())
	if err != nil {
		return nil, err
	}
	return &v1.RegenerateRecoveryCodesResponse{RecoveryCodes: codes}, nil
}
