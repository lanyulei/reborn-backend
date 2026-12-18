package data

import (
	"context"
	"errors"
	"fmt"

	"github.com/lanyulei/reborn/backend/provision/internal/biz"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.OptionsRepo = (*optionsRepo)(nil)
	_ biz.VerifyRepo  = (*optionsRepo)(nil)
)

// optionsRepo 引擎内部接口要读的云账号凭据（实时候选项、连通性检查）。
type optionsRepo struct {
	data *Data
}

// NewOptionsRepo new an optionsRepo。
func NewOptionsRepo(data *Data) *optionsRepo { return &optionsRepo{data: data} }

// ReadCredential implements biz.OptionsRepo：云账号的厂商（STSAliyun / STSTencent）与只读凭据密文。
func (r *optionsRepo) ReadCredential(ctx context.Context, accountID string) (string, []byte, error) {
	var provider string
	var sealed []byte
	err := r.data.Pool.QueryRow(ctx,
		`SELECT provider, read_env FROM provision_account WHERE id = $1 AND delete_time IS NULL`, accountID,
	).Scan(&provider, &sealed)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil, biz.ErrNotFound
	}
	if err != nil {
		return "", nil, fmt.Errorf("read cloud account credential: %w", err)
	}
	return provider, sealed, nil
}

// Credentials implements biz.VerifyRepo：云账号的 provider 标识、两组凭据密文与临时凭据签发配置。
func (r *optionsRepo) Credentials(ctx context.Context, accountID string) (biz.AccountCredentials, error) {
	var c biz.AccountCredentials
	err := r.data.Pool.QueryRow(ctx,
		`SELECT provider, read_env, write_env, write_sts FROM provision_account WHERE id = $1 AND delete_time IS NULL`, accountID,
	).Scan(&c.Provider, &c.ReadEnv, &c.WriteEnv, &c.WriteSTS)
	if errors.Is(err, pgx.ErrNoRows) {
		return biz.AccountCredentials{}, biz.ErrNotFound
	}
	if err != nil {
		return biz.AccountCredentials{}, fmt.Errorf("read cloud account credentials: %w", err)
	}
	return c, nil
}
