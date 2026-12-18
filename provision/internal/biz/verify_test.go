package biz_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
	"github.com/lanyulei/reborn/backend/provision/internal/biztest"
)

// 假密钥：不是任何云上的真实密钥（长度够得上打码的下限）。
const (
	verifyReadKey     = "read-key-id-000000"
	verifyReadSecret  = "read-secret-00000000"
	verifyWriteKey    = "write-key-id-00000"
	verifyWriteSecret = "write-secret-0000000"
)

type verifyRepo struct {
	creds biz.AccountCredentials
	err   error
}

func (r verifyRepo) Credentials(context.Context, string) (biz.AccountCredentials, error) {
	return r.creds, r.err
}

// verifyCloud 记下每次查询，按密钥 ID 给出预设的结果。
type verifyCloud struct {
	seen    []biz.IdentityQuery
	failFor map[string]error
}

func (c *verifyCloud) CallerIdentity(_ context.Context, q biz.IdentityQuery) (biz.CallerIdentity, error) {
	c.seen = append(c.seen, q)
	if err := c.failFor[q.KeyID]; err != nil {
		return biz.CallerIdentity{}, err
	}
	return biz.CallerIdentity{AccountID: "1234567890123456", Principal: "acs:ram::1234567890123456:user/" + q.KeyID}, nil
}

func sealEnv(t *testing.T, cipher biz.Cipher, env map[string]string) []byte {
	t.Helper()
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := cipher.Seal(string(raw))
	if err != nil {
		t.Fatal(err)
	}
	return sealed
}

func verifyAccount(t *testing.T, cipher biz.Cipher, provider string) biz.AccountCredentials {
	t.Helper()
	return biz.AccountCredentials{
		Provider: provider,
		ReadEnv:  sealEnv(t, cipher, map[string]string{"ALICLOUD_ACCESS_KEY": verifyReadKey, "ALICLOUD_SECRET_KEY": verifyReadSecret}),
		WriteEnv: sealEnv(t, cipher, map[string]string{"ALICLOUD_ACCESS_KEY": verifyWriteKey, "ALICLOUD_SECRET_KEY": verifyWriteSecret}),
	}
}

func newVerify(repo biz.VerifyRepo, cipher biz.Cipher, cloud biz.CloudIdentity) *biz.VerifyUsecase {
	return biz.NewVerifyUsecase(repo, cipher, cloud, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

// 两组凭据各查一次，各自给出结论：云认的返回身份，云拒绝的是 failed，问不到的是 unknown；说明里不带密钥。
func TestVerifyChecksBothCredentials(t *testing.T) {
	cipher := biztest.NewCipher()
	cloud := &verifyCloud{failFor: map[string]error{
		verifyWriteKey: fmt.Errorf("%w: HTTP 404 InvalidAccessKeyId.NotFound: key %s secret %s", biz.ErrCredentialRejected, verifyWriteKey, verifyWriteSecret),
	}}
	resp, err := newVerify(verifyRepo{creds: verifyAccount(t, cipher, "alicloud")}, cipher, cloud).Verify(context.Background(), "acc")
	if err != nil {
		t.Fatal(err)
	}
	if resp.Read.Status != provisioncontract.VerifyOK || resp.Read.AccountID != "1234567890123456" || !strings.HasSuffix(resp.Read.Principal, verifyReadKey) {
		t.Errorf("read = %+v", resp.Read)
	}
	if resp.Write.Status != provisioncontract.VerifyFailed || !strings.Contains(resp.Write.Message, "InvalidAccessKeyId.NotFound") {
		t.Errorf("write = %+v", resp.Write)
	}
	if strings.Contains(resp.Write.Message, verifyWriteKey) || strings.Contains(resp.Write.Message, verifyWriteSecret) {
		t.Errorf("write message leaks the credential: %q", resp.Write.Message)
	}
	if len(cloud.seen) != 2 || cloud.seen[0].Kind != provisioncontract.STSAliyun || cloud.seen[0].Secret != verifyReadSecret ||
		cloud.seen[1].KeyID != verifyWriteKey {
		t.Errorf("queries = %+v", cloud.seen)
	}

	cloud = &verifyCloud{failFor: map[string]error{verifyReadKey: errors.New("sts request failed: timeout")}}
	resp, err = newVerify(verifyRepo{creds: verifyAccount(t, cipher, "aliyun")}, cipher, cloud).Verify(context.Background(), "acc")
	if err != nil || resp.Read.Status != provisioncontract.VerifyUnknown || resp.Write.Status != provisioncontract.VerifyOK {
		t.Errorf("transient failure: %+v, %v", resp, err)
	}
}

// 不支持的厂商、缺那一对访问密钥变量的凭据：不去问云，结论是 unsupported。解不开的密文是 unknown。
func TestVerifyUnsupportedAndUndecodable(t *testing.T) {
	cipher := biztest.NewCipher()
	cloud := &verifyCloud{}
	resp, err := newVerify(verifyRepo{creds: verifyAccount(t, cipher, "aws")}, cipher, cloud).Verify(context.Background(), "acc")
	if err != nil || resp.Read.Status != provisioncontract.VerifyUnsupported || resp.Write.Status != provisioncontract.VerifyUnsupported {
		t.Errorf("unsupported vendor: %+v, %v", resp, err)
	}

	creds := verifyAccount(t, cipher, "alicloud")
	creds.ReadEnv = sealEnv(t, cipher, map[string]string{"ALICLOUD_REGION": "cn-hangzhou"})
	creds.WriteEnv = []byte("not a ciphertext")
	resp, err = newVerify(verifyRepo{creds: creds}, cipher, cloud).Verify(context.Background(), "acc")
	if err != nil || resp.Read.Status != provisioncontract.VerifyUnsupported || resp.Write.Status != provisioncontract.VerifyUnknown {
		t.Errorf("missing key pair / bad ciphertext: %+v, %v", resp, err)
	}
	if len(cloud.seen) != 0 {
		t.Errorf("the cloud must not be queried, got %+v", cloud.seen)
	}
}

// 腾讯云：地域取签发配置里登记的，没有就用缺省；凭据里带会话令牌时一并带上。账号不存在原样返回 ErrNotFound。
func TestVerifyTencentRegionAndNotFound(t *testing.T) {
	cipher := biztest.NewCipher()
	env := map[string]string{"TENCENTCLOUD_SECRET_ID": verifyReadKey, "TENCENTCLOUD_SECRET_KEY": verifyReadSecret, "TENCENTCLOUD_SECURITY_TOKEN": "session-token-0000"}
	creds := biz.AccountCredentials{
		Provider: "tencentcloud", ReadEnv: sealEnv(t, cipher, env), WriteEnv: sealEnv(t, cipher, env),
		WriteSTS: []byte(`{"kind":"tencent","role_arn":"qcs::cam::uin/100000000001:roleName/reborn","max_duration_seconds":3600,"region":"ap-shanghai"}`),
	}
	cloud := &verifyCloud{}
	if _, err := newVerify(verifyRepo{creds: creds}, cipher, cloud).Verify(context.Background(), "acc"); err != nil {
		t.Fatal(err)
	}
	if len(cloud.seen) != 2 || cloud.seen[0].Region != "ap-shanghai" || cloud.seen[0].Token != "session-token-0000" || cloud.seen[0].Kind != provisioncontract.STSTencent {
		t.Errorf("queries = %+v", cloud.seen)
	}
	creds.WriteSTS = nil
	cloud = &verifyCloud{}
	if _, err := newVerify(verifyRepo{creds: creds}, cipher, cloud).Verify(context.Background(), "acc"); err != nil || cloud.seen[0].Region == "" {
		t.Errorf("default region: %+v, %v", cloud.seen, err)
	}
	if _, err := newVerify(verifyRepo{err: biz.ErrNotFound}, cipher, cloud).Verify(context.Background(), "acc"); !errors.Is(err, biz.ErrNotFound) {
		t.Errorf("missing account: %v", err)
	}
}
