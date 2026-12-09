package service

import (
	"strings"
	"testing"
	"time"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"

	"google.golang.org/protobuf/encoding/protojson"
)

// 代码源的响应里只有「是否已保存」的标记：令牌、webhook 密钥、OAuth 应用密钥都不回传；回调地址取自站点地址。
func TestScmSourceResponseHasNoSecrets(t *testing.T) {
	svc := NewScmSourceService(biz.NewIntegrationUsecase(biz.IntegrationDeps{Site: "https://reborn.example.com"}))
	out := svc.toProto(&biz.ScmSource{
		ID: "s1", Name: "GitLab", Kind: 1, BaseURL: "https://gitlab.example.com", HasToken: true,
		OAuthClientID: "app-id", HasOAuthSecret: true, CreateTime: time.Unix(0, 0), UpdateTime: time.Unix(0, 0),
	})
	if out.GetSpec().OauthClientSecret != nil || out.GetSpec().Token != nil || out.GetSpec().WebhookSecret != nil {
		t.Fatalf("write-only secrets must stay unset in responses: %+v", out.GetSpec())
	}
	if !out.GetHasOauthSecret() || out.GetSpec().GetOauthClientId() != "app-id" {
		t.Errorf("response = %+v, want the client id and the has-secret flag", out)
	}
	if got := out.GetIdentityCallbackUrl(); got != "https://reborn.example.com/account/settings" {
		t.Errorf("identity callback url = %q", got)
	}
	raw, err := protojson.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"oauthClientSecret", "webhookSecret", `"token"`} {
		if strings.Contains(string(raw), field) {
			t.Errorf("response JSON carries %s: %s", field, raw)
		}
	}
	// 请求里的应用密钥原样进入用例（由用例加密），不传 = 保留原值。
	secret := "s3cret"
	in := toScmInput(&v1.CicdScmSourceSpec{OauthClientId: "app-id", OauthClientSecret: &secret})
	if in.OAuthClientID != "app-id" || in.OAuthClientSecret == nil || *in.OAuthClientSecret != "s3cret" {
		t.Errorf("input = %+v", in)
	}
	if toScmInput(&v1.CicdScmSourceSpec{OauthClientId: "app-id"}).OAuthClientSecret != nil {
		t.Error("an absent secret must stay nil (keep the stored one)")
	}
}
