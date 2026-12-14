package service

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	v1 "github.com/lanyulei/reborn/backend/core/api/telemetry/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	"github.com/lanyulei/reborn/backend/kit/netguard"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func mustJSON(t *testing.T, msg proto.Message) []byte {
	t.Helper()
	raw, err := protojson.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

const (
	secretPlain = "super-secret-token-9f8e7d"
	headerPlain = "api-key-value-1a2b3c"
)

// secretDatasources 数据源仓储桩：记下写入的凭据密文，读出时按领域模型的口径（没有凭据）返回。
type secretDatasources struct {
	biz.DatasourceRepo
	saved   *biz.Datasource
	secrets biz.DatasourceSecrets
}

func (r *secretDatasources) Create(_ context.Context, ds *biz.Datasource, secrets biz.DatasourceSecrets, _ string) error {
	cp := *ds
	cp.HasSecret = len(secrets.Secret) > 0
	r.saved, r.secrets = &cp, secrets
	return nil
}

func (r *secretDatasources) Get(context.Context, string) (*biz.Datasource, error) {
	cp := *r.saved
	return &cp, nil
}

func (r *secretDatasources) List(context.Context, biz.DatasourceFilter, int64, int64) ([]*biz.Datasource, int64, error) {
	cp := *r.saved
	return []*biz.Datasource{&cp}, 1, nil
}

func (r *secretDatasources) ListNames(context.Context, int32) ([]*biz.DatasourceName, error) {
	return []*biz.DatasourceName{{ID: r.saved.ID, Name: r.saved.Name, Signal: r.saved.Signal, Kind: r.saved.Kind, Enabled: r.saved.Enabled}}, nil
}

type secretSealer struct{}

func (secretSealer) Seal(plain string) ([]byte, error) { return []byte("sealed:" + plain), nil }

type secretRoles struct{}

func (secretRoles) EnabledRoleIDs(context.Context, string) (bool, []string, error) {
	return true, nil, nil
}

type secretK8s struct{}

func (secretK8s) K8sScopes(context.Context, string) ([]biz.K8sClusterScope, error) { return nil, nil }

// 不变量：数据源的任何响应（新建 / 详情 / 列表 / 名称清单）都不含 connection.secret；请求头只有键名，值恒为掩码。
// 凭据只在请求方向出现，经加密后落库。
func TestDatasourceResponsesNeverCarrySecrets(t *testing.T) {
	t.Parallel()
	repo := &secretDatasources{}
	scopes := biz.NewScopeCalculator(biz.ScopeDeps{Roles: secretRoles{}, Rules: &svcScopeRules{}, K8s: secretK8s{}})
	svc := NewDatasourceService(biz.NewDatasourceUsecase(biz.DatasourceDeps{
		Repo: repo, Sealer: secretSealer{}, Dir: svcDir{}, Scopes: scopes, Outbound: netguard.Strict(),
	}))
	secret := secretPlain
	spec := &v1.TelemetryDatasourceSpec{
		Name: "es", Kind: tc.KindElasticsearch, Enabled: true,
		Connection: &v1.TelemetryConnection{
			Url: "https://es.example.com:9200", AuthType: tc.AuthBasic, Username: "elastic", Secret: &secret,
			Headers: map[string]string{"X-Api-Key": headerPlain},
		},
		Mapping: &v1.TelemetryMapping{Time: "@timestamp", Message: "message"},
		Es:      &v1.TelemetryEsSpec{Index: "logs-*"},
	}
	created, err := svc.CreateTelemetryDatasource(svcCtx(), &v1.CreateTelemetryDatasourceRequest{Spec: spec})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	// 凭据确实到了仓储（加密后），所以响应里没有不是因为没传。
	if string(repo.secrets.Secret) != "sealed:"+secretPlain || len(repo.secrets.HeadersSecret) == 0 {
		t.Fatalf("credentials were not sealed into the repo: %+v", repo.secrets)
	}

	id := created.GetDatasource().GetId()
	detail, err := svc.GetTelemetryDatasource(svcCtx(), &v1.GetTelemetryDatasourceRequest{Id: id})
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	list, err := svc.ListTelemetryDatasources(svcCtx(), &v1.ListTelemetryDatasourcesRequest{Page: 1, PageSize: 20})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	names, err := svc.ListTelemetryDatasourceNames(svcCtx(), &v1.ListTelemetryDatasourceNamesRequest{})
	if err != nil {
		t.Fatalf("names: %v", err)
	}
	for name, ds := range map[string]*v1.TelemetryDatasource{"create": created.GetDatasource(), "get": detail.GetDatasource(), "list": list.GetItems()[0]} {
		conn := ds.GetSpec().GetConnection()
		if conn.Secret != nil {
			t.Errorf("%s: connection.secret is set", name)
		}
		if !ds.GetHasSecret() {
			t.Errorf("%s: has_secret must report the saved credential", name)
		}
		if got := conn.GetHeaders(); len(got) != 1 || got["X-Api-Key"] != biz.HeaderMask {
			t.Errorf("%s: headers = %v, want only the mask", name, got)
		}
	}
	// 序列化后的响应里不出现任何明文或密文。
	for name, raw := range map[string][]byte{"create": mustJSON(t, created), "get": mustJSON(t, detail), "list": mustJSON(t, list), "names": mustJSON(t, names)} {
		for _, needle := range []string{secretPlain, headerPlain, "sealed:"} {
			if strings.Contains(string(raw), needle) {
				t.Errorf("%s response leaks %q: %s", name, needle, raw)
			}
		}
	}
	// 名称清单只有五个字段。
	var items struct {
		Items []map[string]any `json:"items"`
	}
	if err := json.Unmarshal(mustJSON(t, names), &items); err != nil || len(items.Items) != 1 {
		t.Fatalf("names: %v %v", items, err)
	}
	for key := range items.Items[0] {
		switch key {
		case "id", "name", "signal", "kind", "enabled":
		default:
			t.Errorf("names: unexpected field %q", key)
		}
	}
}
