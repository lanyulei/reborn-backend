package biz

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/netguard"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

func mgmtSecret(s string) *string { return &s }

// mgmtESInput 一份合法的 Elasticsearch 数据源输入。
func mgmtESInput(mutate func(*DatasourceInput)) DatasourceInput {
	in := DatasourceInput{
		Name: " es-prod ", Kind: tc.KindElasticsearch, Enabled: true,
		Spec: tc.DatasourceSpec{
			Connection: tc.Connection{URL: "https://es.example.com:9200", AuthType: tc.AuthBasic, Username: "elastic"},
			Mapping:    tc.Mapping{Time: "@timestamp", Message: "message", Namespace: "kubernetes.namespace", Cluster: "cluster"},
			ES:         &tc.ESSpec{Index: "logs-*"},
			Loki:       &tc.LokiSpec{Parser: "json"}, // 与 kind 无关的段应被清掉
		},
		Secret:  mgmtSecret("pw"),
		Headers: map[string]string{"X-Api-Key": "k1"},
	}
	if mutate != nil {
		mutate(&in)
	}
	return in
}

func TestNormalizeDatasource(t *testing.T) {
	t.Parallel()
	in := mgmtESInput(nil)
	signal, err := normalizeDatasource(&in, true, netguard.Strict())
	if err != nil {
		t.Fatalf("valid input rejected: %v", err)
	}
	if signal != tc.SignalLog || in.Name != "es-prod" || in.Spec.Loki != nil || in.Spec.ES.Flavor != tc.ESFlavorElasticsearch {
		t.Fatalf("not normalized: signal=%d name=%q spec=%+v", signal, in.Name, in.Spec)
	}
	if l := in.Spec.Limits; l.MaxRangeHours != 168 || l.PageSize != 100 || l.MaxRows != 10000 || l.Concurrency != 10 {
		t.Fatalf("limits defaults not filled: %+v", l)
	}
	if in.Spec.Connection.TimeoutMs != tc.DefaultTimeoutMs || len(in.Spec.Connection.HeaderNames) != 1 {
		t.Fatalf("connection not normalized: %+v", in.Spec.Connection)
	}

	cases := []struct {
		name      string
		mutate    func(*DatasourceInput)
		hasSecret bool
		want      error
	}{
		{"unknown kind", func(in *DatasourceInput) { in.Kind = "splunk" }, true, ErrInvalidArgument},
		{"missing es section", func(in *DatasourceInput) { in.Spec.ES = nil }, true, ErrInvalidArgument},
		{"url with credentials", func(in *DatasourceInput) { in.Spec.Connection.URL = "https://u:p@es.example.com" }, true, ErrInvalidArgument},
		{"url with query", func(in *DatasourceInput) { in.Spec.Connection.URL = "https://es.example.com/?token=x" }, true, ErrInvalidArgument},
		{"not http", func(in *DatasourceInput) { in.Spec.Connection.URL = "file:///etc/passwd" }, true, ErrInvalidArgument},
		{"metadata address", func(in *DatasourceInput) { in.Spec.Connection.URL = "http://169.254.169.254/" }, true, ErrDatasourceAddressBlocked},
		{"loopback", func(in *DatasourceInput) { in.Spec.Connection.URL = "http://localhost:9200" }, true, ErrDatasourceAddressBlocked},
		{"basic without secret", nil, false, ErrSecretRequired},
		{"basic without username", func(in *DatasourceInput) { in.Spec.Connection.Username = "" }, true, ErrInvalidArgument},
		{"authorization header", func(in *DatasourceInput) { in.Headers = map[string]string{"authorization": "Bearer x"} }, true, ErrInvalidArgument},
		{"header value with newline", func(in *DatasourceInput) { in.Headers = map[string]string{"X-A": "a\r\nHost: evil"} }, true, ErrInvalidArgument},
		{"duplicate header ignoring case", func(in *DatasourceInput) { in.Headers = map[string]string{"X-A": "1", "x-a": "2"} }, true, ErrInvalidArgument},
		{"bad mapping field", func(in *DatasourceInput) { in.Spec.Mapping.Service = "a b" }, true, ErrInvalidArgument},
		{"duplicate mapping target", func(in *DatasourceInput) { in.Spec.Mapping.Service = "message" }, true, ErrInvalidArgument},
		{"es without time mapping", func(in *DatasourceInput) { in.Spec.Mapping.Time = "" }, true, ErrInvalidArgument},
		{"limits out of range", func(in *DatasourceInput) { in.Spec.Limits.PageSize = 501 }, true, ErrInvalidArgument},
		{"max rows below page", func(in *DatasourceInput) { in.Spec.Limits = tc.Limits{PageSize: 200, MaxRows: 100} }, true, ErrInvalidArgument},
		{"timeout too small", func(in *DatasourceInput) { in.Spec.Connection.TimeoutMs = 10 }, true, ErrInvalidArgument},
		{"k8s scope without namespace", func(in *DatasourceInput) { in.Spec.K8sScope, in.Spec.Mapping.Namespace = true, "" }, true, ErrInvalidArgument},
		{"k8s scope without cluster", func(in *DatasourceInput) { in.Spec.K8sScope, in.Spec.Mapping.Cluster = true, "" }, true, ErrInvalidArgument},
		{"bad k8s cluster", func(in *DatasourceInput) { in.Spec.K8sCluster = "a b" }, true, ErrInvalidArgument},
	}
	for _, c := range cases {
		in := mgmtESInput(c.mutate)
		if _, err := normalizeDatasource(&in, c.hasSecret, netguard.Strict()); !errors.Is(err, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, err, c.want)
		}
	}

	// k8s_cluster 省去 cluster 映射；认证方式为「无」时清掉用户名与凭据。
	in = mgmtESInput(func(in *DatasourceInput) {
		in.Spec.K8sScope, in.Spec.K8sCluster, in.Spec.Mapping.Cluster = true, "prod", ""
		in.Spec.Connection.AuthType = tc.AuthNone
	})
	if _, err := normalizeDatasource(&in, false, netguard.Strict()); err != nil || in.Secret != nil || in.Spec.Connection.Username != "" {
		t.Fatalf("k8s_cluster / auth none: err=%v secret=%v username=%q", err, in.Secret, in.Spec.Connection.Username)
	}

	// 外链型：没有连接可言，连接 / 映射 / 凭据一律清掉；模板不合法拒绝。
	link := DatasourceInput{
		Name: "kibana", Kind: tc.KindLink, Secret: mgmtSecret("x"),
		Spec: tc.DatasourceSpec{
			Connection: tc.Connection{URL: "http://ignored"}, K8sScope: true,
			Link: &tc.LinkSpec{LogURLTemplate: "https://kibana.example.com/app/discover?ns={ctx.namespace}&from={from}"},
		},
	}
	signal, err = normalizeDatasource(&link, false, netguard.Strict())
	if err != nil || signal != tc.SignalLink || link.Secret != nil || link.Spec.Connection.URL != "" || link.Spec.K8sScope {
		t.Fatalf("link: err=%v signal=%d %+v", err, signal, link)
	}
	link.Spec.Link.LogURLTemplate = "https://{ctx.host}/logs"
	if _, err := normalizeDatasource(&link, false, netguard.Strict()); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("placeholder in host must be rejected, got %v", err)
	}
}

// mgmtRepo 只实现编辑路径用到的方法；记录写入的凭据。
type mgmtRepo struct {
	DatasourceRepo
	saved      *Datasource
	secrets    DatasourceSecrets
	wrote      *DatasourceSecrets
	updated    bool
	secretRead int
}

func (r *mgmtRepo) Get(context.Context, string) (*Datasource, error) {
	cp := *r.saved
	return &cp, nil
}

func (r *mgmtRepo) Secrets(context.Context, string) (*DatasourceSecrets, error) {
	r.secretRead++
	cp := r.secrets
	return &cp, nil
}

func (r *mgmtRepo) Update(_ context.Context, _ *Datasource, secrets *DatasourceSecrets, _ string) error {
	r.updated, r.wrote = true, secrets
	return nil
}

func (r *mgmtRepo) Create(_ context.Context, ds *Datasource, secrets DatasourceSecrets, _ string) error {
	r.saved, r.wrote = ds, &secrets
	return nil
}

// 新建带后端的数据源要求调用者的数据范围不受限：在现有数据源上范围受限的人另建一个指向同一后端的数据源，
// 换个映射 / 索引 / 并入容器平台范围就能越过原范围。
func TestDatasourceCreateRequiresUnrestrictedScope(t *testing.T) {
	t.Parallel()
	run := func(admin bool, rules []*ScopeRule) error {
		repo := &mgmtRepo{saved: mgmtSaved(t)}
		scopes := NewScopeCalculator(ScopeDeps{
			Roles: &fakeRoles{admin: admin, ids: []string{"r1"}}, K8s: &fakeK8s{}, Rules: &fakeRules{rules: rules},
		})
		uc := NewDatasourceUsecase(DatasourceDeps{Repo: repo, Sealer: mgmtSealer{}, Dir: mgmtDir{}, Scopes: scopes, Outbound: netguard.Strict()})
		_, err := uc.Create(context.Background(), Caller{UserID: "u"}, mgmtESInput(func(in *DatasourceInput) { in.Spec.K8sScope = true }))
		return err
	}
	if err := run(false, []*ScopeRule{rule("", cond(tc.StdNamespace, "a"))}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("restricted user: err = %v, want ErrForbidden", err)
	}
	if err := run(false, nil); !errors.Is(err, ErrForbidden) {
		t.Fatalf("user without scope: err = %v, want ErrForbidden", err)
	}
	if err := run(false, []*ScopeRule{rule("")}); err != nil {
		t.Fatalf("unconditional rule on all datasources: %v", err)
	}
	if err := run(true, nil); err != nil {
		t.Fatalf("admin: %v", err)
	}
}

type mgmtSealer struct{}

func (mgmtSealer) Seal(plain string) ([]byte, error) { return []byte("sealed:" + plain), nil }

type mgmtDir struct{}

func (mgmtDir) UserNames(context.Context, []string) (map[string]string, error) {
	return map[string]string{}, nil
}

func (mgmtDir) RoleNames(context.Context, []string) (map[string]string, error) {
	return map[string]string{}, nil
}

// mgmtSealedHeaders 以 mgmtSealer 的口径造一份已保存的请求头密文。
func mgmtSealedHeaders(t *testing.T, plain map[string]string) []byte {
	t.Helper()
	sealed := tc.SealedHeaders{}
	for name, v := range plain {
		sealed[name] = []byte("sealed:" + v)
	}
	raw, err := tc.EncodeSealedHeaders(sealed)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// mgmtHeaders 解出写入的请求头密文（名 → 密文的字符串形式）。
func mgmtHeaders(t *testing.T, raw []byte) map[string]string {
	t.Helper()
	sealed, err := tc.DecodeSealedHeaders(raw)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for name, v := range sealed {
		out[name] = string(v)
	}
	return out
}

func mgmtSaved(t *testing.T) *Datasource {
	t.Helper()
	in := mgmtESInput(func(in *DatasourceInput) { in.Headers = map[string]string{"X-Api-Key": "k1", "X-Org": "o1"} })
	if _, err := normalizeDatasource(&in, true, netguard.Strict()); err != nil {
		t.Fatal(err)
	}
	return &Datasource{ID: "ds", Name: in.Name, Kind: in.Kind, Signal: tc.SignalLog, Spec: in.Spec, HasSecret: true, Version: 3}
}

// 编辑时凭据「不传 = 保留」：core 不解密，沿用的密文原样写回——密码 / 令牌整列，请求头逐个；换了地址、
// 换了认证方式都必须重新填写。
func TestDatasourceUpdateCredentials(t *testing.T) {
	t.Parallel()
	masked := map[string]string{"X-Api-Key": HeaderMask, "X-Org": HeaderMask}
	admin := true
	run := func(mutate func(*DatasourceInput), version int32) (*mgmtRepo, error) {
		repo := &mgmtRepo{saved: mgmtSaved(t), secrets: DatasourceSecrets{
			Secret: []byte("old-secret"), HeadersSecret: mgmtSealedHeaders(t, map[string]string{"X-Api-Key": "old-k", "X-Org": "old-o"}),
		}}
		scopes := NewScopeCalculator(ScopeDeps{
			Roles: &fakeRoles{admin: admin, ids: []string{"r1"}}, K8s: &fakeK8s{},
			Rules: &fakeRules{rules: []*ScopeRule{rule("", cond(tc.StdNamespace, "a"))}},
		})
		uc := NewDatasourceUsecase(DatasourceDeps{Repo: repo, Sealer: mgmtSealer{}, Dir: mgmtDir{}, Scopes: scopes, Outbound: netguard.Strict()})
		_, err := uc.Update(context.Background(), Caller{UserID: "u"}, "ds", mgmtESInput(mutate), version)
		return repo, err
	}
	wantHeaders := func(what string, repo *mgmtRepo, want map[string]string) {
		t.Helper()
		if repo.wrote == nil {
			t.Fatalf("%s: credentials were not written", what)
		}
		if got := mgmtHeaders(t, repo.wrote.HeadersSecret); !maps.Equal(got, want) {
			t.Fatalf("%s: headers = %v, want %v", what, got, want)
		}
	}

	// 都没传：两列都不动，也不去读密文。
	repo, err := run(func(in *DatasourceInput) { in.Secret, in.Headers = nil, masked }, 3)
	if err != nil || !repo.updated || repo.wrote != nil || repo.secretRead != 0 {
		t.Fatalf("keep both: err=%v wrote=%v reads=%d", err, repo.wrote, repo.secretRead)
	}
	// 只换密码：请求头的密文逐个原样写回。
	repo, err = run(func(in *DatasourceInput) { in.Secret, in.Headers = mgmtSecret("new"), masked }, 3)
	if err != nil || repo.wrote == nil || string(repo.wrote.Secret) != "sealed:new" {
		t.Fatalf("new secret, kept headers: err=%v wrote=%+v", err, repo.wrote)
	}
	wantHeaders("new secret", repo, map[string]string{"X-Api-Key": "sealed:old-k", "X-Org": "sealed:old-o"})
	// 请求头部分沿用：一个沿用、一个换值、一个新增；密码的密文原样写回。
	repo, err = run(func(in *DatasourceInput) {
		in.Secret, in.Headers = nil, map[string]string{"X-Api-Key": HeaderMask, "X-Org": "o2", "X-New": "n1"}
	}, 3)
	if err != nil || repo.wrote == nil || string(repo.wrote.Secret) != "old-secret" {
		t.Fatalf("partial headers: err=%v wrote=%+v", err, repo.wrote)
	}
	wantHeaders("partial headers", repo, map[string]string{"X-Api-Key": "sealed:old-k", "X-Org": "sealed:o2", "X-New": "sealed:n1"})
	// 删掉一个请求头、另一个沿用。
	repo, err = run(func(in *DatasourceInput) { in.Secret, in.Headers = nil, map[string]string{"X-Org": HeaderMask} }, 3)
	if err != nil {
		t.Fatal(err)
	}
	wantHeaders("removed header", repo, map[string]string{"X-Org": "sealed:old-o"})
	// 请求头全部换新：不沿用任何请求头，换地址也可以（密码同时重输）。
	repo, err = run(func(in *DatasourceInput) {
		in.Headers, in.Spec.Connection.URL = map[string]string{"X-Other": "v"}, "https://es2.example.com:9200"
	}, 3)
	if err != nil || string(repo.wrote.Secret) != "sealed:pw" {
		t.Fatalf("all new on a new address: err=%v wrote=%+v", err, repo.wrote)
	}
	wantHeaders("all new", repo, map[string]string{"X-Other": "sealed:v"})
	// 认证方式改为「无」：清除密码。
	repo, err = run(func(in *DatasourceInput) {
		in.Secret, in.Headers, in.Spec.Connection.AuthType = nil, masked, tc.AuthNone
	}, 3)
	if err != nil || repo.wrote == nil || repo.wrote.Secret != nil {
		t.Fatalf("auth none: err=%v wrote=%+v", err, repo.wrote)
	}
	wantHeaders("auth none", repo, map[string]string{"X-Api-Key": "sealed:old-k", "X-Org": "sealed:old-o"})

	refused := []struct {
		name   string
		mutate func(*DatasourceInput)
		want   error
	}{
		{"address changed while reusing the secret", func(in *DatasourceInput) {
			in.Secret, in.Headers, in.Spec.Connection.URL = nil, nil, "https://evil.example.com:9200"
		}, ErrSecretRequired},
		{"address changed while reusing one header", func(in *DatasourceInput) {
			in.Headers, in.Spec.Connection.URL = map[string]string{"X-Api-Key": HeaderMask, "X-Org": "new"}, "https://es.example.com:9201"
		}, ErrSecretRequired},
		{"certificate verification turned off while reusing the secret", func(in *DatasourceInput) {
			in.Secret, in.Headers, in.Spec.Connection.TLSSkipVerify = nil, nil, true
		}, ErrSecretRequired},
		{"auth type changed without a new secret", func(in *DatasourceInput) {
			in.Secret, in.Spec.Connection.AuthType = nil, tc.AuthBearer
		}, ErrSecretRequired},
		{"masked header that was never saved", func(in *DatasourceInput) { in.Headers = map[string]string{"X-New": HeaderMask} }, ErrSecretRequired},
		{"kind changed", func(in *DatasourceInput) { in.Kind = tc.KindLoki }, ErrInvalidArgument},
	}
	for _, c := range refused {
		repo, err := run(c.mutate, 3)
		if !errors.Is(err, c.want) || repo.updated {
			t.Errorf("%s: err=%v updated=%v, want %v and no write", c.name, err, repo.updated, c.want)
		}
	}
	if repo, err := run(nil, 2); !errors.Is(err, ErrVersionConflict) || repo.updated {
		t.Fatalf("stale version: err=%v updated=%v", err, repo.updated)
	}

	// 在这个数据源上范围受限的编辑者：名称、限额这类可以改；映射、索引、容器平台范围、连接不能改
	// （否则改一下映射或索引就读到了范围之外的数据，凭据还是沿用已保存的）。
	admin = false
	keep := func(in *DatasourceInput) { in.Secret, in.Headers = nil, masked }
	if repo, err := run(func(in *DatasourceInput) { keep(in); in.Name, in.Spec.Limits.PageSize = "renamed", 50 }, 3); err != nil || !repo.updated {
		t.Fatalf("restricted editor, harmless change: err=%v updated=%v", err, repo.updated)
	}
	for name, mutate := range map[string]func(*DatasourceInput){
		"mapping":     func(in *DatasourceInput) { in.Spec.Mapping.Namespace = "other" },
		"index":       func(in *DatasourceInput) { in.Spec.ES.Index = "*" },
		"k8s cluster": func(in *DatasourceInput) { in.Spec.K8sScope, in.Spec.K8sCluster = true, "dev" },
		"new secret":  func(in *DatasourceInput) { in.Secret = mgmtSecret("new") },
	} {
		repo, err := run(func(in *DatasourceInput) { keep(in); mutate(in) }, 3)
		if !errors.Is(err, ErrForbidden) || repo.updated {
			t.Errorf("restricted editor changing %s: err=%v updated=%v, want forbidden and no write", name, err, repo.updated)
		}
	}
}

// mgmtPerms 只回答「能否编辑数据源」。
type mgmtPerms struct {
	Permissions
	canUpdate bool
}

func (p mgmtPerms) CanUpdateDatasource(context.Context, string) (bool, error) {
	return p.canUpdate, nil
}

// 测试未保存的配置时沿用已保存的凭据：core 不带凭据、只告诉数据面沿用谁的哪些；地址换了目标、认证方式变了、
// 没有编辑权限都必须重输——这些请求不得到达数据面（否则已保存的凭据会被发到调用者指定的地址）。
func TestDatasourceTestConfigReuse(t *testing.T) {
	t.Parallel()
	run := func(canUpdate bool, id string, mutate func(*DatasourceInput)) (*gwPlane, *tc.TestResult, error) {
		repo := &mgmtRepo{saved: mgmtSaved(t)}
		plane := &gwPlane{result: `{"ok":true,"latency_ms":3}`}
		uc := NewDatasourceUsecase(DatasourceDeps{
			Repo: repo, Sealer: mgmtSealer{}, Dir: mgmtDir{}, Plane: plane, Perms: mgmtPerms{canUpdate: canUpdate}, Outbound: netguard.Strict(),
		})
		res, err := uc.TestConfig(context.Background(), Caller{UserID: "u"}, mgmtESInput(mutate), id)
		if repo.secretRead != 0 {
			t.Fatal("core must not read the saved ciphertext for a test")
		}
		return plane, res, err
	}

	// 密码沿用、请求头一个沿用一个换新：信封里只有新值的明文与沿用的指示。
	plane, res, err := run(true, "ds", func(in *DatasourceInput) {
		in.Secret, in.Headers = nil, map[string]string{"X-Api-Key": HeaderMask, "X-Org": "o2"}
	})
	if err != nil || res == nil || !res.OK || plane.calls() != 1 {
		t.Fatalf("reuse: res=%+v err=%v calls=%d", res, err, plane.calls())
	}
	in := plane.envs[0].Inline
	if in == nil || in.ReuseFrom != "ds" || !in.ReuseSecret || !slices.Equal(in.ReuseHeaders, []string{"X-Api-Key"}) ||
		in.Secret != "" || !maps.Equal(in.Headers, map[string]string{"X-Org": "o2"}) ||
		!slices.Equal(in.Spec.Connection.HeaderNames, []string{"X-Api-Key", "X-Org"}) {
		t.Fatalf("inline = %+v", in)
	}
	// 全部重输：不沿用，可以测任何地址。
	plane, _, err = run(true, "ds", func(in *DatasourceInput) { in.Spec.Connection.URL = "https://other.example.com" })
	if err != nil || plane.envs[0].Inline.ReuseFrom != "" || plane.envs[0].Inline.Secret != "pw" {
		t.Fatalf("no reuse: err=%v inline=%+v", err, plane.envs[0].Inline)
	}

	refused := []struct {
		name      string
		canUpdate bool
		id        string
		mutate    func(*DatasourceInput)
	}{
		{"saved secret to another host", true, "ds", func(in *DatasourceInput) {
			in.Secret, in.Headers, in.Spec.Connection.URL = nil, nil, "https://attacker.example.com:9200"
		}},
		{"saved header to another port", true, "ds", func(in *DatasourceInput) {
			in.Headers, in.Spec.Connection.URL = map[string]string{"X-Api-Key": HeaderMask}, "https://es.example.com:9201"
		}},
		{"saved secret to another scheme", true, "ds", func(in *DatasourceInput) {
			in.Secret, in.Headers, in.Spec.Connection.URL = nil, nil, "http://es.example.com:9200"
		}},
		{"auth type changed", true, "ds", func(in *DatasourceInput) { in.Secret, in.Spec.Connection.AuthType = nil, tc.AuthBearer }},
		{"header never saved", true, "ds", func(in *DatasourceInput) { in.Headers = map[string]string{"X-New": HeaderMask} }},
		{"kind changed", true, "ds", func(in *DatasourceInput) {
			in.Secret, in.Kind = nil, tc.KindLoki
		}},
		{"no permission to edit datasources", false, "ds", func(in *DatasourceInput) { in.Secret = nil }},
		{"no saved datasource to reuse from", true, "", func(in *DatasourceInput) { in.Secret = nil }},
		{"masked header without a datasource", true, "", func(in *DatasourceInput) { in.Headers = map[string]string{"X-Api-Key": HeaderMask} }},
	}
	for _, c := range refused {
		plane, _, err := run(c.canUpdate, c.id, c.mutate)
		if !errors.Is(err, ErrSecretRequired) || plane.calls() != 0 {
			t.Errorf("%s: err=%v calls=%d, want ErrSecretRequired and nothing sent to the data plane", c.name, err, plane.calls())
		}
	}
}

// OTel 表结构的 ClickHouse 不填映射也有生效的映射：k8s_scope 的校验按它算；自建表仍要求填写。
func TestNormalizeDatasourceEffectiveMapping(t *testing.T) {
	t.Parallel()
	ch := func(schema string) DatasourceInput {
		return DatasourceInput{
			Name: "ch", Kind: tc.KindClickHouse,
			Spec: tc.DatasourceSpec{
				Connection: tc.Connection{URL: "https://ch.example.com:8443", AuthType: tc.AuthNone},
				K8sScope:   true,
				ClickHouse: &tc.ClickHouseSpec{Database: "otel", Table: "otel_logs", Schema: schema},
			},
		}
	}
	in := ch(tc.CHSchemaOTel)
	if _, err := normalizeDatasource(&in, false, netguard.Strict()); err != nil {
		t.Fatalf("otel schema with an empty mapping must pass the k8s_scope check: %v", err)
	}
	if in.Spec.Mapping != (tc.Mapping{}) {
		t.Fatalf("the saved mapping must stay as entered: %+v", in.Spec.Mapping)
	}
	in = ch(tc.CHSchemaCustom)
	in.Spec.Mapping = tc.Mapping{Time: "ts", Message: "msg"}
	if _, err := normalizeDatasource(&in, false, netguard.Strict()); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("custom schema without namespace mapping: err = %v", err)
	}
}

func TestDatasourceInUseMessage(t *testing.T) {
	t.Parallel()
	err := DatasourceInUse(DatasourceRefs{ScopeRules: 2, LinkRules: 3, LinkRuleNames: []string{"a", "b"}, SavedQueries: 1})
	if !errors.Is(err, ErrDatasourceInUse) {
		t.Fatalf("got %v", err)
	}
	for _, want := range []string{"2 scope rule(s)", "3 link rule(s) (a, b, ...)", "1 public saved query(ies)"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("message %q lacks %q", err.Error(), want)
		}
	}
}
