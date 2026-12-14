package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/kit/paging"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// DatasourceDeps DatasourceUsecase 的依赖。
type DatasourceDeps struct {
	Repo   DatasourceRepo
	Sealer SecretSealer
	Plane  Plane
	Dir    Directory
	Perms  Permissions
	Scopes *ScopeCalculator
	// Outbound 出站地址策略（配置 outbound）：数据源地址里的字面 IP / localhost 在保存时就按它拒绝。
	// 数据面用它自己配置里的同一段 outbound 在每次建立连接时再查解析出的真实地址。
	Outbound netguard.Policy
	// Changes 统一变更记录（可为 nil：不记）。
	Changes *ChangeLog
}

// DatasourceUsecase 数据源管理（管理面）。
type DatasourceUsecase struct {
	d DatasourceDeps
}

// NewDatasourceUsecase new a DatasourceUsecase.
func NewDatasourceUsecase(d DatasourceDeps) *DatasourceUsecase { return &DatasourceUsecase{d: d} }

// DatasourceRefs 数据源被引用的情况（data 层在删除事务内统计）。
type DatasourceRefs struct {
	ScopeRules   int
	LinkRules    int
	SavedQueries int
	// LinkRuleNames 引用它的关联规则名（至多几个，用于提示）。
	LinkRuleNames []string
}

// Any 是否仍被引用。
func (r DatasourceRefs) Any() bool { return r.ScopeRules+r.LinkRules+r.SavedQueries > 0 }

// DatasourceInUse 数据源仍被引用：说明被谁引用；各类引用的数量另放在错误的 metadata 里
// （scope_rule_count / link_rule_count / saved_query_count），前端可据此本地化。
func DatasourceInUse(refs DatasourceRefs) error {
	var parts []string
	if refs.ScopeRules > 0 {
		parts = append(parts, fmt.Sprintf("%d scope rule(s)", refs.ScopeRules))
	}
	if refs.LinkRules > 0 {
		part := fmt.Sprintf("%d link rule(s)", refs.LinkRules)
		if len(refs.LinkRuleNames) > 0 {
			part += " (" + strings.Join(refs.LinkRuleNames, ", ")
			if refs.LinkRules > len(refs.LinkRuleNames) {
				part += ", ..."
			}
			part += ")"
		}
		parts = append(parts, part)
	}
	if refs.SavedQueries > 0 {
		parts = append(parts, fmt.Sprintf("%d public saved query(ies)", refs.SavedQueries))
	}
	return Detail(ErrDatasourceInUse, "datasource is still referenced by %s", strings.Join(parts, ", ")).WithMetadata(map[string]string{
		"scope_rule_count":  strconv.Itoa(refs.ScopeRules),
		"link_rule_count":   strconv.Itoa(refs.LinkRules),
		"saved_query_count": strconv.Itoa(refs.SavedQueries),
	})
}

// List 分页查询数据源（含健康状态与最近更新人显示名）。
func (uc *DatasourceUsecase) List(ctx context.Context, filter DatasourceFilter, page, pageSize int64) ([]*Datasource, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	if filter.Keyword != nil {
		kw := strings.TrimSpace(*filter.Keyword)
		filter.Keyword = &kw
		if kw == "" {
			filter.Keyword = nil
		}
	}
	items, total, err := uc.d.Repo.List(ctx, filter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	return items, total, uc.fillNames(ctx, items)
}

// Get 数据源详情；不存在返回 ErrDatasourceNotFound。
func (uc *DatasourceUsecase) Get(ctx context.Context, id string) (*Datasource, error) {
	ds, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return ds, uc.fillNames(ctx, []*Datasource{ds})
}

func (uc *DatasourceUsecase) fillNames(ctx context.Context, items []*Datasource) error {
	ids := make([]string, 0, len(items))
	for _, ds := range items {
		ids = append(ids, ds.UpdateUser)
	}
	names, err := userNames(ctx, uc.d.Dir, ids)
	if err != nil {
		return err
	}
	for _, ds := range items {
		ds.UpdateUserName = names[ds.UpdateUser]
	}
	return nil
}

// userNames 批量取用户显示名（去重、去空；没有可查的不调目录）。
func userNames(ctx context.Context, dir Directory, ids []string) (map[string]string, error) {
	if ids = distinctNonEmpty(ids); len(ids) == 0 {
		return map[string]string{}, nil
	}
	return dir.UserNames(ctx, ids)
}

// distinctNonEmpty 去重并去掉空串，保持首次出现的顺序。
func distinctNonEmpty(in []string) []string {
	out := make([]string, 0, len(in))
	seen := make(map[string]struct{}, len(in))
	for _, s := range in {
		if s == "" {
			continue
		}
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

// sealSecret 加密这次传入的密码 / 令牌；没传返回 nil。
func (uc *DatasourceUsecase) sealSecret(in *DatasourceInput) ([]byte, error) {
	if in.Secret == nil {
		return nil, nil
	}
	return uc.d.Sealer.Seal(*in.Secret)
}

// sealHeaders 逐个加密这次传入的请求头的值（值为掩码的跳过：它们沿用已保存的密文）。按键分别加密，
// 编辑时才能「只换其中一个、其余沿用」而不必解密。
func (uc *DatasourceUsecase) sealHeaders(in *DatasourceInput) (tc.SealedHeaders, error) {
	out := make(tc.SealedHeaders, len(in.Headers))
	for name, value := range in.Headers {
		if value == HeaderMask {
			continue
		}
		sealed, err := uc.d.Sealer.Seal(value)
		if err != nil {
			return nil, err
		}
		out[name] = sealed
	}
	return out, nil
}

// Create 新建数据源。校验见 normalizeDatasource；凭据经 SecretSealer 加密后入库，请求头的键名进
// spec.connection.header_names、值逐个加密进 headers_secret（tc.SealedHeaders）。新建没有可沿用的凭据：请求头的值是掩码、或认证方式需要
// 凭据而没传，返回 ErrSecretRequired。带凭据而主密钥未配置返回 ErrSecretUnavailable。名称重复返回
// ErrDatasourceNameExists。
func (uc *DatasourceUsecase) Create(ctx context.Context, caller Caller, in DatasourceInput) (*Datasource, error) {
	if hasMaskedHeader(in.Headers) {
		return nil, Detail(ErrSecretRequired, "a new datasource has no saved header values: please enter them")
	}
	signal, err := normalizeDatasource(&in, in.Secret != nil, uc.d.Outbound)
	if err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	ds := &Datasource{ID: id, Name: in.Name, Kind: in.Kind, Signal: signal, Spec: in.Spec, Enabled: in.Enabled, Description: in.Description}
	if err := uc.checkReachNew(ctx, caller, ds); err != nil {
		return nil, err
	}
	var secrets DatasourceSecrets
	if secrets.Secret, err = uc.sealSecret(&in); err != nil {
		return nil, err
	}
	headers, err := uc.sealHeaders(&in)
	if err != nil {
		return nil, err
	}
	if secrets.HeadersSecret, err = tc.EncodeSealedHeaders(headers); err != nil {
		return nil, err
	}
	if err := uc.d.Repo.Create(ctx, ds, secrets, caller.UserID); err != nil {
		return nil, err
	}
	uc.d.Changes.record(ctx, auditObjectDatasource, id, ds.Name, auditCreate, nil, datasourceSnapshot(ds))
	return uc.Get(ctx, id)
}

// Update 编辑数据源（整体替换，kind 不可改）。凭据「不传 = 保留」的口径见 planCredentials：沿用要求地址的协议、
// 主机、端口与已保存的一致，否则返回 ErrSecretRequired。version 不一致返回 ErrVersionConflict。
func (uc *DatasourceUsecase) Update(ctx context.Context, caller Caller, id string, in DatasourceInput, version int32) (*Datasource, error) {
	cur, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if in.Kind != cur.Kind {
		return nil, invalid("kind cannot be changed after the datasource is created")
	}
	// 沿用的密文是按 cur 读出来的：版本先对上，免得把别人刚改过的凭据当成「没变」写回去（仓储写入时还会再核一次）。
	if version != cur.Version {
		return nil, ErrVersionConflict
	}
	if _, err := normalizeDatasource(&in, in.Secret != nil || cur.HasSecret, uc.d.Outbound); err != nil {
		return nil, err
	}
	if err := uc.checkReach(ctx, caller, cur, &in); err != nil {
		return nil, err
	}
	var secrets *DatasourceSecrets
	if cur.Signal != tc.SignalLink {
		if secrets, err = uc.updatedSecrets(ctx, cur, &in); err != nil {
			return nil, err
		}
	}
	ds := &Datasource{ID: id, Name: in.Name, Kind: cur.Kind, Signal: cur.Signal, Spec: in.Spec, Enabled: in.Enabled, Description: in.Description, Version: version}
	if err := uc.d.Repo.Update(ctx, ds, secrets, caller.UserID); err != nil {
		return nil, err
	}
	// 快照里的 has_secret 按保存后的状态算：认证方式不是「无」，且这次传了凭据或沿用了已保存的。
	ds.HasSecret = cur.Signal != tc.SignalLink && in.Spec.Connection.AuthType != tc.AuthNone && (in.Secret != nil || cur.HasSecret)
	uc.d.Changes.record(ctx, auditObjectDatasource, id, ds.Name, auditUpdate, datasourceSnapshot(cur), datasourceSnapshot(ds))
	return uc.Get(ctx, id)
}

// checkReach 编辑不得让编辑者越过自己的数据范围。数据源读哪些数据、范围条件怎样落到后端，取决于连接、字段映射、
// 容器平台范围的两个开关与各类型的段（索引 / 租户 / 表）；在这个数据源上数据范围受限（或没有范围）的人如果能改
// 这些，改一下映射或索引就能读到范围之外的数据——凭据是沿用已保存的，他本来并不掌握。所以这些项只有在这个数据源
// 上不受范围约束的人（系统管理员，或持有不带条件的范围规则）才能改；名称、说明、限额、环境、启停不受此限。
func (uc *DatasourceUsecase) checkReach(ctx context.Context, caller Caller, cur *Datasource, in *DatasourceInput) error {
	if cur.Signal == tc.SignalLink || !reachChanged(cur, in) {
		return nil
	}
	scope, err := uc.d.Scopes.For(ctx, caller.UserID, cur)
	if errors.Is(err, ErrScopeTooComplex) {
		err, scope = nil, tc.Scope{} // 范围过于复杂 = 受限
	}
	if err != nil {
		return err
	}
	if !scope.Unrestricted {
		return Detail(ErrForbidden, "your data scope on this datasource is restricted: its connection, field mapping, "+
			"container platform scope and index / tenant / table settings can only be changed by someone with unrestricted scope on it")
	}
	return nil
}

// checkReachNew 新建带后端的数据源与编辑它的连接 / 映射是同一回事：在现有数据源上范围受限的人，另建一个指向同一个
// 后端（无认证的集群内 Loki / Jaeger 很常见，或者凭据他自己知道）的数据源，换个映射、索引、租户，或借「并入容器
// 平台的范围」，就读到了原范围之外的数据。所以新建时按这个（尚未保存的）数据源算一次调用者的范围，必须不受限：
// 系统管理员，或所在角色有一条不带条件、对全部数据源生效的范围规则。外链型数据源不读数据，不受此限。
func (uc *DatasourceUsecase) checkReachNew(ctx context.Context, caller Caller, ds *Datasource) error {
	if ds.Signal == tc.SignalLink {
		return nil
	}
	scope, err := uc.d.Scopes.For(ctx, caller.UserID, ds)
	if errors.Is(err, ErrScopeTooComplex) {
		err, scope = nil, tc.Scope{}
	}
	if err != nil {
		return err
	}
	if !scope.Unrestricted {
		return Detail(ErrForbidden, "creating a datasource that reads a log or trace backend requires unrestricted data scope "+
			"(a system administrator, or a scope rule without conditions that applies to all datasources)")
	}
	return nil
}

// reachChanged 编辑是否动了决定「读哪些数据、范围怎样强制」的配置。in 须已规整（与保存的形态一致）。
func reachChanged(cur *Datasource, in *DatasourceInput) bool {
	if in.Secret != nil {
		return true
	}
	for _, v := range in.Headers {
		if v != HeaderMask {
			return true
		}
	}
	type reach struct {
		URL, Username string
		AuthType      int32
		SkipVerify    bool
		Headers       []string
		Mapping       tc.Mapping
		K8sScope      bool
		K8sCluster    string
		ES            *tc.ESSpec
		Loki          *tc.LokiSpec
		ClickHouse    *tc.ClickHouseSpec
		Jaeger        *tc.JaegerSpec
		Tempo         *tc.TempoSpec
	}
	of := func(s tc.DatasourceSpec) string {
		c := s.Connection
		names := slices.Sorted(slices.Values(c.HeaderNames))
		raw, _ := json.Marshal(reach{c.URL, c.Username, c.AuthType, c.TLSSkipVerify, names, s.Mapping, s.K8sScope, s.K8sCluster, s.ES, s.Loki, s.ClickHouse, s.Jaeger, s.Tempo})
		return string(raw)
	}
	return of(cur.Spec) != of(in.Spec)
}

// updatedSecrets 编辑后凭据两列的内容；nil = 两列都不动。仓储的写入是「两列一起写」，所以沿用的密文原样读出来
// 再写回去（core 不解密）：密码 / 令牌整列沿用，请求头逐个沿用——值为掩码的取已保存的那一个密文，其余用这次
// 新加密的，这次没出现的请求头就此删除。
func (uc *DatasourceUsecase) updatedSecrets(ctx context.Context, cur *Datasource, in *DatasourceInput) (*DatasourceSecrets, error) {
	plan, err := planCredentials(cur, in)
	if err != nil {
		return nil, err
	}
	// 请求头一个没动：全部沿用，且与已保存的键名一一对应（planCredentials 保证沿用的都在已保存的里面）。
	headersUnchanged := len(plan.KeepHeaders) == len(in.Headers) && len(in.Headers) == len(cur.Spec.Connection.HeaderNames)
	if plan.KeepSecret && headersUnchanged {
		return nil, nil
	}
	var out DatasourceSecrets
	if !plan.KeepSecret {
		if out.Secret, err = uc.sealSecret(in); err != nil {
			return nil, err
		}
	}
	headers, err := uc.sealHeaders(in)
	if err != nil {
		return nil, err
	}
	if plan.reuses() {
		saved, err := uc.d.Repo.Secrets(ctx, cur.ID)
		if err != nil {
			return nil, err
		}
		if plan.KeepSecret {
			out.Secret = saved.Secret
		}
		if len(plan.KeepHeaders) > 0 {
			old, err := tc.DecodeSealedHeaders(saved.HeadersSecret)
			if err != nil {
				return nil, Detail(ErrSecretRequired, "the saved header values cannot be read: please enter them again")
			}
			for _, name := range plan.KeepHeaders {
				sealed, ok := old[name]
				if !ok {
					return nil, Detail(ErrSecretRequired, "header %q has no saved value: please enter it", name)
				}
				headers[name] = sealed
			}
		}
	}
	if out.HeadersSecret, err = tc.EncodeSealedHeaders(headers); err != nil {
		return nil, err
	}
	return &out, nil
}

// Delete 删除数据源；仍被范围规则 / 关联规则 / 保存的查询引用时返回 ErrDatasourceInUse（说明被谁引用）。
// 引用检查与删除在仓储的同一个事务里。
func (uc *DatasourceUsecase) Delete(ctx context.Context, caller Caller, id string) error {
	cur, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return err
	}
	if err := uc.d.Repo.Delete(ctx, id, caller.UserID); err != nil {
		return err
	}
	uc.d.Changes.record(ctx, auditObjectDatasource, id, cur.Name, auditDelete, datasourceSnapshot(cur), nil)
	return nil
}

// Names 数据源名称清单：全部未删除的数据源（含停用的，不受调用者数据范围限制），只有 id、名称、信号、类型与启用状态；
// signal 为 0 不过滤。给配置页（范围规则、关联规则、脱敏规则、查询审计）的下拉用。
func (uc *DatasourceUsecase) Names(ctx context.Context, signal int32) ([]*DatasourceName, error) {
	if signal != 0 && !tc.ValidSignal(signal) {
		return nil, invalid("signal must be 1 (log), 2 (trace) or 3 (link)")
	}
	return uc.d.Repo.ListNames(ctx, signal)
}

// TestConfig 测试尚未保存的配置：做与 Create 相同的校验后，以内联数据源（tc.InlineDatasource）经数据面的
// tc.OpDatasourceTest 执行。外链型返回 ErrUnsupported；连接失败不报错，结果在 TestResult 里。
//
// 沿用已保存的凭据（id 非空，且密码 / 令牌未传或有请求头的值为掩码）：core 只加密不解密，所以内联数据源里不带
// 凭据、只带「沿用数据源 id 的哪些凭据」，由数据面读库解密后并进去。前提见 reuseSaved——其中「地址的协议、主机、
// 端口与已保存的一致」是安全边界：否则把地址改成自己的服务器再点测试，就能把已保存的凭据骗出去。数据面合并时
// 还会再核一遍。
func (uc *DatasourceUsecase) TestConfig(ctx context.Context, caller Caller, in DatasourceInput, id string) (*tc.TestResult, error) {
	if in.Kind == tc.KindLink {
		return nil, Detail(ErrUnsupported, "link datasources have no backend to test")
	}
	if strings.TrimSpace(in.Name) == "" {
		in.Name = "test" // 名称不参与测试
	}
	wantSaved := id != "" && ((in.Secret == nil && in.Spec.Connection.AuthType != tc.AuthNone) || hasMaskedHeader(in.Headers))
	if !wantSaved && hasMaskedHeader(in.Headers) {
		return nil, Detail(ErrSecretRequired, "masked header values can only be reused when testing an existing datasource: please enter them")
	}
	if _, err := normalizeDatasource(&in, in.Secret != nil || wantSaved, uc.d.Outbound); err != nil {
		return nil, err
	}
	inline := &tc.InlineDatasource{Kind: in.Kind, Spec: in.Spec}
	if wantSaved {
		plan, err := uc.reuseSaved(ctx, caller, id, &in)
		if err != nil {
			return nil, err
		}
		inline.ReuseFrom, inline.ReuseSecret, inline.ReuseHeaders = id, plan.KeepSecret, plan.KeepHeaders
	}
	if in.Secret != nil {
		inline.Secret = *in.Secret
	}
	for name, value := range in.Headers {
		if value == HeaderMask {
			continue
		}
		if inline.Headers == nil {
			inline.Headers = make(map[string]string, len(in.Headers))
		}
		inline.Headers[name] = value
	}
	return uc.test(ctx, &tc.Envelope{Inline: inline, Scope: tc.Unrestricted()})
}

// reuseSaved 判定测试配置 in 能否沿用数据源 id 已保存的凭据，返回沿用哪些。前提：调用者有编辑数据源的权限
// （否则只有测试权限的人能借别人保存的凭据探测）、类型没变、确有已保存的值、认证方式没变、地址同源
// （后三项见 planCredentials）。任何一项不满足都返回 ErrSecretRequired，不会发到数据面。
func (uc *DatasourceUsecase) reuseSaved(ctx context.Context, caller Caller, id string, in *DatasourceInput) (credentialPlan, error) {
	ok, err := uc.d.Perms.CanUpdateDatasource(ctx, caller.UserID)
	if err != nil {
		return credentialPlan{}, err
	}
	if !ok {
		return credentialPlan{}, Detail(ErrSecretRequired, "reusing saved credentials requires permission to edit datasources: please enter them")
	}
	saved, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return credentialPlan{}, err
	}
	if saved.Kind != in.Kind {
		return credentialPlan{}, Detail(ErrSecretRequired, "the saved datasource is of a different kind: please enter the credential and the header values")
	}
	return planCredentials(saved, in)
}

// Test 测试已保存的数据源（数据面按 ID 读库、解密、探测）。外链型返回 ErrUnsupported。
func (uc *DatasourceUsecase) Test(ctx context.Context, _ Caller, id string) (*tc.TestResult, error) {
	ds, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if ds.Signal == tc.SignalLink {
		return nil, Detail(ErrUnsupported, "link datasources have no backend to test")
	}
	return uc.test(ctx, &tc.Envelope{DatasourceID: id, Scope: tc.Unrestricted()})
}

// test 调数据面的 datasource.test 并解出结果。
func (uc *DatasourceUsecase) test(ctx context.Context, env *tc.Envelope) (*tc.TestResult, error) {
	raw, err := uc.d.Plane.Call(ctx, tc.OpDatasourceTest, env)
	if err != nil {
		return nil, err
	}
	var res tc.TestResult
	if err := json.Unmarshal(raw, &res); err != nil {
		return nil, PlaneUnavailable("the telemetry data plane returned a malformed test result")
	}
	return &res, nil
}

// Options 数据源下拉选项：已启用、且调用者在其上有数据范围（ScopeCalculator.Visible）的数据源，按名称排序；
// signal 为 0 不过滤。Limits 已填缺省值，Capabilities 取 tc.CapabilitiesOf(kind)。
func (uc *DatasourceUsecase) Options(ctx context.Context, caller Caller, signal int32) ([]*DatasourceOption, error) {
	if signal != 0 && !tc.ValidSignal(signal) {
		return nil, invalid("signal must be 1 (log), 2 (trace) or 3 (link)")
	}
	list, err := uc.d.Repo.ListEnabled(ctx, signal)
	if err != nil {
		return nil, err
	}
	visible, err := uc.d.Scopes.Visible(ctx, caller.UserID, list)
	if err != nil {
		return nil, err
	}
	out := make([]*DatasourceOption, 0, len(visible))
	for _, ds := range visible {
		out = append(out, &DatasourceOption{
			ID: ds.ID, Name: ds.Name, Signal: ds.Signal, Kind: ds.Kind, Env: ds.Spec.Env,
			Capabilities: tc.CapabilitiesOf(ds.Kind), HealthStatus: ds.HealthStatus,
			Limits: ds.Spec.Limits.WithDefaults(), MappedFields: mappedFields(effectiveMapping(ds)),
		})
	}
	return out, nil
}
