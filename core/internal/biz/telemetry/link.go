package biz

import (
	"context"
	"errors"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// LinkUsecase 关联规则管理与关联解析（管理面）。
type LinkUsecase struct {
	repo        LinkRuleRepo
	datasources DatasourceRepo
	scopes      *ScopeCalculator
	dir         Directory
	changes     *ChangeLog
}

// NewLinkUsecase new a LinkUsecase.
func NewLinkUsecase(repo LinkRuleRepo, datasources DatasourceRepo, scopes *ScopeCalculator, dir Directory, changes *ChangeLog) *LinkUsecase {
	return &LinkUsecase{repo: repo, datasources: datasources, scopes: scopes, dir: dir, changes: changes}
}

// 关联规则各项的边界。
const (
	maxLinkNameRunes  = 64
	maxLinkPriority   = 1000
	maxLinkValueLen   = 253
	linkCtxPrefix     = "ctx."
	linkPlaceholderID = "traceId"
)

var (
	// linkKeyRe 上下文键：小写字母开头，只含小写字母、数字、下划线。
	linkKeyRe = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)
	// linkPlaceholderRe 外链模板里的占位符 {…}。
	linkPlaceholderRe = regexp.MustCompile(`\{([^{}]*)\}`)
	traceIDRe         = regexp.MustCompile(`^[0-9a-fA-F]{1,64}$`)
)

// referencedDatasource 取规则 / 保存的查询引用的数据源；不存在按参数不合法处理（400，而不是 404：调用方操作的
// 对象是规则，不是数据源）。
func referencedDatasource(ctx context.Context, repo DatasourceRepo, id string) (*Datasource, error) {
	if !idgen.IsUUIDFold(id) {
		return nil, invalid("datasource_id must be a uuid")
	}
	ds, err := repo.Get(ctx, id)
	if errors.Is(err, ErrDatasourceNotFound) {
		return nil, invalid("the datasource does not exist")
	}
	return ds, err
}

// ValidateLinkTemplate 校验外链模板：空串合法（= 不提供这种跳转）；否则须是 http(s) 地址，至多 2048 字符，
// 不带 userinfo；占位符只能是 {from} {to} {traceId} {ctx.<key>}；协议与主机部分不得出现占位符——跳到哪台主机
// 由管理员写死，不能让上下文的取值决定（开放重定向）。地址里字面的花括号请写成 %7B / %7D。
func ValidateLinkTemplate(tpl string) error {
	if tpl == "" {
		return nil
	}
	if len(tpl) > maxLinkTemplateLen || hasControl(tpl) || strings.ContainsAny(tpl, " \t") {
		return errors.New("must be at most 2048 characters without whitespace")
	}
	rest, ok := strings.CutPrefix(tpl, "https://")
	if !ok {
		if rest, ok = strings.CutPrefix(tpl, "http://"); !ok {
			return errors.New("must start with http:// or https://")
		}
	}
	host := rest
	if i := strings.IndexAny(rest, "/?#"); i >= 0 {
		host = rest[:i]
	}
	if host == "" || strings.ContainsAny(host, "{}@") {
		return errors.New("the host part must be fixed: no placeholders or credentials")
	}
	for _, m := range linkPlaceholderRe.FindAllStringSubmatch(tpl, -1) {
		if !validLinkPlaceholder(m[1]) {
			return errors.New("unknown placeholder {" + m[1] + "}: use {from}, {to}, {traceId} or {ctx.<key>}")
		}
	}
	if strings.ContainsAny(linkPlaceholderRe.ReplaceAllString(tpl, ""), "{}") {
		return errors.New("unbalanced braces: write literal braces as %7B and %7D")
	}
	u, err := url.Parse(linkPlaceholderRe.ReplaceAllString(tpl, "x"))
	if err != nil || u.Hostname() == "" || u.User != nil {
		return errors.New("is not a valid http(s) address")
	}
	return nil
}

func validLinkPlaceholder(name string) bool {
	switch name {
	case "from", "to", linkPlaceholderID:
		return true
	}
	key, ok := strings.CutPrefix(name, linkCtxPrefix)
	return ok && linkKeyRe.MatchString(key)
}

// RenderLinkURL 渲染外链模板：{from} {to} 是 Unix 毫秒（为 0 时渲染成空串），{traceId} 是链路 ID，{ctx.<key>}
// 是上下文的取值（没有这个键渲染成空串）。值一律做 URL 编码，所以取值改不了地址的结构；空格编码成 %20 而不是
// +：占位符可能出现在路径或 # 之后，那里的 + 就是加号。
func RenderLinkURL(tpl string, req LinkRequest) string {
	return linkPlaceholderRe.ReplaceAllStringFunc(tpl, func(token string) string {
		name := token[1 : len(token)-1]
		var value string
		switch name {
		case "from":
			value = msText(req.FromMs)
		case "to":
			value = msText(req.ToMs)
		case linkPlaceholderID:
			value = req.TraceID
		default:
			key, ok := strings.CutPrefix(name, linkCtxPrefix)
			if !ok {
				return token // 保存时已校验过；真出现未知占位符就原样留着，不猜
			}
			value = req.Context[key]
		}
		return strings.ReplaceAll(url.QueryEscape(value), "+", "%20")
	})
}

func msText(ms int64) string {
	if ms <= 0 {
		return ""
	}
	return strconv.FormatInt(ms, 10)
}

// MatchLinkRule 按给定顺序（仓储已按 priority 降序、创建时间升序排好）取第一条启用且命中上下文的规则；
// 没有返回 nil。
func MatchLinkRule(rules []*LinkRule, ctx map[string]string) *LinkRule {
	for _, r := range rules {
		if r.Enabled && tc.LinkMatches(r.Match, ctx) {
			return r
		}
	}
	return nil
}

// LinkFilters 把上下文换算成过滤条件（op 恒为 eq，按字段名排序，结果稳定）：
//   - 规则的 field_map 列出的上下文键 → 指定的字段（标准字段键或后端原始字段名）；
//   - 没有列出的上下文键，与标准字段键同名的直接对应该标准字段，其余忽略；
//   - 目标是标准字段键而数据源没有映射它的，丢弃（查询时用不了）；取值为空的丢弃；多个上下文键落到同一个字段时
//     以 field_map 明确列出的为准。
func LinkFilters(fieldMap map[string]string, mapping tc.Mapping, ctx map[string]string) []tc.Filter {
	byField := map[string]string{}
	explicit := map[string]bool{}
	keys := make([]string, 0, len(ctx))
	for key := range ctx {
		keys = append(keys, key)
	}
	slices.Sort(keys) // 固定顺序：两个键落到同一个字段时结果不随 map 遍历顺序变
	for _, key := range keys {
		value := ctx[key]
		if value == "" {
			continue
		}
		target, listed := fieldMap[key]
		if !listed {
			if !tc.IsStdKey(key) {
				continue
			}
			target = key
		}
		if _, _, ok := tc.ResolveField(mapping, target); !ok {
			continue
		}
		if explicit[target] && !listed {
			continue
		}
		byField[target] = value
		explicit[target] = explicit[target] || listed
	}
	out := make([]tc.Filter, 0, len(byField))
	for field, value := range byField {
		out = append(out, tc.Filter{Field: field, Op: tc.OpEq, Values: []string{value}})
	}
	slices.SortFunc(out, func(a, b tc.Filter) int { return strings.Compare(a.Field, b.Field) })
	return out
}

// normalizeLinkRule 校验并规整关联规则的内容（纯函数；数据源是否存在、信号是否匹配由用例另查）。
func normalizeLinkRule(rule *LinkRule) error {
	if err := checkText("name", &rule.Name, 1, maxLinkNameRunes); err != nil {
		return err
	}
	if rule.Signal != tc.SignalLog && rule.Signal != tc.SignalTrace {
		return invalid("signal must be 1 (log) or 2 (trace)")
	}
	if rule.Priority < 0 || rule.Priority > maxLinkPriority {
		return invalid("priority must be between 0 and %d", maxLinkPriority)
	}
	if len(rule.Match) > tc.MaxLinkMatches {
		return invalid("at most %d match conditions are supported", tc.MaxLinkMatches)
	}
	seen := map[string]bool{}
	for _, m := range rule.Match {
		if !linkKeyRe.MatchString(m.Key) || seen[m.Key] {
			return invalid("match key %q must be a lowercase identifier and appear only once", m.Key)
		}
		seen[m.Key] = true
		if len(m.Values) == 0 || len(m.Values) > tc.MaxLinkValues {
			return invalid("match key %q needs 1-%d values", m.Key, tc.MaxLinkValues)
		}
		for _, v := range m.Values {
			if v == "" || len(v) > maxLinkValueLen || strings.TrimSpace(v) != v || hasControl(v) {
				return invalid("match key %q has an empty, padded or over-long value", m.Key)
			}
		}
	}
	if len(rule.FieldMap) > tc.MaxLinkFieldMaps {
		return invalid("at most %d field mappings are supported", tc.MaxLinkFieldMaps)
	}
	for key, field := range rule.FieldMap {
		if !linkKeyRe.MatchString(key) {
			return invalid("field_map key %q must be a lowercase identifier", key)
		}
		if !tc.ValidFieldName(field) {
			return invalid("field_map target %q is not a valid field name", field)
		}
	}
	if rule.Match == nil {
		rule.Match = []tc.LinkMatch{}
	}
	if rule.FieldMap == nil {
		rule.FieldMap = map[string]string{}
	}
	return nil
}

// List 列出关联规则（按匹配顺序），回填数据源名 / 类型与最近更新人显示名；signal 为 0 不过滤。
func (uc *LinkUsecase) List(ctx context.Context, signal int32) ([]*LinkRule, error) {
	items, err := uc.repo.List(ctx, signal)
	if err != nil {
		return nil, err
	}
	return items, uc.fillNames(ctx, items)
}

func (uc *LinkUsecase) fillNames(ctx context.Context, items []*LinkRule) error {
	var userIDs []string
	kinds := map[string]*Datasource{}
	for _, r := range items {
		userIDs = append(userIDs, r.UpdateUser)
		if _, done := kinds[r.DatasourceID]; done {
			continue
		}
		// 规则不多、数据源更少：逐个取（要名称与类型两样，Names 只给名称）。已删除的留空。
		ds, err := uc.datasources.Get(ctx, r.DatasourceID)
		if err != nil && !errors.Is(err, ErrDatasourceNotFound) {
			return err
		}
		kinds[r.DatasourceID] = ds
	}
	users, err := userNames(ctx, uc.dir, userIDs)
	if err != nil {
		return err
	}
	for _, r := range items {
		r.UpdateUserName = users[r.UpdateUser]
		if ds := kinds[r.DatasourceID]; ds != nil {
			r.DatasourceName, r.DatasourceKind = ds.Name, ds.Kind
		}
	}
	return nil
}

// validate 校验规则内容，并确认数据源存在且信号匹配（外链型两种信号都可，但要配了对应的模板）。
func (uc *LinkUsecase) validate(ctx context.Context, rule *LinkRule) error {
	if err := normalizeLinkRule(rule); err != nil {
		return err
	}
	ds, err := referencedDatasource(ctx, uc.datasources, rule.DatasourceID)
	if err != nil {
		return err
	}
	switch ds.Signal {
	case rule.Signal:
	case tc.SignalLink:
		if linkTemplate(ds, rule.Signal) == "" {
			return invalid("link datasource %q has no url template for this signal", ds.Name)
		}
	default:
		return invalid("datasource %q does not serve this signal", ds.Name)
	}
	return nil
}

// linkTemplate 外链型数据源在该信号下的模板；没配返回空。
func linkTemplate(ds *Datasource, signal int32) string {
	if ds.Spec.Link == nil {
		return ""
	}
	if signal == tc.SignalTrace {
		return ds.Spec.Link.TraceURLTemplate
	}
	return ds.Spec.Link.LogURLTemplate
}

func (uc *LinkUsecase) reload(ctx context.Context, id string) (*LinkRule, error) {
	rule, err := uc.repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return rule, uc.fillNames(ctx, []*LinkRule{rule})
}

// Create 新建关联规则。校验：数据源存在且信号匹配（外链型两种信号都可）、匹配条件与字段映射不超上限
// （tc.MaxLinkMatches / MaxLinkValues / MaxLinkFieldMaps）、字段映射的目标是合法的字段名（标准字段键或后端原始
// 字段名）。名称重复返回 ErrNameExists。
func (uc *LinkUsecase) Create(ctx context.Context, caller Caller, rule *LinkRule) (*LinkRule, error) {
	if err := uc.validate(ctx, rule); err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	rule.ID = id
	if err := uc.repo.Create(ctx, rule, caller.UserID); err != nil {
		return nil, err
	}
	uc.changes.record(ctx, auditObjectLinkRule, id, rule.Name, auditCreate, nil, linkRuleSnapshot(rule))
	return uc.reload(ctx, id)
}

// Update 整体替换关联规则（rule.ID 必填）。rule.Version 大于 0 时做乐观锁校验，不一致返回 ErrVersionConflict；
// 版本号恒校验（乐观锁），调用方须带上读到的版本号。不存在返回 ErrNotFound。
func (uc *LinkUsecase) Update(ctx context.Context, caller Caller, rule *LinkRule) (*LinkRule, error) {
	if err := uc.validate(ctx, rule); err != nil {
		return nil, err
	}
	cur, err := uc.repo.Get(ctx, rule.ID)
	if err != nil {
		return nil, err
	}
	if err := uc.repo.Update(ctx, rule, caller.UserID); err != nil {
		return nil, err
	}
	uc.changes.record(ctx, auditObjectLinkRule, rule.ID, rule.Name, auditUpdate, linkRuleSnapshot(cur), linkRuleSnapshot(rule))
	return uc.reload(ctx, rule.ID)
}

// Delete 删除关联规则；不存在返回 ErrNotFound。
func (uc *LinkUsecase) Delete(ctx context.Context, caller Caller, id string) error {
	cur, err := uc.repo.Get(ctx, id)
	if err != nil {
		return err
	}
	if err := uc.repo.Delete(ctx, id, caller.UserID); err != nil {
		return err
	}
	uc.changes.record(ctx, auditObjectLinkRule, id, cur.Name, auditDelete, linkRuleSnapshot(cur), nil)
	return nil
}

// checkLinkRequest 关联解析入参的形态。
func checkLinkRequest(req LinkRequest) error {
	if req.Signal != tc.SignalLog && req.Signal != tc.SignalTrace {
		return invalid("signal must be 1 (log) or 2 (trace)")
	}
	if len(req.Context) > tc.MaxLinkContext {
		return invalid("at most %d context keys are supported", tc.MaxLinkContext)
	}
	for k, v := range req.Context {
		if !linkKeyRe.MatchString(k) || len(v) > maxLinkValueLen || hasControl(v) {
			return invalid("context key %q is not a lowercase identifier or its value is too long", k)
		}
	}
	if req.TraceID != "" && !traceIDRe.MatchString(req.TraceID) {
		return invalid("trace_id must be 1-64 hex characters")
	}
	if req.FromMs < 0 || req.ToMs < 0 {
		return invalid("from_ms and to_ms must not be negative")
	}
	return nil
}

// Resolve 关联解析：按 priority 取第一条命中（tc.LinkMatches）且启用的规则，要求其数据源已启用、调用者在其上有数据
// 范围；把上下文按 FieldMap 翻译成过滤条件（只保留数据源映射了的标准字段）。命中外链型数据源时渲染跳转地址
// （占位符 {from} {to} {ctx.<key>} {traceId}，值做 URL 编码）。没有命中返回 Matched=false，不报错——
// 其它模块里的入口据此不渲染，不得让宿主页面报错。不往后找第二条规则：命中的规则用不了（数据源停用、已删除、
// 无权）就是没有目标，免得靠「落到哪条规则」探出前一个数据源是否存在。
func (uc *LinkUsecase) Resolve(ctx context.Context, caller Caller, req LinkRequest) (*LinkResult, error) {
	if err := checkLinkRequest(req); err != nil {
		return nil, err
	}
	none := &LinkResult{}
	rules, err := uc.repo.List(ctx, req.Signal)
	if err != nil {
		return nil, err
	}
	rule := MatchLinkRule(rules, req.Context)
	if rule == nil {
		return none, nil
	}
	ds, err := uc.datasources.Get(ctx, rule.DatasourceID)
	if errors.Is(err, ErrDatasourceNotFound) {
		return none, nil
	}
	if err != nil {
		return nil, err
	}
	if !ds.Enabled || (ds.Signal != req.Signal && ds.Signal != tc.SignalLink) {
		return none, nil
	}
	scope, err := uc.scopes.For(ctx, caller.UserID, ds)
	if errors.Is(err, ErrScopeTooComplex) {
		return none, nil
	}
	if err != nil {
		return nil, err
	}
	if scope.Denied() {
		return none, nil
	}
	if ds.Signal == tc.SignalLink {
		tpl := linkTemplate(ds, req.Signal)
		if tpl == "" {
			return none, nil
		}
		return &LinkResult{Matched: true, DatasourceID: ds.ID, Kind: ds.Kind, ExternalURL: RenderLinkURL(tpl, req)}, nil
	}
	return &LinkResult{
		Matched: true, DatasourceID: ds.ID, Kind: ds.Kind,
		Filters: LinkFilters(rule.FieldMap, effectiveMapping(ds), req.Context),
	}, nil
}
