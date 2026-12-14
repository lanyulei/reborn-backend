package biz

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/kit/throttle"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// 查询网关的通用执行器：日志与链路的九个操作走同一条流程，各操作只提供「校验 + 查询体 + 结果计数」。
//
//	数据面未部署 → 503（不读库、不记审计）
//	校验 → 取数据源（不存在 404）→ 算数据范围（无权 403，先于下面几项：无范围的人看不出数据源的状态）
//	→ 数据源状态（停用 409、信号不符 400、时间跨度超限 400）→ 细粒度权限（原生查询 / 导出 / 不脱敏，无权 403）
//	→ 每用户并发闸（429）→ 签名转发到数据面 → 记审计（成功 / 失败 / 拒绝都记）
//
// 范围计算与细粒度权限只在这里做一次；service 层只做编解码，绕不过去。

const (
	// settingCacheTTL 设置的缓存时长：管理员改了并发上限 / 超时，至多这么久后在本实例生效。
	settingCacheTTL = 5 * time.Second
	// gateWait 并发额度用满时在闸前至多等多久：检索页一次会并发几个请求（列表、直方图、字段），短等一下比
	// 直接 429 友好；等不到就返回 ErrBusy。
	gateWait = 3 * time.Second
	// forwardGrace 转发超时比下发给数据面的查询超时多留的余量：让数据面自己的超时先触发并返回明确的
	// TELEMETRY_QUERY_TIMEOUT，这里的期限只是兜底。
	forwardGrace = 3 * time.Second
	// envelopeSlack 信封里查询体与范围之外的固定开销（字段名、数据源 ID 等）的余量。
	envelopeSlack = 4 << 10
	// auditReasonCanceled 调用方取消请求时审计里的原因（不是对外的错误码）。
	auditReasonCanceled = "CANCELED"
	// exportLedgerTTL 导出进度（同一用户、同一数据源、同一条件已导出的行数）的保留时长：翻页间隔超过它视为新的导出。
	exportLedgerTTL = 30 * time.Minute
	// exportLedgerMaxKeys 导出进度表的键数上界：满了先清过期的，还满就不记（放行，不拒绝）。
	exportLedgerMaxKeys = 10000
	// tailWindowSlack 实时追踪允许回看的余量：前端打开追踪时从「此刻往前 1 分钟」起，时间范围的起点之后不再变，
	// 所以起点至多落后「追踪最长时长 + 1 分钟」，再加一点时钟误差。
	tailWindowSlack = 3 * time.Minute
)

// SettingCache 模块设置的短缓存（查询网关与可用状态共用）：请求路径上不必每次读库。读库失败时沿用上一次读到的值，
// 从未读到过才返回错误。并发的未命中各读一次库（单行主键查询，不值得为它串行化）。
type SettingCache struct {
	repo SettingRepo

	mu  sync.Mutex
	at  time.Time
	val tc.Settings
	ok  bool
}

// NewSettingCache new a SettingCache.
func NewSettingCache(repo SettingRepo) *SettingCache { return &SettingCache{repo: repo} }

// Get 当前设置（已填缺省值）。
func (c *SettingCache) Get(ctx context.Context) (tc.Settings, error) {
	c.mu.Lock()
	if c.ok && time.Since(c.at) < settingCacheTTL {
		v := c.val
		c.mu.Unlock()
		return v, nil
	}
	c.mu.Unlock()
	st, err := c.repo.Get(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err != nil || st == nil {
		if c.ok {
			return c.val, nil
		}
		if err == nil {
			err = errors.New("telemetry settings are unavailable")
		}
		return tc.Settings{}, err
	}
	c.val, c.at, c.ok = st.Settings.WithDefaults(), time.Now(), true
	return c.val, nil
}

// userGates 每用户并发闸（kit/throttle.Gate）。上限来自设置，Gate 的容量在构造时固定，所以上限变了就换一个新的：
// 旧闸上在途的请求照常在旧闸上释放，切换的瞬间一个用户至多同时占到「旧上限 + 新上限」个额度。
// 纯内存、每实例各算各的：N 个实例时一个用户的实际上限是 N 倍。表的大小以在途 + 等待的请求数为界（Gate 自己回收）。
type userGates struct {
	mu    sync.Mutex
	limit int
	gate  *throttle.Gate
}

// enter 进入闸：在途的满了就在闸前等（至多 limit 个在等，至多等 gateWait），再多或等不到返回 ErrBusy；
// 调用方取消返回 ctx 的错误。err 为 nil 时调用方必须 defer leave()。
func (u *userGates) enter(ctx context.Context, userID string, limit int) (leave func(), err error) {
	if limit < 1 {
		limit = 1
	}
	u.mu.Lock()
	if u.gate == nil || u.limit != limit {
		u.gate, u.limit = throttle.NewGate(throttle.GateOptions{MaxInflight: limit, MaxQueued: limit}), limit
	}
	g := u.gate
	u.mu.Unlock()
	wctx, cancel := context.WithTimeout(ctx, gateWait)
	defer cancel()
	leave, err = g.Enter(wctx, userID)
	switch {
	case err == nil:
		return leave, nil
	case ctx.Err() != nil:
		return nil, ctx.Err()
	default: // 等的也满了（throttle.ErrGateFull），或等到 gateWait 仍没有额度
		return nil, ErrBusy
	}
}

// exportLedger 导出的服务端计数：同一用户、同一数据源、同一条件的导出（exportKey）从第一页起累计返回的行数，
// 超过设置 export_max_rows 后不再放行——否则「单次导出行数上限」只是前端的自觉，直接调接口不受限。第一页
// （没带游标）重置计数：导出失败后重来不必等保留期过去。纯内存、每实例各算各的（与并发闸同一口径）。
type exportLedger struct {
	mu sync.Mutex
	m  map[string]exportProgress
}

type exportProgress struct {
	rows int64
	at   time.Time
}

// check 一页导出之前：第一页重置，之后累计已超上限的拒绝。
func (l *exportLedger) check(key string, first bool, limit int64, now time.Time) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.m == nil {
		l.m = map[string]exportProgress{}
	}
	p, ok := l.m[key]
	if !ok && len(l.m) >= exportLedgerMaxKeys {
		for k, v := range l.m {
			if now.Sub(v.at) > exportLedgerTTL {
				delete(l.m, k)
			}
		}
		if len(l.m) >= exportLedgerMaxKeys {
			return nil
		}
	}
	if first || now.Sub(p.at) > exportLedgerTTL {
		p = exportProgress{}
	}
	if limit > 0 && p.rows >= limit {
		return Detail(ErrQueryInvalid, "the export limit of %d rows has been reached; narrow the time range and export in parts", limit)
	}
	p.at = now
	l.m[key] = p
	return nil
}

// add 一页导出返回了 n 行。
func (l *exportLedger) add(key string, n int, now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if p, ok := l.m[key]; ok {
		p.rows += int64(n)
		p.at = now
		l.m[key] = p
	}
}

// checkTailWindow 实时追踪的时间范围必须贴着此刻：结束时间不早于此刻 tailLiveSlack，起点不早于此刻
// 「tail_max_minutes + tailWindowSlack」。tail 标记是调用者自己填的——它免去 max_rows 的累计、审计也按 60 秒
// 归并，不限定时间范围的话，带着 tail=true 翻页就能把整个时间窗的日志拉走而只留一条审计。
func checkTailWindow(fromMs, toMs int64, maxMinutes int32, now time.Time) error {
	if toMs < now.Add(-tailLiveSlack).UnixMilli() {
		return Detail(ErrQueryInvalid, "a live tail must end at the current time; use a normal search for past time ranges")
	}
	window := time.Duration(maxMinutes)*time.Minute + tailWindowSlack
	if fromMs < now.Add(-window).UnixMilli() {
		return Detail(ErrQueryInvalid, "a live tail can only look back %d minutes; use a normal search or export for older logs", maxMinutes)
	}
	return nil
}

// GatewayDeps 查询网关的依赖。
type GatewayDeps struct {
	Datasources DatasourceRepo
	Scopes      *ScopeCalculator
	Plane       Plane
	Perms       Permissions
	Settings    *SettingCache
	Audits      *AuditUsecase
	Log         *slog.Logger
}

// Gateway 查询网关：日志与链路两个用例共用同一个实例（并发闸按用户算，不分信号）。
type Gateway struct {
	d       GatewayDeps
	gates   userGates
	exports exportLedger
}

// NewGateway new a Gateway.
func NewGateway(d GatewayDeps) *Gateway { return &Gateway{d: d} }

// queryCall 一次查询的描述：各操作填好交给 runQuery。
type queryCall struct {
	// op 内部操作名（tc.Op*）；signal 该操作所属的信号（数据源的信号须与之一致）。
	op     string
	signal int32
	// datasourceID 请求里的数据源 ID。
	datasourceID string
	// fromMs / toMs 查询的时间范围；都为 0 表示该操作没有（或没给）时间范围，不查跨度。
	fromMs, toMs int64
	// native / export / unmask 请求要的三项能力，各需对应的接口权限。
	native, export, unmask bool
	// tail 实时追踪的轮询：时间范围须贴着此刻（checkTailWindow）。
	tail bool
	// tailKey 非空表示这次轮询的审计按它归并（见 tailAuditKey）；只影响审计归并。
	tailKey string
	// exportKey 导出的进度键（exportKeyOf）；exportFirst 这是导出的第一页（重置进度）。
	exportKey   string
	exportFirst bool
	// query 查询体：放进信封转发，同时作为审计里的查询内容（不含任何凭据：只有调用者自己填的条件）。
	query any
	// validate 与数据源无关的形态校验（tc 的各 Validate）；可空。
	validate func() error
	// check 取到数据源之后的附加校验；可空。
	check func(ds *Datasource) error
}

// runQuery 执行一次查询。count 从结果里取审计用的行数与复核丢弃数。
func runQuery[R any](ctx context.Context, g *Gateway, caller Caller, c queryCall, count func(*R) (rows, dropped int)) (res *R, err error) {
	// 未部署 / 未配置：快速失败，不读库也不记审计（模块没启用，没有可审计的查询）。
	if !g.d.Plane.Configured() {
		return nil, ErrPlaneUnavailable
	}
	start := time.Now()
	rec := g.newAudit(caller, c)
	defer func() {
		// 导出与查看未脱敏内容的审计同步落库，写不进就不给结果（fail closed）；其余走缓冲。
		if aerr := g.finishAudit(ctx, rec, c, start, err); aerr != nil {
			res, err = nil, ErrAuditUnavailable
		}
	}()

	ds, scope, err := g.authorize(ctx, caller, c, rec)
	if err != nil {
		return nil, err
	}
	st, err := g.d.Settings.Get(ctx)
	if err != nil {
		return nil, err
	}
	if c.tail {
		if err := checkTailWindow(c.fromMs, c.toMs, st.TailMaxMinutes, start); err != nil {
			return nil, err
		}
	}
	exportKey := ""
	if c.export && c.exportKey != "" {
		exportKey = caller.UserID + "|" + c.exportKey
		if err := g.exports.check(exportKey, c.exportFirst, int64(st.ExportMaxRows), start); err != nil {
			return nil, err
		}
	}
	leave, err := g.gates.enter(ctx, caller.UserID, int(st.UserConcurrency))
	if err != nil {
		return nil, err
	}
	defer leave()

	raw, err := g.forward(ctx, c, ds, scope, st)
	if err != nil {
		return nil, err
	}
	out := new(R)
	if err := json.Unmarshal(raw, out); err != nil {
		g.d.Log.ErrorContext(ctx, "telemetry data plane returned a malformed result", "op", c.op, "error", err)
		return nil, PlaneUnavailable("the telemetry data plane returned a malformed result")
	}
	rows, dropped := count(out)
	rec.Rows, rec.Dropped = clampInt32(rows), clampInt32(dropped)
	if exportKey != "" {
		g.exports.add(exportKey, rows, time.Now())
	}
	return out, nil
}

// authorize 流程的前半段：校验 → 取数据源 → 数据范围 → 数据源状态 → 细粒度权限。返回的 Scope 一定不是「无权」。
// 任何判定出错（仓储故障）都原样返回错误：fail closed，不放行。
func (g *Gateway) authorize(ctx context.Context, caller Caller, c queryCall, rec *QueryAudit) (*Datasource, tc.Scope, error) {
	if caller.UserID == "" {
		return nil, tc.Scope{}, ErrForbidden
	}
	if !idgen.IsUUID(c.datasourceID) {
		return nil, tc.Scope{}, Detail(ErrQueryInvalid, "datasource_id is not a valid id")
	}
	if c.validate != nil {
		if err := c.validate(); err != nil {
			return nil, tc.Scope{}, contractError(err)
		}
	}
	ds, err := g.d.Datasources.Get(ctx, c.datasourceID)
	if errors.Is(err, ErrDatasourceNotFound) {
		// 不存在的数据源对非管理员与「没有范围」是同一个 403：不让人拿 ID 试出数据源是否存在。
		if admin, aerr := g.d.Scopes.IsAdmin(ctx, caller.UserID); aerr != nil {
			return nil, tc.Scope{}, aerr
		} else if !admin {
			return nil, tc.Scope{}, ErrScopeDenied
		}
	}
	if err != nil {
		return nil, tc.Scope{}, err
	}
	rec.DatasourceName = ds.Name
	// 数据范围先于一切与数据源状态有关的判定：在这个数据源上没有范围的人一律 403，不让他从「停用 409 / 信号不符
	// 400 / 跨度超限 400」与「正常 403」的差别里看出数据源的状态与配置。
	scope, err := g.d.Scopes.For(ctx, caller.UserID, ds)
	if err != nil {
		return nil, tc.Scope{}, err
	}
	if scope.Denied() {
		return nil, tc.Scope{}, ErrScopeDenied
	}
	switch {
	case !ds.Enabled:
		return nil, tc.Scope{}, ErrDatasourceDisabled
	case ds.Signal != c.signal:
		return nil, tc.Scope{}, Detail(ErrUnsupported, "the datasource does not serve this kind of query")
	}
	if c.fromMs != 0 || c.toMs != 0 {
		if err := tc.CheckRange(c.fromMs, c.toMs, ds.Spec.Limits.WithDefaults().MaxRangeHours); err != nil {
			return nil, tc.Scope{}, contractError(err)
		}
	}
	if c.check != nil {
		if err := c.check(ds); err != nil {
			return nil, tc.Scope{}, err
		}
	}
	// 细粒度权限：请求里的标记只是「想要」，能不能要由接口权限说了算。
	for _, p := range []struct {
		want bool
		can  func(context.Context, string) (bool, error)
		what string
	}{
		{c.native, g.d.Perms.CanNative, "native queries"},
		{c.export, g.d.Perms.CanExport, "exporting logs"},
		{c.unmask, g.d.Perms.CanUnmask, "viewing unmasked content"},
	} {
		if !p.want {
			continue
		}
		ok, err := p.can(ctx, caller.UserID)
		if err != nil {
			return nil, tc.Scope{}, err
		}
		if !ok {
			return nil, tc.Scope{}, Detail(ErrForbidden, "you are not allowed to use %s", p.what)
		}
	}
	return ds, scope, nil
}

// forward 组装信封并转发到数据面。超时取设置里的 query_timeout_seconds；调用方取消时取消随 ctx 传到数据面。
func (g *Gateway) forward(ctx context.Context, c queryCall, ds *Datasource, scope tc.Scope, st tc.Settings) (json.RawMessage, error) {
	env, err := tc.NewEnvelope(ds.ID, scope, c.query)
	if err != nil {
		return nil, Detail(ErrQueryInvalid, "the query cannot be encoded")
	}
	// 范围太大装不进信封：数据面会整个拒收，这里先给出明确的原因。
	if len(env.Query)+scopeBytes(scope)+envelopeSlack > tc.MaxEnvelopeBytes {
		return nil, Detail(ErrScopeTooComplex, "data scope is too large to be sent with the query")
	}
	env.Unmask = c.unmask
	env.TimeoutMs = st.QueryTimeoutSeconds * 1000
	cctx, cancel := context.WithTimeout(ctx, time.Duration(st.QueryTimeoutSeconds)*time.Second+forwardGrace)
	defer cancel()
	raw, err := g.d.Plane.Call(cctx, c.op, env)
	switch {
	case err == nil:
		return raw, nil
	case ctx.Err() != nil: // 调用方走了
		return nil, ctx.Err()
	case cctx.Err() != nil || errors.Is(err, context.DeadlineExceeded):
		return nil, ErrQueryTimeout
	}
	return nil, g.sanitize(ctx, c.op, ds.ID, err)
}

// sanitize 数据面返回的错误在透给调用者之前过一遍：5xx 与「地址被出站策略拒绝」的说明可能带后端地址或内部细节，
// 换成该 reason 的固定文案（原文只进服务端日志）；4xx 的说明（查询语法哪里不对等）原样保留。
func (g *Gateway) sanitize(ctx context.Context, op, datasourceID string, err error) error {
	ke := kerrors.FromError(err)
	if ke.Code < 500 && ke.Reason != ErrDatasourceAddressBlocked.Reason {
		return err
	}
	g.d.Log.WarnContext(ctx, "telemetry query failed", "op", op, "datasource_id", datasourceID, "reason", ke.Reason, "error", ke.Message)
	for _, s := range []*kerrors.Error{ErrPlaneUnavailable, ErrDatasourceUnreachable, ErrDatasourceAddressBlocked, ErrQueryTimeout, ErrSecretUnavailable} {
		if ke.Reason == s.Reason {
			return s
		}
	}
	return kerrors.New(int(ke.Code), ke.Reason, "the query failed on the telemetry data plane")
}

// newAudit 起一条审计记录（结果在 finishAudit 里补）。数据源 ID 只在形态合法时记：列是 uuid。
func (g *Gateway) newAudit(caller Caller, c queryCall) *QueryAudit {
	rec := &QueryAudit{
		UserID: caller.UserID, Username: caller.Username, ClientIP: caller.ClientIP,
		Signal: c.signal, Op: c.op, Export: c.export, Native: c.native, Unmask: c.unmask,
		Query: auditQuery(c.query),
	}
	if idgen.IsUUID(c.datasourceID) {
		rec.DatasourceID = c.datasourceID
	}
	if c.fromMs > 0 && c.toMs > 0 {
		from, to := time.UnixMilli(c.fromMs), time.UnixMilli(c.toMs)
		rec.FromTime, rec.ToTime = &from, &to
	}
	return rec
}

// finishAudit 补上结果并记审计：导出与查看未脱敏内容同步落库（返回写入错误）；轮询按归并键去重；其余交给缓冲
// （异步落库，不阻塞请求）。
func (g *Gateway) finishAudit(ctx context.Context, rec *QueryAudit, c queryCall, start time.Time, err error) error {
	rec.Status, rec.Reason = auditOutcome(err)
	rec.DurationMs = clampInt32(int(time.Since(start) / time.Millisecond))
	switch {
	case c.export || c.unmask:
		return g.d.Audits.RecordNow(ctx, rec)
	case c.tailKey != "":
		g.d.Audits.RecordTail(ctx, rec, c.tailKey)
	default:
		g.d.Audits.Record(ctx, rec)
	}
	return nil
}

// auditOutcome 由查询的结局得出审计的结果与原因：无权（没有数据范围、缺少细粒度权限）是「拒绝」，其余错误是「失败」。
func auditOutcome(err error) (status int32, reason string) {
	switch {
	case err == nil:
		return tc.AuditOK, ""
	case errors.Is(err, context.Canceled):
		return tc.AuditFailed, auditReasonCanceled
	case errors.Is(err, context.DeadlineExceeded):
		return tc.AuditFailed, ErrQueryTimeout.Reason
	}
	reason = kerrors.Reason(err)
	if reason == ErrForbidden.Reason || reason == ErrScopeDenied.Reason {
		return tc.AuditDenied, reason
	}
	return tc.AuditFailed, reason
}

// auditQuery 审计里的查询内容：查询体的 JSON，去掉游标与上下文定位键——它们是不透明串（各至多几 KB），
// 既不是「查了什么」，还会把真正的条件挤出 4KB 的预算。
func auditQuery(query any) json.RawMessage {
	raw, err := json.Marshal(query)
	if err != nil || len(raw) < 2 || raw[0] != '{' {
		return json.RawMessage("{}")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return json.RawMessage("{}")
	}
	delete(fields, "cursor")
	delete(fields, "context_key")
	if out, err := json.Marshal(fields); err == nil {
		return out
	}
	return raw
}

// scopeBytes 范围序列化后的大致字节数（只为判断装不装得进信封，不求精确）。
func scopeBytes(s tc.Scope) int {
	n := 0
	for _, g := range s.Grants {
		for _, c := range g.Conds {
			n += len(c.Field) + 32
			for _, v := range c.Values {
				n += len(v) + 3
			}
		}
	}
	return n
}

// contractError 把契约层的错误（*tc.Error：校验、范围规整）换成同 reason、同状态码的业务错误；其它错误原样返回。
func contractError(err error) error {
	var e *tc.Error
	if errors.As(err, &e) {
		return kerrors.New(e.Status(), e.Reason, e.Message)
	}
	return err
}

// clampInt32 把计数夹进 int32（审计列是 integer）。
func clampInt32(n int) int32 {
	const maxInt32 = 1<<31 - 1
	switch {
	case n < 0:
		return 0
	case n > maxInt32:
		return maxInt32
	}
	return int32(n)
}
