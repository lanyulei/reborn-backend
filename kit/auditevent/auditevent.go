// Package auditevent 是各模块「变更记录」的统一写入口：谁在什么时候对哪个对象做了什么、改了哪些内容，
// 全部落到同一张表 audit_event，由审计中心的「变更记录」页统一检索。
//
// 接入一个新模块只要两步：
//
//  1. 声明模块（MustModule）：模块码、名称、会出现的对象类型与动作及其显示名；core 把它加进模块清单
//     （core/internal/biz/audit_modules.go），审计中心的筛选项与显示名就都有了。
//  2. 在改数据的地方记一条：有用例层事务的用 Module.Record（与业务同事务，业务提交 = 记录必然落库）；
//     仓储自己开事务、用例层拿不到事务句柄的用 Module.RecordDetached（提交后旁路写，失败只记日志）；
//     data 层手里是驱动事务的用 Module.Statement 取语句自己执行。
//
// 操作人、登录名、来源 IP、请求 ID 缺省取自 ctx（kit/operator），调用方不用自己传。请求 ID 就是那次调用在
// 操作日志里的日志 ID，两边据此互相跳转。
//
// 不适合放进来的：量很大或结构专用的记录（接口操作日志、登录日志、资源实例变更历史、容器操作审计、
// 日志链路查询审计）各有自己的表与分区策略。本包零驱动依赖，biz 层可以直接 import。
package auditevent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/operator"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// Table 变更记录表名。
const Table = "audit_event"

// 各列的宽度上限（与迁移里的列宽一致）：超长的值按 UTF-8 边界截断，不让一条留痕把业务事务带回滚。
const (
	maxCode       = 32
	maxAction     = 64
	maxObjectID   = 255
	maxObjectName = 255
	maxScope      = 255
	maxSummary    = 500
	maxOperator   = 64
	maxClientIP   = 64
	maxRequestID  = 64
	// maxDetailBytes 变更明细（JSON）的上限；超过的只留一个说明，不落原文。
	maxDetailBytes = 32 << 10
	// detachedTimeout 提交后旁路写的上界。
	detachedTimeout = 5 * time.Second
)

// Object 模块里会出现的一种对象类型及其显示名。
type Object struct {
	// Type 对象类型码（小写字母、数字、下划线）。
	Type string
	// Name 显示名。
	Name string
}

// Action 模块里会出现的一种动作及其显示名。
type Action struct {
	// Code 动作码（小写字母、数字、下划线、点）。
	Code string
	// Name 显示名。
	Name string
}

// Module 一个接入变更记录的模块。零值不可用，用 MustModule 构造；构造后只读。
type Module struct {
	code, name string
	objects    []Object
	actions    []Action
}

var (
	codePattern   = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)
	actionPattern = regexp.MustCompile(`^[a-z][a-z0-9_.]{0,63}$`)
)

// NewModule 构造模块并核对声明：模块码 / 对象类型码 / 动作码的格式，显示名非空，同一模块内不重复，
// 至少一种对象类型与一种动作。
func NewModule(code, name string, objects []Object, actions []Action) (Module, error) {
	if !codePattern.MatchString(code) {
		return Module{}, fmt.Errorf("auditevent: module code %q must match %s", code, codePattern)
	}
	if strings.TrimSpace(name) == "" {
		return Module{}, fmt.Errorf("auditevent: module %s has no name", code)
	}
	if len(objects) == 0 || len(actions) == 0 {
		return Module{}, fmt.Errorf("auditevent: module %s must declare at least one object type and one action", code)
	}
	seen := map[string]struct{}{}
	for _, o := range objects {
		if !codePattern.MatchString(o.Type) || strings.TrimSpace(o.Name) == "" {
			return Module{}, fmt.Errorf("auditevent: module %s: invalid object type %q (%q)", code, o.Type, o.Name)
		}
		if _, dup := seen[o.Type]; dup {
			return Module{}, fmt.Errorf("auditevent: module %s: duplicate object type %q", code, o.Type)
		}
		seen[o.Type] = struct{}{}
	}
	clear(seen)
	for _, a := range actions {
		if !actionPattern.MatchString(a.Code) || strings.TrimSpace(a.Name) == "" {
			return Module{}, fmt.Errorf("auditevent: module %s: invalid action %q (%q)", code, a.Code, a.Name)
		}
		if _, dup := seen[a.Code]; dup {
			return Module{}, fmt.Errorf("auditevent: module %s: duplicate action %q", code, a.Code)
		}
		seen[a.Code] = struct{}{}
	}
	return Module{code: code, name: name, objects: slices.Clone(objects), actions: slices.Clone(actions)}, nil
}

// MustModule 同 NewModule，声明不合法时 panic：模块是写在代码里的静态声明，写错应当在进程启动（包初始化）
// 与测试里立刻暴露。
func MustModule(code, name string, objects []Object, actions []Action) Module {
	m, err := NewModule(code, name, objects, actions)
	if err != nil {
		panic(err)
	}
	return m
}

// Code 模块码。
func (m Module) Code() string { return m.code }

// Name 模块显示名。
func (m Module) Name() string { return m.name }

// Objects 声明的对象类型（副本）。
func (m Module) Objects() []Object { return slices.Clone(m.objects) }

// Actions 声明的动作（副本）。
func (m Module) Actions() []Action { return slices.Clone(m.actions) }

// Knows 报告对象类型与动作是否都在声明里。
func (m Module) Knows(objectType, action string) bool {
	return slices.ContainsFunc(m.objects, func(o Object) bool { return o.Type == objectType }) &&
		slices.ContainsFunc(m.actions, func(a Action) bool { return a.Code == action })
}

// Entry 一条变更记录。
type Entry struct {
	// ObjectType 对象类型码（模块声明里的一种）。
	ObjectType string
	// ObjectID 对象标识：主键或业务编码。
	ObjectID string
	// ObjectName 对象名称的快照（对象删除后仍可读）；可空。
	ObjectName string
	// Scope 对象所属的上一级，用于按范围筛选（如值班记录所属的值班组、字段所属的模型）；可空。
	Scope string
	// Action 动作码（模块声明里的一种）。
	Action string
	// Summary 一句话描述；可空。
	Summary string
	// Detail 变更明细，能被 encoding/json 编码成一个 JSON 对象的值（map / struct）；nil = 没有明细。
	// 改动前后的内容建议用 Diff 生成。键名像凭据的取值落库前换成 ***。
	Detail any

	// 以下四项缺省取自 ctx（kit/operator）；后台任务、数据面这类 ctx 里没有的场景可以显式给出，非空即覆盖。

	// OperatorID 操作人用户 ID（UUID）；后台任务留空。
	OperatorID string
	// OperatorName 操作人登录名的快照。
	OperatorName string
	// ClientIP 来源 IP。
	ClientIP string
	// RequestID 请求 ID（= 操作日志的日志 ID）；后台任务留空或填任务标识。
	RequestID string
}

// ErrInvalidEntry 记录缺少必填项（对象类型、对象标识、动作）。
var ErrInvalidEntry = errors.New("auditevent: object type, object id and action are required")

const insertSQL = `INSERT INTO ` + Table + `
	(id, module, object_type, object_id, object_name, scope, action, summary, detail, operator_id, operator_name, client_ip, request_id)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, $10, $11, $12, $13)`

// Statement 生成写入这条记录的语句与实参，供手里是驱动事务（pgx.Tx）的 data 层自己执行。
// 记录时间取数据库时钟（列缺省值）。
func (m Module) Statement(ctx context.Context, e Entry) (sql string, args []any, err error) {
	if m.code == "" {
		return "", nil, errors.New("auditevent: zero Module; construct it with MustModule")
	}
	if e.ObjectType == "" || e.ObjectID == "" || e.Action == "" {
		return "", nil, ErrInvalidEntry
	}
	if !m.Knows(e.ObjectType, e.Action) {
		// 声明漏了只影响筛选项与显示名，记录本身照写：不能因为一处声明疏漏让业务写失败。
		slog.WarnContext(ctx, "auditevent: object type or action not declared by module",
			"module", m.code, "object_type", e.ObjectType, "action", e.Action)
	}
	detail, err := encodeDetail(e.Detail)
	if err != nil {
		return "", nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return "", nil, fmt.Errorf("auditevent: generate id: %w", err)
	}
	actor := operator.ActorFrom(ctx)
	operatorID := firstNonEmpty(e.OperatorID, operator.FromContext(ctx))
	operatorName := firstNonEmpty(e.OperatorName, actor.Name)
	var operatorArg any
	if idgen.IsUUIDFold(operatorID) {
		operatorArg = operatorID
	} else if operatorName == "" {
		// 不是 UUID 的操作人标识（机器账号名之类）进不了 uuid 列，当作名字留下。
		operatorName = operatorID
	}
	return insertSQL, []any{
		id, m.code, clean(e.ObjectType, maxCode), clean(e.ObjectID, maxObjectID), clean(e.ObjectName, maxObjectName),
		clean(e.Scope, maxScope), clean(e.Action, maxAction), clean(e.Summary, maxSummary), detail,
		operatorArg, clean(operatorName, maxOperator), clean(firstNonEmpty(e.ClientIP, actor.IP), maxClientIP),
		clean(firstNonEmpty(e.RequestID, operator.RequestID(ctx)), maxRequestID),
	}, nil
}

// Record 在调用方的事务里写一条变更记录：业务提交则记录必然落库，业务回滚则不留记录。
func (m Module) Record(ctx context.Context, tx txrun.Tx, e Entry) error {
	sql, args, err := m.Statement(ctx, e)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, sql, args...); err != nil {
		return fmt.Errorf("auditevent: insert %s %s: %w", m.code, e.Action, err)
	}
	return nil
}

// RecordDetached 在业务提交之后旁路写一条变更记录：单独的小事务，不随请求取消而丢，写失败只记日志、
// 不向调用方报错（业务已经生效，不能再报失败）。只给用例层拿不到业务事务句柄的写路径用；拿得到的用 Record。
func (m Module) RecordDetached(ctx context.Context, txs txrun.Manager, e Entry) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachedTimeout)
	defer cancel()
	if err := txs.WithinTx(ctx, func(tx txrun.Tx) error { return m.Record(ctx, tx, e) }); err != nil {
		slog.WarnContext(ctx, "auditevent: detached record lost", "module", m.code,
			"object_type", e.ObjectType, "object_id", e.ObjectID, "action", e.Action, "error", err)
	}
}

// Diff 比较改动前后的两份快照，返回只含变化键的明细 {"before": {...}, "after": {...}}；changed 为 false
// 表示两份完全相同（调用方通常据此不记）。某一侧为 nil 表示新建 / 删除：另一侧整份进明细。
// 取值按 JSON 编码后的结果比较，所以 int 与 float64、[]string 与 []any 这类编码相同的值视为相等。
func Diff(before, after map[string]any) (detail map[string]any, changed bool) {
	switch {
	case before == nil && after == nil:
		return nil, false
	case before == nil:
		return map[string]any{"after": after}, true
	case after == nil:
		return map[string]any{"before": before}, true
	}
	b, a := map[string]any{}, map[string]any{}
	for key, old := range before {
		next, ok := after[key]
		if !ok || !sameJSON(old, next) {
			b[key], a[key] = old, next
		}
	}
	for key, next := range after {
		if _, ok := before[key]; !ok {
			b[key], a[key] = nil, next
		}
	}
	if len(a) == 0 {
		return nil, false
	}
	return map[string]any{"before": b, "after": a}, true
}

func sameJSON(x, y any) bool {
	xb, xerr := json.Marshal(x)
	yb, yerr := json.Marshal(y)
	return xerr == nil && yerr == nil && bytes.Equal(xb, yb)
}

// secretField 凭据类字段名（snake_case）：显式清单 + 几个后缀。不用宽泛的 `*_key`——definition_key、
// workflow_key 这类是业务标识，抹掉就看不出改了哪个对象。
var secretField = regexp.MustCompile(`(?i)^(password|passwd|secret|secrets|token|tokens|credential|credentials|kubeconfig|authorization|headers|cookie|` +
	`api_key|apikey|access_key|secret_key|private_key|ssh_key|client_key|send_key|sign_key|signing_key|sign_secret|encryption_key|master_key|` +
	`access_token|refresh_token|bearer_token|id_token|client_secret|become_secret|webhook_secret|plain|plaintext)$|` +
	`(_password|_passwd|_secret|_token)$`)

// SecretField 报告字段名是否是凭据类（取值不得进审计）。接口操作日志的请求打码与变更明细的打码共用这一份清单：
// 新加凭据字段时要么按这些名字起，要么追加到清单。
func SecretField(name string) bool { return secretField.MatchString(name) }

const masked = "***"

// encodeDetail 把明细编码成 JSON 对象文本：键名像凭据的取值换成 ***，去掉 jsonb 存不下的 NUL，超长只留说明。
func encodeDetail(detail any) (string, error) {
	if detail == nil {
		return "{}", nil
	}
	raw, err := json.Marshal(detail)
	if err != nil {
		return "", fmt.Errorf("auditevent: encode detail: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber() // 大整数（ID、计数）原样保留，不经 float64 走样
	var tree any
	if err := dec.Decode(&tree); err != nil {
		return "", fmt.Errorf("auditevent: decode detail: %w", err)
	}
	obj, ok := tree.(map[string]any)
	if !ok {
		if tree == nil {
			return "{}", nil
		}
		return "", errors.New("auditevent: detail must encode to a JSON object")
	}
	out, err := json.Marshal(scrub(obj))
	if err != nil {
		return "", fmt.Errorf("auditevent: encode detail: %w", err)
	}
	if len(out) > maxDetailBytes {
		return fmt.Sprintf(`{"_truncated":true,"_size":%d}`, len(out)), nil
	}
	return string(out), nil
}

// scrub 递归处理解码后的 JSON 值：凭据键打码，字符串与键名去 NUL。
func scrub(v any) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, val := range t {
			k = strings.ReplaceAll(k, "\x00", "")
			if SecretField(k) && val != nil {
				out[k] = masked
				continue
			}
			out[k] = scrub(val)
		}
		return out
	case []any:
		for i := range t {
			t[i] = scrub(t[i])
		}
		return t
	case string:
		return strings.ReplaceAll(t, "\x00", "")
	default:
		return v
	}
}

// clean 文本列的落库取值：剔除非法 UTF-8 与 NUL（PG 拒绝），再按 UTF-8 边界截断到列宽（按字符计，与
// varchar(n) 的口径一致）。
func clean(s string, limit int) string {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "")
	}
	if strings.IndexByte(s, 0) >= 0 {
		s = strings.ReplaceAll(s, "\x00", "")
	}
	if utf8.RuneCountInString(s) <= limit {
		return s
	}
	n := 0
	for i := range s {
		if n == limit {
			return s[:i]
		}
		n++
	}
	return s
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
