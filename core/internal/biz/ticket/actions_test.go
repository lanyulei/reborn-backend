package biz

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/core/internal/pkg/formschema"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// testHandlers 登记内置的「绑定角色」与「变更资源状态」（校验不需要依赖）。
var testHandlers = ActionHandlers{
	ActionBindRole:       NewBindRoleHandler(nil, nil, nil),
	ActionCmdbTransition: NewCmdbTransitionHandler(nil),
}

// 自动动作的配置校验：没有动作时清成零值；绑定角色须引用一个来源为角色的平台数据字段，给谁绑定须是人员字段。
func TestValidateCompleteAction(t *testing.T) {
	t.Parallel()
	form := []FormField{
		{Code: "roles", Name: "角色", Type: formschema.TypeRef, Source: SourceRole, Multiple: true},
		{Code: "host", Name: "主机", Type: formschema.TypeRef, Source: SourceCI},
		{Code: "who", Name: "使用人", Type: formschema.TypeUser},
		{Code: "reason", Name: "原因", Type: formschema.TypeString},
	}
	for name, c := range map[string]struct {
		in   CompleteAction
		want CompleteAction
		bad  bool
	}{
		"none":                 {CompleteAction{RoleField: "roles"}, CompleteAction{}, false},
		"bind to the creator":  {CompleteAction{Kind: ActionBindRole, RoleField: " roles "}, CompleteAction{Kind: ActionBindRole, RoleField: "roles"}, false},
		"bind to a form user":  {CompleteAction{Kind: ActionBindRole, RoleField: "roles", UserField: "who"}, CompleteAction{Kind: ActionBindRole, RoleField: "roles", UserField: "who"}, false},
		"unknown kind":         {CompleteAction{Kind: "run_job"}, CompleteAction{}, true},
		"no role field":        {CompleteAction{Kind: ActionBindRole}, CompleteAction{}, true},
		"missing role field":   {CompleteAction{Kind: ActionBindRole, RoleField: "nope"}, CompleteAction{}, true},
		"not a role field":     {CompleteAction{Kind: ActionBindRole, RoleField: "host"}, CompleteAction{}, true},
		"user field not users": {CompleteAction{Kind: ActionBindRole, RoleField: "roles", UserField: "reason"}, CompleteAction{}, true},
		"retire a resource":    {CompleteAction{Kind: ActionCmdbTransition, CIField: " host ", TargetStatus: "Retired"}, CompleteAction{Kind: ActionCmdbTransition, CIField: "host", TargetStatus: "retired"}, false},
		"activate a resource":  {CompleteAction{Kind: ActionCmdbTransition, CIField: "host", TargetStatus: "active"}, CompleteAction{Kind: ActionCmdbTransition, CIField: "host", TargetStatus: "active"}, false},
		"no ci field":          {CompleteAction{Kind: ActionCmdbTransition, TargetStatus: "retired"}, CompleteAction{}, true},
		"not a ci field":       {CompleteAction{Kind: ActionCmdbTransition, CIField: "roles", TargetStatus: "retired"}, CompleteAction{}, true},
		"planning as target":   {CompleteAction{Kind: ActionCmdbTransition, CIField: "host", TargetStatus: "planning"}, CompleteAction{}, true},
		"unknown target":       {CompleteAction{Kind: ActionCmdbTransition, CIField: "host", TargetStatus: "gone"}, CompleteAction{}, true},
	} {
		tpl := &Template{Form: form, CompleteAction: c.in}
		err := validateCompleteAction(testHandlers, tpl)
		if c.bad {
			if !errors.Is(err, ErrTemplateInvalid) {
				t.Errorf("%s: error = %v, want ErrTemplateInvalid", name, err)
			}
			continue
		}
		if err != nil || tpl.CompleteAction != c.want {
			t.Errorf("%s: action = %+v, err %v; want %+v", name, tpl.CompleteAction, err, c.want)
		}
	}
}

// 启用的模板配了自动绑定角色：角色字段必须圈定可选的角色；停用的模板不要求。
func TestValidateCompleteAction_RoleWhitelist(t *testing.T) {
	t.Parallel()
	tpl := func(status int32, items []string) *Template {
		return &Template{
			Status:         status,
			CompleteAction: CompleteAction{Kind: ActionBindRole, RoleField: "roles"},
			Form:           []FormField{{Code: "roles", Name: "角色", Type: formschema.TypeRef, Source: SourceRole, RefItems: items}},
		}
	}
	if err := validateCompleteAction(testHandlers, tpl(TemplateEnabled, nil)); !errors.Is(err, ErrTemplateInvalid) {
		t.Fatalf("enabled without a whitelist: error = %v, want ErrTemplateInvalid", err)
	}
	if err := validateCompleteAction(testHandlers, tpl(TemplateDisabled, nil)); err != nil {
		t.Fatalf("disabled without a whitelist: error = %v", err)
	}
	if err := validateCompleteAction(testHandlers, tpl(TemplateEnabled, []string{"018f3e1a-0e10-7000-8000-000000000001"})); err != nil {
		t.Fatalf("enabled with a whitelist: error = %v", err)
	}
}

type oneTicket struct {
	TicketReader
	t *Ticket
}

func (r oneTicket) Get(context.Context, string) (*Ticket, error) { return r.t, nil }

// finishRecorder 动作仓储的替身：Claim 交出预置的动作，记录落账结果（Retry 记为待执行并保存退避）。
type finishRecorder struct {
	ActionStore
	action           *Action
	status           int32
	message, comment string
	backoff          time.Duration
}

func (f *finishRecorder) Claim(context.Context, int, time.Duration) ([]*Action, error) {
	if f.action == nil {
		return nil, nil
	}
	return []*Action{f.action}, nil
}

func (f *finishRecorder) Finish(_ context.Context, _ *Action, status int32, message, _, comment string) error {
	f.status, f.message, f.comment = status, message, comment
	return nil
}

func (f *finishRecorder) Retry(_ context.Context, _ *Action, backoff time.Duration, message string) error {
	f.status, f.message, f.backoff = ActionPending, message, backoff
	return nil
}

type bindRecorder struct{ bound []string }

func (b *bindRecorder) AddRole(_ context.Context, userID, roleID string) error {
	b.bound = append(b.bound, userID+"→"+roleID)
	return nil
}

// enabledRoles 角色来源的替身：只有 enabled 里的角色此刻存在并启用（同时遵守字段圈定的可选角色）。
type enabledRoles struct {
	RefSource
	enabled []string
}

func (s enabledRoles) Resolve(_ context.Context, _ string, f *FormField, ids []string) ([]RefOption, error) {
	var out []RefOption
	for _, id := range ids {
		if slices.Contains(s.enabled, id) && slices.Contains(f.RefItems, id) {
			out = append(out, RefOption{Value: id, Label: id})
		}
	}
	return out, nil
}

// 自动绑定角色在执行时按表单快照复核：角色此刻被停用 / 删除、不在圈定之内、或字段没有圈定可选角色，
// 都不绑定并直接落为失败（不重试）；领取次数超过上限仍未落结果的动作不再执行。
func TestRunAction_RechecksBeforeBinding(t *testing.T) {
	const roleA, roleB = "0190a000-0000-7000-8000-00000000000a", "0190a000-0000-7000-8000-00000000000b"
	ticket := func(limit []string, picked ...any) *Ticket {
		return &Ticket{
			ID: "t1", Creator: "u1",
			Form:           []FormField{{Code: "role", Name: "角色", Type: formschema.TypeRef, Source: SourceRole, Multiple: true, RefItems: limit}},
			Data:           map[string]any{"role": picked},
			CompleteAction: CompleteAction{Kind: ActionBindRole, RoleField: "role"},
		}
	}
	for _, c := range []struct {
		name     string
		t        *Ticket
		enabled  []string
		attempts int32
		want     int32
		bound    int
	}{
		{"role still enabled and allowed", ticket([]string{roleA}, roleA), []string{roleA}, 1, ActionDone, 1},
		{"role disabled since the ticket was filed", ticket([]string{roleA}, roleA), nil, 1, ActionFailed, 0},
		{"one of two roles is gone: nothing is bound", ticket([]string{roleA, roleB}, roleA, roleB), []string{roleA}, 1, ActionFailed, 0},
		{"role outside the allowed roles", ticket([]string{roleA}, roleB), []string{roleA, roleB}, 1, ActionFailed, 0},
		{"field not limited to specific roles", ticket(nil, roleA), []string{roleA}, 1, ActionFailed, 0},
		{"claimed more often than the limit without ever finishing", ticket([]string{roleA}, roleA), []string{roleA}, actionMaxAttempts + 1, ActionFailed, 0},
	} {
		store, binder := &finishRecorder{action: &Action{ID: "a1", TicketID: "t1", Kind: ActionBindRole, Attempts: c.attempts}}, &bindRecorder{}
		uc := &Usecase{
			reader: oneTicket{t: c.t}, dir: namesStub{},
			ext: Extensions{
				Actions:  store,
				Handlers: ActionHandlers{ActionBindRole: NewBindRoleHandler(binder, RefSources{SourceRole: enabledRoles{enabled: c.enabled}}, namesStub{})},
				Log:      slog.New(slog.DiscardHandler),
			},
		}
		if _, err := uc.RunActions(context.Background()); err != nil {
			t.Fatalf("%s: RunActions() error = %v", c.name, err)
		}
		if store.status != c.want || len(binder.bound) != c.bound {
			t.Errorf("%s: status = %d (%s), bound = %v; want status %d and %d bindings", c.name, store.status, store.message, binder.bound, c.want, c.bound)
		}
		if c.want == ActionFailed && store.comment == "" {
			t.Errorf("%s: a failed action must leave a system comment", c.name)
		}
	}
}

type namesStub struct{ Directory }

func (namesStub) UserNames(context.Context, []string) (map[string]string, error) {
	return map[string]string{}, nil
}

type templateCatalog struct {
	CatalogReader
	tpl *Template
}

func (c templateCatalog) GetTemplate(context.Context, string) (*Template, error) {
	if c.tpl == nil {
		return nil, ErrTemplateNotFound
	}
	return c.tpl, nil
}

type leadersStub struct {
	Directory
	leaders []string
}

func (leadersStub) UserNames(context.Context, []string) (map[string]string, error) {
	return map[string]string{}, nil
}

func (s leadersStub) DeptLeaderIDs(context.Context, string, int, string) ([]string, error) {
	return s.leaders, nil
}

func (leadersStub) DeptMemberIDs(context.Context, string, bool) ([]string, error) { return nil, nil }

// 自动动作最终失败时通知提单人与模板处理部门的负责人（去重、不设分组键、事件类型固定）；
// 还会重试的失败（未到上限）不通知；通知发不出去不影响动作已经落下的结果。
func TestRunAction_FailureNotifies(t *testing.T) {
	ticket := &Ticket{
		ID: "t1", Number: "TK-1", Title: "申请", Creator: "u1", TemplateID: "tpl",
		CompleteAction: CompleteAction{Kind: "vanished"},
	}
	newUC := func(notify *notifyStub, leaders []string, attempts int32) (*Usecase, *finishRecorder) {
		store := &finishRecorder{action: &Action{ID: "a1", TicketID: "t1", Kind: "vanished", Attempts: attempts}}
		return &Usecase{
			reader: oneTicket{t: ticket}, dir: leadersStub{leaders: leaders}, txs: &txStub{},
			catalog: templateCatalog{tpl: &Template{HandlerDept: "dept"}},
			ext: Extensions{
				Actions: store, Notify: notify, Handlers: ActionHandlers{}, Log: slog.New(slog.DiscardHandler),
			},
		}, store
	}
	// 处理器已不存在：配置不对，直接落失败 → 通知。
	notify := &notifyStub{}
	uc, store := newUC(notify, []string{"boss", "u1"}, 1)
	if _, err := uc.RunActions(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.status != ActionFailed {
		t.Fatalf("status = %d, want failed", store.status)
	}
	if len(notify.events) != 1 {
		t.Fatalf("events = %d, want 1", len(notify.events))
	}
	ev := notify.events[0]
	if ev.EventType != EventActionFailed || ev.GroupKey != "" || !slices.Equal(ev.Recipients, []string{"boss", "u1"}) {
		t.Fatalf("event = %+v", ev)
	}
	if !strings.Contains(string(ev.Payload), `"kind":"vanished"`) || !strings.Contains(string(ev.Payload), `"number":"TK-1"`) {
		t.Fatalf("payload = %s", ev.Payload)
	}

	// 通知被拒收：动作结果已落、不报错。
	ticket.Number, ticket.Title = "N4", "reject"
	uc, store = newUC(&notifyStub{}, nil, 1)
	if _, err := uc.RunActions(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.status != ActionFailed {
		t.Fatalf("status = %d, want failed even when the notification is rejected", store.status)
	}
	ticket.Number, ticket.Title = "TK-1", "申请"

	// 还会重试的失败不通知：按退避推后下次领取。
	retry := &notifyStub{}
	uc, store = newUC(retry, nil, 1)
	uc.ext.Handlers = ActionHandlers{"vanished": failingHandler{}}
	if _, err := uc.RunActions(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.status != ActionPending || store.backoff <= 0 || len(retry.events) != 0 {
		t.Fatalf("transient failure: status = %d, backoff = %s, events = %d; want pending with a backoff and no notification", store.status, store.backoff, len(retry.events))
	}
}

type failingHandler struct{}

func (failingHandler) Validate(*Template) (string, error) { return "", nil }
func (failingHandler) Strict() bool                       { return true }
func (failingHandler) Execute(context.Context, *Ticket) (string, error) {
	return "", context.DeadlineExceeded
}

// transitionRecorder 记录「变更资源状态」动作切换了哪些资源；每个资源有当前状态与类型，状态机与 cmdb 域一致。
type transitionRecorder struct {
	status map[string]string
	model  map[string]string
	moved  []string
}

func (r *transitionRecorder) TransitionCI(_ context.Context, _, _, id, to string) (string, error) {
	cur, ok := r.status[id]
	if !ok {
		return "", kerrors.NotFound("CMDB_CI_NOT_FOUND", "resource not found")
	}
	if cur == to {
		return r.model[id], nil
	}
	allowed := map[string][]string{"planning": {"active", "retired"}, "active": {"maintenance", "retired"}, "maintenance": {"active", "retired"}}
	if !slices.Contains(allowed[cur], to) {
		return "", kerrors.BadRequest("CMDB_CI_TRANSITION_INVALID", cur+" → "+to)
	}
	r.status[id] = to
	r.moved = append(r.moved, id+"→"+to)
	return r.model[id], nil
}

// 变更资源状态：逐个切换、已处于目标状态的跳过（重做幂等）；资源不存在、状态机不允许、类型不在字段限定之内都
// 直接失败不重试；已切过的保持。
func TestRunAction_CmdbTransition(t *testing.T) {
	const a, b = "0190a000-0000-7000-8000-00000000000a", "0190a000-0000-7000-8000-00000000000b"
	ticket := func(models []string, to string, picked ...any) *Ticket {
		return &Ticket{
			ID: "t1", Number: "OPS-20261214-0001", Creator: "u1",
			Form:           []FormField{{Code: "host", Name: "主机", Type: formschema.TypeRef, Source: SourceCI, Multiple: true, RefModels: models}},
			Data:           map[string]any{"host": picked},
			RefLabels:      map[string]string{a: "web-01", b: "web-02"},
			CompleteAction: CompleteAction{Kind: ActionCmdbTransition, CIField: "host", TargetStatus: to},
		}
	}
	for _, c := range []struct {
		name   string
		t      *Ticket
		status map[string]string
		want   int32
		moved  int
	}{
		{"retire two active hosts", ticket(nil, "retired", a, b), map[string]string{a: "active", b: "active"}, ActionDone, 2},
		{"one already retired: idempotent", ticket(nil, "retired", a, b), map[string]string{a: "retired", b: "active"}, ActionDone, 1},
		{"planning to active", ticket([]string{"physical_server"}, "active", a), map[string]string{a: "planning"}, ActionDone, 1},
		{"resource gone", ticket(nil, "retired", a, b), map[string]string{a: "active"}, ActionFailed, 1},
		{"retired cannot go back to active", ticket(nil, "active", a), map[string]string{a: "retired"}, ActionFailed, 0},
		{"model outside the field limit", ticket([]string{"cloud_host"}, "retired", a), map[string]string{a: "active"}, ActionFailed, 1},
		{"nothing picked", ticket(nil, "retired"), map[string]string{a: "active"}, ActionFailed, 0},
	} {
		store := &finishRecorder{action: &Action{ID: "a1", TicketID: "t1", Kind: ActionCmdbTransition, Attempts: 1}}
		rec := &transitionRecorder{status: c.status, model: map[string]string{a: "physical_server", b: "physical_server"}}
		uc := &Usecase{
			reader: oneTicket{t: c.t}, dir: namesStub{},
			ext: Extensions{
				Actions:  store,
				Handlers: ActionHandlers{ActionCmdbTransition: NewCmdbTransitionHandler(rec)},
				Log:      slog.New(slog.DiscardHandler),
			},
		}
		if _, err := uc.RunActions(context.Background()); err != nil {
			t.Fatalf("%s: RunActions() error = %v", c.name, err)
		}
		if store.status != c.want || len(rec.moved) != c.moved {
			t.Errorf("%s: status = %d (%s), moved = %v; want status %d and %d transitions", c.name, store.status, store.message, rec.moved, c.want, c.moved)
		}
		if c.want == ActionDone && !strings.Contains(store.comment, "web-01") {
			t.Errorf("%s: the system comment should name the resources, got %q", c.name, store.comment)
		}
	}
}
