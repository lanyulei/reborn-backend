package events

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/notifycontract"
)

// TestIncidentEventType 锁住故障事件名的格式：incident.<s1-s4>.<动作>，等级越界按 s4。
func TestIncidentEventType(t *testing.T) {
	t.Parallel()
	cases := []struct {
		severity int32
		action   string
		want     string
	}{
		{1, IncidentActionOpened, "incident.s1.opened"},
		{2, IncidentActionEscalated, "incident.s2.escalated"},
		{3, IncidentActionEngine, "incident.s3.engine"},
		{4, IncidentActionStale, "incident.s4.stale"},
		{0, IncidentActionOpened, "incident.s4.opened"},
		{5, IncidentActionOpened, "incident.s4.opened"},
	}
	for _, tc := range cases {
		if got := IncidentEventType(tc.severity, tc.action); got != tc.want {
			t.Errorf("IncidentEventType(%d, %s) = %q, want %q", tc.severity, tc.action, got, tc.want)
		}
	}
	if got := (&IncidentEngine{}).EventName(); got != "incident.s3.engine" {
		t.Errorf("IncidentEngine event = %q", got)
	}
	p := &IncidentEscalated{}
	p.Severity, p.Action = 1, p.NotifyAction()
	if got := p.EventName(); got != "incident.s1.escalated" {
		t.Errorf("IncidentEscalated event = %q", got)
	}
}

// TestCatalog 目录里每一项：事件名合法、载荷编码为 JSON 对象、带自检的载荷自检通过；Lookup 能按名找到。
func TestCatalog(t *testing.T) {
	t.Parallel()
	seen := map[string]bool{}
	for _, p := range Catalog() {
		name := p.EventName()
		if !notifycontract.EventTypePattern.MatchString(name) {
			t.Errorf("%T: event name %q is not a valid event type", p, name)
		}
		seen[name] = true
		raw, err := Encode(p)
		if err != nil || len(raw) == 0 || raw[0] != '{' {
			t.Errorf("%T: Encode() = %s, %v; want a JSON object", p, raw, err)
		}
		if v, ok := p.(Validator); ok {
			if err := v.Validate(); err != nil {
				t.Errorf("%T: Validate() = %v", p, err)
			}
		}
		if got := Lookup(name); len(got) == 0 {
			t.Errorf("Lookup(%q) found nothing", name)
		}
	}
	for _, want := range []string{
		PermissionChangeEvent, KnowledgeReviewDueEvent, WorkflowTaskCCEvent, TicketSLABreachedEvent, OncallDailyDigestEvent,
		K8sChangeFailedEvent, K8sInspectionReportEvent, MonitorAlertEscalatedEvent, MonitorEngineRuleFailingEvent,
		JobExecutionFinishedEvent, "incident.s1.opened", "incident.s4.storm", "incident.s3.engine",
	} {
		if !seen[want] {
			t.Errorf("catalog misses %q", want)
		}
	}
	if len(EventNames()) != len(seen) {
		t.Errorf("EventNames() = %d names, catalog has %d", len(EventNames()), len(seen))
	}
	// k8s.event.<原因> 按前缀找到 K8sEvent。
	if got := Lookup(K8sEventName("OOMKilled")); len(got) != 1 {
		t.Errorf("Lookup(k8s.event.oomkilled) = %v", got)
	} else if _, ok := got[0].(K8sEvent); !ok {
		t.Errorf("Lookup(k8s.event.oomkilled) = %T, want K8sEvent", got[0])
	}
	if Lookup("no.such.event") != nil {
		t.Error("Lookup(unknown) must be nil")
	}
}

// TestValidators 多事件名共用的载荷只接受自己的事件名。
func TestValidators(t *testing.T) {
	t.Parallel()
	if err := (MonitorAlert{Event: "monitor.alert.firing.x"}).Validate(); !errors.Is(err, ErrPayloadInvalid) {
		t.Errorf("MonitorAlert with foreign event: %v", err)
	}
	if err := (MonitorEngine{Event: MonitorAlertFiringEvent}).Validate(); !errors.Is(err, ErrPayloadInvalid) {
		t.Errorf("MonitorEngine with alert event: %v", err)
	}
	if err := (MonitorEngine{Event: MonitorEngineDatasourceDownEvent}).Validate(); err != nil {
		t.Errorf("MonitorEngine: %v", err)
	}
}

// TestEncode 原样适配器：nil 载荷 / 空 map / 空字节编码为 nil；RawJSON 不改写字节；struct 的键名即 json tag。
func TestEncode(t *testing.T) {
	t.Parallel()
	for name, p := range map[string]Payload{"nil": nil, "raw nil map": Raw("a.b", nil), "raw nil json": RawJSON("a.b", nil)} {
		if raw, err := Encode(p); err != nil || raw != nil {
			t.Errorf("Encode(%s) = %s, %v; want nil", name, raw, err)
		}
	}
	in := json.RawMessage(`{"count":1000000,"z":1,"a":2}`)
	if raw, err := Encode(RawJSON("k8s.event.oomkilled", in)); err != nil || string(raw) != string(in) {
		t.Errorf("RawJSON must pass bytes through: %s, %v", raw, err)
	}
	if raw, err := Encode(Raw("a.b", map[string]any{"k": "v"})); err != nil || string(raw) != `{"k":"v"}` {
		t.Errorf("Raw map = %s, %v", raw, err)
	}
	raw, err := Encode(OncallShiftRemind{ScheduleID: "s1", LeadMinutes: 30, Started: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{`"schedule_id":"s1"`, `"lead_minutes":30`, `"started":true`, `"timezone":""`} {
		if !strings.Contains(string(raw), key) {
			t.Errorf("OncallShiftRemind payload %s misses %s", raw, key)
		}
	}
	if strings.Contains(string(raw), `"manual"`) {
		t.Errorf("manual must be omitted when false: %s", raw)
	}
	// 嵌入的公共字段平铺进对象，Event 字段不进载荷。
	raw, _ = Encode(MonitorAlert{Event: MonitorAlertFiringEvent})
	if !strings.Contains(string(raw), `"rule_name":""`) || strings.Contains(string(raw), `"Event"`) || strings.Contains(string(raw), `NotifyPayload`) {
		t.Errorf("MonitorAlert payload = %s", raw)
	}
	raw, _ = Encode(&IncidentStale{Elapsed: "", NeedUpdate: false})
	for _, key := range []string{`"elapsed":""`, `"need_update":false`, `"incident_id":""`, `"action":""`} {
		if !strings.Contains(string(raw), key) {
			t.Errorf("IncidentStale payload %s misses %s", raw, key)
		}
	}
	if strings.Contains(string(raw), `"text"`) {
		t.Errorf("IncidentStale text must be omitted when empty: %s", raw)
	}
}
