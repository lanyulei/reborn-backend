package eventbus

import (
	"strings"
	"testing"
	"time"
)

func TestEvent_ValidateEncodeDecode(t *testing.T) {
	t.Parallel()
	ev := &Event{ID: "018f3e1a-0000-7000-8000-000000000001", Producer: "core", Topic: "incident.opened", Key: "i1", Time: time.Unix(1, 0).UTC(), Payload: []byte(`{"a":1}`)}
	raw, err := ev.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(raw)
	if err != nil || got.ID != ev.ID || got.Subject() != "reborn.core.incident.opened" || got.Version != SchemaVersion || string(got.Payload) != `{"a":1}` {
		t.Fatalf("Decode() = %+v, %v", got, err)
	}
	for name, bad := range map[string]Event{
		"no id":        {Producer: "core", Topic: "x"},
		"bad producer": {ID: "1", Producer: "Core", Topic: "x"},
		"wildcard":     {ID: "1", Producer: "core", Topic: "alert.>"},
		"bad json":     {ID: "1", Producer: "core", Topic: "x", Payload: []byte(`{`)},
		"too big":      {ID: "1", Producer: "core", Topic: "x", Payload: []byte(`"` + strings.Repeat("a", MaxPayloadBytes) + `"`)},
	} {
		if err := bad.Validate(); err == nil {
			t.Errorf("%s must be rejected", name)
		}
	}
	if _, err := Decode([]byte(`{"id":"1","producer":"core","topic":"x","version":99}`)); err == nil {
		t.Fatal("a newer schema version must be refused")
	}
	if Subject("monitor", "alert.>") != "reborn.monitor.alert.>" {
		t.Fatal(Subject("monitor", "alert.>"))
	}
}

func TestSQLHelpers(t *testing.T) {
	t.Parallel()
	if got := OutboxInsertSQL("core_event_outbox"); !strings.HasPrefix(got, "INSERT INTO core_event_outbox (id, producer, topic, key, trace_id, payload, event_time)") {
		t.Fatal(got)
	}
	args := OutboxInsertArgs(&Event{ID: "1", Producer: "core", Topic: "x"})
	if len(args) != 7 || args[5] != "{}" {
		t.Fatalf("args = %v", args)
	}
	if got := ConsumedGateSQL("core_event_consumed"); !strings.Contains(got, "ON CONFLICT DO NOTHING") {
		t.Fatal(got)
	}
}
