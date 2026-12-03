package aicontract

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestEnvelopeRoundTrip(t *testing.T) {
	in := Envelope{Request: json.RawMessage(`{"conversationId":"c1"}`), Delegated: "tok", AllowedTools: []string{"A_B"}, CatalogVersion: "v1", Actor: &Actor{Username: "u", IsAdmin: true}, Context: &ContextText{Module: "incident", Text: "t"}}
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var out Envelope
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	if string(out.Request) != string(in.Request) || out.Delegated != "tok" || out.Actor == nil || !out.Actor.IsAdmin || out.Context.Module != "incident" {
		t.Fatalf("round trip = %+v", out)
	}
}

func TestRoutes(t *testing.T) {
	for _, p := range []string{InternalOpPath, InternalStreamPath} {
		if !strings.HasPrefix(p, "/internal/v1/ai/") || !strings.HasSuffix(p, "/") {
			t.Fatalf("bad route %q", p)
		}
	}
	for _, p := range []string{PlaneToolCatalogPath, PlaneMachineTokenPath, PlaneActorPath, PlaneNamesPath, PlaneIncidentPath} {
		if !strings.HasPrefix(p, PlanePrefix) || strings.HasSuffix(p, "/") {
			t.Fatalf("bad plane route %q", p)
		}
	}
}
