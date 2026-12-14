package operator

import (
	"context"
	"testing"
)

func TestRoundtrip(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	if got := FromContext(ctx); got != "" {
		t.Fatalf("FromContext(empty) = %q", got)
	}
	if got := FromContext(WithID(ctx, "")); got != "" {
		t.Fatalf("empty id must not be injected, got %q", got)
	}
	if got := FromContext(WithID(ctx, "u1")); got != "u1" {
		t.Fatalf("FromContext = %q, want u1", got)
	}
}

func TestRequestIDRoundtrip(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	if got := RequestID(ctx); got != "" {
		t.Fatalf("RequestID(empty) = %q", got)
	}
	if got := RequestID(WithRequestID(ctx, "")); got != "" {
		t.Fatalf("empty id must not be injected, got %q", got)
	}
	ctx = WithID(WithRequestID(ctx, "r1"), "u1")
	if RequestID(ctx) != "r1" || FromContext(ctx) != "u1" {
		t.Fatalf("request id and operator id must not collide: %q %q", RequestID(ctx), FromContext(ctx))
	}
}

func TestActorRoundtrip(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	if got := ActorFrom(ctx); got != (Actor{}) {
		t.Fatalf("ActorFrom(empty) = %+v", got)
	}
	if WithActor(ctx, Actor{}) != ctx {
		t.Fatal("zero actor must not be injected")
	}
	ctx = WithID(WithActor(ctx, Actor{Name: "alice", IP: "10.0.0.1"}), "u1")
	if got := ActorFrom(ctx); got.Name != "alice" || got.IP != "10.0.0.1" || FromContext(ctx) != "u1" {
		t.Fatalf("actor = %+v, operator = %q", got, FromContext(ctx))
	}
}
