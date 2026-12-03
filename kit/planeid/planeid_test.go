package planeid

import (
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

var testKey = []byte(strings.Repeat("k", 32))

func TestSignVerify(t *testing.T) {
	now := time.Now()
	h := http.Header{}
	in := Identity{UserID: "u1", Username: "alice", Service: "core", IssuedAt: now.Unix()}
	if err := Sign(h, testKey, in); err != nil {
		t.Fatalf("Sign: %v", err)
	}
	var out Identity
	if err := Verify(h, testKey, now, &out); err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if out.UserID != "u1" || out.Username != "alice" || out.Service != "core" {
		t.Fatalf("round trip = %+v", out)
	}
	if err := Verify(h, testKey, now.Add(TTL+time.Second), &out); !errors.Is(err, ErrExpired) {
		t.Fatalf("expired: %v", err)
	}
	if err := Verify(h, []byte(strings.Repeat("x", 32)), now, &out); !errors.Is(err, ErrInvalid) {
		t.Fatalf("wrong key: %v", err)
	}
	if err := Verify(http.Header{}, testKey, now, &out); !errors.Is(err, ErrMissing) {
		t.Fatalf("missing: %v", err)
	}
	if err := Sign(http.Header{}, []byte("short"), in); !errors.Is(err, ErrInternalKey) {
		t.Fatalf("short key: %v", err)
	}
	if err := Sign(http.Header{}, testKey, Identity{IssuedAt: now.Unix()}); err == nil {
		t.Fatal("empty identity must not sign")
	}
}

func TestVerifyRejectsTampering(t *testing.T) {
	now := time.Now()
	h := http.Header{}
	_ = Sign(h, testKey, Identity{UserID: "u1", IssuedAt: now.Unix()})
	forged := http.Header{}
	_ = Sign(forged, testKey, Identity{UserID: "u1", IsAdmin: true, IssuedAt: now.Unix()})
	h.Set(IdentityHeader, forged.Get(IdentityHeader)) // 换身份、保留旧签名
	var out Identity
	if err := Verify(h, testKey, now, &out); !errors.Is(err, ErrInvalid) {
		t.Fatalf("tampered identity accepted: %v", err)
	}
}
