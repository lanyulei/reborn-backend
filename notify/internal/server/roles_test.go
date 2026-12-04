package server

import (
	"testing"

	"github.com/lanyulei/reborn/backend/notify/internal/conf"
)

func TestNewRoles(t *testing.T) {
	t.Setenv("SERVER_ROLES", "")
	roles, err := NewRoles(&conf.Server{Roles: []string{" API", "sender "}}, &conf.Pipeline{}, testLogger())
	if err != nil || !roles.Has(RoleAPI) || !roles.Has(RoleSender) || roles.Has(RoleRouter) {
		t.Fatalf("NewRoles = %v, %v", roles, err)
	}
	if roles, err := NewRoles(&conf.Server{}, &conf.Pipeline{}, testLogger()); err != nil || len(roles) != 5 || roles.Has(RoleRelay) {
		t.Fatalf("empty list must enable all non-relay roles, got %v, %v", roles, err)
	}
	if _, err := NewRoles(&conf.Server{Roles: []string{"sendr"}}, &conf.Pipeline{}, testLogger()); err == nil {
		t.Fatal("unknown role must fail assembly, not silently start an HTTP-only process")
	}
	// 旧键 pipeline.roles 仍被读取；新键 server.roles 优先。
	if roles, err := NewRoles(&conf.Server{}, &conf.Pipeline{Roles: []string{"router"}}, testLogger()); err != nil || !roles.Has(RoleRouter) || roles.Has(RoleAPI) {
		t.Fatalf("legacy pipeline.roles must still be honoured: %v, %v", roles, err)
	}
	if roles, err := NewRoles(&conf.Server{Roles: []string{"api"}}, &conf.Pipeline{Roles: []string{"router"}}, testLogger()); err != nil || roles.Has(RoleRouter) || !roles.Has(RoleAPI) {
		t.Fatalf("server.roles must win over pipeline.roles: %v, %v", roles, err)
	}
}

func TestNewRoles_NatsDefaultIncludesRelay(t *testing.T) {
	t.Setenv("SERVER_ROLES", "")
	roles, err := NewRoles(&conf.Server{}, &conf.Pipeline{Backbone: "nats"}, testLogger())
	if err != nil || !roles.Has(RoleRelay) || !roles.Has(RoleSender) {
		t.Fatalf("nats default roles = %v, %v", roles, err)
	}
	roles, err = NewRoles(&conf.Server{}, &conf.Pipeline{Backbone: "pg"}, testLogger())
	if err != nil || roles.Has(RoleRelay) {
		t.Fatalf("pg default roles must not include relay: %v, %v", roles, err)
	}
	roles, err = NewRoles(&conf.Server{Roles: []string{"sender"}}, &conf.Pipeline{Backbone: "nats"}, testLogger())
	if err != nil || roles.Has(RoleRelay) {
		t.Fatalf("explicit roles must be respected: %v, %v", roles, err)
	}
}
