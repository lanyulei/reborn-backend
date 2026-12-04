package deps

import (
	"testing"
)

type iface interface{ M() }

func TestRequire(t *testing.T) {
	t.Parallel()
	var nilPtr *int
	var nilIface iface
	n := 1
	err := Require("x", map[string]any{"ptr": nilPtr, "iface": nilIface, "ok": &n, "value": struct{}{}, "map": map[string]int(nil), "untyped": nil})
	if err == nil || err.Error() != "x: missing required dependencies: iface, map, ptr, untyped" {
		t.Fatalf("Require() = %v", err)
	}
	if err := Require("x", map[string]any{"ok": &n, "value": struct{}{}}); err != nil {
		t.Fatalf("Require(all present) = %v", err)
	}
}
