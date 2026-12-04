package dbx

import (
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestCond_Build(t *testing.T) {
	t.Parallel()
	where, args := Where().Build()
	if where != "true" || len(args) != 0 {
		t.Fatalf("empty cond = %q %v", where, args)
	}

	status := int32(1)
	c := Where().Alive().
		Keyword([]string{"username", "nickname"}, "a_b").
		And("status = ?", status).
		UUIDs("dept_id", []string{"u1", "u2"}).
		UUIDs("skip", nil).
		Keyword([]string{"x"}, "").
		Raw("status <> 0").
		And("create_time BETWEEN ? AND ?", 1, 2)
	where, args = c.Build()
	want := "delete_time IS NULL AND (username ILIKE $1 OR nickname ILIKE $1) AND status = $2 AND dept_id = ANY($3::uuid[]) AND status <> 0 AND create_time BETWEEN $4 AND $5"
	if where != want {
		t.Fatalf("where =\n%s\nwant\n%s", where, want)
	}
	if !reflect.DeepEqual(args, []any{`%a\_b%`, status, []string{"u1", "u2"}, 1, 2}) {
		t.Fatalf("args = %#v", args)
	}
	if c.Add("x") != "$6" || len(c.Args()) != 6 {
		t.Fatal("Add must continue numbering")
	}
}

func TestCond_WhereArgsAndAlias(t *testing.T) {
	t.Parallel()
	where, args := WhereArgs("viewer").Alive("g").And("g.name ILIKE ?", "%x%").Build()
	if where != "g.delete_time IS NULL AND g.name ILIKE $2" || len(args) != 2 || args[0] != "viewer" {
		t.Fatalf("where = %q args = %v", where, args)
	}
}

func TestCond_PlaceholderMismatchPanics(t *testing.T) {
	t.Parallel()
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic on placeholder / args mismatch")
		}
	}()
	Where().And("a = ? AND b = ?", 1)
}

func TestSort_OrderBy(t *testing.T) {
	t.Parallel()
	s := Sort{"": "create_time DESC, id DESC", "name": "name ASC, id ASC"}
	if s.OrderBy("name") != "name ASC, id ASC" || s.OrderBy("") != "create_time DESC, id DESC" {
		t.Fatal("known keys must map")
	}
	// 未知的键（用户字符串）落到缺省，不进语句。
	if s.OrderBy("name; DROP TABLE x") != "create_time DESC, id DESC" {
		t.Fatal("unknown key must fall back to default")
	}
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic without default order")
		}
	}()
	Sort{"name": "name"}.OrderBy("other")
}

func TestValidIdent(t *testing.T) {
	t.Parallel()
	for _, ok := range []string{"system_user", `"system_user"`, "public.t1", "a_B9"} {
		if !ValidIdent(ok) {
			t.Errorf("ValidIdent(%q) = false", ok)
		}
	}
	for _, bad := range []string{"", "1abc", "a b", "a;b", "a.b.c", "t--", "x) --"} {
		if ValidIdent(bad) {
			t.Errorf("ValidIdent(%q) = true", bad)
		}
	}
}

func pgErr(code, constraint string) error {
	return fmt.Errorf("wrapped: %w", &pgconn.PgError{Code: code, ConstraintName: constraint})
}

func TestConstraintHelpers(t *testing.T) {
	t.Parallel()
	uniq := pgErr(CodeUniqueViolation, "uk_x")
	if name, ok := Constraint(uniq); !ok || name != "uk_x" {
		t.Fatalf("Constraint(unique) = %q %v", name, ok)
	}
	if name, ok := Constraint(pgErr(CodeForeignKeyViolation, "fk_y")); !ok || name != "fk_y" {
		t.Fatalf("Constraint(fk) = %q %v", name, ok)
	}
	if _, ok := Constraint(pgErr("40001", "")); ok {
		t.Fatal("serialization failure is not a constraint error")
	}
	if _, ok := Constraint(errors.New("plain")); ok {
		t.Fatal("plain error is not a constraint error")
	}
	if !IsUniqueViolation(uniq) || !IsUniqueViolation(uniq, "other", "uk_x") || IsUniqueViolation(uniq, "other") {
		t.Fatal("IsUniqueViolation name matching")
	}
	if IsUniqueViolation(pgErr(CodeForeignKeyViolation, "uk_x")) || !IsForeignKeyViolation(pgErr(CodeForeignKeyViolation, "")) {
		t.Fatal("code must match")
	}
	if !IsExclusionViolation(pgErr(CodeExclusionViolation, "ex")) || IsExclusionViolation(uniq) {
		t.Fatal("IsExclusionViolation")
	}

	errA, errB := errors.New("a"), errors.New("b")
	m := map[string]error{"uk_x": errA, "uk_y": errB}
	if MapUniqueViolation(uniq, m) != errA {
		t.Fatal("MapUniqueViolation must map by constraint")
	}
	if other := pgErr(CodeUniqueViolation, "uk_z"); MapUniqueViolation(other, m) != other {
		t.Fatal("unknown constraint must pass through")
	}
	if fk := pgErr(CodeForeignKeyViolation, "uk_x"); MapUniqueViolation(fk, m) != fk {
		t.Fatal("non-unique must pass through")
	}
}

func TestOrNotFound(t *testing.T) {
	t.Parallel()
	sentinel := errors.New("not found")
	if OrNotFound(pgx.ErrNoRows, sentinel) != sentinel || OrNotFound(fmt.Errorf("x: %w", pgx.ErrNoRows), sentinel) != sentinel {
		t.Fatal("ErrNoRows must become sentinel")
	}
	other := errors.New("boom")
	if OrNotFound(other, sentinel) != other {
		t.Fatal("other errors must pass through unchanged")
	}
	if OrNotFoundf(pgx.ErrNoRows, sentinel, "get x") != sentinel {
		t.Fatal("OrNotFoundf: ErrNoRows must become sentinel (unwrapped)")
	}
	if err := OrNotFoundf(other, sentinel, "get x"); !errors.Is(err, other) || err.Error() != "get x: boom" {
		t.Fatalf("OrNotFoundf(other) = %v", err)
	}
}

func TestJSON(t *testing.T) {
	t.Parallel()
	var j JSON[map[string]int]
	if err := j.Scan([]byte(`{"a":1}`)); err != nil || j.V["a"] != 1 {
		t.Fatalf("Scan bytes: %v %v", err, j.V)
	}
	if err := j.Scan(nil); err != nil || j.V != nil {
		t.Fatalf("Scan nil must reset to zero: %v %v", err, j.V)
	}
	if err := j.Scan(`{"b":2}`); err != nil || j.V["b"] != 2 {
		t.Fatalf("Scan string: %v %v", err, j.V)
	}
	if err := j.Scan(42); err == nil {
		t.Fatal("Scan int must fail")
	}
	v, err := JSON[[]string]{V: []string{"x"}}.Value()
	if err != nil || string(v.([]byte)) != `["x"]` {
		t.Fatalf("Value() = %v %v", v, err)
	}
	var dst struct{ A int }
	if err := DecodeJSON(nil, &dst, "t"); err != nil || dst.A != 0 {
		t.Fatal("empty raw must be skipped")
	}
	if err := DecodeJSON([]byte(`{"A":3}`), &dst, "t"); err != nil || dst.A != 3 {
		t.Fatalf("DecodeJSON: %v %v", err, dst)
	}
	if err := DecodeJSON([]byte(`{`), &dst, "thing"); err == nil || err.Error()[:12] != "decode thing" {
		t.Fatalf("DecodeJSON bad = %v", err)
	}
}
