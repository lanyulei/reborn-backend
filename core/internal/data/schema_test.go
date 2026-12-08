package data

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/core/migrations"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// versionRow 版本表查询结果的桩：err 非 nil 时 Scan 返回它，否则写入 version / dirty。
type versionRow struct {
	version int64
	dirty   bool
	err     error
}

func (r versionRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	*dest[0].(*int64) = r.version
	*dest[1].(*bool) = r.dirty
	return nil
}

// versionDB 只应答版本表查询的 Queryer 桩。
type versionDB struct {
	row     versionRow
	queries int
}

func (d *versionDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("not used")
}

func (d *versionDB) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	d.queries++
	if sql != schemaVersionSQL {
		return versionRow{err: errors.New("unexpected statement: " + sql)}
	}
	return d.row
}

func TestParseSchemaCheck(t *testing.T) {
	t.Parallel()
	for raw, want := range map[string]string{"": SchemaCheckWarn, "warn": SchemaCheckWarn, " Strict ": SchemaCheckStrict, "OFF": SchemaCheckOff} {
		if got, err := ParseSchemaCheck(raw); err != nil || got != want {
			t.Errorf("ParseSchemaCheck(%q) = (%q, %v), want %q", raw, got, err, want)
		}
	}
	if _, err := ParseSchemaCheck("fatal"); err == nil {
		t.Error("ParseSchemaCheck(\"fatal\") must be a configuration error")
	}
}

func TestReadSchemaStatus(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	latest := int64(migrations.Latest()) //nolint:gosec // 迁移编号是四位数
	cases := []struct {
		name    string
		row     versionRow
		state   string
		wantErr bool
	}{
		{name: "up to date", row: versionRow{version: latest}, state: migrations.StateOK},
		{name: "behind", row: versionRow{version: latest - 1}, state: migrations.StateBehind},
		{name: "dirty", row: versionRow{version: latest, dirty: true}, state: migrations.StateDirty},
		{name: "ahead", row: versionRow{version: latest + 1}, state: migrations.StateAhead},
		{name: "empty version table", row: versionRow{err: pgx.ErrNoRows}, state: migrations.StateBehind},
		{name: "no version table", row: versionRow{err: &pgconn.PgError{Code: undefinedTable}}, state: migrations.StateBehind},
		{name: "permission denied", row: versionRow{err: &pgconn.PgError{Code: "42501"}}, wantErr: true},
		{name: "negative version", row: versionRow{version: -1}, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st, err := readSchemaStatus(ctx, &versionDB{row: tc.row})
			if (err != nil) != tc.wantErr || (!tc.wantErr && st.State != tc.state) {
				t.Fatalf("readSchemaStatus() = (%+v, %v), want state %q, error %v", st, err, tc.state, tc.wantErr)
			}
		})
	}
}

// 启动核对：off 不查库；warn 任何结论都放行、只打一行日志；strict 在落后 / dirty 时拒绝启动并给出命令，
// 在一致、库比二进制新、读不到时放行。
func TestCheckSchema(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	latest := int64(migrations.Latest()) //nolint:gosec // 迁移编号是四位数
	rows := map[string]versionRow{
		"ok":         {version: latest},
		"behind":     {version: latest - 1},
		"dirty":      {version: latest - 1, dirty: true},
		"ahead":      {version: latest + 2},
		"unmigrated": {err: pgx.ErrNoRows},
		"unreadable": {err: errors.New("connection reset by peer")},
	}
	cases := []struct {
		mode, row string
		wantErr   string // 非空 = 期望拒绝启动，且错误文案包含它
		wantLog   string
	}{
		{mode: SchemaCheckWarn, row: "ok", wantLog: "up to date"},
		{mode: SchemaCheckWarn, row: "behind", wantLog: "behind by 1"},
		{mode: SchemaCheckWarn, row: "dirty", wantLog: "dirty at version"},
		{mode: SchemaCheckWarn, row: "ahead", wantLog: "newer than binary"},
		{mode: SchemaCheckWarn, row: "unmigrated", wantLog: "behind by"},
		{mode: SchemaCheckWarn, row: "unreadable", wantLog: "could not read"},
		{mode: SchemaCheckStrict, row: "ok", wantLog: "up to date"},
		{mode: SchemaCheckStrict, row: "behind", wantErr: "make migrate", wantLog: "refusing to start"},
		{mode: SchemaCheckStrict, row: "unmigrated", wantErr: "make migrate", wantLog: "refusing to start"},
		{mode: SchemaCheckStrict, row: "dirty", wantErr: "migrate-force", wantLog: "refusing to start"},
		{mode: SchemaCheckStrict, row: "ahead", wantLog: "newer than binary"},
		{mode: SchemaCheckStrict, row: "unreadable", wantLog: "could not read"},
	}
	for _, tc := range cases {
		t.Run(tc.mode+"/"+tc.row, func(t *testing.T) {
			t.Parallel()
			var buf bytes.Buffer
			db := &versionDB{row: rows[tc.row]}
			err := checkSchema(ctx, slog.New(slog.NewTextHandler(&buf, nil)), db, tc.mode)
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("checkSchema() error = %v, want the process to start", err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("checkSchema() error = %v, want a refusal mentioning %q", err, tc.wantErr)
			}
			if lines := strings.Count(buf.String(), "\n"); lines != 1 || !strings.Contains(buf.String(), tc.wantLog) {
				t.Fatalf("log = %q, want exactly one line containing %q", buf.String(), tc.wantLog)
			}
		})
	}
	// off：不查库、不打日志。
	var buf bytes.Buffer
	db := &versionDB{row: rows["behind"]}
	if err := checkSchema(ctx, slog.New(slog.NewTextHandler(&buf, nil)), db, SchemaCheckOff); err != nil || db.queries != 0 || buf.Len() != 0 {
		t.Fatalf("checkSchema(off) = %v with %d queries and log %q, want nothing at all", err, db.queries, buf.String())
	}
}

func TestNewStatusFactsRepoRejectsBadFacts(t *testing.T) {
	t.Parallel()
	if _, err := NewStatusFactsRepo(&Data{}, []StatusFact{{Key: "a", SQL: "SELECT true"}, {Key: "a", SQL: "SELECT false"}}); err == nil {
		t.Error("duplicate keys must be rejected")
	}
	if _, err := NewStatusFactsRepo(&Data{}, []StatusFact{{Key: "", SQL: "SELECT true"}}); err == nil {
		t.Error("an empty key must be rejected")
	}
	if _, err := NewStatusFactsRepo(&Data{}, []StatusFact{{Key: "a"}}); err == nil {
		t.Error("an empty statement must be rejected")
	}
	repo, err := NewStatusFactsRepo(&Data{}, nil)
	if err != nil {
		t.Fatalf("NewStatusFactsRepo(nil) error = %v", err)
	}
	if got, err := repo.StatusFacts(context.Background()); err != nil || len(got) != 0 {
		t.Fatalf("StatusFacts() with no facts = (%v, %v), want an empty map without touching the pool", got, err)
	}
}
