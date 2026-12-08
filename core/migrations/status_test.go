package migrations

import (
	"slices"
	"strings"
	"testing"
)

// 内嵌迁移的版本号解析：升序、无重复，最高版本就是目录里编号最大的那个文件。
func TestVersions(t *testing.T) {
	t.Parallel()
	vs := Versions()
	if len(vs) == 0 {
		t.Fatal("Versions() is empty: no embedded migration was found")
	}
	if !slices.IsSorted(vs) || len(slices.Compact(slices.Clone(vs))) != len(vs) {
		t.Fatalf("Versions() must be ascending without duplicates: %v", vs)
	}
	if vs[0] != 1 || Latest() != vs[len(vs)-1] {
		t.Fatalf("Versions() = [%d … %d], Latest() = %d", vs[0], vs[len(vs)-1], Latest())
	}
	// 返回的是拷贝：改它不影响下一次调用。
	vs[0] = 9999
	if Versions()[0] != 1 {
		t.Fatal("Versions() must return a copy")
	}
}

func TestEvaluate(t *testing.T) {
	t.Parallel()
	vs := Versions()
	latest := Latest()
	prev := vs[len(vs)-2]
	cases := []struct {
		name               string
		version            uint
		dirty, migrated    bool
		state              string
		pending            int
		blocking           bool
		summaryMustContain string
	}{
		{name: "up to date", version: latest, migrated: true, state: StateOK, summaryMustContain: "up to date"},
		{name: "one behind", version: prev, migrated: true, state: StateBehind, pending: 1, blocking: true, summaryMustContain: "behind by 1"},
		// 版本号有空缺（0003–0006 不存在）：落后的个数按文件数算，不是版本号相减。
		{name: "behind across a gap", version: 2, migrated: true, state: StateBehind, pending: len(vs) - 2, blocking: true, summaryMustContain: "behind by"},
		{name: "never migrated", version: 77, dirty: true, migrated: false, state: StateBehind, pending: len(vs), blocking: true, summaryMustContain: "database 0"},
		{name: "dirty wins over behind", version: prev, dirty: true, migrated: true, state: StateDirty, pending: 1, blocking: true, summaryMustContain: "dirty at version"},
		{name: "dirty at latest", version: latest, dirty: true, migrated: true, state: StateDirty, blocking: true, summaryMustContain: "dirty"},
		{name: "database newer than binary", version: latest + 3, migrated: true, state: StateAhead, summaryMustContain: "newer than binary"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := Evaluate(tc.version, tc.dirty, tc.migrated)
			if got.State != tc.state || got.Pending != tc.pending || got.Blocking() != tc.blocking || got.BinaryVersion != latest {
				t.Fatalf("Evaluate(%d, %v, %v) = %+v (blocking=%v), want state %s pending %d blocking %v",
					tc.version, tc.dirty, tc.migrated, got, got.Blocking(), tc.state, tc.pending, tc.blocking)
			}
			if !strings.Contains(got.Summary(), tc.summaryMustContain) {
				t.Fatalf("Summary() = %q, want it to contain %q", got.Summary(), tc.summaryMustContain)
			}
		})
	}
	if got := (Status{State: StateUnknown}).Summary(); got != "unknown" {
		t.Fatalf("Summary(unknown) = %q", got)
	}
}
