package biz

import (
	"errors"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

func TestValidateSettings(t *testing.T) {
	t.Parallel()
	if err := ValidateSettings(tc.DefaultSettings()); err != nil {
		t.Fatalf("defaults must be valid: %v", err)
	}
	bad := []func(*tc.Settings){
		func(s *tc.Settings) { s.DefaultRangeMinutes = 0 },
		func(s *tc.Settings) { s.DefaultRangeMinutes = 10081 },
		func(s *tc.Settings) { s.QueryTimeoutSeconds = 31 },
		func(s *tc.Settings) { s.UserConcurrency = 21 },
		func(s *tc.Settings) { s.ExportMaxRows = 999 },
		func(s *tc.Settings) { s.ExportMaxRows = 1000001 },
		func(s *tc.Settings) { s.AuditRetentionDays = 6 },
		func(s *tc.Settings) { s.TailMaxMinutes = 241 },
	}
	for i, mutate := range bad {
		s := tc.DefaultSettings()
		mutate(&s)
		if err := ValidateSettings(s); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("case %d: got %v, want ErrInvalidArgument", i, err)
		}
	}
}

func TestMaskRuleValidation(t *testing.T) {
	t.Parallel()
	ok := tc.MaskRule{Name: " 卡号 ", Pattern: `\b\d{16}\b`, Mode: tc.MaskModeReplace, KeepHead: 3, Enabled: true}
	if err := normalizeMaskRule(&ok); err != nil || ok.Name != "卡号" || ok.KeepHead != 0 || ok.Fields == nil {
		t.Fatalf("valid rule: err=%v rule=%+v", err, ok)
	}
	bad := []tc.MaskRule{
		{Name: "", Pattern: `\d+`, Mode: tc.MaskModeReplace},
		{Name: "a", Pattern: `(`, Mode: tc.MaskModeReplace},
		{Name: "a", Pattern: `\d*`, Mode: tc.MaskModeReplace}, // 匹配空串
		{Name: "a", Pattern: `\d+`, Mode: 9},
		{Name: "a", Pattern: `\d+`, Mode: tc.MaskModeKeep, KeepHead: 33},
		{Name: "a", Pattern: `\d+`, Mode: tc.MaskModeReplace, DatasourceIDs: []string{"not-a-uuid"}},
		{Name: "a", Pattern: `\d+`, Mode: tc.MaskModeReplace, Fields: []string{"msg", "msg"}},
	}
	for i := range bad {
		if err := normalizeMaskRule(&bad[i]); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("case %d: got %v, want ErrInvalidArgument", i, err)
		}
	}
	masked, matches, err := TestMaskRule(tc.MaskRule{Pattern: `\b1[3-9]\d{9}\b`, Mode: tc.MaskModeKeep, KeepHead: 3, KeepTail: 4}, "call 13812345678 or 13900001111")
	if err != nil || matches != 2 || masked != "call 138****5678 or 139****1111" {
		t.Fatalf("test rule: %q %d %v", masked, matches, err)
	}
}
