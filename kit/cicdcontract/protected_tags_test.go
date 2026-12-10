package cicdcontract

import "testing"

func TestTagProtected(t *testing.T) {
	t.Parallel()
	none := []string{}
	release := []string{"v*", "release-*"}
	for _, tc := range []struct {
		name     string
		patterns *[]string
		tag      string
		want     bool
	}{
		{"unconfigured protects every tag (legacy default)", nil, "anything", true},
		{"not a tag", nil, "", false},
		{"empty list protects none", &none, "v1.0.0", false},
		{"matching pattern", &release, "v1.0.0", true},
		{"second pattern", &release, "release-2026", true},
		{"no pattern matches", &release, "evil", false},
	} {
		if got := TagProtected(tc.patterns, tc.tag); got != tc.want {
			t.Errorf("%s: TagProtected = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestDecodeProtectedTags(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{"", "null"} {
		if got, err := DecodeProtectedTags([]byte(raw)); err != nil || got != nil {
			t.Errorf("DecodeProtectedTags(%q) = %v, %v; want nil (unconfigured)", raw, got, err)
		}
	}
	if got, err := DecodeProtectedTags([]byte("[]")); err != nil || got == nil || len(*got) != 0 {
		t.Errorf("empty array must decode to a non-nil empty list: %v, %v", got, err)
	}
	if got, err := DecodeProtectedTags([]byte(`["v*"]`)); err != nil || got == nil || len(*got) != 1 || (*got)[0] != "v*" {
		t.Errorf("DecodeProtectedTags = %v, %v", got, err)
	}
	if got, err := DecodeProtectedTags([]byte(`{"x":1}`)); err == nil || got != nil {
		t.Errorf("garbage must report an error and fall back to unconfigured: %v, %v", got, err)
	}
}
