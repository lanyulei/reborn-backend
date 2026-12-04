package protocol

import (
	"strings"
	"testing"
)

func TestValidNameMatchesPattern(t *testing.T) {
	for _, s := range []string{"", "a", "a_1", "1a", "A", "a-b", "a/b", "_a", strings.Repeat("a", 64), strings.Repeat("a", 65), "é"} {
		if got, want := ValidName(s), NamePattern.MatchString(s); got != want {
			t.Errorf("ValidName(%q) = %v, pattern says %v", s, got, want)
		}
	}
}
