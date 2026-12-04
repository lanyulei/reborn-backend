package secretbox

import (
	"bytes"
	"crypto/sha256"
	"strings"
	"testing"
)

func TestHashToken(t *testing.T) {
	t.Parallel()
	sum := sha256.Sum256([]byte("s3cret"))
	if h := HashToken("s3cret"); !bytes.Equal(h, sum[:]) || len(h) != 32 {
		t.Fatalf("HashToken = %x", h)
	}
	if !TokenMatches(sum[:], "s3cret") || TokenMatches(sum[:], "s3cret!") || TokenMatches(nil, "s3cret") || TokenMatches(sum[:31], "s3cret") {
		t.Fatal("TokenMatches mismatch")
	}
}

func TestParseToken(t *testing.T) {
	t.Parallel()
	const id = "018f3e1a-0cd1-7000-8000-000000000001"
	sec := strings.Repeat("a", 43)
	for _, prefix := range []string{"", "npt_"} {
		gotID, gotSec, ok := ParseToken(prefix+id+"."+sec, prefix)
		if !ok || gotID != id || gotSec != sec {
			t.Fatalf("ParseToken(prefix=%q) = %q, %q, %v", prefix, gotID, gotSec, ok)
		}
	}
	for _, bad := range []string{
		"", "abc", id, id + ".", id + ".short", "x." + sec,
		strings.ToUpper(id) + "." + sec,                // 大小写变体
		strings.Repeat("z", 36) + "." + sec,            // 36 个字符但不是 UUID
		"018f3e1a0cd1-7000-8000-0000000000001-." + sec, // 连字符位置不对
		id + "." + strings.Repeat("a", 129),            // 密钥段过长
		"npt_" + id + "." + sec,                        // 无前缀模式下带了前缀
	} {
		if _, _, ok := ParseToken(bad, ""); ok {
			t.Errorf("ParseToken(%q) must fail", bad)
		}
	}
	if _, _, ok := ParseToken(id+"."+sec, "npt_"); ok {
		t.Error("missing required prefix must fail")
	}
}

func TestCanonicalUUID(t *testing.T) {
	t.Parallel()
	if !CanonicalUUID("018f3e1a-0cd1-7000-8000-000000000001") || CanonicalUUID("018F3E1A-0CD1-7000-8000-000000000001") || CanonicalUUID("") {
		t.Fatal("CanonicalUUID")
	}
}
