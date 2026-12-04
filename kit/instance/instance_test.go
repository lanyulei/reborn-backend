package instance

import (
	"os"
	"strings"
	"testing"
)

func TestID(t *testing.T) {
	t.Parallel()
	a, b := ID(0), ID(0)
	host, _ := os.Hostname()
	if a == b || !strings.HasPrefix(a, host+"-") || len(a) != len(host)+1+2*nonceBytes {
		t.Fatalf("ids = %q / %q", a, b)
	}
	// 截长：整体不超过上限，随机串完整保留。
	short := ID(20)
	if len(short) > 20 || len(short) < 1+1+2*nonceBytes || !strings.HasPrefix(short, host[:min(len(host), 20-1-2*nonceBytes)]) {
		t.Fatalf("ID(20) = %q", short)
	}
	// 上限比随机串还短：至少保留主机名的 1 个字符。
	if tiny := ID(5); len(tiny) != 1+1+2*nonceBytes {
		t.Fatalf("ID(5) = %q", tiny)
	}
}
