package biz

import (
	"math"
	"testing"
)

func TestParseAmount(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   string
		want Amount
	}{
		{"", 0},
		{"0", 0},
		{" 12.5 ", 12_500_000},
		{"-0.000001", -1},
		{"0.0000004", 0},
		{"0.0000005", 1},
		{"-0.0000005", -1},
		{"1234567.891234", 1_234_567_891_234},
		{"1E-05", 10},
		{"2.5e3", 2_500_000_000},
		{"+3", 3_000_000},
		{"0.1", 100_000},
		{"0.2", 200_000},
		{"9223372036854.775807", math.MaxInt64},
	}
	for _, c := range cases {
		got, err := ParseAmount(c.in)
		if err != nil || got != c.want {
			t.Errorf("ParseAmount(%q) = %d, %v; want %d", c.in, got, err, c.want)
		}
	}
	for _, bad := range []string{"abc", "1,234.5", "1/3", "0x10", "1_000", "9223372036854.775808", "1e30", "--1", "NaN", "Inf"} {
		if _, err := ParseAmount(bad); err == nil {
			t.Errorf("ParseAmount(%q) must fail", bad)
		}
	}
}

// 0.1 + 0.2 这类在浮点里不精确的累加必须精确。
func TestAmountExactSum(t *testing.T) {
	t.Parallel()
	var sum Amount
	for range 1000 {
		a, _ := ParseAmount("0.1")
		b, _ := ParseAmount("0.2")
		sum += a + b
	}
	if sum.String() != "300.00" {
		t.Fatalf("sum = %s", sum)
	}
}

func TestAmountString(t *testing.T) {
	t.Parallel()
	cases := map[Amount]string{
		0: "0.00", 1: "0.000001", -1: "-0.000001", 12_500_000: "12.50", 1_234_567_891_234: "1234567.891234",
		-3_000_000: "-3.00", 100: "0.0001", math.MaxInt64: "9223372036854.775807", math.MinInt64: "-9223372036854.775808",
	}
	for in, want := range cases {
		if got := in.String(); got != want {
			t.Errorf("Amount(%d).String() = %q, want %q", in, got, want)
		}
		if in != math.MinInt64 {
			if back, err := ParseAmount(want); err != nil || back != in {
				t.Errorf("round trip %q = %d, %v", want, back, err)
			}
		}
	}
}

func TestAddAmountOverflow(t *testing.T) {
	t.Parallel()
	if _, ok := addAmount(math.MaxInt64, 1); ok {
		t.Fatal("overflow must be reported")
	}
	if _, ok := addAmount(math.MinInt64, -1); ok {
		t.Fatal("underflow must be reported")
	}
	if v, ok := addAmount(5, -7); !ok || v != -2 {
		t.Fatalf("addAmount = %d, %v", v, ok)
	}
}
