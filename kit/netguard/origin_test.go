package netguard

import "testing"

func TestSameOrigin(t *testing.T) {
	t.Parallel()
	cases := []struct {
		a, b string
		want bool
	}{
		{"https://a.com/x", "https://A.com:443/y?z=1", true},
		{"https://a.com.", "https://a.com", true},
		{"http://a.com", "http://a.com:80", true},
		{"https://a.com", "http://a.com", false},
		{"https://a.com", "https://a.com:8443", false},
		{"https://a.com", "https://b.com", false},
		{"https://a.com", "https://a.com.evil.io", false},
		{"https://a.com", "", false},
		{"", "", false},
		{"://bad", "https://a.com", false},
	}
	for _, c := range cases {
		if got := SameOrigin(c.a, c.b); got != c.want {
			t.Errorf("SameOrigin(%q, %q) = %v, want %v", c.a, c.b, got, c.want)
		}
	}
}
