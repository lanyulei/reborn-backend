package biz

import "testing"

func TestSameOrigin(t *testing.T) {
	cases := []struct {
		a, b string
		want bool
	}{
		{"https://git.example.com", "https://GIT.example.com/sub/path", true},
		{"https://git.example.com", "https://git.example.com:443", true},
		{"https://git.example.com", "http://git.example.com", false},
		{"https://git.example.com", "https://git.example.com:8443", false},
		{"https://git.example.com", "https://evil.example.com", false},
		{"https://git.example.com", "://bad", false},
	}
	for _, c := range cases {
		if got := sameOrigin(c.a, c.b); got != c.want {
			t.Errorf("sameOrigin(%q, %q) = %v, want %v", c.a, c.b, got, c.want)
		}
	}
}
