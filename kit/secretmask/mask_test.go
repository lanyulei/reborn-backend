package secretmask

import (
	"strings"
	"sync"
	"testing"
	"unicode/utf8"
)

const testKey = "-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQ\nAAAAMwAAAAtzc2gtZWQyNTUxOQAAACDx\n-----END OPENSSH PRIVATE KEY-----\n"

func TestMaskEverySecretAndVariant(t *testing.T) {
	m := New(testKey, `p@ss "w0rd"/x`, "glpat-SECRET+token", BasicAuth("deploy", "glpat-SECRET+token"))
	in := strings.Join([]string{
		"key line: b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQ and AAAAMwAAAAtzc2gtZWQyNTUxOQAAACDx",
		`become: p@ss "w0rd"/x`,
		`json: {"ansible_become_password": "p@ss \"w0rd\"/x"}`,
		"url: https://deploy:glpat-SECRET%2Btoken@git.example.com/x.git",
		"token: glpat-SECRET+token",
		"header: Authorization: Basic " + BasicAuth("deploy", "glpat-SECRET+token"),
		"-----BEGIN OPENSSH PRIVATE KEY-----",
	}, "\n")
	out := m.Mask(in)
	for _, secret := range []string{
		"b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQ", "AAAAMwAAAAtzc2gtZWQyNTUxOQAAACDx", `p@ss "w0rd"/x`, `p@ss \"w0rd\"/x`,
		"glpat-SECRET+token", "glpat-SECRET%2Btoken", BasicAuth("deploy", "glpat-SECRET+token"),
	} {
		if strings.Contains(out, secret) {
			t.Fatalf("secret %q survived masking:\n%s", secret, out)
		}
	}
	if strings.Count(out, Text) != 7 {
		t.Fatalf("want 7 masks, got %d:\n%s", strings.Count(out, Text), out)
	}
	// PEM 标记行不是秘密，不掩码。
	if !strings.Contains(out, "-----BEGIN OPENSSH PRIVATE KEY-----") {
		t.Fatalf("PEM marker must not be masked:\n%s", out)
	}
}

func TestSkipsShortSecrets(t *testing.T) {
	m := New("abc", "", "1", "abcd")
	if got := m.Mask("abc 1 abcd"); got != "abc 1 "+Text {
		t.Fatalf("got %q", got)
	}
	none := New("ab")
	if got := none.Write([]byte("ab cd")) + none.Flush(); got != "ab cd" {
		t.Fatalf("got %q", got)
	}
}

func TestLongestFirst(t *testing.T) {
	m := New("secret", "secret-longer")
	if got := m.Mask("x secret-longer y secret z"); got != "x "+Text+" y "+Text+" z" {
		t.Fatalf("got %q", got)
	}
}

// 流式掩码：凭据无论被读管道切在哪里都不会漏出，输出始终是合法 UTF-8。
func TestStreaming(t *testing.T) {
	secret := "s3cr3t-密码-value" //nolint:gosec // 测试用的假凭据
	in := "前缀 " + secret + " 中间 s3cr3t-密 不是完整的凭据 " + secret + secret + " 结尾 s3c"
	want := "前缀 " + Text + " 中间 s3cr3t-密 不是完整的凭据 " + Text + Text + " 结尾 s3c"
	for step := 1; step <= len(in); step++ {
		m := New(secret)
		var out strings.Builder
		for i := 0; i < len(in); i += step {
			piece := m.Write([]byte(in[i:min(i+step, len(in))]))
			if !utf8.ValidString(piece) {
				t.Fatalf("step %d: invalid UTF-8 piece %q", step, piece)
			}
			if strings.ContainsRune(piece, utf8.RuneError) {
				t.Fatalf("step %d: a character was split: %q", step, piece)
			}
			out.WriteString(piece)
		}
		out.WriteString(m.Flush())
		if out.String() != want {
			t.Fatalf("step %d:\n got %q\nwant %q", step, out.String(), want)
		}
	}
}

func TestInvalidUTF8(t *testing.T) {
	m := New("topsecret")
	out := m.Write([]byte("a\xffb topsecret \xe4\xb8")) + m.Flush()
	if !utf8.ValidString(out) || strings.Contains(out, "topsecret") || !strings.HasPrefix(out, "a�b "+Text) {
		t.Fatalf("got %q", out)
	}
}

// 只有真正的 PEM 标记行不掩码；恰好以 ----- 开头的密码照常掩码。
func TestDashedSecret(t *testing.T) {
	m := New("-----my-password-----", testKey)
	out := m.Mask("pw=-----my-password----- -----BEGIN OPENSSH PRIVATE KEY----- -----END OPENSSH PRIVATE KEY-----")
	if out != "pw="+Text+" -----BEGIN OPENSSH PRIVATE KEY----- -----END OPENSSH PRIVATE KEY-----" {
		t.Fatalf("got %q", out)
	}
	if got := New("-----BEGIN something else").Mask("x -----BEGIN something else y"); got != "x "+Text+" y" {
		t.Fatalf("got %q", got)
	}
}

// 相互重叠的凭据：合并成一段掩码，不漏尾巴——整段与流式两种用法都是。
func TestOverlappingSecrets(t *testing.T) {
	cases := []struct {
		secrets  []string
		in, want string
	}{
		{[]string{"abcd", "bcdefgh12345"}, "xabcdefgh12345y", "x" + Text + "y"},
		{[]string{"abcd", "cdef", "efgh"}, "1abcdefgh2", "1" + Text + "2"},
		{[]string{"aaaa"}, "xaaaaaay", "x" + Text + "y"},
		{[]string{"abcd", "efgh"}, "abcdefgh", Text + Text}, // 首尾相接、不重叠：各自成段
		{[]string{"abcd", "bcdefgh12345"}, "abcd.bcdefgh12345", Text + "." + Text},
		{[]string{"secret", "secret-longer"}, "a secret-longer b", "a " + Text + " b"},
	}
	for _, c := range cases {
		if got := New(c.secrets...).Mask(c.in); got != c.want {
			t.Errorf("%v: Mask(%q) = %q, want %q", c.secrets, c.in, got, c.want)
		}
		for step := 1; step <= len(c.in); step++ {
			m := New(c.secrets...)
			var b strings.Builder
			for i := 0; i < len(c.in); i += step {
				b.WriteString(m.Write([]byte(c.in[i:min(i+step, len(c.in))])))
			}
			b.WriteString(m.Flush())
			if b.String() != c.want {
				t.Errorf("%v step %d: stream(%q) = %q, want %q", c.secrets, step, c.in, b.String(), c.want)
			}
		}
	}
}

// 同样的凭据（顺序、重复无关）与同样的输入得到逐字节相同的输出；Mask 可并发调用。
func TestDeterministicAndConcurrentMask(t *testing.T) {
	in := "a tok-AAAA-1111 b tok-BBBB-2222 c tok-AAAA-1111tok-BBBB-2222 d"
	want := New("tok-AAAA-1111", "tok-BBBB-2222").Mask(in)
	if got := New("tok-BBBB-2222", "tok-AAAA-1111", "tok-BBBB-2222").Mask(in); got != want {
		t.Fatalf("order of secrets changed the result: %q vs %q", got, want)
	}
	m := New("tok-AAAA-1111", "tok-BBBB-2222")
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 200 {
				if got := m.Mask(in); got != want {
					t.Errorf("got %q", got)
					return
				}
			}
		})
	}
	wg.Wait()
}

func TestNoSecrets(t *testing.T) {
	m := New()
	if got := m.Mask("plain"); got != "plain" {
		t.Fatalf("got %q", got)
	}
	if got := m.Write([]byte("pla")) + m.Write([]byte("in")) + m.Flush(); got != "plain" {
		t.Fatalf("got %q", got)
	}
}
