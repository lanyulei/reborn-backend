package biz

import "testing"

// 改了采集地址（协议 / 主机 / 端口）或关掉证书校验才算换了目标；同主机改路径、改别的键不算。
func TestSourceTargetChanged(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		prev, next string
		want       bool
	}{
		{"unchanged default endpoint", `{"region_id":"a"}`, `{"region_id":"b"}`, false},
		{"same host other path", `{"url":"https://vc.example.com/sdk"}`, `{"url":"https://VC.example.com/sdk2"}`, false},
		{"host changed", `{"url":"https://vc.example.com/sdk"}`, `{"url":"https://evil.example.com/sdk"}`, true},
		{"port changed", `{"url":"https://vc.example.com/sdk"}`, `{"url":"https://vc.example.com:8443/sdk"}`, true},
		{"scheme changed", `{"url":"https://vc.example.com/sdk"}`, `{"url":"http://vc.example.com/sdk"}`, true},
		{"endpoint override added", `{"region":"a"}`, `{"region":"a","endpoint":"https://evil.example.com"}`, true},
		{"endpoint override removed", `{"region":"a","endpoint":"https://x.example.com"}`, `{"region":"a"}`, true},
		{"insecure turned on", `{"url":"https://vc.example.com"}`, `{"url":"https://vc.example.com","insecure":true}`, true},
		{"insecure turned off", `{"url":"https://vc.example.com","insecure":true}`, `{"url":"https://vc.example.com"}`, false},
	}
	for _, c := range cases {
		if got := sourceTargetChanged([]byte(c.prev), []byte(c.next)); got != c.want {
			t.Errorf("%s: sourceTargetChanged = %v, want %v", c.name, got, c.want)
		}
	}
}
