package keycheck

import (
	"context"
	"testing"
)

func TestFingerprint(t *testing.T) {
	a := Fingerprint(Master, "secret")
	if len(a) != 32 {
		t.Fatalf("len = %d, want 32", len(a))
	}
	if a != Fingerprint(Master, "secret") {
		t.Fatal("fingerprint is not deterministic")
	}
	if a == Fingerprint(Master, "other") || a == Fingerprint(K8sInternal, "secret") {
		t.Fatal("fingerprint must depend on both the secret and the name")
	}
	// 主密钥的多把写法：指纹只看第一把（当前密钥），轮换中间态 "新,旧" 与 "新" 一致。
	if Fingerprint(Master, " secret , old-secret ") != a || Fingerprint(Master, "old-secret,secret") == a {
		t.Fatal("master fingerprint must use only the first (current) key")
	}
	// 内部签名密钥同样支持 "新,旧" 轮换写法（kit/planeid.ParseKeyring），指纹也只看第一把。
	if Fingerprint(K8sInternal, "secret,other") != Fingerprint(K8sInternal, "secret") {
		t.Fatal("internal keys use only the first (current) key for the fingerprint")
	}
}

// TestRunSkipsWithoutDatabase 未配置密钥或 DSN 时不连接数据库。
func TestRunSkipsWithoutDatabase(t *testing.T) {
	res, err := Run(context.Background(), "host=127.0.0.1 port=1", false, Key{Name: Master})
	if err != nil || len(res) != 1 || res[0].Status != StatusUnset {
		t.Fatalf("Run() = %v, %v; want one unset result", res, err)
	}
	res, err = Run(context.Background(), "", true, Key{Name: Master, Secret: "k"})
	if err != nil || len(res) != 0 {
		t.Fatalf("Run() = %v, %v; want no results without a DSN", res, err)
	}
	// 只有分隔符与空白的主密钥等同于未配置。
	res, err = Run(context.Background(), "host=127.0.0.1 port=1", false, Key{Name: Master, Secret: " , "})
	if err != nil || len(res) != 1 || res[0].Status != StatusUnset {
		t.Fatalf("Run() = %v, %v; want unset for a blank multi-key master", res, err)
	}
}
