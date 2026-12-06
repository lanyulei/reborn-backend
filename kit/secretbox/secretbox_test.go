package secretbox

import (
	"bytes"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

// legacyVector 旧格式（nonce‖ct，无头）固定向量（由 core 历史实现生成）：key "contract-master-key"，
// 明文 "smtp-pass-☃"。锁住 sha256 派生与旧布局的可解性，防止升级后存量密文打不开。
const legacyVector = "ddfb5e98ad8fa78bb60f6d785e2986a3d7e480a0b016f82e6f5b450b7c4669ca8a337dc7626ed3aed2"

// v2Vector v2 格式固定向量：同一密钥、同一 nonce（取旧向量前 12 字节）、同一明文。
// 布局 'S”B' 02 ‖ kid(4) ‖ nonce(12) ‖ ct；kid = sha256("secretbox-kid\x00" ‖ "contract-master-key")[:4]。
const v2Vector = "534202cf3d961dddfb5e98ad8fa78bb60f6d785e2986a3d7e480a0b016f82e6f5b450b7c4669ca8a337dc7626ed3aed2"

// TestLegacyVector 旧密文仍可 Open（且两端实现不漂移）。
func TestLegacyVector(t *testing.T) {
	t.Parallel()
	sealed, _ := hex.DecodeString(legacyVector)
	box, err := New("contract-master-key")
	if err != nil {
		t.Fatal(err)
	}
	if plain, err := box.Open(sealed); err != nil || plain != "smtp-pass-☃" {
		t.Fatalf("Open(legacy) = %q, %v", plain, err)
	}
	if _, err := box.Open(sealed[:10]); err == nil {
		t.Fatal("truncated ciphertext must fail")
	}
	wrong, _ := New("other")
	if _, err := wrong.Open(sealed); err == nil {
		t.Fatal("wrong key must fail")
	}
}

// TestV2Vector 锁住 v2 密文布局：魔数 / 版本 / kid / nonce 位置与确定性输出。
func TestV2Vector(t *testing.T) {
	t.Parallel()
	legacy, _ := hex.DecodeString(legacyVector)
	want, _ := hex.DecodeString(v2Vector)
	box, err := New("contract-master-key")
	if err != nil {
		t.Fatal(err)
	}
	got, err := box.SealWithNonce("smtp-pass-☃", legacy[:12])
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("SealWithNonce = %x, %v; want %x", got, err, want)
	}
	if got[0] != 'S' || got[1] != 'B' || got[2] != 2 {
		t.Fatalf("bad header %x", got[:3])
	}
	// 同密钥同 nonce：v2 的 nonce‖ct 与旧格式完全一致——只是多了 7 字节头。
	if !bytes.Equal(got[headerSize:], legacy) {
		t.Fatalf("v2 body %x != legacy %x", got[headerSize:], legacy)
	}
	if plain, err := box.Open(want); err != nil || plain != "smtp-pass-☃" {
		t.Fatalf("Open(v2) = %q, %v", plain, err)
	}
	rt, _ := box.Seal("x")
	if len(rt) != headerSize+nonceSize+1+tagSize || rt[0] != 'S' {
		t.Fatalf("Seal must emit v2: %x", rt)
	}
	if p, err := box.Open(rt); err != nil || p != "x" {
		t.Fatalf("roundtrip = %q, %v", p, err)
	}
	// 篡改 kid：按 kid 选不到密钥时仍按 v2 body 逐把密钥试（kid 派生规则改过一次，早期 v2 密文要能开）；
	// AEAD 认证保证只有正确密钥能解。
	bad := append([]byte(nil), want...)
	bad[3] ^= 0xff
	if plain, err := box.Open(bad); err != nil || plain != "smtp-pass-☃" {
		t.Fatalf("foreign kid must fall back to trying every key: %q, %v", plain, err)
	}
	other, _ := New("another-master-key")
	if _, err := other.Open(bad); err == nil {
		t.Fatal("foreign kid with a wrong key must fail")
	}
	bad = append([]byte(nil), want...)
	bad[len(bad)-1] ^= 1
	if _, err := box.Open(bad); err == nil {
		t.Fatal("tampered ciphertext must fail")
	}
	wrong, _ := New("other")
	if _, err := wrong.Open(want); err == nil {
		t.Fatal("wrong key must fail")
	}
}

// TestRotation 轮换："新,旧" 配置下旧密钥封的 v2 与旧格式密文都能开；Seal 用新密钥。
func TestRotation(t *testing.T) {
	t.Parallel()
	old, _ := New("old-key")
	oldV2, err := old.Seal("legacy-secret")
	if err != nil {
		t.Fatal(err)
	}
	legacy, _ := hex.DecodeString(legacyVector) // 由 "contract-master-key" 用旧格式封的
	rotated, err := New(" new-key , old-key ,, contract-master-key ")
	if err != nil {
		t.Fatal(err)
	}
	if rotated.Keys() != 3 {
		t.Fatalf("Keys() = %d, want 3", rotated.Keys())
	}
	if p, err := rotated.Open(oldV2); err != nil || p != "legacy-secret" {
		t.Fatalf("Open(old v2) = %q, %v", p, err)
	}
	if p, err := rotated.Open(legacy); err != nil || p != "smtp-pass-☃" {
		t.Fatalf("Open(old legacy) = %q, %v", p, err)
	}
	fresh, _ := rotated.Seal("fresh")
	onlyNew, _ := New("new-key")
	if p, err := onlyNew.Open(fresh); err != nil || p != "fresh" {
		t.Fatalf("Seal must use the first key: %q, %v", p, err)
	}
	if _, err := old.Open(fresh); err == nil {
		t.Fatal("old-only box must not open ciphertext sealed with the new key")
	}
	if !bytes.Equal(fresh[3:7], onlyNew.keys[0].kid[:]) || bytes.Equal(fresh[3:7], oldV2[3:7]) {
		t.Fatal("kid must identify the sealing key")
	}
	// 去掉旧密钥后，旧密钥封的就打不开了。
	if _, err := onlyNew.Open(oldV2); err == nil {
		t.Fatal("dropped key must no longer open")
	}
}

func TestSplitKeys(t *testing.T) {
	t.Parallel()
	if got := SplitKeys(" a , ,b,"); strings.Join(got, "|") != "a|b" {
		t.Fatalf("SplitKeys = %q", got)
	}
	if SplitKeys(" , ") != nil || CurrentKey(" , ") != "" || CurrentKey("x,y") != "x" {
		t.Fatal("empty segments must be ignored")
	}
}

func TestDisabled(t *testing.T) {
	t.Parallel()
	for _, k := range []string{"", " , "} {
		off, err := New(k)
		if err != nil || off.Enabled() {
			t.Fatalf("New(%q) = enabled=%v, %v", k, off.Enabled(), err)
		}
		if _, err := off.Seal("x"); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("disabled Seal error = %v", err)
		}
		if _, err := off.Open([]byte("whatever-long-enough-ciphertext-here")); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("disabled Open error = %v", err)
		}
	}
	var nilBox *Box
	if nilBox.Enabled() || nilBox.Keys() != 0 {
		t.Fatal("nil box must be disabled")
	}
	if _, err := (&Box{}).Open(nil); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("zero box Open error = %v", err)
	}
}

func TestInterfaces(t *testing.T) {
	t.Parallel()
	box, _ := New("k")
	var s Sealer = box
	var o Opener = box
	c, _ := s.Seal("v")
	if p, err := o.Open(c); err != nil || p != "v" {
		t.Fatalf("via interfaces = %q, %v", p, err)
	}
}

// kid 派生规则改过（早期 v2 直接取 AES 密钥前 4 字节）：头部是 v2 但 kid 一把都对不上时，仍按 v2 body 逐把密钥解。
func TestOpenV2WithForeignKid(t *testing.T) {
	t.Parallel()
	box, err := New("contract-master-key")
	if err != nil {
		t.Fatal(err)
	}
	sealed, _ := box.Seal("legacy-kid")
	foreign := append([]byte(nil), sealed...)
	foreign[3], foreign[4], foreign[5], foreign[6] = 0xde, 0xad, 0xbe, 0xef
	if plain, err := box.Open(foreign); err != nil || plain != "legacy-kid" {
		t.Fatalf("Open(v2 with unknown kid) = %q, %v", plain, err)
	}
}
