package plugin

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// 测试二进制以 MetaFlag 为唯一参数执行时充当一个带自描述的插件：TestMetaFlagPrintsMeta 用它验证打印路径。
// 完整的宿主 ↔ 插件往返测试在 kit/plugin/host。
func TestMain(m *testing.M) {
	if len(os.Args) == 2 && os.Args[1] == MetaFlag {
		h := func(context.Context, string, []byte) ([]byte, error) { return nil, nil }
		if err := Serve(map[string]Handler{"alpha": h}, WithMeta(map[string]string{"bundle": "printed"})); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestServeRefusesManualExecution(t *testing.T) {
	if err := Serve(map[string]Handler{"alpha": nil}); !errors.Is(err, ErrNotLaunchedByHost) {
		t.Fatalf("Serve outside a host: %v", err)
	}
}

// 以 MetaFlag 执行插件程序：打印自描述，不提供服务。
func TestMetaFlagPrintsMeta(t *testing.T) {
	cmd := exec.Command(os.Args[0], MetaFlag) //nolint:gosec // 测试二进制自身
	cmd.Env = []string{}
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("run with %s: %v", MetaFlag, err)
	}
	if strings.TrimSpace(string(out)) != "{\n  \"bundle\": \"printed\"\n}" {
		t.Fatalf("output = %q", out)
	}
}

func TestWithSecrets(t *testing.T) {
	ctx := WithSecrets(context.Background(), "", "abc", "first-secret")
	ctx = WithSecrets(ctx, "second-secret")
	if got := Secrets(ctx); len(got) != 2 || got[0] != "first-secret" || got[1] != "second-secret" {
		t.Fatalf("secrets = %v", got)
	}
	if Secrets(context.Background()) != nil || Secrets(WithSecrets(context.Background(), "abc")) != nil {
		t.Fatal("no secrets expected")
	}
}

// SignedMessage：没有附加内容就是摘要本身；有附加内容时是另一个 32 字节的散列，且随内容变化。
func TestSignedMessage(t *testing.T) {
	digest := sha256.Sum256([]byte("binary"))
	manifest := []byte(`{"bundle":"signed_pack","version":"1"}`)
	if !bytes.Equal(SignedMessage(digest[:], nil), digest[:]) || bytes.Equal(SignedMessage(digest[:], manifest), digest[:]) ||
		bytes.Equal(SignedMessage(digest[:], manifest), SignedMessage(digest[:], []byte("other"))) || len(SignedMessage(digest[:], manifest)) != 32 {
		t.Fatal("SignedMessage must be the digest without context and a distinct 32-byte hash with it")
	}
	if !bytes.Equal(SignedMessage(digest[:], manifest), SignedMessage(digest[:], manifest)) {
		t.Fatal("SignedMessage must be deterministic")
	}
}
