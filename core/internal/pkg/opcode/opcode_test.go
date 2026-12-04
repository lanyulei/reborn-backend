package opcode

import (
	"regexp"
	"strings"
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

var codePattern = regexp.MustCompile(`^[a-z][a-z0-9]*(\.[a-z0-9_]+){2}$`)

// TestRegistry 注册表的基本不变式：每个 rpc 有权限码、码形如 <域>.<服务>.<动作>、匿名与自助不可授权、两个
// 非 proto 入口是匿名的。
func TestRegistry(t *testing.T) {
	t.Parallel()
	all := All()
	if len(all) < 500 {
		t.Fatalf("registry too small: %d", len(all))
	}
	for _, e := range all {
		if e.Method == nil {
			if !e.Anonymous || e.Code != "" {
				t.Errorf("non-proto operation %s must be anonymous without a code: %+v", e.Name, e)
			}
			continue
		}
		if !codePattern.MatchString(e.Code) {
			t.Errorf("%s: perm %q does not look like <domain>.<service>.<action>", e.Name, e.Code)
		}
		if dom := strings.SplitN(strings.TrimPrefix(e.Name, "/"), ".", 2)[0]; !strings.HasPrefix(e.Code, dom+".") {
			t.Errorf("%s: perm %q must start with its domain %q", e.Name, e.Code, dom)
		}
		if e.Anonymous && e.SelfService {
			t.Errorf("%s: anonymous and self_service are mutually exclusive", e.Name)
		}
		if got, ok := Code(e.Name); !ok || got != e.Code {
			t.Errorf("Code(%s) = %q %v", e.Name, got, ok)
		}
		if got, ok := ByCode(e.Code); !ok || got.Name != e.Name {
			t.Errorf("ByCode(%s) = %+v %v", e.Code, got, ok)
		}
	}
	if !IsAnonymous(K8sExecConnect) || !IsAnonymous(JobOpenFire) || !IsAuthzExempt(JobOpenFire) {
		t.Fatal("non-proto entry points must be anonymous")
	}
	if _, ok := Code("/system.v1.UserService/Nope"); ok {
		t.Fatal("unknown operation must not have a code")
	}
	for _, e := range Authorizable() {
		if e.AuthzExempt() {
			t.Errorf("%s is exempt but listed as authorizable", e.Name)
		}
	}
}

// TestRegistryCoversAllServices 守护 Files 清单：进程里登记的每个 reborn API 服务都在注册表里（新加 proto 文件
// 忘了追加会在这里失败，而不是悄悄变成「不可授权也不受保护」）。
func TestRegistryCoversAllServices(t *testing.T) {
	t.Parallel()
	registered := map[string]bool{}
	for _, fd := range Files {
		registered[fd.Path()] = true
	}
	protoregistry.GlobalFiles.RangeFiles(func(fd protoreflect.FileDescriptor) bool {
		if fd.Services().Len() == 0 || !strings.HasPrefix(string(fd.Package()), "") {
			return true
		}
		pkg := string(fd.Package())
		if strings.HasSuffix(pkg, ".v1") && !strings.Contains(pkg, "google") && !strings.Contains(pkg, "grpc") && !registered[fd.Path()] {
			t.Errorf("proto file %s declares services but is not in opcode.Files", fd.Path())
		}
		return true
	})
}
