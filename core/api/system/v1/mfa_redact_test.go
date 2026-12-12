package v1

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// MfaService 的每个请求：除了显式列出的展示性字段，字符串字段的取值都不得出现在访问日志里。
func TestMfaRequestsRedacted(t *testing.T) {
	t.Parallel()
	recordable := map[string]bool{"ConfirmPasskeyRegistrationRequest.name": true, "RemovePasskeyRequest.id": true}
	svc := File_system_v1_mfa_proto.Services().ByName("MfaService")
	if svc == nil {
		t.Fatal("MfaService not found")
	}
	checked := 0
	for i := range svc.Methods().Len() {
		desc := svc.Methods().Get(i).Input()
		if desc.Fields().Len() == 0 {
			continue
		}
		mt, err := protoregistry.GlobalTypes.FindMessageByName(desc.FullName())
		if err != nil {
			t.Fatalf("find %s: %v", desc.FullName(), err)
		}
		msg := mt.New()
		for j := range desc.Fields().Len() {
			fd := desc.Fields().Get(j)
			if fd.Kind() != protoreflect.StringKind || fd.IsList() {
				t.Fatalf("%s.%s: unexpected field kind, decide how it is logged", desc.Name(), fd.Name())
			}
			msg.Set(fd, protoreflect.ValueOfString("SENTINEL-"+string(fd.Name())))
		}
		redacter, ok := msg.Interface().(interface{ Redact() string })
		if !ok {
			t.Errorf("%s does not implement logging.Redacter", desc.Name())
			continue
		}
		out := redacter.Redact()
		for j := range desc.Fields().Len() {
			name := string(desc.Fields().Get(j).Name())
			checked++
			leaked := strings.Contains(out, "SENTINEL-"+name)
			if want := recordable[string(desc.Name())+"."+name]; leaked != want {
				t.Errorf("%s.%s: present in access log = %v, want %v (%s)", desc.Name(), name, leaked, want, out)
			}
		}
	}
	if checked == 0 {
		t.Fatal("no request fields checked")
	}
}
