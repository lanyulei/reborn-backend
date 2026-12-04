package keycheck

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/kitconf"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// ErrUndeclaredKey 配置里有按约定一定是共享密钥的值，却不在服务声明的核对清单（SharedKeys）里。
var ErrUndeclaredKey = errors.New("keycheck: config holds a shared key that is not declared in SharedKeys()")

// auditFieldName 按约定一定是共享密钥的字段名：core 与各数据面之间的身份头签名密钥都叫 internal_key。
const auditFieldName = "internal_key"

// Audit 用反射在配置树 cfg 里找出按约定一定是共享密钥的取值——kitconf.Master 的 key、任何名为 internal_key 的
// 字符串字段——其中非空却没有出现在 declared 里（按取值比对）的，返回带字段路径的 ErrUndeclaredKey。
// 作用是让「加了新密钥却忘了登记进 SharedKeys」在启动期暴露，而不是悄悄不核对、到运行期才以业务错误的形式出现。
// 只有这两条约定：其它按名字看不出是共享密钥的字段（如第三方 api_key）不在此列。
func Audit(cfg proto.Message, declared []Key) error {
	if cfg == nil {
		return nil
	}
	known := make(map[string]struct{}, len(declared))
	for _, k := range declared {
		if k.Secret != "" {
			known[k.Secret] = struct{}{}
		}
	}
	var undeclared []string
	walkSecrets(cfg.ProtoReflect(), "", func(path, value string) {
		if _, ok := known[value]; !ok {
			undeclared = append(undeclared, path)
		}
	})
	if len(undeclared) == 0 {
		return nil
	}
	slices.Sort(undeclared)
	return fmt.Errorf("%w: %s", ErrUndeclaredKey, strings.Join(undeclared, ", "))
}

// masterName kitconf.Master 的消息全名。
var masterName = (&kitconf.Master{}).ProtoReflect().Descriptor().FullName()

// walkSecrets 深度遍历已设置的字段，对每个按约定是共享密钥的非空字符串调用 visit(路径, 取值)。
func walkSecrets(m protoreflect.Message, prefix string, visit func(path, value string)) {
	isMaster := m.Descriptor().FullName() == masterName
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		path := prefix + string(fd.Name())
		switch {
		case fd.IsMap():
			if fd.MapValue().Kind() == protoreflect.MessageKind {
				v.Map().Range(func(k protoreflect.MapKey, mv protoreflect.Value) bool {
					walkSecrets(mv.Message(), path+"["+k.String()+"].", visit)
					return true
				})
			}
		case fd.IsList():
			if fd.Kind() == protoreflect.MessageKind {
				list := v.List()
				for i := range list.Len() {
					walkSecrets(list.Get(i).Message(), fmt.Sprintf("%s[%d].", path, i), visit)
				}
			}
		case fd.Kind() == protoreflect.MessageKind:
			walkSecrets(v.Message(), path+".", visit)
		case fd.Kind() == protoreflect.StringKind && (fd.Name() == auditFieldName || (isMaster && fd.Name() == "key")):
			if s := v.String(); s != "" {
				visit(path, s)
			}
		}
		return true
	})
}
