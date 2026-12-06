package biz

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

// 重复调用检测：模型用完全相同的参数反复调同一个读工具（常见于查不到结果时原样重试）只会烧步数，结果不会变。
// 同一轮里同名同参的读调用成功过 repeatCallLimit 次之后，再来的不执行，直接告诉模型换参数或如实作答。
// 任何一次写操作执行之后清零（数据可能变了，重新查询是合理的）；写工具本身不在此列（每次都要人确认）。
const (
	// repeatCallLimit 同一轮内同名同参的读调用最多真正执行的次数。
	repeatCallLimit = 2
	// repeatCallMessage 拦下时回灌模型的说明。
	repeatCallMessage = "本轮已经用完全相同的参数调用过该工具，结果不会变化，本次调用未执行：请直接使用之前的结果；" +
		"确实需要不同的数据就换参数（换关键字、换过滤条件、翻页），否则如实告诉用户查不到或做不到"
)

// callKey 工具名 + 规整后的参数（键序无关）的摘要。
func callKey(name string, args json.RawMessage) string {
	var v any
	canonical := []byte(args)
	if err := json.Unmarshal(args, &v); err == nil {
		// json.Marshal 对 map 按键排序输出：同一组参数不同键序得到同一个摘要。
		if b, err := json.Marshal(v); err == nil {
			canonical = b
		}
	}
	sum := sha256.Sum256(append(append([]byte(name), 0), bytes.TrimSpace(canonical)...))
	return hex.EncodeToString(sum[:12])
}

// repeatedCall 这次读调用是否已达到重复上限（达到则不该执行）。
func (r *run) repeatedCall(spec *ToolSpec, args json.RawMessage) bool {
	if spec.Write || r.repeats == nil {
		return false
	}
	return r.repeats[callKey(spec.Name, args)] >= repeatCallLimit
}

// noteCall 记下一次已成功执行的调用：读调用计数，写调用清零全部计数。
func (r *run) noteCall(spec *ToolSpec, args json.RawMessage, status string) {
	if status != ToolStatusSucceeded {
		return
	}
	if spec.Write {
		r.repeats = nil
		return
	}
	if r.repeats == nil {
		r.repeats = map[string]int{}
	}
	r.repeats[callKey(spec.Name, args)]++
}
