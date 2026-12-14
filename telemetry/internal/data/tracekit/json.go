// Package tracekit 是链路适配器（jaeger / tempo）共用的小工具：流式遍历 JSON、由完整 span 汇总链路摘要、
// span 类型的归一。只有纯函数，不做出站调用。
package tracekit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// MaxDecodeSpans 一条链路解码时保留的 span 数上限 = 契约上限（tc.MaxTraceSpans）。超出的 span 在解码时逐个跳过、
// 不进内存，解码函数同时报告「跳过了」——适配器的 Get 把它作为截断标记显式返回（biz.TraceAdapter.Get）。
const MaxDecodeSpans = tc.MaxTraceSpans

// errMalformed 响应的 JSON 结构与预期不符。
var errMalformed = errors.New("unexpected json structure")

// ParseError 把解码失败换成契约错误（原文可能带响应内容，不给调用方）。
func ParseError() error {
	return tc.Errorf(tc.ReasonDatasourceUnreachable, "datasource returned a response that cannot be parsed")
}

// NewDecoder 响应体的流式解码器。数字保留原文（json.Number）：纳秒时间戳与 int64 属性值超出 float64 的精确范围。
func NewDecoder(raw []byte) *json.Decoder {
	return NewReaderDecoder(bytes.NewReader(raw))
}

// NewReaderDecoder 直接从响应体流式解码（链路详情：不把整段响应读进内存）。
func NewReaderDecoder(r io.Reader) *json.Decoder {
	dec := json.NewDecoder(r)
	dec.UseNumber()
	return dec
}

// ParseErrorOf 把解码失败换成契约错误。读响应体本身的失败（传输层、超过上限）已经是契约错误、调用方取消是
// context 错误：这两类原样返回，其余按「响应无法解析」。
func ParseErrorOf(err error) error {
	var te *tc.Error
	if errors.As(err, &te) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return ParseError()
}

// Object 逐键遍历解码器当前位置的 JSON 对象。fn 必须恰好消费掉该键的值（Decode、Skip 或继续用
// Object / Array 遍历）。当前位置是 null 时什么都不做。
func Object(dec *json.Decoder, fn func(key string) error) error {
	if open, err := open(dec, '{'); err != nil || !open {
		return err
	}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := tok.(string)
		if !ok {
			return errMalformed
		}
		if err := fn(key); err != nil {
			return err
		}
	}
	_, err := dec.Token()
	return err
}

// Array 逐元素遍历解码器当前位置的 JSON 数组。fn 必须恰好消费掉一个元素。当前位置是 null 时什么都不做。
func Array(dec *json.Decoder, fn func() error) error {
	if open, err := open(dec, '['); err != nil || !open {
		return err
	}
	for dec.More() {
		if err := fn(); err != nil {
			return err
		}
	}
	_, err := dec.Token()
	return err
}

// open 读掉一个起始定界符；值是 null 返回 false。
func open(dec *json.Decoder, want json.Delim) (bool, error) {
	tok, err := dec.Token()
	if err != nil {
		return false, err
	}
	if tok == nil {
		return false, nil
	}
	if d, ok := tok.(json.Delim); !ok || d != want {
		return false, errMalformed
	}
	return true, nil
}

// Skip 跳过解码器当前位置的一个值（标量、对象或数组），不把它建成内存里的结构。
func Skip(dec *json.Decoder) error {
	depth := 0
	for {
		tok, err := dec.Token()
		if err != nil {
			return err
		}
		if d, ok := tok.(json.Delim); ok {
			switch d {
			case '{', '[':
				depth++
			default:
				depth--
			}
		}
		if depth <= 0 {
			return nil
		}
	}
}
