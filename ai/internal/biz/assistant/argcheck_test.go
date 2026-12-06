package biz

import (
	"encoding/json"
	"strings"
	"testing"
)

// 参数前置校验：只拦确定有问题的（未知参数、缺必填、形态不符、枚举越界），后端会接受的写法一律放过。
func TestCheckArguments(t *testing.T) {
	t.Parallel()
	schema := json.RawMessage(`{
		"type":"object","additionalProperties":false,"required":["clusterId"],
		"properties":{
			"clusterId":{"type":"string"},
			"pageSize":{"type":"integer"},
			"total":{"type":"integer"},
			"enabled":{"type":"boolean"},
			"statuses":{"type":"array","items":{"type":"string","enum":["FIRING","RESOLVED"]}},
			"by":{"type":"string","enum":["rule","instance"]},
			"spec":{"type":"object","additionalProperties":false,"required":["name"],"properties":{"name":{"type":"string"},"labels":{"type":"object"}}},
			"anything":{}
		}}`)
	pass := []string{
		`{"clusterId":"c1"}`,
		`{"cluster_id":"c1","page_size":20}`,                            // proto 原名
		`{"clusterId":"c1","pageSize":"20","total":"9007199254740993"}`, // 64 位整数的字符串写法
		`{"clusterId":"c1","enabled":"true"}`,
		`{"clusterId":"c1","statuses":"FIRING"}`, // 数组位置给了单个标量：不判
		`{"clusterId":"c1","statuses":["FIRING","RESOLVED"],"by":"rule"}`,
		`{"clusterId":"c1","by":1}`, // 枚举序号
		`{"clusterId":"c1","spec":{"name":"x","labels":{"任意":"键"}}}`,
		`{"clusterId":"c1","anything":{"a":[1,2]}}`,
		`{"clusterId":"c1","pageSize":null}`,
	}
	for _, args := range pass {
		if msg := checkArguments(schema, json.RawMessage(args)); msg != "" {
			t.Errorf("%s must pass, got %q", args, msg)
		}
	}
	fail := map[string]string{
		`{}`:                                               "缺少必填参数 clusterId",
		`{"clusterId":"c1","environment":"p"}`:             "未知参数 environment",
		`{"clusterId":"c1","by":"severity"}`:               "不在可选范围内",
		`{"clusterId":"c1","statuses":["BAD"]}`:            "statuses[0]",
		`{"clusterId":"c1","statuses":{"a":1}}`:            "应为数组",
		`{"clusterId":{"id":"c1"}}`:                        "应为字符串",
		`{"clusterId":"c1","spec":"x"}`:                    "spec 应为对象",
		`{"clusterId":"c1","spec":{}}`:                     "缺少必填参数 spec.name",
		`{"clusterId":"c1","spec":{"name":"x","extra":1}}`: "未知参数 spec.extra",
		`{"clusterId":"c1","pageSize":[20]}`:               "应为数字",
	}
	for args, want := range fail {
		msg := checkArguments(schema, json.RawMessage(args))
		if !strings.Contains(msg, want) || !strings.Contains(msg, "未执行") {
			t.Errorf("%s: got %q, want it to mention %q", args, msg, want)
		}
	}
	// 未声明 additionalProperties=false 的结构不判未知参数；不是对象 schema / 非法 JSON 不判。
	open := json.RawMessage(`{"type":"object","properties":{"a":{"type":"string"}}}`)
	for _, args := range []string{`{"b":1}`, `not json`, ``} {
		if msg := checkArguments(open, json.RawMessage(args)); msg != "" {
			t.Errorf("open schema with %q must pass, got %q", args, msg)
		}
	}
	if msg := checkArguments(nil, json.RawMessage(`{"x":1}`)); msg != "" {
		t.Errorf("nil schema must pass, got %q", msg)
	}
	// 问题条数有上限。
	many := checkArguments(schema, json.RawMessage(`{"a":1,"b":2,"c":3,"d":4,"e":5}`))
	if n := strings.Count(many, "未知参数"); n != argCheckMaxProblems {
		t.Errorf("problems must be capped at %d, got %d: %s", argCheckMaxProblems, n, many)
	}
}

// 调用摘要与键序无关、与工具名有关。
func TestCallKey(t *testing.T) {
	t.Parallel()
	a := callKey("T", json.RawMessage(`{"a":1,"b":[1,2]}`))
	if b := callKey("T", json.RawMessage(` {"b":[1,2], "a":1} `)); a != b {
		t.Fatal("key order must not matter")
	}
	if b := callKey("U", json.RawMessage(`{"a":1,"b":[1,2]}`)); a == b {
		t.Fatal("tool name must matter")
	}
	if b := callKey("T", json.RawMessage(`{"a":2,"b":[1,2]}`)); a == b {
		t.Fatal("arguments must matter")
	}
}
