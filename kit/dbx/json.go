package dbx

import (
	"database/sql/driver"
	"encoding/json"
	"fmt"
)

// JSON 是 jsonb 列与 Go 值之间的适配：Scan 时 NULL / 空值得到零值（不报错），Value 时编码为 JSON 字节。
// 作为 Scan 目标直接用 &JSON[T]{}（pgx 的 jsonb 编解码器优先走 sql.Scanner），作为实参直接传 JSON[T]{V: v}。
//
//	var labels dbx.JSON[map[string]string]
//	row.Scan(&id, &labels) // labels.V 即解码结果
type JSON[T any] struct {
	V T
}

// Scan implements sql.Scanner。
func (j *JSON[T]) Scan(src any) error {
	var raw []byte
	switch v := src.(type) {
	case nil:
		var zero T
		j.V = zero
		return nil
	case []byte:
		raw = v
	case string:
		raw = []byte(v)
	default:
		return fmt.Errorf("dbx.JSON: cannot scan %T", src)
	}
	return DecodeJSON(raw, &j.V, "jsonb")
}

// Value implements driver.Valuer。
func (j JSON[T]) Value() (driver.Value, error) {
	raw, err := json.Marshal(j.V)
	if err != nil {
		return nil, fmt.Errorf("dbx.JSON: encode: %w", err)
	}
	return raw, nil
}

// DecodeJSON 解码 jsonb 列的原始字节到 dst；空值（NULL 列读成 nil / 空切片）跳过、dst 保持原值。
// what 用于错误说明。此前 data/monitor 与 data/incident 各有一份 decodeJSON。
func DecodeJSON(raw []byte, dst any, what string) error {
	if len(raw) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("decode %s: %w", what, err)
	}
	return nil
}
