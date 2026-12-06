package biz

import (
	"crypto/sha256"
	"encoding/hex"
)

// maxRequestIDLen 幂等键列（cicd_release.request_id / job_execution.request_id 等）的长度上限。
const maxRequestIDLen = 64

// requestID 平台内部动作的幂等键：<kind>:<id>:<tail>。id 是 UUID（36 字符），tail 是作业名 / 应用 ID 等可变部分；
// 整体超过 maxRequestIDLen 时 tail 换成其 sha256 的前 16 位十六进制，既稳定又不会撞列宽。
func requestID(kind, id, tail string) string {
	full := kind + ":" + id + ":" + tail
	if len(full) <= maxRequestIDLen {
		return full
	}
	sum := sha256.Sum256([]byte(tail))
	return kind + ":" + id + ":" + hex.EncodeToString(sum[:8])
}
