// Package instance 生成进程实例标识：主机名 + 启动时的随机串，进程重启后必不相同。各数据面用它做
// 心跳行的主键、任务属主令牌的前缀、实例登记的 ID——此前三处各写一份，截长规则还不一样。
package instance

import (
	"crypto/rand"
	"encoding/hex"
	"os"
)

// nonceBytes 随机串的字节数（十六进制后 12 个字符）。
const nonceBytes = 6

// ID 返回 "<主机名>-<12 位十六进制随机串>"。maxLen > 0 时整体不超过 maxLen（截的是主机名，随机串完整保留，
// 不同进程的 ID 仍然互不相同）；主机名取不到时用 "host"。
func ID(maxLen int) string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "host"
	}
	nonce := make([]byte, nonceBytes)
	_, _ = rand.Read(nonce) // crypto/rand.Read 不会返回错误（Go 1.24 起失败即 panic）。
	suffix := "-" + hex.EncodeToString(nonce)
	if maxLen > 0 && len(host)+len(suffix) > maxLen {
		host = host[:max(maxLen-len(suffix), 1)]
	}
	return host + suffix
}
