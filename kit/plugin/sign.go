package plugin

import "crypto/sha256"

// signedContextDomain 带附加内容的签名的域分隔前缀：这样的签名不会与「只签摘要」的签名互相通用。
const signedContextDomain = "reborn-plugin-signature-v2\x00"

// SignedMessage 返回签名实际覆盖的字节：digest 是可执行文件的 SHA-256（32 字节），context 是与它一起被签名的
// 附加内容。context 为空时就是 digest 本身；否则是 SHA-256(域前缀 ‖ digest ‖ SHA-256(context))。
// 签名的一方（发布工具 kit/cmd/pluginctl）与验证的一方（宿主的 Manager 准入、宿主的目录扫描）都用它，保证算法一致。
func SignedMessage(digest, context []byte) []byte {
	if len(context) == 0 {
		return digest
	}
	inner := sha256.Sum256(context)
	h := sha256.New()
	h.Write([]byte(signedContextDomain))
	h.Write(digest)
	h.Write(inner[:])
	return h.Sum(nil)
}
