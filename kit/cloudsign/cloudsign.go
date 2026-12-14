// Package cloudsign 云厂商 OpenAPI 的请求签名（纯函数，零依赖）。
//
// 各服务此前各写了一份（cmdb 采集器、notify 短信 / 语音渠道），账单拉取是第三个调用方——签名算法只在这里写一份，
// 调用方只负责拼参数与发请求。AWS SigV4 在 kit/sigv4。
package cloudsign

import (
	"crypto/hmac"
	"crypto/sha1" //nolint:gosec // 阿里云 RPC 签名算法固定为 HMAC-SHA1（协议规定，非自选）
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// AliyunEscape RFC 3986 百分号编码（空格 %20、星号 %2A、波浪号不编码）——阿里云 RPC 风格的规范化编码。
func AliyunEscape(s string) string {
	e := url.QueryEscape(s)
	e = strings.ReplaceAll(e, "+", "%20")
	e = strings.ReplaceAll(e, "*", "%2A")
	return strings.ReplaceAll(e, "%7E", "~")
}

// AliyunQuery 参数按名字排序、各自百分号编码后以 & 连接（既是待签串的规范化串，也可以直接当查询串 / 表单体）。
func AliyunQuery(params map[string]string) string {
	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(AliyunEscape(k))
		b.WriteByte('=')
		b.WriteString(AliyunEscape(params[k]))
	}
	return b.String()
}

// AliyunRPC 阿里云 RPC 风格（SignatureVersion 1.0）签名：待签串 = METHOD&%2F&编码(规范化串)；
// HMAC-SHA1（密钥 = AccessKeySecret + "&"）后 Base64。params 里的 Signature 键不参与。
func AliyunRPC(method string, params map[string]string, secret string) string {
	canonical := params
	if _, ok := params["Signature"]; ok {
		canonical = make(map[string]string, len(params))
		for k, v := range params {
			if k != "Signature" {
				canonical[k] = v
			}
		}
	}
	stringToSign := method + "&" + AliyunEscape("/") + "&" + AliyunEscape(AliyunQuery(canonical))
	mac := hmac.New(sha1.New, []byte(secret+"&"))
	mac.Write([]byte(stringToSign))
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

// TC3 腾讯云 API 3.0 的签名参数（TC3-HMAC-SHA256，POST /）。
type TC3 struct {
	SecretID  string
	SecretKey string
	// Service 产品的服务名（cvm / sms / billing ……），与接入域名的第一段一致。
	Service string
	Host    string
	// ContentType 请求的 Content-Type 头原文（参与签名，须与实际发送的逐字一致）。
	ContentType string
	// Action 非空时把 x-tc-action 头也纳入签名（值为接口名）；空 = 只签 content-type 与 host（协议要求的最小集合）。
	Action string
}

// Authorization 计算 Authorization 头。now 须与请求头 X-TC-Timestamp 是同一时刻。
func (t TC3) Authorization(payload []byte, now time.Time) string {
	const algorithm = "TC3-HMAC-SHA256"
	headers := "content-type:" + t.ContentType + "\nhost:" + t.Host + "\n"
	signed := "content-type;host"
	if t.Action != "" {
		headers += "x-tc-action:" + strings.ToLower(t.Action) + "\n"
		signed += ";x-tc-action"
	}
	date := now.UTC().Format("2006-01-02")
	canonicalRequest := "POST\n/\n\n" + headers + "\n" + signed + "\n" + sha256Hex(payload)
	scope := date + "/" + t.Service + "/tc3_request"
	stringToSign := algorithm + "\n" + strconv.FormatInt(now.Unix(), 10) + "\n" + scope + "\n" + sha256Hex([]byte(canonicalRequest))
	key := hmacSHA256([]byte("TC3"+t.SecretKey), date)
	key = hmacSHA256(key, t.Service)
	key = hmacSHA256(key, "tc3_request")
	signature := hex.EncodeToString(hmacSHA256(key, stringToSign))
	return algorithm + " Credential=" + t.SecretID + "/" + scope + ", SignedHeaders=" + signed + ", Signature=" + signature
}

func hmacSHA256(key []byte, msg string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(msg))
	return mac.Sum(nil)
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
