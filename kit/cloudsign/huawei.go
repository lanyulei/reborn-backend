package cloudsign

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/url"
	"sort"
	"strings"
)

// 华为云 API 签名（SDK-HMAC-SHA256，签名放在 Authorization 头）。cmdb 的云采集器与 core 的账单拉取共用。

const (
	// HuaweiAlgorithm 签名算法标识。
	HuaweiAlgorithm = "SDK-HMAC-SHA256"
	// HuaweiDateHeader 签名时间所在的请求头；HuaweiDateFormat 它的写法（UTC）。
	HuaweiDateHeader = "X-Sdk-Date"
	HuaweiDateFormat = "20060102T150405Z"
)

// huaweiEscape 规范编码：RFC 3986（只有字母、数字与 - _ . ~ 不编码）。
func huaweiEscape(s string) string {
	e := url.QueryEscape(s)
	e = strings.ReplaceAll(e, "+", "%20")
	e = strings.ReplaceAll(e, "*", "%2A")
	return strings.ReplaceAll(e, "%7E", "~")
}

// HuaweiCanonicalURI 规范路径：逐段编码，以 / 结尾。
func HuaweiCanonicalURI(path string) string {
	segments := strings.Split(path, "/")
	for i, seg := range segments {
		segments[i] = huaweiEscape(seg)
	}
	out := strings.Join(segments, "/")
	if !strings.HasSuffix(out, "/") {
		out += "/"
	}
	return out
}

// HuaweiCanonicalQuery 规范查询串：按键排序，同一个键的多个值再按值排序。
func HuaweiCanonicalQuery(query url.Values) string {
	keys := make([]string, 0, len(query))
	for k := range query {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		values := append([]string(nil), query[k]...)
		sort.Strings(values)
		for _, v := range values {
			parts = append(parts, huaweiEscape(k)+"="+huaweiEscape(v))
		}
	}
	return strings.Join(parts, "&")
}

// HuaweiSign 计算 SDK-HMAC-SHA256 的 Authorization 头。headers 是参与签名的请求头，必须含 X-Sdk-Date
// （20060102T150405Z，签名时间取自它）；与官方 SDK 一样，Content-Type 与名字里带下划线的头不参与签名。
//
//	规范请求 = 方法 \n 规范路径 \n 规范查询串 \n 各签名头「小写名:值\n」 \n 签名头名（; 连接）\n hex(sha256(请求体))
//	待签串   = SDK-HMAC-SHA256 \n X-Sdk-Date \n hex(sha256(规范请求))
//	签名     = hex(hmac-sha256(secret, 待签串))
func HuaweiSign(method, path string, query url.Values, headers map[string]string, body []byte, accessKey, secret string) string {
	values := make(map[string]string, len(headers))
	names := make([]string, 0, len(headers))
	date := ""
	for k, v := range headers {
		lower := strings.ToLower(k)
		if lower == strings.ToLower(HuaweiDateHeader) {
			date = strings.TrimSpace(v)
		}
		if strings.HasPrefix(lower, "content-type") || strings.Contains(k, "_") {
			continue
		}
		values[lower] = strings.TrimSpace(v)
		names = append(names, lower)
	}
	sort.Strings(names)
	var canonicalHeaders strings.Builder
	for _, name := range names {
		canonicalHeaders.WriteString(name + ":" + values[name] + "\n")
	}
	signedHeaders := strings.Join(names, ";")
	canonicalRequest := strings.Join([]string{
		method, HuaweiCanonicalURI(path), HuaweiCanonicalQuery(query), canonicalHeaders.String(), signedHeaders, sha256Hex(body),
	}, "\n")
	stringToSign := HuaweiAlgorithm + "\n" + date + "\n" + sha256Hex([]byte(canonicalRequest))
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(stringToSign))
	return HuaweiAlgorithm + " Access=" + accessKey + ", SignedHeaders=" + signedHeaders + ", Signature=" + hex.EncodeToString(mac.Sum(nil))
}
