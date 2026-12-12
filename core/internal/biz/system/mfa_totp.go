package biz

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1" //nolint:gosec // G505：RFC 6238 的 HMAC-SHA1；验证器 App 的通用缺省，HMAC 用法不受 SHA-1 碰撞影响
	"crypto/subtle"
	"encoding/base32"
	"encoding/binary"
	"fmt"
	"net/url"
	"strings"
	"time"
)

// 动态口令参数（RFC 6238）：HMAC-SHA1、6 位、30 秒一步——各家验证器 App 都支持的缺省组合，otpauth 地址里照实写出。
const (
	totpDigits = 6
	totpPeriod = 30
	// totpSkew 校验时前后各接受几个时间步：用户设备的时钟偏差与输入耗时。
	totpSkew = 1
	// totpSecretBytes 密钥长度：RFC 4226 §4 要求不低于 128 位、建议 160 位。
	totpSecretBytes = 20
	// totpModulo = 10^totpDigits。
	totpModulo = 1_000_000
)

// totpEncoding 密钥的文本形态：不带填充的大写 Base32（otpauth 地址与手工输入的通用写法）。
var totpEncoding = base32.StdEncoding.WithPadding(base32.NoPadding)

// newTotpSecret 生成一个新的动态口令密钥，返回 Base32 文本。
func newTotpSecret() (string, error) {
	buf := make([]byte, totpSecretBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate totp secret: %w", err)
	}
	return totpEncoding.EncodeToString(buf), nil
}

// totpStep t 所在的时间步。
func totpStep(t time.Time) int64 { return t.Unix() / totpPeriod }

// totpCode 密钥在某个时间步上的验证码（RFC 4226 的动态截断），左侧补零到 6 位。
func totpCode(key []byte, step int64) string {
	var counter [8]byte
	binary.BigEndian.PutUint64(counter[:], uint64(step)) //nolint:gosec // G115：时间步是正数
	mac := hmac.New(sha1.New, key)
	mac.Write(counter[:])
	sum := mac.Sum(nil)
	offset := sum[len(sum)-1] & 0x0f
	value := binary.BigEndian.Uint32(sum[offset:offset+4]) & 0x7fffffff
	return fmt.Sprintf("%0*d", totpDigits, value%totpModulo)
}

// matchTotp 在 now 前后各 totpSkew 个时间步里找 code 对上的那一步；对不上返回 ok=false。密钥文本不是合法 Base32
// 返回 error（库里的数据坏了，不是验证码错）。每一步都做常量时间比较，且不提前返回：耗时不随命中位置变化。
func matchTotp(secret, code string, now time.Time) (step int64, ok bool, err error) {
	key, err := totpEncoding.DecodeString(strings.ToUpper(strings.TrimSpace(secret)))
	if err != nil || len(key) == 0 {
		return 0, false, fmt.Errorf("decode totp secret: invalid base32")
	}
	current := totpStep(now)
	for delta := int64(-totpSkew); delta <= totpSkew; delta++ {
		candidate := current + delta
		if subtle.ConstantTimeCompare([]byte(totpCode(key, candidate)), []byte(code)) == 1 {
			step, ok = candidate, true
		}
	}
	return step, ok, nil
}

// totpURI 验证器 App 扫码用的 otpauth 地址（Key Uri Format）：标签是「签发方:账号」，参数里再带一次签发方。
func totpURI(issuer, account, secret string) string {
	q := url.Values{}
	q.Set("secret", secret)
	q.Set("issuer", issuer)
	q.Set("algorithm", "SHA1")
	q.Set("digits", fmt.Sprint(totpDigits))
	q.Set("period", fmt.Sprint(totpPeriod))
	// 标签里的空格要写成 %20（PathEscape）；查询串里 url.Values 写成的 + 各家 App 都按空格解析。
	return "otpauth://totp/" + url.PathEscape(issuer+":"+account) + "?" + q.Encode()
}

// isTotpCode 是否形如动态口令（恰好 6 位数字）。
func isTotpCode(s string) bool {
	if len(s) != totpDigits {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}
