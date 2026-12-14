package biz

import (
	"errors"
	"math/big"
	"strconv"
	"strings"
)

// Amount 金额，单位是百万分之一个币种单位（与库里的 numeric(20,6) 同精度）。全程整数运算，不经浮点：
// 账单金额的累加、对账的比较都必须精确到最后一位。可表示范围约 ±9.2e12 个币种单位。
type Amount int64

// amountScale 一个币种单位 = 1e6 个 Amount。
const amountScale = 1_000_000

// errAmount 金额文本无法解析或超出范围。
var errAmount = errors.New("not a decimal amount")

var (
	ratScale  = big.NewRat(amountScale, 1)
	ratHalf   = big.NewRat(1, 2)
	bigMaxInt = big.NewInt(1<<63 - 1)
)

// ParseAmount 解析十进制金额文本（可带正负号、小数、科学计数法；首尾空白忽略；空串 = 0）。超过 6 位小数的部分
// 四舍五入（远离零）。用有理数精确解析，不经 float64。
func ParseAmount(s string) (Amount, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, nil
	}
	// big.Rat 还认分数（1/3）与十六进制写法：账单里不会有，一律拒绝，免得把脏数据当成金额。
	if strings.ContainsAny(s, "/xXpP_") || len(s) > 64 {
		return 0, errAmount
	}
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		return 0, errAmount
	}
	r.Mul(r, ratScale)
	neg := r.Sign() < 0
	if neg {
		r.Neg(r)
	}
	r.Add(r, ratHalf)
	q := new(big.Int).Quo(r.Num(), r.Denom())
	if q.Cmp(bigMaxInt) > 0 {
		return 0, errAmount
	}
	v := q.Int64()
	if neg {
		v = -v
	}
	return Amount(v), nil
}

// String 十进制文本（恰好 6 位小数去掉末尾的 0，至少保留 2 位：12.5 → "12.50"，0 → "0.00"）。
func (a Amount) String() string {
	v := int64(a)
	neg := v < 0
	// MinInt64 取负溢出：用无符号运算。
	u := uint64(v) //nolint:gosec // 有意按位转换：负数在下一行取负还原绝对值
	if neg {
		u = -u
	}
	whole, frac := u/amountScale, u%amountScale
	fs := strconv.FormatUint(frac+amountScale, 10)[1:] // 补足 6 位
	fs = strings.TrimRight(fs, "0")
	for len(fs) < 2 {
		fs += "0"
	}
	out := strconv.FormatUint(whole, 10) + "." + fs
	if neg {
		return "-" + out
	}
	return out
}

// addAmount 相加并报告是否溢出。
func addAmount(a, b Amount) (Amount, bool) {
	c := a + b
	if (b > 0 && c < a) || (b < 0 && c > a) {
		return 0, false
	}
	return c, true
}
