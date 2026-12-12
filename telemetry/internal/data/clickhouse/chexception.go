package clickhouse

import (
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data"
)

// ClickHouse 的异常文本归类。HTTP 接口出错时响应体是
//
//	Code: 62. DB::Exception: Syntax error: failed at position 8 …. (SYNTAX_ERROR) (version 24.8.14.39 (official build))
//
// 按 Code 归成契约错误；给用户的说明只取 DB::Exception 后的首句（截断），去掉版本、堆栈、错误名与网络地址。

// 用到的错误码（ClickHouse 的 ErrorCodes）。
const (
	codeUnknownTable    = 60
	codeUnknownDatabase = 81
	codeReadonly        = 164 // READONLY：只读模式下改设置 / 执行写语句
	codeAccessDenied    = 497
)

// 错误码 → 类别。
var (
	// 语法、类型、参数这类「查询写得不对」的错误：用户改查询就能好。
	invalidCodes = codeSet(
		6,   // CANNOT_PARSE_TEXT
		27,  // CANNOT_PARSE_INPUT_ASSERTION_FAILED
		36,  // BAD_ARGUMENTS
		41,  // CANNOT_PARSE_DATETIME
		42,  // NUMBER_OF_ARGUMENTS_DOESNT_MATCH
		43,  // ILLEGAL_TYPE_OF_ARGUMENT
		44,  // ILLEGAL_COLUMN
		46,  // UNKNOWN_FUNCTION
		47,  // UNKNOWN_IDENTIFIER
		53,  // TYPE_MISMATCH
		59,  // ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER
		62,  // SYNTAX_ERROR
		69,  // ARGUMENT_OUT_OF_BOUND
		70,  // CANNOT_CONVERT_TYPE
		72,  // CANNOT_PARSE_NUMBER
		386, // NO_COMMON_TYPE
		427, // CANNOT_COMPILE_REGEXP
		456, // UNKNOWN_QUERY_PARAMETER
		457, // BAD_QUERY_PARAMETER
	)
	timeoutCodes = codeSet(
		159, // TIMEOUT_EXCEEDED
		160, // TOO_SLOW
		209, // SOCKET_TIMEOUT
	)
	// 内存、并发、配额、扫描量超限：后端在保护自己，稍后重试或缩小范围。
	busyCodes = codeSet(
		158, // TOO_MANY_ROWS
		201, // QUOTA_EXCEEDED
		202, // TOO_MANY_SIMULTANEOUS_QUERIES
		241, // MEMORY_LIMIT_EXCEEDED
		307, // TOO_MANY_BYTES
		396, // TOO_MANY_ROWS_OR_BYTES
	)
	authCodes = codeSet(
		192, // UNKNOWN_USER
		193, // WRONG_PASSWORD
		194, // REQUIRED_PASSWORD
		516, // AUTHENTICATION_FAILED
	)
)

func codeSet(codes ...int) map[int]bool {
	m := make(map[int]bool, len(codes))
	for _, c := range codes {
		m[c] = true
	}
	return m
}

var (
	exceptionRe = regexp.MustCompile(`Code: (\d+)\. DB::Exception: `)
	// addressRe 网络地址（IPv4[:端口]、带 scheme 的 URL）：说明里不留。
	addressRe = regexp.MustCompile(`[a-zA-Z][a-zA-Z0-9+.-]*://\S+|\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b`)
	// errorNameRe 句尾的错误名，如 " (SYNTAX_ERROR)"。
	errorNameRe = regexp.MustCompile(`\s*\([A-Z][A-Z0-9_]+\)\s*$`)
)

// summaryBytes 异常说明的长度上限。
const summaryBytes = 300

// parseException 从响应体里找出 ClickHouse 的异常：错误码与清理过的首句说明。不是异常文本返回 ok=false。
func parseException(body []byte) (code int, summary string, ok bool) {
	loc := exceptionRe.FindSubmatchIndex(body)
	if loc == nil {
		return 0, "", false
	}
	code, err := strconv.Atoi(string(body[loc[2]:loc[3]]))
	if err != nil {
		return 0, "", false
	}
	return code, summarize(string(body[loc[1]:])), true
}

// summarize 异常正文 → 单行首句：去版本与堆栈，取到第一个句号，去句尾的错误名，抹掉地址，截断。
func summarize(msg string) string {
	for _, cut := range []string{" (version ", "Stack trace"} {
		if i := strings.Index(msg, cut); i >= 0 {
			msg = msg[:i]
		}
	}
	msg = strings.Join(strings.Fields(msg), " ")
	if i := strings.Index(msg, ". "); i >= 0 {
		msg = msg[:i]
	}
	msg = errorNameRe.ReplaceAllString(msg, "")
	msg = strings.TrimRight(msg, ". ")
	msg = addressRe.ReplaceAllString(msg, "[address]")
	msg = strings.ToValidUTF8(msg, "")
	if len(msg) > summaryBytes {
		msg = msg[:summaryBytes]
		for !utf8.ValidString(msg) {
			msg = msg[:len(msg)-1]
		}
		msg += "…"
	}
	return msg
}

// exceptionError 把一次失败的响应换成契约错误。响应体不是 ClickHouse 的异常文本时（反向代理的错误页等）
// 交给通用的状态码归类。
func exceptionError(status int, body []byte) error {
	code, summary, ok := parseException(body)
	if !ok {
		return data.StatusError(status, body)
	}
	switch {
	case invalidCodes[code]:
		return tc.Errorf(tc.ReasonQueryInvalid, "clickhouse rejected the query: %s", summary)
	case timeoutCodes[code]:
		return tc.SlowQueryf("clickhouse stopped the query: it ran longer than the time limit")
	case busyCodes[code]:
		return tc.Errorf(tc.ReasonBusy, "clickhouse refused the query to protect itself (memory, concurrency or scan limit); narrow the time range or retry later")
	case authCodes[code]:
		return tc.Errorf(tc.ReasonDatasourceUnreachable, "clickhouse rejected the credentials")
	case code == codeAccessDenied:
		return tc.Errorf(tc.ReasonDatasourceUnreachable, "the clickhouse account is not allowed to read the table")
	case code == codeUnknownDatabase:
		return tc.Errorf(tc.ReasonDatasourceUnreachable, "the clickhouse database does not exist")
	case code == codeUnknownTable:
		return tc.Errorf(tc.ReasonDatasourceUnreachable, "the clickhouse table does not exist")
	case code == codeReadonly:
		return tc.Errorf(tc.ReasonDatasourceUnreachable, "clickhouse refused the query in readonly mode")
	}
	return tc.Errorf(tc.ReasonDatasourceUnreachable, "clickhouse failed the query (code %d): %s", code, summary)
}

// isSettingsRefused 报告异常是否「只读模式下不许改设置」：READONLY 且说的是 Cannot modify … setting。
// 同一个错误码也用于「只读模式下不许执行写语句」，那种不该靠去掉设置重试。
func isSettingsRefused(body []byte) bool {
	code, _, ok := parseException(body)
	return ok && code == codeReadonly && strings.Contains(string(body), "Cannot modify")
}
