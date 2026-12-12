package clickhouse

import (
	"net/http"
	"strings"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

func TestExceptionError(t *testing.T) {
	t.Parallel()
	cases := []struct {
		body    string
		reason  string
		message string
	}{
		{
			"Code: 62. DB::Exception: Syntax error: failed at position 8 ('FROM'): FROM x. Expected one of: token, Comma. (SYNTAX_ERROR) (version 24.8.14.39 (official build))\n",
			tc.ReasonQueryInvalid, "clickhouse rejected the query: Syntax error: failed at position 8 ('FROM'): FROM x",
		},
		{
			"Code: 43. DB::Exception: Illegal type String of argument of function plus. (ILLEGAL_TYPE_OF_ARGUMENT) (version 24.8.14.39 (official build))",
			tc.ReasonQueryInvalid, "clickhouse rejected the query: Illegal type String of argument of function plus",
		},
		{"Code: 427. DB::Exception: OptimizedRegularExpression: cannot compile re2: (, error: missing ): (. (CANNOT_COMPILE_REGEXP)", tc.ReasonQueryInvalid, ""},
		{"Code: 159. DB::Exception: Timeout exceeded: elapsed 5.1 seconds, maximum: 5. (TIMEOUT_EXCEEDED)", tc.ReasonQueryTimeout, ""},
		{"Code: 241. DB::Exception: Memory limit (for query) exceeded: would use 1.20 GiB. (MEMORY_LIMIT_EXCEEDED)", tc.ReasonBusy, ""},
		{"Code: 202. DB::Exception: Too many simultaneous queries. Maximum: 100. (TOO_MANY_SIMULTANEOUS_QUERIES)", tc.ReasonBusy, ""},
		{
			"Code: 516. DB::Exception: reader: Authentication failed: password is incorrect, or there is no user with such name. (AUTHENTICATION_FAILED)",
			tc.ReasonDatasourceUnreachable, "clickhouse rejected the credentials",
		},
		{"Code: 81. DB::Exception: Database nope does not exist. (UNKNOWN_DATABASE)", tc.ReasonDatasourceUnreachable, "the clickhouse database does not exist"},
		{"Code: 60. DB::Exception: Table d.nope does not exist. (UNKNOWN_TABLE)", tc.ReasonDatasourceUnreachable, "the clickhouse table does not exist"},
		{"Code: 497. DB::Exception: reader: Not enough privileges. (ACCESS_DENIED)", tc.ReasonDatasourceUnreachable, "the clickhouse account is not allowed to read the table"},
		// 地址不进说明。
		{
			"Code: 210. DB::Exception: Connection refused (10.1.2.3:9000) while reaching http://user:pw@replica-2:8123/x. Stack trace: 0x1",
			tc.ReasonDatasourceUnreachable, "clickhouse failed the query (code 210): Connection refused ([address]) while reaching [address]",
		},
		// 不是 ClickHouse 的异常文本：按状态码归类。
		{"<html>502 Bad Gateway</html>", tc.ReasonDatasourceUnreachable, "datasource returned HTTP 502"},
	}
	for _, c := range cases {
		err := exceptionError(http.StatusBadGateway, []byte(c.body))
		var te *tc.Error
		if tc.ReasonOf(err) != c.reason {
			t.Errorf("%.40q: reason = %v", c.body, err)
			continue
		}
		te, _ = err.(*tc.Error)
		if c.message != "" && te.Message != c.message {
			t.Errorf("%.40q: message = %q, want %q", c.body, te.Message, c.message)
		}
		if strings.Contains(te.Message, "version") || strings.Contains(te.Message, "10.1.2.3") || strings.Contains(te.Message, "pw@") {
			t.Errorf("%.40q: message leaks details: %q", c.body, te.Message)
		}
	}
	long := "Code: 47. DB::Exception: Unknown identifier " + strings.Repeat("中", 400) + " (UNKNOWN_IDENTIFIER)"
	if _, summary, ok := parseException([]byte(long)); !ok || len(summary) > summaryBytes+len("…") || !strings.HasSuffix(summary, "…") {
		t.Errorf("long summary = %d bytes", len(summary))
	}

	// 只读降级只认「不许改设置」，不认「不许执行写语句」。
	if !isSettingsRefused([]byte("Code: 164. DB::Exception: Cannot modify 'max_execution_time' setting in readonly mode. (READONLY)")) {
		t.Error("settings refusal not recognised")
	}
	if isSettingsRefused([]byte("Code: 164. DB::Exception: reader: Cannot execute query in readonly mode. (READONLY)")) ||
		isSettingsRefused([]byte("Code: 62. DB::Exception: Cannot modify … (SYNTAX_ERROR)")) {
		t.Error("unrelated error taken for a settings refusal")
	}
}
