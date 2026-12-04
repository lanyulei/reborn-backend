package data

import (
	"strings"
	"testing"
)

// 积压查询按各队列的自报拼接：每段带队列名与空队列为 0 的等待秒数；队列名重复或为空是装配错误。
func TestBacklogsSQL(t *testing.T) {
	t.Parallel()
	sql, err := BacklogsSQL([]BacklogSource{
		Backlog{Name: "a", SQL: "SELECT count(*), min(create_time) FROM t WHERE status = 1"},
		CoreOutboxBacklog,
	})
	if err != nil {
		t.Fatalf("BacklogsSQL() error = %v", err)
	}
	for _, want := range []string{
		"SELECT 'a', s.n, COALESCE(EXTRACT(EPOCH FROM now() - s.oldest), 0) FROM (SELECT count(*), min(create_time) FROM t WHERE status = 1) AS s(n, oldest)",
		"\nUNION ALL SELECT 'event-relay', s.n,",
	} {
		if !strings.Contains(sql, want) {
			t.Fatalf("sql missing %q:\n%s", want, sql)
		}
	}
	if _, err := BacklogsSQL([]BacklogSource{Backlog{Name: "a", SQL: "x"}, Backlog{Name: "a", SQL: "y"}}); err == nil {
		t.Fatal("duplicate queue names must be rejected")
	}
	if _, err := BacklogsSQL([]BacklogSource{Backlog{Name: "", SQL: "x"}}); err == nil {
		t.Fatal("an empty queue name must be rejected")
	}
	if _, err := BacklogsSQL(nil); err == nil {
		t.Fatal("an empty source list must be rejected")
	}
}
