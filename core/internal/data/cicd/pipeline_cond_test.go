package data

import (
	"strings"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
)

// 流水线列表缺省不含发布流水线（列表页因此不会给它提供删除入口），include_release 才带上。
func TestPipelineCondRelease(t *testing.T) {
	where, _ := pipelineCond(biz.PipelineFilter{}).Build()
	if !strings.Contains(where, "NOT l.is_release") {
		t.Errorf("default filter must exclude release pipelines, got %q", where)
	}
	where, _ = pipelineCond(biz.PipelineFilter{IncludeRelease: true}).Build()
	if strings.Contains(where, "is_release") {
		t.Errorf("include_release must not filter on is_release, got %q", where)
	}
}
