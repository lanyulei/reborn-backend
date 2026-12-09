package service

import (
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
)

// 列表与详情共用 toProtoPipeline：发布流水线标记要带给前端（标签、禁止编辑 / 删除 / 运行都靠它）。
func TestToProtoPipelineIsRelease(t *testing.T) {
	if !toProtoPipeline(&biz.Pipeline{ID: "p", IsRelease: true}).GetIsRelease() {
		t.Error("is_release is not carried to the response")
	}
	if toProtoPipeline(&biz.Pipeline{ID: "p"}).GetIsRelease() {
		t.Error("is_release must be false for ordinary pipelines")
	}
}
