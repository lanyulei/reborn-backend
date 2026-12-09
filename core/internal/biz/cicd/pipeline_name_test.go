package biz

import (
	"context"
	"strings"
	"testing"
)

// 名称 / 分组的上限按字符计（与接口校验、界面和 varchar(64) 一致），不按字节：64 个汉字合法，65 个超限。
func TestPipelineNormalizeCountsCharacters(t *testing.T) {
	uc := &PipelineUsecase{}
	// 来源非法：名称与分组通过后在这里停下，不会走到依赖。
	_, err := uc.normalize(context.Background(), "u", &PipelineInput{Name: strings.Repeat("流", 64), GroupName: strings.Repeat("组", 64)})
	if err == nil || !strings.Contains(Message(err), "unknown source") {
		t.Fatalf("64 characters must pass the length checks, got %v", err)
	}
	_, err = uc.normalize(context.Background(), "u", &PipelineInput{Name: strings.Repeat("流", 65)})
	if err == nil || !strings.Contains(Message(err), "name must be") {
		t.Fatalf("65 characters must be rejected, got %v", err)
	}
	_, err = uc.normalize(context.Background(), "u", &PipelineInput{Name: "p", Source: 1, GroupName: strings.Repeat("组", 65)})
	if err == nil || !strings.Contains(Message(err), "group name") {
		t.Fatalf("a 65-character group must be rejected, got %v", err)
	}
}
