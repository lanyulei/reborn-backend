package biz

import (
	"testing"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// 受保护引用的判定：未配置受保护标签规则的应用与此前逐例一致；配置后只有匹配的标签受保护。
func TestProtectedRun(t *testing.T) {
	t.Parallel()
	legacy := &Application{DefaultBranch: "main"}
	release := []string{"v*"}
	scoped := &Application{DefaultBranch: "main", ProtectedTags: &release}
	none := &Application{DefaultBranch: "main", ProtectedTags: &[]string{}}
	for _, tc := range []struct {
		name    string
		ev      cc.Event
		trigger int32
		app     *Application
		want    bool
	}{
		{"default branch", cc.Event{Branch: "main"}, cc.TriggerPush, legacy, true},
		{"other branch", cc.Event{Branch: "feature"}, cc.TriggerPush, legacy, false},
		{"merge request", cc.Event{Branch: "main", MR: &cc.MergeRequest{}}, cc.TriggerMergeRequest, legacy, false},
		{"release run", cc.Event{Branch: "feature"}, cc.TriggerRelease, legacy, true},
		{"any tag when unconfigured", cc.Event{Tag: "whatever"}, cc.TriggerTag, legacy, true},
		{"matching tag", cc.Event{Tag: "v1.2.3"}, cc.TriggerTag, scoped, true},
		{"tag outside the rule", cc.Event{Tag: "whatever"}, cc.TriggerTag, scoped, false},
		{"no tag is protected", cc.Event{Tag: "v1.2.3"}, cc.TriggerTag, none, false},
		{"default branch is unaffected by the tag rule", cc.Event{Branch: "main"}, cc.TriggerPush, none, true},
		{"tool pipeline, manual", cc.Event{}, cc.TriggerManual, nil, true},
		{"tool pipeline, push", cc.Event{Branch: "main"}, cc.TriggerPush, nil, false},
	} {
		ev := tc.ev
		if got := protectedRun(&ev, tc.trigger, tc.app); got != tc.want {
			t.Errorf("%s: protectedRun = %v, want %v", tc.name, got, tc.want)
		}
	}
}
