package biz

import (
	"context"
	"time"

	bizcicd "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// cicd → monitor：发布 / 回滚作为变更标注进告警时间线（§9）。monitor 定义窄接口 ChangeMarks，这里用 cicd 的
// 变更事件源实现；monitor 不感知 cicd。

// cicdChangeMarks implements bizmonitor.ChangeMarks。
type cicdChangeMarks struct {
	feed *bizcicd.ChangeFeedUsecase
}

// List implements bizmonitor.ChangeMarks.
func (s cicdChangeMarks) List(ctx context.Context, from, to time.Time, limit int) ([]bizmonitor.ChangeMark, error) {
	items, err := s.feed.Window(ctx, from, to, limit)
	if err != nil {
		return nil, err
	}
	// 全部项目可见（运维视角），所以只放应用 / 环境 / 版本名与链接，不带镜像、配置等发布细节。
	out := make([]bizmonitor.ChangeMark, 0, len(items))
	for _, r := range items {
		kind, verb := "release", "发布"
		if r.Kind == cc.ReleaseRollback {
			kind, verb = "rollback", "回滚"
		}
		out = append(out, bizmonitor.ChangeMark{
			Time: r.CreateTime, Kind: kind, Source: "cicd", Summary: verb + "：" + r.AppName + " → " + r.EnvName + " " + r.VersionName,
			URL: "/cicd/release/" + r.ID, OperatorID: r.Actor, OperatorName: r.ActorName,
		})
	}
	return out, nil
}

// NewMonitorChangeMarks 装配监控告警时间线的变更标注来源（目前只有 cicd 的发布记录；别的域要进时间线在此追加）。
func NewMonitorChangeMarks(feed *bizcicd.ChangeFeedUsecase) []bizmonitor.ChangeMarks {
	return []bizmonitor.ChangeMarks{cicdChangeMarks{feed: feed}}
}
