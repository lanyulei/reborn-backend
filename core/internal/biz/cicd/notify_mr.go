package biz

import (
	"context"
	"fmt"
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// mrComment 合并请求触发的运行结束后在 MR 下留一条摘要（状态、失败用例、覆盖率、漏洞数、运行链接）；
// 以隐藏标记 <!-- reborn-run:<pipeline id> --> 幂等：同一流水线的后续运行更新同一条评论。尽力而为，失败只记日志。
func (uc *NotifyUsecase) mrComment(ctx context.Context, app *Application, run *Run, jobs []*Job) {
	if run.Trigger != cc.TriggerMergeRequest || run.Event.MR == nil || run.Event.MR.IID == 0 {
		return
	}
	_, client, err := uc.d.Integration.Client(ctx, app.ScmSourceID)
	if err != nil {
		return
	}
	marker := "<!-- reborn-run:" + run.PipelineID + " -->"
	body := marker + "\n" + mrSummary(run, jobs, strings.TrimRight(string(uc.d.Site), "/")+RunPath(run.ID))
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := client.CommentMergeRequest(cctx, app.Repo, run.Event.MR.IID, marker, body); err != nil {
		uc.d.Log.WarnContext(ctx, "cicd: comment merge request failed", "app", app.Name, "run_id", run.ID, "mr", run.Event.MR.IID, "error", err)
	}
}

// mrSummary 摘要正文（Markdown）。
func mrSummary(run *Run, jobs []*Job, link string) string {
	icon := map[int32]string{cc.RunSucceeded: "✅", cc.RunFailed: "❌", cc.RunCancelled: "⚪", cc.RunUnknown: "❓"}[run.Status]
	var b strings.Builder
	fmt.Fprintf(&b, "%s **%s #%d** %s", icon, run.PipelineName, run.Number, runStatusText[run.Status])
	if run.FailureClass != "" && run.Status == cc.RunFailed {
		fmt.Fprintf(&b, "（%s）", failureText[run.FailureClass])
	}
	short := run.Event.SHA
	if len(short) > 7 {
		short = short[:7]
	}
	fmt.Fprintf(&b, "\n\n提交 `%s`", short)
	if run.StartTime != nil && run.FinishTime != nil {
		fmt.Fprintf(&b, " · 耗时 %s", run.FinishTime.Sub(*run.StartTime).Round(time.Second))
	}
	var reports *cc.Reports
	for _, j := range jobs {
		if j.Reports != nil {
			reports = mergeReports(reports, j.Reports)
		}
	}
	if reports != nil {
		b.WriteString("\n")
		if t := reports.Tests; t != nil {
			fmt.Fprintf(&b, "\n- 测试：%d 通过 / %d 失败 / %d 跳过", t.Passed, t.Failed, t.Skipped)
			for i, f := range t.Failures {
				if i >= 10 {
					fmt.Fprintf(&b, "\n  - …另有 %d 条", len(t.Failures)-10)
					break
				}
				fmt.Fprintf(&b, "\n  - `%s`", truncateRunes(f, 160))
			}
		}
		if c := reports.Coverage; c != nil {
			fmt.Fprintf(&b, "\n- 覆盖率：%.1f%%", c.Percent)
		}
		if v := reports.Vulns; v != nil {
			fmt.Fprintf(&b, "\n- 漏洞：严重 %d · 高危 %d · 中危 %d · 低危 %d", v.Critical, v.High, v.Medium, v.Low)
		}
	}
	if run.Error != "" && run.Status != cc.RunSucceeded {
		fmt.Fprintf(&b, "\n\n> %s", truncateRunes(run.Error, 300))
	}
	fmt.Fprintf(&b, "\n\n[查看运行详情](%s)", link)
	return b.String()
}
