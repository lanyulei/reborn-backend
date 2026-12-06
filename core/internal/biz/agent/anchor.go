package biz

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/deps"
	"github.com/lanyulei/reborn/backend/kit/workq"
)

// 结论写回关联对象：围绕某个对象（故障）跑出来的结论，光躺在运行记录里没人看——开了「写回」的 Agent，运行成功后把结论
// 作为一条记录写到那个对象上（故障 → 时间线上的一条智能体结论），处置的人在自己的工作界面里就能看到，并能点回运行详情。
//
// 写回由 core 代做，不经模型：内容是固定格式（结论、核验结果、运行链接），写入身份是平台而不是机器账号，所以不需要给
// 机器账号授写权限，也不存在模型借机写别的东西。目标对象怎么写由各域在组合根实现 AnchorSink 并登记；新接一种对象
// （工单、告警）加一个实现即可。
const (
	// anchorPostBatch 一轮最多写回的运行数；anchorPostWindow 只写回这段时间内结束的运行（循环停了很久之后不补写）。
	anchorPostBatch  = 50
	anchorPostWindow = 24 * time.Hour
	// anchorResultRunes 写回内容里结论的字符上限。
	anchorResultRunes = 3000
)

// ErrAnchorGone 关联对象已经不存在或不再接受写入（已合并、已删除）：不重试。
var ErrAnchorGone = errors.New("agent: anchor object is gone")

// AnchorNote 要写回的一条记录。
type AnchorNote struct {
	RunID      string
	AgentTitle string
	// Text 结论正文（已截断）；VerifyText 核验结果的说明（可空）；URL 运行详情地址。
	Text       string
	VerifyText string
	URL        string
}

// AnchorSink 一种对象的写回实现（组合根按业务域实现）。对象不存在 / 不再接受写入返回 ErrAnchorGone。
type AnchorSink interface {
	Post(ctx context.Context, anchorID string, note AnchorNote) error
}

// AnchorSinks 对象类型 → 写回实现。缺某个键 = 该类型不写回。
type AnchorSinks map[string]AnchorSink

// AnchorPostQueue 待写回的运行（data 层实现）。
type AnchorPostQueue interface {
	// ClaimAnchorPosts 领取至多 limit 条「成功结束、有锚点、所属 Agent 开了写回、还没写回」的运行，并标记为已写回
	// （先标记后写：写回失败宁可漏一条，也不能在对象上重复刷同一条结论）。
	ClaimAnchorPosts(ctx context.Context, window time.Duration, limit int) ([]*Run, error)
}

// AnchorPostDeps AnchorPoster 的依赖。
type AnchorPostDeps struct {
	Queue AnchorPostQueue
	Defs  DefinitionReader
	Sinks AnchorSinks
	Site  SiteURL
	Log   *slog.Logger
}

// AnchorPoster 结论写回用例。
type AnchorPoster struct {
	d *AnchorPostDeps
}

// NewAnchorPoster new an AnchorPoster.
func NewAnchorPoster(d *AnchorPostDeps) (*AnchorPoster, error) {
	if err := deps.Require("agent anchor poster", map[string]any{"Queue": d.Queue, "Defs": d.Defs}); err != nil {
		return nil, err
	}
	if d.Log == nil {
		d.Log = slog.Default()
	}
	return &AnchorPoster{d: d}, nil
}

// Run 后台循环：把成功运行的结论写回关联对象。返回写回的条数（领满时立刻再跑一轮）。单条失败只记日志，不影响别的。
func (uc *AnchorPoster) Run(ctx context.Context) (int, error) {
	runs, err := uc.d.Queue.ClaimAnchorPosts(ctx, anchorPostWindow, anchorPostBatch)
	if err != nil {
		return 0, err
	}
	posted := 0
	for _, run := range runs {
		sink := uc.d.Sinks[run.AnchorType]
		if sink == nil || strings.TrimSpace(run.Result) == "" {
			continue
		}
		title := run.AgentName
		if def, err := uc.d.Defs.Get(ctx, run.AgentID); err == nil {
			title = def.Title
		}
		note := AnchorNote{
			RunID: run.ID, AgentTitle: title, Text: clipRunes(run.Result, anchorResultRunes), VerifyText: verifyText(run), URL: uc.d.Site.RunURL(run.ID),
		}
		switch err := sink.Post(ctx, run.AnchorID, note); {
		case err == nil:
			posted++
		case errors.Is(err, ErrAnchorGone):
		case ctx.Err() != nil:
			return posted, ctx.Err()
		default:
			uc.d.Log.WarnContext(ctx, "agent: post result to anchor failed", "run_id", run.ID, "anchor", run.AnchorType+":"+run.AnchorID,
				"error", workq.Truncate(err.Error(), 300))
		}
	}
	if len(runs) < anchorPostBatch {
		return 0, nil
	}
	return posted, nil
}
