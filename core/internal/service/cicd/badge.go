package service

import (
	"context"
	"fmt"
	"html"
	"strings"
	"unicode/utf8"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// BadgeService 流水线状态徽章（GET /api/v1/cicd/pipeline/{id}/badge.svg?t=<令牌>[&branch=<分支>]）：匿名只读，
// 由 server 层原生路由挂载；令牌校验在用例层。输出 shields 风格的扁平 SVG。
type BadgeService struct {
	uc *biz.PipelineUsecase
}

// NewBadgeService new a BadgeService.
func NewBadgeService(uc *biz.PipelineUsecase) *BadgeService { return &BadgeService{uc: uc} }

// badgeStyle 状态 → 文案与颜色（shields 的配色）。
var badgeStyle = map[int32]struct{ text, color string }{
	cc.RunPending:   {"pending", "#007ec6"},
	cc.RunQueued:    {"queued", "#007ec6"},
	cc.RunRunning:   {"running", "#007ec6"},
	cc.RunSucceeded: {"passing", "#4c1"},
	cc.RunFailed:    {"failing", "#e05d44"},
	cc.RunCancelled: {"cancelled", "#9f9f9f"},
	cc.RunUnknown:   {"unknown", "#fe7d37"},
}

// Render 校验令牌并渲染徽章。流水线不存在 / 令牌不符返回 ErrPipelineNotFound（调用方按 404 处理）。
func (s *BadgeService) Render(ctx context.Context, id, token, branch string) ([]byte, error) {
	name, status, found, err := s.uc.Badge(ctx, id, token, branch)
	if err != nil {
		return nil, err
	}
	st := struct{ text, color string }{"no runs", "#9f9f9f"}
	if found {
		if v, ok := badgeStyle[status]; ok {
			st = v
		}
	}
	label := badgeLabel(name)
	return renderBadge(label, st.text, st.color), nil
}

// badgeLabel 左侧文字：流水线名，截到 32 个字符。
func badgeLabel(name string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		return "pipeline"
	}
	if r := []rune(name); len(r) > 32 {
		return string(r[:32]) + "…"
	}
	return name
}

// textWidth 粗略估算 Verdana 11px 下的文字宽度：ASCII 按 6.5px，其它（中文等）按 11px。
func textWidth(s string) int {
	w := 0.0
	for _, r := range s {
		if r < utf8.RuneSelf {
			w += 6.5
		} else {
			w += 11
		}
	}
	return int(w + 0.5)
}

// renderBadge 两段式扁平徽章：左灰底标签、右状态色，文字带阴影；无外部引用、无脚本。
func renderBadge(label, status, color string) []byte {
	const pad = 10
	lw := textWidth(label) + pad
	rw := textWidth(status) + pad
	total := lw + rw
	l, st := html.EscapeString(label), html.EscapeString(status)
	return []byte(fmt.Sprintf(`<svg xmlns="http://www.w3.org/2000/svg" width="%d" height="20" role="img" aria-label="%s: %s">
<title>%s: %s</title>
<linearGradient id="s" x2="0" y2="100%%"><stop offset="0" stop-color="#bbb" stop-opacity=".1"/><stop offset="1" stop-opacity=".1"/></linearGradient>
<clipPath id="r"><rect width="%d" height="20" rx="3" fill="#fff"/></clipPath>
<g clip-path="url(#r)"><rect width="%d" height="20" fill="#555"/><rect x="%d" width="%d" height="20" fill="%s"/><rect width="%d" height="20" fill="url(#s)"/></g>
<g fill="#fff" text-anchor="middle" font-family="Verdana,Geneva,DejaVu Sans,sans-serif" text-rendering="geometricPrecision" font-size="110">
<text aria-hidden="true" x="%d" y="150" fill="#010101" fill-opacity=".3" transform="scale(.1)" textLength="%d">%s</text>
<text x="%d" y="140" transform="scale(.1)" textLength="%d">%s</text>
<text aria-hidden="true" x="%d" y="150" fill="#010101" fill-opacity=".3" transform="scale(.1)" textLength="%d">%s</text>
<text x="%d" y="140" transform="scale(.1)" textLength="%d">%s</text>
</g>
</svg>
`, total, l, st, l, st, total, lw, lw, rw, color, total,
		lw*5, (lw-pad)*10, l, lw*5, (lw-pad)*10, l,
		(lw+rw/2)*10, (rw-pad)*10, st, (lw+rw/2)*10, (rw-pad)*10, st))
}
