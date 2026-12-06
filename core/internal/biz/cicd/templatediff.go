package biz

import "strings"

// 模板版本状态机的动作。
const (
	templateActionPublish  = "publish"
	templateActionWithdraw = "withdraw"
)

// templateTransition 模板版本状态机（纯函数）：
//   - publish：draft / canary → canary（指定灰度项目）或 released（全量）；released 不能再 publish；withdrawn 终态。
//   - withdraw：canary / released → withdrawn；draft 不能撤回（直接丢弃草稿即可）；withdrawn 终态。
func templateTransition(cur, action string, canary bool) (string, error) {
	switch action {
	case templateActionPublish:
		switch cur {
		case TemplateDraft, TemplateCanary:
			if canary {
				return TemplateCanary, nil
			}
			return TemplateReleased, nil
		case TemplateReleased:
			if canary {
				return "", detail(ErrTemplateState, "a released version cannot go back to canary; derive a new version")
			}
			return "", detail(ErrTemplateState, "the version is already released")
		}
	case templateActionWithdraw:
		switch cur {
		case TemplateCanary, TemplateReleased:
			return TemplateWithdrawn, nil
		case TemplateDraft:
			return "", detail(ErrTemplateState, "a draft cannot be withdrawn")
		}
	}
	return "", detail(ErrTemplateState, "cannot %s a %s version", action, cur)
}

// DiffLine 一行差异：Op 为 " "（相同）/ "+"（新增）/ "-"（删除）/ "!"（截断说明）。
type DiffLine struct {
	Op   string
	Text string
}

// maxDiffLines 每侧参与比较的行数上限：LCS 表是 (n+1)·(m+1) 个 int32，2000 行时约 16 MB；超出的部分不比较，
// 直接截断并在末尾追加一行 diffTruncatedMarker 说明（模板 YAML 正常远小于此）。
const maxDiffLines = 2000

// diffTruncatedMarker 截断说明行（Op 为 "!"）。
const diffTruncatedMarker = "… diff truncated: only the first 2000 lines of each side are compared"

// DiffLines 两段文本的行级差异（LCS），返回差异行与新增 / 删除行数。任一侧超过 maxDiffLines 行时只比较前 maxDiffLines 行，
// 末尾追加截断说明行（不计入新增 / 删除）。
func DiffLines(before, after string) (lines []DiffLine, added, removed int) {
	a := splitLines(before)
	b := splitLines(after)
	truncated := false
	if len(a) > maxDiffLines {
		a, truncated = a[:maxDiffLines], true
	}
	if len(b) > maxDiffLines {
		b, truncated = b[:maxDiffLines], true
	}
	if truncated {
		defer func() { lines = append(lines, DiffLine{Op: "!", Text: diffTruncatedMarker}) }()
	}
	// dp[i][j] = a[i:] 与 b[j:] 的最长公共子序列长度。
	dp := make([][]int32, len(a)+1)
	for i := range dp {
		dp[i] = make([]int32, len(b)+1)
	}
	for i := len(a) - 1; i >= 0; i-- {
		for j := len(b) - 1; j >= 0; j-- {
			if a[i] == b[j] {
				dp[i][j] = dp[i+1][j+1] + 1
			} else {
				dp[i][j] = max(dp[i+1][j], dp[i][j+1])
			}
		}
	}
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] == b[j]:
			lines = append(lines, DiffLine{Op: " ", Text: a[i]})
			i++
			j++
		case dp[i+1][j] >= dp[i][j+1]:
			lines = append(lines, DiffLine{Op: "-", Text: a[i]})
			removed++
			i++
		default:
			lines = append(lines, DiffLine{Op: "+", Text: b[j]})
			added++
			j++
		}
	}
	for ; i < len(a); i++ {
		lines = append(lines, DiffLine{Op: "-", Text: a[i]})
		removed++
	}
	for ; j < len(b); j++ {
		lines = append(lines, DiffLine{Op: "+", Text: b[j]})
		added++
	}
	return lines, added, removed
}

// splitLines 按行切分（统一换行符；末尾空行不算一行）。
func splitLines(s string) []string {
	s = strings.ReplaceAll(s, "\r\n", "\n")
	s = strings.TrimSuffix(s, "\n")
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}
