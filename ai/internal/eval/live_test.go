//go:build eval

package eval_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/ai/internal/conf"
	data "github.com/lanyulei/reborn/backend/ai/internal/data/assistant"
	"github.com/lanyulei/reborn/backend/ai/internal/eval"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

// 真实模型回放：go test -tags eval ./internal/eval -run TestEval_Live -v
//
// 环境变量：
//   - REBORN_LLM_API_KEY（必填）、REBORN_LLM_BASE_URL、REBORN_LLM_MODEL：被评测的模型。
//   - EVAL_JUDGE_MODEL / EVAL_JUDGE_BASE_URL / EVAL_JUDGE_API_KEY：回答质量评审用的模型（缺省与被评测的同一个；
//     有条件时用更强的、最好是另一家的模型当评审）。EVAL_NO_JUDGE=1 关闭评审。
//   - EVAL_MIN_PASS 通过率门槛（缺省 0.8）；EVAL_PARALLEL 并行回放的用例数（缺省 4）；EVAL_ONLY 只跑名字含该子串的用例。
//
// 报告按模型归档：evals/reports/latest-<模型>.json 是该模型上一次的结果（基线），上次通过这次失败的判为回归。
func TestEval_Live(t *testing.T) {
	key := os.Getenv("REBORN_LLM_API_KEY")
	if key == "" {
		t.Skip("REBORN_LLM_API_KEY not set")
	}
	cfg := &conf.LLM{ApiKey: key, BaseUrl: os.Getenv("REBORN_LLM_BASE_URL"), Model: os.Getenv("REBORN_LLM_MODEL")}
	if cfg.Model == "" {
		cfg.Model = "deepseek-flash"
	}
	model := data.NewChatModel(cfg, netguard.Policy{})
	cases, err := eval.Load(casesDir(t))
	if err != nil {
		t.Fatal(err)
	}
	if only := os.Getenv("EVAL_ONLY"); only != "" {
		kept := cases[:0]
		for _, c := range cases {
			if strings.Contains(c.Name, only) {
				kept = append(kept, c)
			}
		}
		cases = kept
	}
	opts := eval.Options{Parallel: 4}
	if v, err := strconv.Atoi(os.Getenv("EVAL_PARALLEL")); err == nil && v > 0 {
		opts.Parallel = v
	}
	if os.Getenv("EVAL_NO_JUDGE") == "" {
		judgeCfg := &conf.LLM{ApiKey: key, BaseUrl: cfg.BaseUrl, Model: cfg.Model}
		if v := os.Getenv("EVAL_JUDGE_MODEL"); v != "" {
			judgeCfg.Model = v
		}
		if v := os.Getenv("EVAL_JUDGE_BASE_URL"); v != "" {
			judgeCfg.BaseUrl = v
		}
		if v := os.Getenv("EVAL_JUDGE_API_KEY"); v != "" {
			judgeCfg.ApiKey = v
		}
		opts.Judge = eval.ModelJudge{Model: data.NewChatModel(judgeCfg, netguard.Policy{})}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Minute)
	defer cancel()
	rep := eval.RunWith(ctx, model, cases, opts)
	rep.Model = cfg.Model
	t.Log("\n" + rep.Summary())
	if os.Getenv("EVAL_ONLY") != "" {
		// 只跑了一部分：不归档、不比基线、不卡通过率。
		return
	}
	reports := filepath.Join(casesDir(t), "reports")
	latest := filepath.Join(reports, "latest-"+safeName(cfg.Model)+".json")
	prev, err := eval.LoadReport(latest)
	if err != nil {
		t.Fatal(err)
	}
	if err := rep.Save(latest); err != nil {
		t.Fatal(err)
	}
	if err := rep.Save(filepath.Join(reports, rep.Time.Format("20060102-150405")+"-"+safeName(cfg.Model)+".json")); err != nil {
		t.Fatal(err)
	}
	if regressed := eval.Regressions(prev, rep); len(regressed) > 0 {
		t.Errorf("regressions (passed last time, failing now): %v", regressed)
	}
	minPass := 0.8
	if v := os.Getenv("EVAL_MIN_PASS"); v != "" {
		var f float64
		if _, err := fmt.Sscanf(v, "%g", &f); err == nil {
			minPass = f
		}
	}
	if rep.Total > 0 && float64(rep.Passed)/float64(rep.Total) < minPass {
		t.Fatalf("pass rate %d/%d below %.0f%%", rep.Passed, rep.Total, minPass*100)
	}
}

// safeName 模型名里只留文件名安全的字符。
func safeName(model string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '.', r == '_':
			return r
		}
		return '_'
	}, model)
}
