package data

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/knowledge"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
)

func helpConf(base string) *conf.Knowledge {
	return &conf.Knowledge{HelpSync: &conf.Knowledge_HelpSync{BaseUrl: base}}
}

func digest(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// 清单与原文按约定的路径取；原文核对摘要——对不上（单页应用把不存在的路径回落成首页）、超长、非 200 都不当作内容。
func TestHelpClient(t *testing.T) {
	t.Parallel()
	const body = "# 标题\n\n正文"
	mux := http.NewServeMux()
	mux.HandleFunc("/ui/help-kb/manifest.json", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"version":1,"docs":[{"locale":"en-US","slug":"guide/a","title":"标题","sourceLocale":"zh-CN","sha256":"` + digest(body) + `"}]}`))
	})
	mux.HandleFunc("/ui/help-kb/zh-CN/guide/a.md", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(body)) })
	mux.HandleFunc("/ui/help-kb/zh-CN/guide/big.md", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat("x", biz.MaxContentBytes+1)))
	})
	mux.HandleFunc("/ui/help-kb/zh-CN/guide/moved.md", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/ui/help-kb/zh-CN/guide/a.md", http.StatusFound)
	})
	// 其余路径一律回首页（单页应用的回落）。
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("<!doctype html>")) })
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	c, err := NewHelpSource(helpConf(srv.URL + "/ui"))
	if err != nil || !c.Enabled() {
		t.Fatalf("NewHelpSource() = enabled %v, %v", c.Enabled(), err)
	}
	ctx := context.Background()
	entries, err := c.Manifest(ctx)
	if err != nil || len(entries) != 1 || entries[0].Locale != "en-US" || entries[0].SourceLocale != "zh-CN" || entries[0].Slug != "guide/a" {
		t.Fatalf("Manifest() = %+v, %v", entries, err)
	}
	if got, err := c.Content(ctx, entries[0]); err != nil || got != body {
		t.Fatalf("Content() = %q, %v", got, err)
	}
	missing := biz.HelpEntry{SourceLocale: "zh-CN", Slug: "guide/missing", SHA256: digest(body)}
	if _, err := c.Content(ctx, missing); !errors.Is(err, biz.ErrHelpContentMismatch) {
		t.Errorf("missing document (index.html fallback): error = %v, want ErrHelpContentMismatch", err)
	}
	big := biz.HelpEntry{SourceLocale: "zh-CN", Slug: "guide/big", SHA256: digest(body)}
	if _, err := c.Content(ctx, big); !errors.Is(err, biz.ErrContentTooLarge) {
		t.Errorf("oversized document: error = %v, want ErrContentTooLarge", err)
	}
	moved := biz.HelpEntry{SourceLocale: "zh-CN", Slug: "guide/moved", SHA256: digest(body)}
	if _, err := c.Content(ctx, moved); err == nil {
		t.Error("a redirect must not be followed")
	}
}

// 没配地址即停用；写了但不合法在构造时报错。
func TestNewHelpSource(t *testing.T) {
	t.Parallel()
	if c, err := NewHelpSource(nil); err != nil || c.Enabled() {
		t.Fatalf("nil config: enabled %v, %v", c.Enabled(), err)
	}
	for _, base := range []string{"frontend:8080", "ftp://frontend", "http://user:pw@frontend", "http://frontend?x=1", "http://"} {
		if _, err := NewHelpSource(helpConf(base)); err == nil {
			t.Errorf("base_url %q must be rejected", base)
		}
	}
}
