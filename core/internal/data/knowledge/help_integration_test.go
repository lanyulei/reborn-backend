//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/knowledge"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/zhtext"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// publish 把文档置为已发布并落分块（不经用例层，只为给召回准备数据）。
func (r *itRepos) publish(t *testing.T, space *biz.Space, doc *biz.Document) {
	t.Helper()
	ctx := context.Background()
	chunks := biz.Split(doc.Title, doc.Content)
	for _, c := range chunks {
		c.ID, c.DocumentID, c.SpaceID, c.Version = mustID(t), doc.ID, space.ID, 1
	}
	now := time.Now()
	err := r.txm.WithinTx(ctx, func(tx txrun.Tx) error {
		doc.Status, doc.Version, doc.PublishTime = biz.DocStatusPublished, 1, &now
		if err := r.docs.Update(txrun.NewContext(ctx, tx), doc, 0); err != nil {
			return err
		}
		return r.chunks.ReplaceTx(ctx, tx, doc.ID, chunks)
	})
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
}

func (r *itRepos) helpSpace(t *testing.T, locale string) *biz.Space {
	t.Helper()
	now := time.Now()
	s, err := r.spaces.EnsureHelp(context.Background(), &biz.Space{
		ID: mustID(t), Code: "help." + locale, Name: "帮助 " + locale, Type: "general", Visibility: biz.VisibilityPublic, OwnerID: biz.SystemActor,
		EmbeddingEnabled: true, HelpLocale: locale, CreateUser: biz.SystemActor, CreateTime: now, UpdateTime: now,
	})
	if err != nil {
		t.Fatalf("ensure help space %s: %v", locale, err)
	}
	return s
}

// 托管空间每种语言只建出一个；召回按语言只留一种帮助文档（或都不要），普通空间不受影响；概览的计数与列表不含帮助文档。
func TestHelpSpaces(t *testing.T) {
	r := newIT(t)
	ctx := context.Background()
	normal := r.newSpace(t, "ops", biz.VisibilityPublic)
	zh, en := r.helpSpace(t, "zh-CN"), r.helpSpace(t, "en-US")
	if again := r.helpSpace(t, "zh-CN"); again.ID != zh.ID {
		t.Fatalf("ensure help space twice = %s, want the same row %s", again.ID, zh.ID)
	}
	locales, err := r.spaces.HelpLocales(ctx)
	if err != nil || len(locales) != 2 || locales[zh.ID] != "zh-CN" || locales[en.ID] != "en-US" {
		t.Fatalf("help locales = %v, %v", locales, err)
	}
	// 列表里托管空间排在普通空间之后。
	if all, err := r.spaces.List(ctx, "", ""); err != nil || len(all) != 3 || all[0].ID != normal.ID || all[1].HelpLocale == "" {
		t.Fatalf("list = %+v, %v", all, err)
	}

	const body = "# 标题\n\n## 小节 {#part}\n\n流水线回滚步骤说明。\n"
	docs := map[string]*biz.Document{}
	for key, space := range map[string]*biz.Space{"normal": normal, "zh": zh, "en": en} {
		d := r.newDoc(t, space, "pipeline", "流水线回滚 "+key, body)
		if space.HelpLocale != "" {
			if _, err := r.data.Pool.Exec(ctx, `UPDATE knowledge_document SET source=$2, source_ref='guide/pipeline' WHERE id=$1`, d.ID, biz.SourceHelp); err != nil {
				t.Fatal(err)
			}
		}
		r.publish(t, space, d)
		docs[key] = d
	}
	if err := r.docs.SetSourceHash(ctx, docs["zh"].ID, "abc"); err != nil {
		t.Fatalf("set source hash: %v", err)
	}
	refs, err := r.docs.HelpRefs(ctx, zh.ID)
	if err != nil || len(refs) != 1 || refs[0].SourceRef != "guide/pipeline" || refs[0].SourceHash != "abc" || refs[0].Status != biz.DocStatusPublished {
		t.Fatalf("help refs = %+v, %v", refs, err)
	}
	if refs, err = r.docs.HelpRefs(ctx, normal.ID); err != nil || len(refs) != 0 {
		t.Fatalf("help refs of a normal space = %+v, %v", refs, err)
	}

	tsq := zhtext.Query("流水线回滚")
	for name, tc := range map[string]struct {
		locale string
		want   []string
	}{
		"zh-CN":   {"zh-CN", []string{"normal", "zh"}},
		"en-US":   {"en-US", []string{"normal", "en"}},
		"none":    {"", []string{"normal"}},
		"unknown": {"fr-FR", []string{"normal"}},
	} {
		scope := biz.SearchScope{Unrestricted: true, HelpLocale: tc.locale}
		hits, err := r.chunks.FullText(ctx, tsq, scope, 10)
		if err != nil {
			t.Fatalf("%s: fulltext: %v", name, err)
		}
		got := map[string]bool{}
		for _, h := range hits {
			got[h.DocumentID] = true
			if h.DocumentID == docs["zh"].ID && (h.Source != biz.SourceHelp || h.SourceRef != "guide/pipeline") {
				t.Errorf("%s: help hit source = %q %q", name, h.Source, h.SourceRef)
			}
		}
		titles, err := r.chunks.Titles(ctx, "流水线回滚", scope, 10)
		if err != nil {
			t.Fatalf("%s: titles: %v", name, err)
		}
		if len(got) != len(tc.want) || len(titles) != len(tc.want) {
			t.Errorf("%s: %d fulltext documents and %d title hits, want %d each", name, len(got), len(titles), len(tc.want))
		}
		for _, key := range tc.want {
			if !got[docs[key].ID] {
				t.Errorf("%s: document %s missing from fulltext hits", name, key)
			}
		}
		if _, err := r.chunks.Vector(ctx, make([]float32, biz.EmbeddingDimensions), "m", scope, 5); err != nil {
			t.Errorf("%s: vector: %v", name, err)
		}
	}

	if n, err := r.docs.CountVisible(ctx, true, nil); err != nil || n != 1 {
		t.Fatalf("visible count = %d, %v; help documents must not be counted", n, err)
	}
	published := biz.DocStatusPublished
	items, total, err := r.docs.List(ctx, biz.DocumentFilter{Unrestricted: true, Status: &published, ExcludeHelp: true}, 1, 10)
	if err != nil || total != 1 || len(items) != 1 || items[0].ID != docs["normal"].ID {
		t.Fatalf("list without help = %d items, total %d, %v", len(items), total, err)
	}
}
