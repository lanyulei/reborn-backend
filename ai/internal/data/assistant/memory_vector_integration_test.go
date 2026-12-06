//go:build integration

package data

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
)

// axisEmbedder 测试桩：按关键词把文本投到固定的坐标轴上（同一主题的文本方向相近），不依赖外部向量化服务。
type axisEmbedder struct {
	fail bool
}

func (axisEmbedder) Enabled() bool { return true }

func (e axisEmbedder) Embed(_ context.Context, texts []string) ([][]float32, error) {
	if e.fail {
		return nil, errors.New("embedding service down")
	}
	axes := []string{"数据库", "网络", "发布"}
	out := make([][]float32, 0, len(texts))
	for _, text := range texts {
		vec := make([]float32, EmbeddingDimensions)
		for i, word := range axes {
			if strings.Contains(text, word) {
				vec[i] = 1
			}
		}
		// 每段文本带一点自己的分量：主题相同但措辞不同的两段不至于完全重合。
		vec[10+len([]rune(text))%100] = 0.2
		out = append(out, vec)
	}
	return out, nil
}

// 记忆语义召回（需要 pgvector：库里没有向量列时跳过）：按与问题的余弦距离排序而不是按时间；没有向量的旧记忆排最后；
// 同一件事换个说法不重复写、只记命中；向量化服务出错时退回按时间召回。
func TestIntegration_MemoryStore_Semantic(t *testing.T) {
	d := newIntegrationData(t)
	ctx := context.Background()
	log := slog.New(slog.DiscardHandler)
	if !NewMemoryStore(d, nil, log).vector {
		t.Skip("agent_memory.embedding absent (pgvector not installed), skipping semantic recall test")
	}
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE agent_memory"); err != nil {
		t.Fatal(err)
	}
	const user = "018f3e1a-0000-7000-8000-00000000c101"
	scope := []biz.MemoryScope{{Scope: biz.MemoryScopeUser, Key: user}}
	entry := func(id, content string) biz.MemoryEntry {
		return biz.MemoryEntry{ID: "018f3e1a-0000-7000-8000-00000000f1" + id, Scope: biz.MemoryScopeUser, Key: user, Content: content, Status: biz.MemoryActive, SourceUserID: user}
	}
	// 一条没有向量的旧记忆（装上 pgvector 之前写入的）：最早写入。
	if err := (&memoryStore{data: d, vector: true, log: log}).Save(ctx, entry("00", "没有向量的旧记忆")); err != nil {
		t.Fatal(err)
	}
	store := &memoryStore{data: d, embedder: axisEmbedder{}, vector: true, log: log}
	for _, e := range []biz.MemoryEntry{
		entry("01", "数据库主从切换要先确认复制延迟"),
		entry("02", "网络割接窗口固定在周四凌晨"),
		entry("03", "发布前必须过预发环境的冒烟检查"),
	} {
		if err := store.Save(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	contents := func(items []biz.MemoryItem) []string {
		out := make([]string, 0, len(items))
		for _, it := range items {
			out = append(out, it.Content)
		}
		return out
	}

	// 最早写入的「数据库」记忆在问数据库时排第一（按时间它会排在倒数第二）；没有向量的排最后。
	items, err := store.Recall(ctx, scope, "数据库怎么做切换", 10)
	if err != nil {
		t.Fatal(err)
	}
	got := contents(items)
	if len(got) != 4 || !strings.Contains(got[0], "数据库") || got[3] != "没有向量的旧记忆" {
		t.Fatalf("semantic Recall = %v", got)
	}
	if items, err = store.Recall(ctx, scope, "网络", 1); err != nil || len(items) != 1 || !strings.Contains(items[0].Content, "网络") {
		t.Fatalf("limited semantic Recall = %v, %v", contents(items), err)
	}

	// 没有问题文本：按时间倒序。
	if items, err = store.Recall(ctx, scope, "", 10); err != nil || len(items) != 4 || !strings.Contains(items[0].Content, "发布") {
		t.Fatalf("recency Recall = %v, %v", contents(items), err)
	}

	// 语义查重：同长度、同主题的另一种说法 → 向量重合，不新增行，原记忆命中数 +1。
	var hitsBefore, hitsAfter, total int
	const first = "018f3e1a-0000-7000-8000-00000000f101"
	if err := d.Pool.QueryRow(ctx, "SELECT hit_count FROM agent_memory WHERE id = $1::uuid", first).Scan(&hitsBefore); err != nil {
		t.Fatal(err)
	}
	if err := store.Save(ctx, entry("04", "数据库主备切换要先核对复制延迟")); err != nil {
		t.Fatal(err)
	}
	if err := d.Pool.QueryRow(ctx, "SELECT hit_count FROM agent_memory WHERE id = $1::uuid", first).Scan(&hitsAfter); err != nil {
		t.Fatal(err)
	}
	if err := d.Pool.QueryRow(ctx, "SELECT count(*) FROM agent_memory WHERE scope_key = $1", user).Scan(&total); err != nil {
		t.Fatal(err)
	}
	if total != 4 || hitsAfter != hitsBefore+1 {
		t.Fatalf("semantic dedup: rows=%d (want 4), hits %d → %d (want +1)", total, hitsBefore, hitsAfter)
	}
	// 另一个作用域下同样的内容不算重复。
	other := entry("05", "数据库主备切换要先核对复制延迟")
	other.Key = "018f3e1a-0000-7000-8000-00000000c102"
	if err := store.Save(ctx, other); err != nil {
		t.Fatal(err)
	}
	if err := d.Pool.QueryRow(ctx, "SELECT count(*) FROM agent_memory").Scan(&total); err != nil || total != 5 {
		t.Fatalf("other scope must insert: rows=%d, %v", total, err)
	}

	// 向量化服务出错：召回退回按时间，写入照常（不带向量）。
	down := &memoryStore{data: d, embedder: axisEmbedder{fail: true}, vector: true, log: log}
	if items, err = down.Recall(ctx, scope, "数据库", 10); err != nil || len(items) != 4 || !strings.Contains(items[0].Content, "发布") {
		t.Fatalf("Recall with embedder down = %v, %v", contents(items), err)
	}
	if err := down.Save(ctx, entry("06", "值班交接在每天上午十点")); err != nil {
		t.Fatal(err)
	}
	var withVector bool
	if err := d.Pool.QueryRow(ctx, "SELECT embedding IS NOT NULL FROM agent_memory WHERE content = '值班交接在每天上午十点'").Scan(&withVector); err != nil || withVector {
		t.Fatalf("Save with embedder down must store no vector: %v, %v", withVector, err)
	}
}
