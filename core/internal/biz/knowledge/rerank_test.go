package biz

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// rankedChunkRepo 全文召回按固定顺序返回几篇文档（融合排序即这个顺序）。
type rankedChunkRepo struct {
	fakeChunkRepo
	hits []*ChunkHit
}

func (r *rankedChunkRepo) FullText(context.Context, string, bool, []string, []string, int) ([]*ChunkHit, error) {
	return r.hits, nil
}

type rerankStub struct {
	scores []float64
	err    error
	query  string
	docs   []string
}

func (r *rerankStub) Enabled() bool { return true }

func (r *rerankStub) Rerank(_ context.Context, query string, docs []string) ([]float64, error) {
	r.query, r.docs = query, docs
	return r.scores, r.err
}

func rerankSearch(t *testing.T, hits []*ChunkHit, reranker Reranker) []string {
	t.Helper()
	spaces, _ := newSpaceUsecaseForTest()
	uc := NewSearchUsecase(SearchDeps{
		Spaces: spaces, Chunks: &rankedChunkRepo{hits: hits}, Logs: &memSearchLogs{}, Embedder: fakeEmbedder{fail: errors.New("no vectors")},
		Guard: NewEmbedGuard(), Reranker: reranker, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	res, err := uc.Search(context.Background(), tOwner, SearchSourceWeb, SearchInput{Query: "磁盘 告警"})
	if err != nil {
		t.Fatal(err)
	}
	out := make([]string, 0, len(res.Hits))
	for _, h := range res.Hits {
		out = append(out, h.DocumentID)
	}
	return out
}

// 重排：融合排序靠前的候选按重排得分重新排序（标题 + 正文送去重排）；超期未复审的折扣在重排后仍生效；
// 重排失败 / 得分数量对不上时保持融合排序；没有配置重排时行为不变。
func TestSearch_Rerank(t *testing.T) {
	t.Parallel()
	overdue := time.Now().Add(-time.Hour)
	hits := func() []*ChunkHit {
		return []*ChunkHit{
			{ChunkID: "c1", DocumentID: "d1", Title: "发布规范", SpaceID: tPub, Content: "发布流程"},
			{ChunkID: "c2", DocumentID: "d2", Title: "磁盘告警处置手册", SpaceID: tPub, Content: "du 找大目录"},
			{ChunkID: "c3", DocumentID: "d3", Title: "磁盘扩容（旧）", SpaceID: tPub, Content: "扩容步骤", ReviewAt: &overdue},
		}
	}
	join := func(ids []string) string { return strings.Join(ids, ",") }
	if got := join(rerankSearch(t, hits(), nil)); got != "d1,d2,d3" {
		t.Fatalf("without a reranker the fused order stands, got %s", got)
	}
	stub := &rerankStub{scores: []float64{0.1, 0.9, 0.5}}
	if got := join(rerankSearch(t, hits(), stub)); got != "d2,d3,d1" {
		t.Fatalf("reranked order = %s", got)
	}
	if stub.query != "磁盘 告警" || len(stub.docs) != 3 || !strings.HasPrefix(stub.docs[1], "磁盘告警处置手册\n") {
		t.Fatalf("rerank input = %q %v", stub.query, stub.docs)
	}
	// 超期文档的重排得分打折：原本略高于 d2，折后排到它后面。
	if got := join(rerankSearch(t, hits(), &rerankStub{scores: []float64{0.1, 0.8, 0.9}})); got != "d2,d3,d1" {
		t.Fatalf("overdue penalty must apply after reranking, got %s", got)
	}
	if got := join(rerankSearch(t, hits(), &rerankStub{err: errors.New("timeout")})); got != "d1,d2,d3" {
		t.Fatalf("a failing reranker must keep the fused order, got %s", got)
	}
	if got := join(rerankSearch(t, hits(), &rerankStub{scores: []float64{0.9}})); got != "d1,d2,d3" {
		t.Fatalf("mismatched scores must keep the fused order, got %s", got)
	}
}
