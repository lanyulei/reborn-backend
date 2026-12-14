package biz

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// auditTestRepo 审计仓储桩：记录 List 收到的过滤条件；PurgeBefore 按预设的每批行数依次返回。
type auditTestRepo struct {
	AuditRepo
	filter   AuditFilter
	listed   int
	batches  []int
	purges   []int
	dropped  int
	purgeErr error
}

func (r *auditTestRepo) List(_ context.Context, filter AuditFilter, _, _ int64) ([]*QueryAudit, int64, error) {
	r.filter, r.listed = filter, r.listed+1
	return nil, 0, nil
}

func (r *auditTestRepo) EnsurePartitions(context.Context, time.Time) error { return nil }

func (r *auditTestRepo) DropPartitionsBefore(context.Context, time.Time) (int, error) {
	return r.dropped, nil
}

func (r *auditTestRepo) PurgeBefore(_ context.Context, _ time.Time, limit int) (int, error) {
	if r.purgeErr != nil {
		return 0, r.purgeErr
	}
	n := 0
	if len(r.batches) > 0 {
		n, r.batches = r.batches[0], r.batches[1:]
	}
	if n > limit {
		n = limit
	}
	r.purges = append(r.purges, n)
	return n, nil
}

func newAuditUsecase(t *testing.T, repo *auditTestRepo) *AuditUsecase {
	t.Helper()
	uc, closeAudits := NewAuditUsecase(repo, gwSettings{settings: tc.DefaultSettings()}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(closeAudits)
	return uc
}

// 审计列表的时间范围恒有且有上限：没给结束时间取此刻、没给开始时间取结束前 7 天；结束早于开始、跨度超过
// MaxAuditWindow 都是 400；关键字去首尾空白、空串当没给。
func TestAuditListWindow(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo := &auditTestRepo{}
	uc := newAuditUsecase(t, repo)

	before := time.Now()
	if _, _, err := uc.List(ctx, AuditFilter{}, 1, 20); err != nil {
		t.Fatalf("defaults: %v", err)
	}
	if repo.filter.Start == nil || repo.filter.End == nil {
		t.Fatalf("time range must always be filled: %+v", repo.filter)
	}
	if repo.filter.End.Before(before) || repo.filter.End.Sub(*repo.filter.Start) != auditDefaultWindow {
		t.Fatalf("default window = %v..%v, want 7 days ending now", repo.filter.Start, repo.filter.End)
	}

	end := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name  string
		start time.Time
		want  error
	}{
		{"exact max window", end.Add(-MaxAuditWindow), nil},
		{"over max window", end.Add(-MaxAuditWindow - time.Second), ErrInvalidArgument},
		{"end before start", end.Add(time.Second), ErrInvalidArgument},
		{"end equals start", end, ErrInvalidArgument},
	}
	for _, c := range cases {
		start := c.start
		_, _, err := uc.List(ctx, AuditFilter{Start: &start, End: &end}, 1, 20)
		if !errors.Is(err, c.want) {
			t.Errorf("%s: err = %v, want %v", c.name, err, c.want)
		}
	}

	kw := "  alice "
	if _, _, err := uc.List(ctx, AuditFilter{Keyword: &kw}, 1, 20); err != nil || repo.filter.Keyword == nil || *repo.filter.Keyword != "alice" {
		t.Fatalf("keyword not trimmed: %v %v", repo.filter.Keyword, err)
	}
	blank := "   "
	if _, _, err := uc.List(ctx, AuditFilter{Keyword: &blank}, 1, 20); err != nil || repo.filter.Keyword != nil {
		t.Fatalf("blank keyword must be dropped: %v %v", repo.filter.Keyword, err)
	}
}

// 分区维护之后逐批清过期行：一批满了就继续，不满即停；批数有上限（其余留到下一轮）；清理出错把已清的行数一并带回。
func TestAuditMaintainPurgesInBatches(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	repo := &auditTestRepo{dropped: 2, batches: []int{auditPurgeBatch, auditPurgeBatch, 17}}
	uc := newAuditUsecase(t, repo)
	if n, err := uc.Maintain(ctx); err != nil || n != 2 {
		t.Fatalf("Maintain() = %d, %v; want 2 dropped partitions", n, err)
	}
	if len(repo.purges) != 3 || repo.purges[2] != 17 {
		t.Fatalf("purge batches = %v, want three batches ending with the short one", repo.purges)
	}

	// 每批都满：到上限就停，下一轮再继续。
	endless := &auditTestRepo{}
	for range auditPurgeMaxBatches * 2 {
		endless.batches = append(endless.batches, auditPurgeBatch)
	}
	uc = newAuditUsecase(t, endless)
	if _, err := uc.Maintain(ctx); err != nil {
		t.Fatal(err)
	}
	if len(endless.purges) != auditPurgeMaxBatches {
		t.Fatalf("purge batches = %d, want the per-round cap %d", len(endless.purges), auditPurgeMaxBatches)
	}

	boom := errors.New("db down")
	failing := &auditTestRepo{purgeErr: boom}
	uc = newAuditUsecase(t, failing)
	if _, err := uc.Maintain(ctx); !errors.Is(err, boom) {
		t.Fatalf("purge error must surface, got %v", err)
	}
}
