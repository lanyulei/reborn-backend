package service

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	v1 "github.com/lanyulei/reborn/backend/core/api/telemetry/v1"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"

	jwtx "github.com/go-kratos/kratos/contrib/middleware/jwt/v3"
	"github.com/golang-jwt/jwt/v5"
)

// 接口层把请求里的字段原样送到用例 / 仓储的把关：规则编辑的乐观锁版本号、审计的 op 筛选。

const (
	svcUser = "018f3e1a-7b1c-7cc1-9d2a-3f5e7a9b9001"
	svcRole = "018f3e1a-7b1c-7cc1-9d2a-3f5e7a9b9002"
	svcRule = "018f3e1a-7b1c-7cc1-9d2a-3f5e7a9b9003"
	svcDS   = "018f3e1a-7b1c-7cc1-9d2a-3f5e7a9b9004"
)

func svcCtx() context.Context {
	return jwtx.NewContext(context.Background(), &bizsystem.AccessClaims{
		RegisteredClaims: jwt.RegisteredClaims{Subject: svcUser},
	})
}

type svcDir struct{}

func (svcDir) UserNames(context.Context, []string) (map[string]string, error) {
	return map[string]string{}, nil
}

func (svcDir) RoleNames(context.Context, []string) (map[string]string, error) {
	return map[string]string{svcRole: "ops"}, nil
}

// svcRoles 调用者不是管理员、不持有任何角色（范围规则的自持角色检查放行）。
type svcRoles struct{}

func (svcRoles) EnabledRoleIDs(context.Context, string) (bool, []string, error) {
	return false, nil, nil
}

type svcDatasources struct{ biz.DatasourceRepo }

func (svcDatasources) Get(context.Context, string) (*biz.Datasource, error) {
	return &biz.Datasource{ID: svcDS, Name: "es", Kind: tc.KindElasticsearch, Signal: tc.SignalLog, Enabled: true}, nil
}

func (svcDatasources) Names(context.Context, []string) (map[string]string, error) {
	return map[string]string{svcDS: "es"}, nil
}

// svcVersioned 三个规则仓储共用的乐观锁桩：当前版本 4，写入时版本不符返回冲突，成功后 +1。
type svcVersioned struct{ current int32 }

func (v *svcVersioned) write(version int32) error {
	if version != v.current {
		return biz.ErrVersionConflict
	}
	v.current++
	return nil
}

type svcScopeRules struct {
	biz.ScopeRuleRepo
	svcVersioned
}

func (r *svcScopeRules) Update(_ context.Context, rule *biz.ScopeRule, _ string) error {
	return r.write(rule.Version)
}

func (r *svcScopeRules) Get(context.Context, string) (*biz.ScopeRule, error) {
	return &biz.ScopeRule{ID: svcRule, RoleID: svcRole, Version: r.current}, nil
}

type svcLinkRules struct {
	biz.LinkRuleRepo
	svcVersioned
}

func (r *svcLinkRules) Update(_ context.Context, rule *biz.LinkRule, _ string) error {
	return r.write(rule.Version)
}

func (r *svcLinkRules) Get(context.Context, string) (*biz.LinkRule, error) {
	return &biz.LinkRule{ID: svcRule, DatasourceID: svcDS, Version: r.current}, nil
}

type svcMaskRules struct {
	biz.MaskRuleRepo
	svcVersioned
}

func (r *svcMaskRules) Update(_ context.Context, rule *biz.MaskRule, _ string) error {
	return r.write(rule.Version)
}

func (r *svcMaskRules) Get(context.Context, string) (*biz.MaskRule, error) {
	return &biz.MaskRule{MaskRule: tc.MaskRule{ID: svcRule}, Version: r.current}, nil
}

// 范围规则 / 关联规则 / 脱敏规则的编辑带乐观锁：请求的 version 送到仓储，过期的版本得到冲突，成功后响应里是新版本。
func TestRuleUpdatesCarryVersion(t *testing.T) {
	t.Parallel()
	scopes := NewScopeService(biz.NewScopeRuleUsecase(&svcScopeRules{svcVersioned: svcVersioned{current: 4}}, svcDatasources{}, svcDir{}, svcRoles{}, nil))
	links := NewLinkService(biz.NewLinkUsecase(&svcLinkRules{svcVersioned: svcVersioned{current: 4}}, svcDatasources{}, nil, svcDir{}, nil))
	masks := NewMaskService(biz.NewMaskUsecase(&svcMaskRules{svcVersioned: svcVersioned{current: 4}}, svcDir{}, svcDatasources{}, nil))

	updates := map[string]func(version int32) (int32, error){
		"scope": func(version int32) (int32, error) {
			resp, err := scopes.UpdateScopeRule(svcCtx(), &v1.UpdateScopeRuleRequest{
				Id: svcRule, Version: version, Spec: &v1.ScopeRuleSpec{RoleId: svcRole, Enabled: true},
			})
			return resp.GetRule().GetVersion(), err
		},
		"link": func(version int32) (int32, error) {
			resp, err := links.UpdateLinkRule(svcCtx(), &v1.UpdateLinkRuleRequest{
				Id: svcRule, Version: version, Spec: &v1.LinkRuleSpec{Name: "r", Signal: tc.SignalLog, DatasourceId: svcDS, Enabled: true},
			})
			return resp.GetRule().GetVersion(), err
		},
		"mask": func(version int32) (int32, error) {
			resp, err := masks.UpdateMaskRule(svcCtx(), &v1.UpdateMaskRuleRequest{
				Id: svcRule, Version: version, Spec: &v1.MaskRuleSpec{Name: "r", Pattern: `\d{11}`, Mode: 1, Enabled: true},
			})
			return resp.GetRule().GetVersion(), err
		},
	}
	for name, update := range updates {
		if _, err := update(3); !errors.Is(err, biz.ErrVersionConflict) {
			t.Errorf("%s: stale version: err = %v, want ErrVersionConflict", name, err)
		}
		if got, err := update(4); err != nil || got != 5 {
			t.Errorf("%s: current version: version = %d, err = %v; want 5", name, got, err)
		}
		// 同一个版本号再提交一次（别人已经改过）：冲突。
		if _, err := update(4); !errors.Is(err, biz.ErrVersionConflict) {
			t.Errorf("%s: replayed version: err = %v, want ErrVersionConflict", name, err)
		}
	}
}

type svcAudits struct {
	biz.AuditRepo
	filter biz.AuditFilter
}

func (r *svcAudits) List(_ context.Context, filter biz.AuditFilter, _, _ int64) ([]*biz.QueryAudit, int64, error) {
	r.filter = filter
	return nil, 0, nil
}

// 查询审计按 op 筛选：请求里的 op 送到仓储的过滤条件；不给就不过滤。
func TestListQueryAuditsFiltersByOp(t *testing.T) {
	t.Parallel()
	repo := &svcAudits{}
	uc, closeAudits := biz.NewAuditUsecase(repo, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(closeAudits)
	svc := NewAuditService(uc)
	op := tc.OpTraceGet
	if _, err := svc.ListQueryAudits(context.Background(), &v1.ListQueryAuditsRequest{Page: 1, PageSize: 20, Op: &op}); err != nil {
		t.Fatal(err)
	}
	if repo.filter.Op == nil || *repo.filter.Op != tc.OpTraceGet {
		t.Fatalf("filter.Op = %v, want %s", repo.filter.Op, tc.OpTraceGet)
	}
	if _, err := svc.ListQueryAudits(context.Background(), &v1.ListQueryAuditsRequest{Page: 1, PageSize: 20}); err != nil {
		t.Fatal(err)
	}
	if repo.filter.Op != nil {
		t.Fatalf("filter.Op = %v, want nil when not requested", *repo.filter.Op)
	}
}
