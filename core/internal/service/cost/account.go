package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cost/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
	"github.com/lanyulei/reborn/backend/kit/paging"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// AccountService 实现 CostAccountServiceHTTPServer（账单账号、拉取任务、月度对账、账单文件导入）。
type AccountService struct {
	uc      *biz.AccountUsecase
	imports *biz.ImportUsecase
}

var _ v1.CostAccountServiceHTTPServer = (*AccountService)(nil)

// NewAccountService new an AccountService.
func NewAccountService(uc *biz.AccountUsecase, imports *biz.ImportUsecase) *AccountService {
	return &AccountService{uc: uc, imports: imports}
}

func toProtoAccount(a *biz.Account) *v1.CostAccount {
	return &v1.CostAccount{
		Id: a.ID,
		Spec: &v1.CostAccountSpec{
			Name: a.Name, Provider: a.Provider, AccessKeyId: a.AccessKeyID, Currency: a.Currency, Enabled: a.Enabled,
			Description: a.Description, SyncFrom: biz.FormatDay(a.SyncFrom),
		},
		HasSecret: a.HasSecret, LastStatus: a.LastStatus, LastError: a.LastError,
		LastSyncTime: protoTime(a.LastSyncTime), NextSyncTime: protoTime(a.NextSyncTime),
		LastBillDay: biz.FormatDay(a.LastBillDay), PendingTasks: a.PendingTasks, Version: a.Version,
		MissingDays: a.MissingDays, MissingFirst: biz.FormatDay(a.MissingFirst), MissingLast: biz.FormatDay(a.MissingLast),
		CreateTime: timestamppb.New(a.CreateTime), UpdateTime: timestamppb.New(a.UpdateTime),
	}
}

func toAccount(spec *v1.CostAccountSpec) (*biz.Account, error) {
	from, err := parseDay("sync_from", spec.GetSyncFrom())
	if err != nil {
		return nil, err
	}
	return &biz.Account{
		Name: spec.GetName(), Provider: spec.GetProvider(), AccessKeyID: spec.GetAccessKeyId(), Currency: spec.GetCurrency(),
		Enabled: spec.GetEnabled(), Description: spec.GetDescription(), SyncFrom: from,
	}, nil
}

// ListCostAccounts 分页查询账单账号。
func (s *AccountService) ListCostAccounts(ctx context.Context, req *v1.ListCostAccountsRequest) (*v1.ListCostAccountsResponse, error) {
	page, size := paging.Normalize(req.GetPage(), int64(req.GetPageSize()))
	items, total, err := s.uc.List(ctx, biz.AccountFilter{Keyword: req.Keyword, Provider: req.Provider}, page, size)
	if err != nil {
		return nil, err
	}
	out := &v1.ListCostAccountsResponse{Total: total, Items: make([]*v1.CostAccount, 0, len(items))}
	for _, a := range items {
		out.Items = append(out.Items, toProtoAccount(a))
	}
	return out, nil
}

// GetCostAccount 查询账单账号。
func (s *AccountService) GetCostAccount(ctx context.Context, req *v1.GetCostAccountRequest) (*v1.GetCostAccountResponse, error) {
	a, err := s.uc.Get(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.GetCostAccountResponse{Account: toProtoAccount(a)}, nil
}

// CreateCostAccount 新建账单账号。
func (s *AccountService) CreateCostAccount(ctx context.Context, req *v1.CreateCostAccountRequest) (*v1.CreateCostAccountResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	in, err := toAccount(req.GetSpec())
	if err != nil {
		return nil, err
	}
	a, err := s.uc.Create(ctx, userID, in, req.GetSecret())
	if err != nil {
		return nil, err
	}
	return &v1.CreateCostAccountResponse{Account: toProtoAccount(a)}, nil
}

// UpdateCostAccount 修改账单账号。
func (s *AccountService) UpdateCostAccount(ctx context.Context, req *v1.UpdateCostAccountRequest) (*v1.UpdateCostAccountResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	in, err := toAccount(req.GetSpec())
	if err != nil {
		return nil, err
	}
	in.ID, in.Version = req.GetId(), req.GetVersion()
	a, err := s.uc.Update(ctx, userID, in, req.Secret)
	if err != nil {
		return nil, err
	}
	return &v1.UpdateCostAccountResponse{Account: toProtoAccount(a)}, nil
}

// DeleteCostAccount 删除账单账号及其账单数据。
func (s *AccountService) DeleteCostAccount(ctx context.Context, req *v1.DeleteCostAccountRequest) (*v1.DeleteCostAccountResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteCostAccountResponse{}, nil
}

// TestCostAccount 用已保存的凭据试拉一次账单。
func (s *AccountService) TestCostAccount(ctx context.Context, req *v1.TestCostAccountRequest) (*v1.TestCostAccountResponse, error) {
	ok, message, err := s.uc.Test(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.TestCostAccountResponse{Ok: ok, Message: message}, nil
}

// SyncCostAccount 手动重拉一段日期的账单。
func (s *AccountService) SyncCostAccount(ctx context.Context, req *v1.SyncCostAccountRequest) (*v1.SyncCostAccountResponse, error) {
	from, err := parseDay("start", req.GetStart())
	if err != nil {
		return nil, err
	}
	to, err := parseDay("end", req.GetEnd())
	if err != nil {
		return nil, err
	}
	n, err := s.uc.Sync(ctx, req.GetId(), from, to)
	if err != nil {
		return nil, err
	}
	return &v1.SyncCostAccountResponse{Enqueued: n}, nil
}

// ListCostSyncTasks 分页查询拉取任务。
func (s *AccountService) ListCostSyncTasks(ctx context.Context, req *v1.ListCostSyncTasksRequest) (*v1.ListCostSyncTasksResponse, error) {
	page, size := paging.Normalize(req.GetPage(), int64(req.GetPageSize()))
	items, total, err := s.uc.ListTasks(ctx, biz.TaskFilter{AccountID: req.AccountId, Status: req.Status}, page, size)
	if err != nil {
		return nil, err
	}
	out := &v1.ListCostSyncTasksResponse{Total: total, Items: make([]*v1.CostSyncTask, 0, len(items))}
	for _, t := range items {
		out.Items = append(out.Items, &v1.CostSyncTask{
			Id: t.ID, AccountId: t.AccountID, AccountName: t.AccountName, BillingDay: biz.FormatDay(t.BillingDay),
			Reason: t.Reason, Status: t.Status, Attempts: t.Attempts, LastError: t.LastError, LineCount: t.LineCount,
			BilledCost: t.BilledCost.String(), CreateTime: timestamppb.New(t.CreateTime), DoneTime: protoTime(t.DoneTime),
		})
	}
	return out, nil
}

// ListCostMonthChecks 某账号各月的对账结果。
func (s *AccountService) ListCostMonthChecks(ctx context.Context, req *v1.ListCostMonthChecksRequest) (*v1.ListCostMonthChecksResponse, error) {
	items, err := s.uc.MonthChecks(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	out := &v1.ListCostMonthChecksResponse{Items: make([]*v1.CostMonthCheck, 0, len(items))}
	for _, c := range items {
		item := &v1.CostMonthCheck{
			BillingMonth: biz.FormatMonth(c.Month), LineTotal: c.LineTotal.String(), Status: c.Status, Message: c.Message,
			CheckTime: timestamppb.New(c.CheckTime),
		}
		if c.ProviderTotal != nil {
			item.ProviderTotal = c.ProviderTotal.String()
		}
		out.Items = append(out.Items, item)
	}
	return out, nil
}

// ImportCostBill 导入（或试导入）一份 FOCUS CSV 账单。
func (s *AccountService) ImportCostBill(ctx context.Context, req *v1.ImportCostBillRequest) (*v1.ImportCostBillResponse, error) {
	res, err := s.imports.Import(ctx, req.GetId(), req.GetContent(), req.GetDryRun())
	if err != nil {
		return nil, err
	}
	return &v1.ImportCostBillResponse{
		Rows: res.Rows, Days: res.Days, Start: biz.FormatDay(res.Start), End: biz.FormatDay(res.End),
		Lines: res.Lines, BilledCost: res.Billed.String(),
	}, nil
}
