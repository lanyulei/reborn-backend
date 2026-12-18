package biz

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// ---------------------------------------------------------------------------
// 实时候选项（三期：表单化服务目录）
//
// 表单里「可用区 / 规格 / 镜像 / 专有网络 / 子网 / 安全组」的候选项取自云上实际情况。凭据密文只有引擎解得开，
// 所以由 core 代用户来问引擎（kit/provisioncontract 的 InternalOptionsPath）：这里解出云账号的只读凭据去查云，
// 结果在进程内缓存一阵（只是带 TTL 的只读缓存：各实例各自缓存，不要求一致，AGENTS.md §8）。
// 各云接口的请求与应答字段是按公开文档写的，没有用真实账号验证过（见 data/cloud_options.go）。
// ---------------------------------------------------------------------------

// 限额。
const (
	// optionsCacheTTL 一份候选项的缓存时间。
	optionsCacheTTL = 10 * time.Minute
	// optionsCacheMax 缓存的键数上限：超过即整表清空（只是缓存，清空只多查几次云）。
	optionsCacheMax = 500
	// optionsCacheNegativeTTL 查询失败后同一个键这段时间内不再去查云（免得表单一打开就反复打云接口）。
	optionsCacheNegativeTTL = 30 * time.Second
	// maxOptionParamLen 查询参数（专有网络 / 可用区标识）的长度上限。
	maxOptionParamLen = 128
)

var (
	// regionPattern 云地域标识的形态（两家云都是小写字母、数字、连字符）。
	regionPattern = regexp.MustCompile(`^[a-z][a-z0-9-]{1,62}$`)
	// optionParamPattern 云上标识的形态：只含字母、数字与 . _ - : /（不给别的字符进请求参数）。
	optionParamPattern = regexp.MustCompile(`^[A-Za-z0-9._:/-]{1,128}$`)
)

// ErrOptionsInvalid 候选项查询的请求不合法（查询名、参数、地域）；以 %w 包装具体原因。
var ErrOptionsInvalid = errors.New("invalid options query")

// ErrPlaneDenied 引擎拒绝了这次内部请求（账号不存在、栈不属于这个账号、状态不允许）。
var ErrPlaneDenied = errors.New("request rejected by the engine")

// OptionQuery 一次候选项查询：解出凭据之后交给 CloudCatalog。
type OptionQuery struct {
	// Kind 云厂商（provisioncontract.STSAliyun / STSTencent）。
	Kind    string
	Region  string
	Query   string
	Params  map[string]string
	CredKey string // 只读凭据的访问密钥 ID
	CredSec string // 只读凭据的密钥
}

// CloudCatalog 查云上的候选项（data 层以各云的接口实现）：只做只读查询，不重试；错误文字里不得带凭据。
type CloudCatalog interface {
	Options(ctx context.Context, q OptionQuery) ([]provisioncontract.OptionItem, error)
}

// OptionsRepo 候选项查询要读的配置行。
type OptionsRepo interface {
	// ReadCredential 云账号的云厂商与只读凭据密文；账号不存在或已删除返回 ErrNotFound。
	ReadCredential(ctx context.Context, accountID string) (kind string, sealed []byte, err error)
}

// optionsEntry 缓存里的一项。
type optionsEntry struct {
	items     []provisioncontract.OptionItem
	fetchedAt time.Time
	err       error
}

// OptionsUsecase 实时候选项。
type OptionsUsecase struct {
	repos   OptionsRepo
	cipher  Cipher
	catalog CloudCatalog
	log     *slog.Logger
	now     func() time.Time
	mu      sync.Mutex
	cache   map[string]optionsEntry
}

// NewOptionsUsecase new an OptionsUsecase。
func NewOptionsUsecase(repos OptionsRepo, cipher Cipher, catalog CloudCatalog, logger *slog.Logger) *OptionsUsecase {
	return &OptionsUsecase{
		repos: repos, cipher: cipher, catalog: catalog, log: logger, now: time.Now, cache: map[string]optionsEntry{},
	}
}

// Query 查候选项：校验请求 → 查缓存 → 解凭据 → 查云 → 写缓存。同一账号、地域、查询、参数在缓存期内直接复用。
func (uc *OptionsUsecase) Query(ctx context.Context, req provisioncontract.OptionsRequest) (*provisioncontract.OptionsResponse, error) {
	if err := validateOptionsRequest(req); err != nil {
		return nil, err
	}
	// 地域由 core 给出（栈的地域，或新建栈时表单里选的）：引擎不替它猜。
	region := req.Region
	key := optionsKey(req, region)
	if hit, ok := uc.cached(key); ok {
		return &provisioncontract.OptionsResponse{Items: hit.items, FetchedAt: hit.fetchedAt.Unix()}, hit.err
	}
	kind, sealed, err := uc.repos.ReadCredential(ctx, req.AccountID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, fmt.Errorf("%w: the cloud account does not exist", ErrPlaneDenied)
		}
		return nil, err
	}
	plain, err := uc.cipher.Open(sealed)
	if err != nil {
		return nil, fmt.Errorf("decrypt the read credential of account: %w", err)
	}
	env := map[string]string{}
	if decodeJSON([]byte(plain), &env) != nil {
		return nil, errors.New("the read credential of the account cannot be decoded")
	}
	names, ok := provisioncontract.STSEnvNames(kind)
	if !ok {
		return nil, fmt.Errorf("%w: the cloud account's vendor %q has no live options", ErrOptionsInvalid, kind)
	}
	items, err := uc.catalog.Options(ctx, OptionQuery{
		Kind: kind, Region: region, Query: req.Query, Params: req.Params, CredKey: env[names.KeyID], CredSec: env[names.Secret],
	})
	// 去重、排序、裁剪；错误只记日志（文字里没有凭据：data 层负责）。
	items = normalizeOptions(items)
	if err != nil {
		uc.log.WarnContext(ctx, "provision options: cloud query failed", "account", req.AccountID, "query", req.Query, "region", region, "error", err)
	} else {
		uc.log.DebugContext(ctx, "provision options: fetched", "account", req.AccountID, "query", req.Query, "region", region, "items", len(items))
	}
	uc.store(key, items, err)
	return &provisioncontract.OptionsResponse{Items: items, FetchedAt: uc.now().Unix()}, err
}

// validateOptionsRequest 请求的形态：查询名、参数名与取值、地域。参数只认查询所依赖的那一个（vpc / zone）。
func validateOptionsRequest(req provisioncontract.OptionsRequest) error {
	bad := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s", ErrOptionsInvalid, fmt.Sprintf(format, args...))
	}
	if !provisioncontract.ValidOptionsQuery(req.Query) {
		return bad("unknown query %q", req.Query)
	}
	for key, value := range req.Params {
		if key != "vpc" && key != "zone" {
			return bad("unexpected parameter %q", key)
		}
		if !optionParamPattern.MatchString(value) {
			return bad("parameter %q has an invalid value", key)
		}
	}
	if !regionPattern.MatchString(req.Region) {
		return bad("region is required and must look like a cloud region")
	}
	return nil
}

// optionsKey 缓存键：账号、地域、查询、参数（按键升序）。
func optionsKey(req provisioncontract.OptionsRequest, region string) string {
	keys := slices.Sorted(maps.Keys(req.Params))
	var b strings.Builder
	fmt.Fprintf(&b, "%s|%s|%s", req.AccountID, region, req.Query)
	for _, k := range keys {
		fmt.Fprintf(&b, "|%s=%s", k, req.Params[k])
	}
	return b.String()
}

// normalizeOptions 去重、按键排序、裁剪条数与文字长度；值或显示名为空的丢弃。
func normalizeOptions(items []provisioncontract.OptionItem) []provisioncontract.OptionItem {
	out := make([]provisioncontract.OptionItem, 0, len(items))
	seen := make(map[string]struct{}, len(items))
	for _, it := range items {
		it.Value, it.Label, it.Detail = strings.TrimSpace(it.Value), strings.TrimSpace(it.Label), strings.TrimSpace(it.Detail)
		if it.Value == "" || len(it.Value) > maxOptionParamLen {
			continue
		}
		if _, dup := seen[it.Value]; dup {
			continue
		}
		seen[it.Value] = struct{}{}
		if it.Label == "" {
			it.Label = it.Value
		}
		it.Label, it.Detail = clipRunes(it.Label, provisioncontract.MaxOptionText), clipRunes(it.Detail, provisioncontract.MaxOptionText)
		out = append(out, it)
	}
	slices.SortFunc(out, func(a, b provisioncontract.OptionItem) int {
		if c := strings.Compare(a.Label, b.Label); c != 0 {
			return c
		}
		return strings.Compare(a.Value, b.Value)
	})
	if len(out) > provisioncontract.MaxOptionItems {
		out = out[:provisioncontract.MaxOptionItems]
	}
	return out
}

// clipRunes 按字符数截断。
func clipRunes(s string, max int) string {
	if utf8.RuneCountInString(s) <= max {
		return s
	}
	return string([]rune(s)[:max])
}

// cached 读缓存：命中且未过期才返回。
func (uc *OptionsUsecase) cached(key string) (optionsEntry, bool) {
	uc.mu.Lock()
	defer uc.mu.Unlock()
	e, ok := uc.cache[key]
	if !ok {
		return optionsEntry{}, false
	}
	age := uc.now().Sub(e.fetchedAt)
	if e.err != nil {
		return e, age < optionsCacheNegativeTTL
	}
	return e, age < optionsCacheTTL
}

// store 写缓存：失败的结果缓存一小会儿；键数超上限时整表清空。
func (uc *OptionsUsecase) store(key string, items []provisioncontract.OptionItem, err error) {
	uc.mu.Lock()
	defer uc.mu.Unlock()
	if len(uc.cache) >= optionsCacheMax {
		uc.cache = map[string]optionsEntry{}
	}
	uc.cache[key] = optionsEntry{items: items, fetchedAt: uc.now(), err: err}
}
