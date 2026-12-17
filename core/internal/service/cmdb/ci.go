package service

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"

	v1 "github.com/lanyulei/reborn/backend/core/api/cmdb/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/go-kratos/kratos/v3/transport"
	"google.golang.org/genproto/googleapis/api/httpbody"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// 导出 CSV 固定列（在动态字段之前）。
var exportFixedColumns = []string{"name", "status", "env", "owner", "tags", "externalId", "id", "version", "updateTime"}

// ImportCIs implements proto CmdbCIService/ImportCIs.
func (s *CmdbCIService) ImportCIs(ctx context.Context, req *v1.ImportCIsRequest) (*v1.ImportCIsResponse, error) {
	actor, err := actorFromContext(ctx)
	if err != nil {
		return nil, err
	}
	// 受限用户：类型须可见，且每一行的环境都须在范围内（整批拒绝，避免部分写入）。
	scope, err := s.guard.resolve(ctx)
	if err != nil {
		return nil, err
	}
	if !scope.AllowsModel(req.GetModelCode()) {
		return nil, biz.ErrScopeForbidden
	}
	for _, r := range req.GetRows() {
		if r.Env != nil && !scope.Allows(req.GetModelCode(), r.GetEnv()) {
			return nil, biz.ErrScopeForbidden
		}
	}
	rows := make([]biz.ImportRow, 0, len(req.GetRows()))
	for _, r := range req.GetRows() {
		row := biz.ImportRow{Name: r.GetName(), Status: r.GetStatus(), Env: r.Env, Owner: r.Owner, ExternalID: r.ExternalId}
		if r.Tags != nil {
			row.Tags = r.GetTags()
		}
		if r.Attrs != nil {
			row.Attrs = r.GetAttrs().AsMap()
		}
		for _, rel := range r.GetRelations() {
			row.Relations = append(row.Relations, biz.ImportRelation{Type: rel.GetRelationType(), Direction: rel.GetDirection(), TargetModel: rel.GetTargetModel(), TargetName: rel.GetTargetName()})
		}
		rows = append(rows, row)
	}
	result, err := s.uc.Import(ctx, actor, scope, req.GetModelCode(), rows, req.GetDryRun())
	if err != nil {
		return nil, err
	}
	resp := &v1.ImportCIsResponse{
		DryRun: result.DryRun, Created: result.Created, Updated: result.Updated, Skipped: result.Skipped, Failed: result.Failed,
		Results: make([]*v1.ImportRowResult, 0, len(result.Results)),
	}
	for _, r := range result.Results {
		resp.Results = append(resp.Results, &v1.ImportRowResult{Row: r.Row, Name: r.Name, Action: r.Action, Message: r.Message, CiId: r.CIID})
	}
	return resp, nil
}

// ExportCIs implements proto CmdbCIService/ExportCIs：CSV（UTF-8 BOM，Excel 可直接打开）。
func (s *CmdbCIService) ExportCIs(ctx context.Context, req *v1.ExportCIsRequest) (*httpbody.HttpBody, error) {
	// 与 ListCIs 同一组筛选条件：导出的就是当前列表看到的那批资源
	filter := biz.CIFilter{
		ModelCode: req.GetModelCode(), Keyword: req.GetKeyword(), Status: req.GetStatus(), Env: req.GetEnv(),
		Tag: req.GetTag(), Attrs: req.GetAttrs().AsMap(), Owner: req.GetOwner(), Issue: req.GetIssue(), Source: req.GetSource(),
		RelType: req.GetRelType(), RelDirection: req.GetRelDirection(), RelTargetID: req.GetRelTargetId(), RelNone: req.GetRelNone(),
	}
	if req.Stale != nil {
		filter.Stale = req.Stale
	}
	if filter.RelType != "" && filter.RelDirection == "" {
		filter.RelDirection = biz.DirectionOutgoing
	}
	// 范围解析一次：既叠加到过滤上（同 narrowFilter），导出关联时也用它裁剪对端。
	scope, err := s.guard.resolve(ctx)
	if err != nil {
		return nil, err
	}
	if !narrowByScope(scope, &filter) {
		return nil, biz.ErrScopeForbidden
	}
	// 与列表同一口径：按「关联到某资源」筛选时目标资源须在范围内。
	if ok, err := s.guard.relTargetVisible(ctx, s.uc.GetByID, filter.RelTargetID); err != nil {
		return nil, err
	} else if !ok {
		return nil, biz.ErrScopeForbidden
	}
	items, fields, truncated, err := s.uc.Export(ctx, filter)
	if err != nil {
		return nil, err
	}
	if truncated {
		// 结果超过导出上限、只给了前一部分：在响应头里标出来（客户端据此提示「请缩小筛选范围分批导出」），
		// 并记一条日志——此前是不声不响地截断，拿到文件的人以为那就是全部。
		if tr, ok := transport.FromServerContext(ctx); ok {
			tr.ReplyHeader().Set("X-Export-Truncated", strconv.Itoa(biz.ExportMaxRows))
		}
		slog.WarnContext(ctx, "cmdb export truncated", "model_code", filter.ModelCode, "limit", biz.ExportMaxRows)
	}
	format := req.GetFormat()
	if format == "" {
		format = "csv"
	}
	codec, ok := exportCodecs[format]
	if !ok {
		return nil, biz.ErrCIInvalid
	}
	active := make([]*biz.Field, 0, len(fields))
	for _, f := range fields {
		if !f.Deprecated {
			active = append(active, f)
		}
	}
	var rels map[string][]biz.ImportRelation
	if req.GetWithRelations() {
		if rels, err = s.uc.ExportRelations(ctx, scope, items); err != nil {
			return nil, err
		}
	}
	data, contentType, err := codec(items, active, rels)
	if err != nil {
		return nil, err
	}
	return &httpbody.HttpBody{ContentType: contentType, Data: data}, nil
}

// exportCodec 导出编码器：资源 + 字段 → 字节流与 Content-Type。
// rels 为 nil 表示不导出关联；否则为 ciID → 关联声明。
type exportCodec func(items []*biz.CI, fields []*biz.Field, rels map[string][]biz.ImportRelation) ([]byte, string, error)

// exportCodecs 导出格式注册表：新增格式只需追加一项。
var exportCodecs = map[string]exportCodec{
	"csv":  exportCSV,
	"json": exportJSON,
}

// csvSafe 防 CSV 公式注入：文本单元格以 = + - @ 或制表 / 回车开头时，电子表格软件会当作公式
// 执行；前置一个单引号使其按文本显示。只用于文本值（数值列不处理，负数照常）。
// 本身以单引号开头的值同样前置一个：导入端"首个单引号后跟这些字符之一就去掉它"才是严格的逆运算，
// 名称恰好是 '=x 这类写法的也能原样导回。
func csvSafe(s string) string {
	if s == "" {
		return s
	}
	switch s[0] {
	case '=', '+', '-', '@', '\t', '\r', '\'':
		return "'" + s
	}
	return s
}

// relationKey 关联列的键：<关系类型>:<方向>[:<对端类型>]。
func relationKey(r biz.ImportRelation) string {
	key := r.Type + ":" + r.Direction
	if r.TargetModel != "" {
		key += ":" + r.TargetModel
	}
	return key
}

// relationCol 一个关联列。两种列头（与导入解析一致，见前端 ImportModal.parseRelationHeader）：
//   - rel:<键>   多值列：单元格为分号分隔的对端名称；
//   - rel1:<键>  单值列：单元格整体就是一个对端名称，不拆分。同键可重复出现多列。
//
// 某个键下只要有对端名称含分号（; / ；），该键整体改用单值列——不做任何转义，名称原样进出，
// 手写的 rel: 列里的反斜杠、引号等也都是字面量，没有需要记忆的转义规则。
type relationCol struct {
	key    string
	single bool
	index  int // 单值列：该行第 index 个对端
}

func (c relationCol) header() string {
	if c.single {
		return "rel1:" + c.key
	}
	return "rel:" + c.key
}

// relationCols 本次导出的关联列（按键字典序）。
func relationCols(rels map[string][]biz.ImportRelation) []relationCol {
	type stat struct {
		single bool
		max    int
	}
	stats := map[string]*stat{}
	for _, list := range rels {
		perRow := map[string]int{}
		for _, r := range list {
			key := relationKey(r)
			st := stats[key]
			if st == nil {
				st = &stat{}
				stats[key] = st
			}
			if strings.ContainsAny(r.TargetName, ";；") {
				st.single = true
			}
			perRow[key]++
			st.max = max(st.max, perRow[key])
		}
	}
	keys := make([]string, 0, len(stats))
	for key := range stats {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	cols := make([]relationCol, 0, len(keys))
	for _, key := range keys {
		if !stats[key].single {
			cols = append(cols, relationCol{key: key})
			continue
		}
		for i := range stats[key].max {
			cols = append(cols, relationCol{key: key, single: true, index: i})
		}
	}
	return cols
}

func exportCSV(items []*biz.CI, fields []*biz.Field, rels map[string][]biz.ImportRelation) ([]byte, string, error) {
	relCols := relationCols(rels)
	var buf bytes.Buffer
	buf.WriteString("\uFEFF")
	w := csv.NewWriter(&buf)
	header := append([]string{}, exportFixedColumns...)
	for _, f := range fields {
		header = append(header, f.Code)
	}
	for _, c := range relCols {
		header = append(header, c.header())
	}
	if err := w.Write(header); err != nil {
		return nil, "", err
	}
	for _, ci := range items {
		record := []string{
			csvSafe(ci.Name), ci.Status, csvSafe(ci.Env), csvSafe(ci.Owner), csvSafe(strings.Join(ci.Tags, ";")), csvSafe(ci.ExternalID), ci.ID,
			fmt.Sprint(ci.Version), ci.UpdateTime.UTC().Format("2006-01-02T15:04:05Z07:00"),
		}
		for _, f := range fields {
			record = append(record, exportAttrCell(f, ci.Attrs[f.Code]))
		}
		if len(relCols) > 0 {
			byKey := make(map[string][]string, 4)
			for _, r := range rels[ci.ID] {
				byKey[relationKey(r)] = append(byKey[relationKey(r)], r.TargetName)
			}
			for _, c := range relCols {
				names := byKey[c.key]
				switch {
				case !c.single:
					record = append(record, csvSafe(strings.Join(names, ";")))
				case c.index < len(names):
					record = append(record, csvSafe(names[c.index]))
				default:
					record = append(record, "")
				}
			}
		}
		if err := w.Write(record); err != nil {
			return nil, "", err
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return nil, "", err
	}
	return buf.Bytes(), "text/csv; charset=utf-8", nil
}

// exportJSON 与导入行同构的 JSON 数组（attrs 只含已定义字段）。
func exportJSON(items []*biz.CI, fields []*biz.Field, rels map[string][]biz.ImportRelation) ([]byte, string, error) {
	type relation struct {
		RelationType string `json:"relationType"`
		Direction    string `json:"direction"`
		TargetModel  string `json:"targetModel,omitempty"`
		TargetName   string `json:"targetName"`
	}
	type row struct {
		Name       string         `json:"name"`
		Status     string         `json:"status"`
		Env        string         `json:"env"`
		Owner      string         `json:"owner"`
		Tags       []string       `json:"tags"`
		ExternalID string         `json:"externalId"`
		ID         string         `json:"id"`
		Version    int64          `json:"version"`
		UpdateTime string         `json:"updateTime"`
		Attrs      map[string]any `json:"attrs"`
		Relations  []relation     `json:"relations,omitempty"`
	}
	out := make([]row, 0, len(items))
	for _, ci := range items {
		attrs := make(map[string]any, len(fields))
		for _, f := range fields {
			if v, ok := ci.Attrs[f.Code]; ok {
				attrs[f.Code] = v
			}
		}
		tags := ci.Tags
		if tags == nil {
			tags = []string{}
		}
		r := row{
			Name: ci.Name, Status: ci.Status, Env: ci.Env, Owner: ci.Owner, Tags: tags, ExternalID: ci.ExternalID, ID: ci.ID,
			Version: ci.Version, UpdateTime: ci.UpdateTime.UTC().Format("2006-01-02T15:04:05Z07:00"), Attrs: attrs,
		}
		for _, rel := range rels[ci.ID] {
			r.Relations = append(r.Relations, relation{RelationType: rel.Type, Direction: rel.Direction, TargetModel: rel.TargetModel, TargetName: rel.TargetName})
		}
		out = append(out, r)
	}
	data, err := json.Marshal(out)
	if err != nil {
		return nil, "", err
	}
	return data, "application/json; charset=utf-8", nil
}

// exportAttrCell 按字段类型编码属性值：多选枚举写成分号分隔的枚举值（与导入端、标签列同一写法，
// 导出文件可原样导回）；其余同 exportCell。
func exportAttrCell(f *biz.Field, v any) string {
	if f.Type == biz.FieldTypeMultiEnum {
		if items, ok := v.([]any); ok {
			parts := make([]string, 0, len(items))
			for _, item := range items {
				parts = append(parts, fmt.Sprint(item))
			}
			return csvSafe(strings.Join(parts, ";"))
		}
	}
	return exportCell(v)
}

// exportCell 属性值 → CSV 单元格：标量直出，对象/数组 JSON 文本。
func exportCell(v any) string {
	switch t := v.(type) {
	case nil:
		return ""
	case string:
		return csvSafe(t)
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64) // 不走科学计数法（1e+06）
	case float32:
		return strconv.FormatFloat(float64(t), 'f', -1, 32)
	case json.Number:
		return t.String()
	case int64, int, int32, bool:
		return fmt.Sprint(t)
	default:
		raw, err := json.Marshal(t)
		if err != nil {
			return fmt.Sprint(t)
		}
		return string(raw)
	}
}

// CmdbCIService 实现 CmdbCIServiceServer。
type CmdbCIService struct {
	uc    *biz.CIUsecase
	guard scopeGuard
}

// NewCmdbCIService new a CmdbCIService.
func NewCmdbCIService(uc *biz.CIUsecase, scopes *biz.ScopeUsecase) *CmdbCIService {
	return &CmdbCIService{uc: uc, guard: newScopeGuard(scopes)}
}

// SearchCIs implements proto CmdbCIService/SearchCIs（数据范围叠加为类型/环境集合）。
func (s *CmdbCIService) SearchCIs(ctx context.Context, req *v1.SearchCIsRequest) (*v1.SearchCIsResponse, error) {
	narrow := biz.CIFilter{}
	visible, err := s.guard.narrowFilter(ctx, &narrow)
	if err != nil {
		return nil, err
	}
	resp := &v1.SearchCIsResponse{Items: []*v1.SearchHit{}}
	if !visible {
		return resp, nil
	}
	hits, err := s.uc.Search(ctx, biz.SearchFilter{Query: req.GetQ(), ModelCodes: narrow.ModelCodes, Envs: narrow.Envs, Grants: narrow.Grants, Limit: req.GetLimit()})
	if err != nil {
		return nil, err
	}
	for _, h := range hits {
		p, err := toProtoCI(h.CI)
		if err != nil {
			return nil, err
		}
		resp.Items = append(resp.Items, &v1.SearchHit{Ci: p, MatchedField: h.Field, MatchedValue: h.Value})
	}
	return resp, nil
}

// ListCIs implements proto CmdbCIService/ListCIs.
func (s *CmdbCIService) ListCIs(ctx context.Context, req *v1.ListCIsRequest) (*v1.ListCIsResponse, error) {
	filter := biz.CIFilter{
		ModelCode: req.GetModelCode(), Keyword: req.GetKeyword(), Status: req.GetStatus(),
		Env: req.GetEnv(), Tag: req.GetTag(), Attrs: req.GetAttrs().AsMap(), Cursor: req.GetCursor(),
		RelType: req.GetRelType(), RelDirection: req.GetRelDirection(), RelTargetID: req.GetRelTargetId(), RelNone: req.GetRelNone(),
		Owner: req.GetOwner(), Deleted: req.GetDeleted(), Issue: req.GetIssue(), Source: req.GetSource(),
	}
	if req.Stale != nil {
		filter.Stale = req.Stale
	}
	if filter.RelType != "" && filter.RelDirection == "" {
		filter.RelDirection = biz.DirectionOutgoing
	}
	visible, err := s.guard.narrowFilter(ctx, &filter)
	if err != nil {
		return nil, err
	}
	// 「关联到某资源」的筛选：目标资源本身须在范围内（见 relTargetVisible）。
	if visible {
		if visible, err = s.guard.relTargetVisible(ctx, s.uc.GetByID, filter.RelTargetID); err != nil {
			return nil, err
		}
	}
	if !visible {
		return &v1.ListCIsResponse{Items: []*v1.CmdbCI{}}, nil
	}
	items, total, err := s.uc.List(ctx, filter, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCIsResponse{Items: make([]*v1.CmdbCI, 0, len(items)), Total: total}
	if len(items) > 0 && len(items) == int(req.GetPageSize()) {
		resp.NextCursor = biz.EncodeCursor(items[len(items)-1])
	}
	for _, ci := range items {
		p, err := toProtoCI(ci)
		if err != nil {
			return nil, err
		}
		resp.Items = append(resp.Items, p)
	}
	return resp, nil
}

// GetCI implements proto CmdbCIService/GetCI。关联统计按调用者数据范围过滤：范围解析一次，
// 先于读取资源——受限用户的统计只计可见对端。
func (s *CmdbCIService) GetCI(ctx context.Context, req *v1.GetCIRequest) (*v1.GetCIResponse, error) {
	scope, err := s.guard.resolve(ctx)
	if err != nil {
		return nil, err
	}
	ci, summaries, err := s.uc.Get(ctx, scope, req.GetId())
	if err != nil {
		return nil, err
	}
	if !scope.Allows(ci.ModelCode, ci.Env) {
		return nil, biz.ErrScopeForbidden
	}
	p, err := toProtoCI(ci)
	if err != nil {
		return nil, err
	}
	resp := &v1.GetCIResponse{Ci: p}
	if userID, uerr := systemservice.UserIDFromContext(ctx); uerr == nil {
		managed, err := s.uc.ManagedBy(ctx, userID, ci)
		if err != nil {
			return nil, err
		}
		if managed != nil {
			resp.Managed = &v1.CIManaged{StackId: managed.StackID, StackName: managed.StackName, Address: managed.Address}
		}
	}
	for _, sm := range summaries {
		resp.Relations = append(resp.Relations, &v1.RelationSummary{
			RelationType: sm.RelationType, Direction: sm.Direction, Name: sm.Name, TargetModel: sm.TargetModel, Count: sm.Count,
		})
	}
	return resp, nil
}

// CreateCI implements proto CmdbCIService/CreateCI.
func (s *CmdbCIService) CreateCI(ctx context.Context, req *v1.CreateCIRequest) (*v1.CreateCIResponse, error) {
	actor, err := actorFromContext(ctx)
	if err != nil {
		return nil, err
	}
	// 数据范围同时用于两处：资源本身的类型 / 环境须在范围内，ref 字段引用的资源也须在范围内。
	scope, err := s.guard.resolve(ctx)
	if err != nil {
		return nil, err
	}
	if !scope.Allows(req.GetModelCode(), req.GetEnv()) {
		return nil, biz.ErrScopeForbidden
	}
	ci, err := s.uc.Create(ctx, actor, scope, &biz.CI{
		ModelCode: req.GetModelCode(), Name: req.GetName(), Status: req.GetStatus(), Env: req.GetEnv(),
		Owner: req.GetOwner(), Tags: req.GetTags(), ExternalID: req.GetExternalId(), Attrs: req.GetAttrs().AsMap(),
	})
	if err != nil {
		return nil, err
	}
	p, err := toProtoCI(ci)
	if err != nil {
		return nil, err
	}
	return &v1.CreateCIResponse{Ci: p}, nil
}

// UpdateCI implements proto CmdbCIService/UpdateCI.
func (s *CmdbCIService) UpdateCI(ctx context.Context, req *v1.UpdateCIRequest) (*v1.UpdateCIResponse, error) {
	actor, err := actorFromContext(ctx)
	if err != nil {
		return nil, err
	}
	// 范围解析一次：当前资源、变更后的环境、ref 字段引用的资源都按它校验。
	scope, err := s.guard.resolve(ctx)
	if err != nil {
		return nil, err
	}
	cur, err := s.uc.GetByID(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	if !scope.Allows(cur.ModelCode, cur.Env) {
		return nil, biz.ErrScopeForbidden
	}
	if req.Env != nil && req.GetEnv() != cur.Env {
		// 环境变更后也须在范围内（防止把资源移出自己的可见范围之外）。
		if !scope.Allows(cur.ModelCode, req.GetEnv()) {
			return nil, biz.ErrScopeForbidden
		}
	}
	upd := biz.CIUpdate{Name: req.Name, Env: req.Env, Owner: req.Owner, ExternalID: req.ExternalId}
	if req.Tags != nil {
		tags := req.GetTags().GetItems()
		if tags == nil {
			tags = []string{}
		}
		upd.Tags = &tags
	}
	if req.Attrs != nil {
		upd.Attrs = req.GetAttrs().AsMap()
	}
	ci, err := s.uc.Update(ctx, actor, scope, req.GetId(), req.GetVersion(), upd)
	if err != nil {
		return nil, err
	}
	p, err := toProtoCI(ci)
	if err != nil {
		return nil, err
	}
	return &v1.UpdateCIResponse{Ci: p}, nil
}

// TransitionCI implements proto CmdbCIService/TransitionCI.
func (s *CmdbCIService) TransitionCI(ctx context.Context, req *v1.TransitionCIRequest) (*v1.TransitionCIResponse, error) {
	actor, err := actorFromContext(ctx)
	if err != nil {
		return nil, err
	}
	// 级联退役的依赖资源同样受数据范围约束：复用校验目标资源时解析出的范围。
	_, scope, err := s.guard.requireCIScope(ctx, s.uc.GetByID, req.GetId())
	if err != nil {
		return nil, err
	}
	ci, err := s.uc.Transition(ctx, actor, scope, req.GetId(), req.GetVersion(), req.GetStatus())
	if err != nil {
		return nil, err
	}
	p, err := toProtoCI(ci)
	if err != nil {
		return nil, err
	}
	return &v1.TransitionCIResponse{Ci: p}, nil
}

// DeleteCI implements proto CmdbCIService/DeleteCI.
func (s *CmdbCIService) DeleteCI(ctx context.Context, req *v1.DeleteCIRequest) (*v1.DeleteCIResponse, error) {
	actor, err := actorFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := s.guard.requireCI(ctx, s.uc.GetByID, req.GetId()); err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, actor, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteCIResponse{}, nil
}

// UnclaimCI implements proto CmdbCIService/UnclaimCI。
func (s *CmdbCIService) UnclaimCI(ctx context.Context, req *v1.UnclaimCIRequest) (*v1.UnclaimCIResponse, error) {
	actor, err := actorFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := s.guard.requireCI(ctx, s.uc.GetByID, req.GetId()); err != nil {
		return nil, err
	}
	ci, err := s.uc.Unclaim(ctx, actor, req.GetId())
	if err != nil {
		return nil, err
	}
	p, err := toProtoCI(ci)
	if err != nil {
		return nil, err
	}
	return &v1.UnclaimCIResponse{Ci: p}, nil
}

// GetCIAt implements proto CmdbCIService/GetCIAt。
func (s *CmdbCIService) GetCIAt(ctx context.Context, req *v1.GetCIAtRequest) (*v1.GetCIAtResponse, error) {
	_, scope, err := s.guard.requireCIScope(ctx, s.uc.GetByID, req.GetId())
	if err != nil {
		return nil, err
	}
	ci, deleted, err := s.uc.StateAt(ctx, req.GetId(), req.GetTime().AsTime())
	if err != nil {
		return nil, err
	}
	// 历史时刻的环境也须在范围内（资源可能曾属于调用者不可见的环境）。
	if !scope.Allows(ci.ModelCode, ci.Env) {
		return nil, biz.ErrScopeForbidden
	}
	p, err := toProtoCI(ci)
	if err != nil {
		return nil, err
	}
	p.Version, p.UpdateTime = 0, nil
	return &v1.GetCIAtResponse{Ci: p, Deleted: deleted}, nil
}

// RestoreCI implements proto CmdbCIService/RestoreCI。
func (s *CmdbCIService) RestoreCI(ctx context.Context, req *v1.RestoreCIRequest) (*v1.RestoreCIResponse, error) {
	actor, err := actorFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := s.guard.requireCI(ctx, s.uc.GetDeleted, req.GetId()); err != nil {
		return nil, err
	}
	ci, err := s.uc.Restore(ctx, actor, req.GetId())
	if err != nil {
		return nil, err
	}
	p, err := toProtoCI(ci)
	if err != nil {
		return nil, err
	}
	return &v1.RestoreCIResponse{Ci: p}, nil
}

// batch 逐条执行批量操作：每条先读取并校验数据范围，再执行 fn；单条失败不影响其它条，
// 原因随结果返回（与导入的逐行结果同口径）。数据范围只解析一次。
func (s *CmdbCIService) batch(ctx context.Context, ids []string, fn func(actor biz.Actor, scope biz.Scope, ci *biz.CI) error) (*v1.BatchCIsResponse, error) {
	return s.batchOf(ctx, ids, s.uc.GetByID, fn)
}

// batchOf 同 batch，资源由 get 读取（回收站里的资源用 GetDeleted）。
func (s *CmdbCIService) batchOf(ctx context.Context, ids []string, get func(context.Context, string) (*biz.CI, error),
	fn func(actor biz.Actor, scope biz.Scope, ci *biz.CI) error,
) (*v1.BatchCIsResponse, error) {
	actor, err := actorFromContext(ctx)
	if err != nil {
		return nil, err
	}
	scope, err := s.guard.resolve(ctx)
	if err != nil {
		return nil, err
	}
	resp := &v1.BatchCIsResponse{Results: make([]*v1.BatchCIResult, 0, len(ids))}
	for _, id := range ids {
		// 请求被取消（客户端断开 / 超时）：不再继续处理剩余条目。
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		res := &v1.BatchCIResult{Id: id}
		ci, err := get(ctx, id)
		if err == nil {
			if !scope.Allows(ci.ModelCode, ci.Env) {
				err = biz.ErrScopeForbidden
			} else {
				res.Name = ci.Name
				err = fn(actor, scope, ci)
			}
		}
		if err != nil {
			res.Message = batchErrorMessage(err)
			resp.Failed++
		} else {
			res.Ok = true
			resp.Succeeded++
		}
		resp.Results = append(resp.Results, res)
	}
	return resp, nil
}

// batchErrorMessage 业务错误取其说明；其它错误（基础设施）不外泄细节。
func batchErrorMessage(err error) string {
	if se := kerrors.FromError(err); se != nil && se.Code < 500 && se.Message != "" {
		return se.Message
	}
	return "internal error"
}

// BatchUpdateCIs implements proto CmdbCIService/BatchUpdateCIs。
func (s *CmdbCIService) BatchUpdateCIs(ctx context.Context, req *v1.BatchUpdateCIsRequest) (*v1.BatchCIsResponse, error) {
	var attrs map[string]any
	if req.Attrs != nil {
		attrs = req.GetAttrs().AsMap()
	}
	return s.batch(ctx, req.GetIds(), func(actor biz.Actor, scope biz.Scope, ci *biz.CI) error {
		// 环境变更后也须在范围内（与单条编辑一致）。
		if req.Env != nil && req.GetEnv() != ci.Env && !scope.Allows(ci.ModelCode, req.GetEnv()) {
			return biz.ErrScopeForbidden
		}
		upd := biz.CIUpdate{Owner: req.Owner, Env: req.Env, Attrs: attrs}
		if len(req.GetAddTags()) > 0 || len(req.GetRemoveTags()) > 0 {
			tags := make([]string, 0, len(ci.Tags)+len(req.GetAddTags()))
			for _, t := range ci.Tags {
				if !slices.Contains(req.GetRemoveTags(), t) {
					tags = append(tags, t)
				}
			}
			for _, t := range req.GetAddTags() {
				if !slices.Contains(tags, t) {
					tags = append(tags, t)
				}
			}
			if len(tags) > biz.MaxCITags {
				return biz.TooManyTagsError()
			}
			upd.Tags = &tags
		}
		_, err := s.uc.Update(ctx, actor, scope, ci.ID, ci.Version, upd)
		return err
	})
}

// BatchTransitionCIs implements proto CmdbCIService/BatchTransitionCIs。
func (s *CmdbCIService) BatchTransitionCIs(ctx context.Context, req *v1.BatchTransitionCIsRequest) (*v1.BatchCIsResponse, error) {
	return s.batch(ctx, req.GetIds(), func(actor biz.Actor, scope biz.Scope, ci *biz.CI) error {
		// 已处于目标状态（如被同批前一条的级联退役带到）：视为成功。
		if ci.Status == req.GetStatus() {
			return nil
		}
		_, err := s.uc.Transition(ctx, actor, scope, ci.ID, ci.Version, req.GetStatus())
		return err
	})
}

// BatchDeleteCIs implements proto CmdbCIService/BatchDeleteCIs。
func (s *CmdbCIService) BatchDeleteCIs(ctx context.Context, req *v1.BatchDeleteCIsRequest) (*v1.BatchCIsResponse, error) {
	return s.batch(ctx, req.GetIds(), func(actor biz.Actor, _ biz.Scope, ci *biz.CI) error {
		return s.uc.Delete(ctx, actor, ci.ID)
	})
}

// PurgeCIs implements proto CmdbCIService/PurgeCIs：只处理回收站里的资源（在册资源按不存在返回），
// 数据范围逐条校验，口径同恢复。
func (s *CmdbCIService) PurgeCIs(ctx context.Context, req *v1.PurgeCIsRequest) (*v1.BatchCIsResponse, error) {
	return s.batchOf(ctx, req.GetIds(), s.uc.GetDeleted, func(actor biz.Actor, _ biz.Scope, ci *biz.CI) error {
		return s.uc.Purge(ctx, actor, ci.ID)
	})
}

// ListOwnerCandidates implements proto CmdbCIService/ListOwnerCandidates。
func (s *CmdbCIService) ListOwnerCandidates(ctx context.Context, req *v1.ListOwnerCandidatesRequest) (*v1.ListOwnerCandidatesResponse, error) {
	items, err := s.uc.ListOwnerCandidates(ctx, req.GetKeyword())
	if err != nil {
		return nil, err
	}
	resp := &v1.ListOwnerCandidatesResponse{Items: make([]*v1.OwnerCandidate, 0, len(items))}
	for _, c := range items {
		resp.Items = append(resp.Items, &v1.OwnerCandidate{Id: c.ID, Name: c.Name})
	}
	return resp, nil
}

// ListCIHistory implements proto CmdbCIService/ListCIHistory。关联历史里的对端按调用者数据范围裁剪：
// 范围外的对端名称与 ID 不随历史带出。
func (s *CmdbCIService) ListCIHistory(ctx context.Context, req *v1.ListCIHistoryRequest) (*v1.ListCIHistoryResponse, error) {
	scope, err := s.guard.resolve(ctx)
	if err != nil {
		return nil, err
	}
	ci, err := s.uc.GetByID(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	if !scope.Allows(ci.ModelCode, ci.Env) {
		return nil, biz.ErrScopeForbidden
	}
	items, total, err := s.uc.History(ctx, scope, req.GetId(), req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCIHistoryResponse{Items: make([]*v1.CmdbHistory, 0, len(items)), Total: total}
	for _, h := range items {
		diff, err := jsonStruct(h.Diff)
		if err != nil {
			return nil, err
		}
		resp.Items = append(resp.Items, toProtoHistory(h, diff))
	}
	return resp, nil
}

func toProtoHistory(h *biz.History, diff *structpb.Struct) *v1.CmdbHistory {
	return &v1.CmdbHistory{
		Id: h.ID, CiId: h.CIID, Action: h.Action, Diff: diff, Operator: h.Operator, Source: h.Source,
		RequestId: h.RequestID, CreateTime: timestamppb.New(h.CreateTime), CiName: h.CIName, ModelCode: h.ModelCode,
	}
}

// ListHistory implements proto CmdbCIService/ListHistory（数据范围叠加为类型/环境集合；关联历史里
// 范围外的对端由用例抹去）。范围只解析一次：既叠加到审计查询，也交给用例裁剪 diff。
func (s *CmdbCIService) ListHistory(ctx context.Context, req *v1.ListHistoryRequest) (*v1.ListHistoryResponse, error) {
	scope, err := s.guard.resolve(ctx)
	if err != nil {
		return nil, err
	}
	narrow := biz.CIFilter{}
	resp := &v1.ListHistoryResponse{Items: []*v1.CmdbHistory{}}
	if !narrowByScope(scope, &narrow) {
		return resp, nil
	}
	filter := biz.HistoryFilter{
		ModelCodes: narrow.ModelCodes, Envs: narrow.Envs, Grants: narrow.Grants, ModelCode: req.GetModelCode(), Action: req.GetAction(),
		Operator: req.GetOperator(), Keyword: req.GetKeyword(), RequestID: req.GetRequestId(),
	}
	if req.From != nil {
		from := req.GetFrom().AsTime()
		filter.From = &from
	}
	if req.To != nil {
		to := req.GetTo().AsTime()
		filter.To = &to
	}
	// 历史表按月分区、没有 request_id 索引：按请求 ID 查必须带时间窗口，否则是对全部分区的扫描。
	if filter.RequestID != "" && (filter.From == nil || filter.To == nil) {
		return nil, kerrors.BadRequest(v1.ErrorReason_CMDB_CI_INVALID.String(), "request_id requires both from and to")
	}
	items, total, err := s.uc.ListHistoryScoped(ctx, scope, filter, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp.Total = total
	for _, h := range items {
		diff, err := jsonStruct(h.Diff)
		if err != nil {
			return nil, err
		}
		resp.Items = append(resp.Items, toProtoHistory(h, diff))
	}
	return resp, nil
}

// toProtoCI 领域模型 → proto（attrs 经 structpb；int64 以 number 表达）。
func toProtoCI(ci *biz.CI) (*v1.CmdbCI, error) {
	attrs, err := jsonStruct(ci.Attrs)
	if err != nil {
		return nil, err
	}
	p := &v1.CmdbCI{
		Id: ci.ID, ModelCode: ci.ModelCode, ModelName: ci.ModelName, Name: ci.Name, Status: ci.Status, Env: ci.Env,
		Owner: ci.Owner, Tags: ci.Tags, Source: ci.Source, ExternalId: ci.ExternalID, Attrs: attrs, Stale: ci.Stale,
		Version: ci.Version, CreateTime: timestamppb.New(ci.CreateTime), UpdateTime: timestamppb.New(ci.UpdateTime),
		SourceName: ci.SourceName, SourceDeleted: ci.SourceDeleted, OwnerName: ci.OwnerName,
		SourceEnabled: ci.SourceEnabled, SourceLastStatus: ci.SourceLastStatus,
	}
	if ci.DeleteTime != nil {
		p.DeleteTime = timestamppb.New(*ci.DeleteTime)
	}
	if ci.LastSyncedAt != nil {
		p.LastSyncedAt = timestamppb.New(*ci.LastSyncedAt)
	}
	return p, nil
}

// jsonStruct 任意 map（含 int64、[]string、嵌套）经 JSON 往返转为 structpb.Struct。
func jsonStruct(m map[string]any) (*structpb.Struct, error) {
	if m == nil {
		m = map[string]any{}
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	var st structpb.Struct
	if err := st.UnmarshalJSON(raw); err != nil {
		return nil, err
	}
	return &st, nil
}
