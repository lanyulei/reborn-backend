package biz

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/aicontract"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// memSkillRepo 内存仓储：按 ID 存；名称唯一；Mutate 串行。
type memSkillRepo struct {
	mu     sync.Mutex
	skills map[string]*Skill
}

func newMemSkillRepo() *memSkillRepo { return &memSkillRepo{skills: map[string]*Skill{}} }

func (r *memSkillRepo) Create(_ context.Context, s *Skill) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, e := range r.skills {
		if e.Name == s.Name {
			return ErrSkillNameExists
		}
	}
	cp := *s
	r.skills[s.ID] = &cp
	return nil
}

func (r *memSkillRepo) Mutate(_ context.Context, id string, mutate func(current *Skill) (*SkillMutation, error)) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	cur, ok := r.skills[id]
	if !ok {
		return ErrSkillNotFound
	}
	snapshot := *cur
	snapshot.Tools = slices.Clone(cur.Tools)
	m, err := mutate(&snapshot)
	if err != nil {
		return err
	}
	if m.Skip {
		return nil
	}
	next := *m.Next
	if m.BumpVersion {
		next.Version++
	}
	next.UpdateTime = time.Now()
	r.skills[id] = &next
	return nil
}

func (r *memSkillRepo) SoftDelete(_ context.Context, id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.skills[id]; !ok {
		return ErrSkillNotFound
	}
	delete(r.skills, id)
	return nil
}

func (r *memSkillRepo) Get(_ context.Context, id string) (*Skill, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.skills[id]
	if !ok {
		return nil, ErrSkillNotFound
	}
	cp := *s
	return &cp, nil
}

func (r *memSkillRepo) List(_ context.Context, filter SkillFilter, page, pageSize int64) ([]*Skill, int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*Skill, 0, len(r.skills))
	for _, s := range r.skills {
		if filter.Enabled != nil && s.Enabled != *filter.Enabled {
			continue
		}
		if filter.Keyword != "" && !strings.Contains(s.Name+s.Title+s.Description, filter.Keyword) {
			continue
		}
		cp := *s
		out = append(out, &cp)
	}
	slices.SortFunc(out, func(a, b *Skill) int { return strings.Compare(a.Name, b.Name) })
	return out, int64(len(out)), nil
}

type catalogSet map[string]bool

func (c catalogSet) HasTool(name string) bool { return c[name] }

func (c catalogSet) NamesForCodes(codes []string) []string {
	out := make([]string, 0, len(codes))
	for _, code := range codes {
		if c[code] {
			out = append(out, code)
		}
	}
	return out
}

// AutoApprovable 在桩目录里、且在契约的点名清单里。
func (c catalogSet) AutoApprovable(name string) bool {
	return c[name] && slices.Contains(aicontract.AutoApprovableTools(), name)
}

// AutoTools 桩目录里可自动放行的工具。
func (c catalogSet) AutoTools() []AutoTool {
	var out []AutoTool
	for _, name := range aicontract.AutoApprovableTools() {
		if c[name] {
			out = append(out, AutoTool{Name: name, Title: name})
		}
	}
	return out
}

type dirStub map[string]string

func (d dirStub) UserNames(_ context.Context, ids []string) (map[string]string, error) {
	out := map[string]string{}
	for _, id := range ids {
		out[id] = d[id]
	}
	return out, nil
}

func newSkillUsecase() (*SkillUsecase, *memSkillRepo) {
	repo := newMemSkillRepo()
	return NewSkillUsecase(repo, catalogSet{"CmdbCIService_ListCIs": true}, dirStub{"u1": "张三"}), repo
}

func reasonOf(err error) string {
	var ke *kerrors.Error
	if errors.As(err, &ke) {
		return ke.Reason
	}
	return ""
}

// 新建：名称格式、必填、建议工具必须在目录里、去重排序；重名 409。
func TestSkillUsecase_CreateValidation(t *testing.T) {
	t.Parallel()
	uc, _ := newSkillUsecase()
	ctx := context.Background()
	bad := []SkillInput{
		{Name: "Bad", Title: "t", Description: "d", Body: "b"},
		{Name: "ok_name", Title: "  ", Description: "d", Body: "b"},
		{Name: "ok_name", Title: "t", Description: "d", Body: "b", Tools: []string{"Nope_Tool"}},
		{Name: "ok_name", Title: "t", Description: "d", Body: "b", Tools: []string{"bad name"}},
		{Name: "ok_name", Title: "t", Description: "d", Body: strings.Repeat("长", maxSkillBodyLen+1)},
	}
	for i, in := range bad {
		if _, err := uc.Create(ctx, in); reasonOf(err) != "AGENT_SKILL_INVALID" {
			t.Fatalf("case %d: error = %v, want AGENT_SKILL_INVALID", i, err)
		}
	}
	s, err := uc.Create(ctx, SkillInput{
		Name: "disk_full", Title: " 磁盘 ", Description: "d", Body: "b", Enabled: true,
		Tools: []string{"CmdbCIService_ListCIs", "CmdbCIService_ListCIs"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if s.Version != 1 || s.Title != "磁盘" || len(s.Tools) != 1 || !s.Enabled {
		t.Fatalf("created = %+v", s)
	}
	if _, err := uc.Create(ctx, SkillInput{Name: "disk_full", Title: "t", Description: "d", Body: "b"}); !errors.Is(err, ErrSkillNameExists) {
		t.Fatalf("duplicate name error = %v", err)
	}
}

// 更新：只有正文 / 建议工具变化才 +1 版本；标题变化不加版本；没变化不写；非法 ID 404。
func TestSkillUsecase_UpdateVersioning(t *testing.T) {
	t.Parallel()
	uc, repo := newSkillUsecase()
	ctx := context.Background()
	s, err := uc.Create(ctx, SkillInput{Name: "aa", Title: "t", Description: "d", Body: "b", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	title := "t2"
	got, err := uc.Update(ctx, s.ID, SkillUpdate{Title: &title})
	if err != nil || got.Version != 1 || got.Title != "t2" {
		t.Fatalf("title update = %+v, %v", got, err)
	}
	body := "b2"
	got, err = uc.Update(ctx, s.ID, SkillUpdate{Body: &body})
	if err != nil || got.Version != 2 {
		t.Fatalf("body update = %+v, %v", got, err)
	}
	tools := []string{"CmdbCIService_ListCIs"}
	got, err = uc.Update(ctx, s.ID, SkillUpdate{Tools: &tools})
	if err != nil || got.Version != 3 || len(got.Tools) != 1 {
		t.Fatalf("tools update = %+v, %v", got, err)
	}
	before := repo.skills[s.ID].UpdateTime
	time.Sleep(time.Millisecond)
	if _, err := uc.Update(ctx, s.ID, SkillUpdate{Body: &body}); err != nil {
		t.Fatal(err)
	}
	if repo.skills[s.ID].UpdateTime != before {
		t.Fatal("no-op update must not write")
	}
	if _, err := uc.Update(ctx, "not-a-uuid", SkillUpdate{Body: &body}); !errors.Is(err, ErrSkillNotFound) {
		t.Fatalf("invalid id error = %v", err)
	}
	if _, err := uc.Update(ctx, s.ID, SkillUpdate{Tools: &[]string{"Nope"}}); reasonOf(err) != "AGENT_SKILL_INVALID" {
		t.Fatalf("unknown tool error = %v", err)
	}
}

// 启停与删除；列表补显示名；关键字过长 400。
func TestSkillUsecase_EnableDeleteList(t *testing.T) {
	t.Parallel()
	uc, repo := newSkillUsecase()
	ctx := context.Background()
	s, err := uc.Create(ctx, SkillInput{Name: "aa", Title: "t", Description: "d", Body: "b", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	repo.skills[s.ID].UpdateUser = "u1"
	got, err := uc.SetEnabled(ctx, s.ID, false)
	if err != nil || got.Enabled || got.UpdateUserName != "张三" {
		t.Fatalf("SetEnabled = %+v, %v", got, err)
	}
	enabled := false
	items, total, err := uc.List(ctx, SkillFilter{Enabled: &enabled}, 1, 10)
	if err != nil || total != 1 || items[0].UpdateUserName != "张三" {
		t.Fatalf("List = %v, %d, %v", items, total, err)
	}
	if _, _, err := uc.List(ctx, SkillFilter{Keyword: strings.Repeat("k", maxSkillKeywordLen+1)}, 1, 10); reasonOf(err) != "AGENT_SKILL_INVALID" {
		t.Fatalf("long keyword error = %v", err)
	}
	if err := uc.Delete(ctx, s.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := uc.Get(ctx, s.ID); !errors.Is(err, ErrSkillNotFound) {
		t.Fatalf("deleted skill error = %v", err)
	}
	if err := uc.Delete(ctx, "x"); !errors.Is(err, ErrSkillNotFound) {
		t.Fatalf("invalid id delete error = %v", err)
	}
}

// 结论 schema 与模块：校验、版本递增、清空。
func TestSkillUsecase_SchemaAndModules(t *testing.T) {
	t.Parallel()
	uc, _ := newSkillUsecase()
	ctx := context.Background()
	if _, err := uc.Create(ctx, SkillInput{Name: "aa", Title: "t", Description: "d", Body: "b", OutputSchema: "not json"}); err == nil {
		t.Fatal("invalid schema must be rejected")
	}
	if _, err := uc.Create(ctx, SkillInput{Name: "aa", Title: "t", Description: "d", Body: "b", Modules: []string{"Bad Module"}}); err == nil {
		t.Fatal("invalid module name must be rejected")
	}
	s, err := uc.Create(ctx, SkillInput{Name: "aa", Title: "t", Description: "d", Body: "b", OutputSchema: ` {"type":"object"} `, Modules: []string{"monitor", "cmdb", "cmdb"}})
	if err != nil || string(s.OutputSchema) != `{"type":"object"}` || !slices.Equal(s.Modules, []string{"cmdb", "monitor"}) || s.Source != SkillSourceManual {
		t.Fatalf("created = %+v, %v", s, err)
	}
	empty := ""
	got, err := uc.Update(ctx, s.ID, SkillUpdate{OutputSchema: &empty})
	if err != nil || len(got.OutputSchema) != 0 || got.Version != 2 {
		t.Fatalf("clearing schema = %+v, %v", got, err)
	}
	modules := []string{}
	if got, err = uc.Update(ctx, s.ID, SkillUpdate{Modules: &modules}); err != nil || len(got.Modules) != 0 || got.Version != 3 {
		t.Fatalf("clearing modules = %+v, %v", got, err)
	}
}

// 蒸馏：模型输出解析（容忍代码块包裹、校验名字）；名字冲突时加序号；来源与来源运行记下、草稿停用。
func TestDistill_ParseAndCreate(t *testing.T) {
	t.Parallel()
	if _, err := parseDistilled("```json\n{\"name\":\"Disk_Full\",\"title\":\"磁盘满\",\"description\":\"d\",\"body\":\"b\",\"tools\":[\"A\"]}\n```"); err != nil {
		t.Fatalf("fenced JSON must parse: %v", err)
	}
	if _, err := parseDistilled(`{"name":"1bad","title":"t","description":"d","body":"b"}`); err == nil {
		t.Fatal("bad name must be rejected")
	}
	uc, repo := newSkillUsecase()
	ctx := context.Background()
	if _, err := uc.Create(ctx, SkillInput{Name: "disk_full", Title: "t", Description: "d", Body: "b"}); err != nil {
		t.Fatal(err)
	}
	h := newAgentHarness(t)
	d := h.enabledAgent(t, DefinitionInput{Name: "patrol", Title: "巡检", UserID: botUser})
	run, err := h.runs.Start(ctx, humanUser, d.ID, "巡检磁盘")
	if err != nil {
		t.Fatal(err)
	}
	h.runRepo.mu.Lock()
	h.runRepo.runs[run.ID].Status, h.runRepo.runs[run.ID].Result = RunSucceeded, "磁盘正常"
	h.runRepo.mu.Unlock()
	distill, err := NewDistillUsecase(&DistillDeps{Runs: h.runs, Skills: uc, Completer: completerStub(`{"name":"disk_full","title":"磁盘巡检","description":"检查磁盘使用率","body":"1. 查\n2. 判","tools":["T_Read"]}`)})
	if err != nil {
		t.Fatal(err)
	}
	skill, err := distill.Distill(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if skill.Name != "disk_full_2" || skill.Enabled || skill.Source != SkillSourceDistilled || skill.OriginRunID != run.ID || !strings.Contains(skill.Body, "蒸馏生成") {
		t.Fatalf("distilled = %+v", skill)
	}
	if _, ok := repo.skills[skill.ID]; !ok {
		t.Fatal("draft must be stored")
	}
	if _, err := distill.Distill(ctx, "018f3e1a-0000-7000-8000-00000000dead"); err == nil {
		t.Fatal("unknown run must fail")
	}
}

// completerStub 固定输出的一次性补全。
type completerStub string

func (c completerStub) Complete(context.Context, string, string, string, int) (string, error) {
	return string(c), nil
}
