package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	basedata "github.com/lanyulei/reborn/backend/ai/internal/data"

	"github.com/jackc/pgx/v5"
)

var _ biz.SkillStore = (*skillStore)(nil)

// skillIndexTTL 技能索引的缓存时长：每轮对话开始都要取索引，不必每次都查库；管理员改了技能最多晚这么久生效。
const skillIndexTTL = 30 * time.Second

// skillStore 技能来源：只读 core 管理的 agent_skill 表（ai_plane_role 只有 SELECT）。索引按 TTL 缓存在进程内
// （只读缓存，正确性不依赖各实例一致）；正文按需单行读取、不缓存。
type skillStore struct {
	data *basedata.Data
	now  func() time.Time

	mu      sync.Mutex
	index   []biz.SkillSummary
	fetched time.Time
}

// NewSkillStore new a skillStore.
func NewSkillStore(data *basedata.Data) *skillStore {
	return &skillStore{data: data, now: time.Now}
}

// ListEnabled implements biz.SkillStore：启用的技能摘要（名称升序），带 TTL 缓存。锁只护缓存的读写，不在持锁状态下查库
// （缓存过期的瞬间并发的几轮各查一次，结果一致、代价一次索引查询）。
func (s *skillStore) ListEnabled(ctx context.Context) ([]biz.SkillSummary, error) {
	if cached, ok := s.cached(); ok {
		return cached, nil
	}
	rows, err := s.data.Pool.Query(ctx,
		"SELECT name, title, description, tools, modules FROM agent_skill WHERE delete_time IS NULL AND enabled ORDER BY name")
	if err != nil {
		return nil, fmt.Errorf("list enabled agent skills: %w", err)
	}
	defer rows.Close()
	items := make([]biz.SkillSummary, 0, 16)
	for rows.Next() {
		var (
			item           biz.SkillSummary
			tools, modules []byte
		)
		if err := rows.Scan(&item.Name, &item.Title, &item.Description, &tools, &modules); err != nil {
			return nil, fmt.Errorf("scan agent skill: %w", err)
		}
		if err := json.Unmarshal(tools, &item.Tools); err != nil {
			return nil, fmt.Errorf("decode tools of skill %s: %w", item.Name, err)
		}
		if err := json.Unmarshal(modules, &item.Modules); err != nil {
			return nil, fmt.Errorf("decode modules of skill %s: %w", item.Name, err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list enabled agent skills: %w", err)
	}
	s.mu.Lock()
	s.index, s.fetched = items, s.now()
	s.mu.Unlock()
	return cloneSummaries(items), nil
}

// cached 未过期的索引副本。
func (s *skillStore) cached() ([]biz.SkillSummary, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.index == nil || s.now().Sub(s.fetched) >= skillIndexTTL {
		return nil, false
	}
	return cloneSummaries(s.index), true
}

// GetEnabled implements biz.SkillStore：按名取启用的技能（含正文）。
func (s *skillStore) GetEnabled(ctx context.Context, name string) (*biz.Skill, error) {
	var (
		skill                  biz.Skill
		tools, modules, schema []byte
	)
	err := s.data.Pool.QueryRow(ctx,
		"SELECT name, title, description, tools, modules, output_schema, body, version FROM agent_skill WHERE name = $1 AND delete_time IS NULL AND enabled", name).
		Scan(&skill.Name, &skill.Title, &skill.Description, &tools, &modules, &schema, &skill.Body, &skill.Version)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, biz.ErrSkillNotFound
		}
		return nil, fmt.Errorf("get agent skill: %w", err)
	}
	if err := json.Unmarshal(tools, &skill.Tools); err != nil {
		return nil, fmt.Errorf("decode tools of skill %s: %w", name, err)
	}
	if err := json.Unmarshal(modules, &skill.Modules); err != nil {
		return nil, fmt.Errorf("decode modules of skill %s: %w", name, err)
	}
	if schema != nil {
		skill.OutputSchema = json.RawMessage(schema)
	}
	return &skill, nil
}

// cloneSummaries 返回索引的副本（切片与其中的工具名切片都不外泄）。
func cloneSummaries(in []biz.SkillSummary) []biz.SkillSummary {
	out := make([]biz.SkillSummary, len(in))
	for i, s := range in {
		out[i] = s
		out[i].Tools = append([]string(nil), s.Tools...)
		out[i].Modules = append([]string(nil), s.Modules...)
	}
	return out
}
