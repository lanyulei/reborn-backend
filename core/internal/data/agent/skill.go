// Package data 是智能体域（agent）的仓储实现：技能表 agent_skill 的读写。
package data

import (
	"context"
	"encoding/json"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

// 编译期断言锁住 biz 契约。
var _ biz.SkillRepo = (*skillRepo)(nil)

// skillUniqueErrors 唯一约束名 → 业务哨兵。
var skillUniqueErrors = map[string]error{"uk_agent_skill_name": biz.ErrSkillNameExists}

// skillColumns 技能查询列序（不含正文），与 scanSkill 对应。
const skillColumns = "id::text, name, title, description, tools, enabled, version, " +
	"COALESCE(create_user::text, ''), COALESCE(update_user::text, ''), create_time, update_time, " +
	"output_schema, modules, source, COALESCE(origin_run_id::text, '')"

// scanSkill 按列序扫描一行技能；withBody 时正文列在最后。
func scanSkill(scan func(dest ...any) error, withBody bool) (*biz.Skill, error) {
	var (
		s                      biz.Skill
		tools, schema, modules []byte
	)
	dest := []any{
		&s.ID, &s.Name, &s.Title, &s.Description, &tools, &s.Enabled, &s.Version, &s.CreateUser, &s.UpdateUser, &s.CreateTime, &s.UpdateTime,
		&schema, &modules, &s.Source, &s.OriginRunID,
	}
	if withBody {
		dest = append(dest, &s.Body)
	}
	if err := scan(dest...); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(tools, &s.Tools); err != nil {
		return nil, fmt.Errorf("decode tools of skill %s: %w", s.Name, err)
	}
	if s.Tools == nil {
		s.Tools = []string{}
	}
	if err := json.Unmarshal(modules, &s.Modules); err != nil {
		return nil, fmt.Errorf("decode modules of skill %s: %w", s.Name, err)
	}
	if s.Modules == nil {
		s.Modules = []string{}
	}
	if schema != nil {
		s.OutputSchema = json.RawMessage(schema)
	}
	return &s, nil
}

// encodeTools 建议工具数组的 jsonb 编码（nil 也编码为 []）。
func encodeTools(tools []string) (string, error) {
	if tools == nil {
		tools = []string{}
	}
	raw, err := json.Marshal(tools)
	if err != nil {
		return "", fmt.Errorf("encode skill tools: %w", err)
	}
	return string(raw), nil
}

// skillRepo 技能仓储的 PostgreSQL 实现。
type skillRepo struct {
	data *basedata.Data
}

// NewSkillRepo new a skillRepo.
func NewSkillRepo(data *basedata.Data) *skillRepo {
	return &skillRepo{data: data}
}

// Create implements biz.SkillWriter.
func (r *skillRepo) Create(ctx context.Context, s *biz.Skill) error {
	tools, err := encodeTools(s.Tools)
	if err != nil {
		return err
	}
	modules, err := encodeTools(s.Modules)
	if err != nil {
		return err
	}
	source := s.Source
	if source == "" {
		source = biz.SkillSourceManual
	}
	if _, err := r.data.Pool.Exec(ctx,
		`INSERT INTO agent_skill (id, name, title, description, body, tools, enabled, version, create_user, update_user, create_time, update_time,
		   output_schema, modules, source, origin_run_id)
		 VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, 1, $8, $8, now(), now(), $9::jsonb, $10::jsonb, $11, $12::uuid)`,
		s.ID, s.Name, s.Title, s.Description, s.Body, tools, s.Enabled, basedata.OperatorArg(ctx),
		dbx.NilIfEmpty(string(s.OutputSchema)), modules, source, dbx.NilIfEmpty(s.OriginRunID)); err != nil {
		return dbx.MapUniqueViolation(fmt.Errorf("insert agent skill: %w", err), skillUniqueErrors)
	}
	return nil
}

// Mutate implements biz.SkillWriter：FOR UPDATE 锁行读当前值 → 用例层算改动 → 同一事务写回。
func (r *skillRepo) Mutate(ctx context.Context, id string, mutate func(current *biz.Skill) (*biz.SkillMutation, error)) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		current, err := scanSkill(tx.QueryRow(ctx,
			"SELECT "+skillColumns+", body FROM agent_skill WHERE id = $1 AND delete_time IS NULL FOR UPDATE", id).Scan, true)
		if err != nil {
			return dbx.OrNotFoundf(err, biz.ErrSkillNotFound, "lock agent skill")
		}
		m, err := mutate(current)
		if err != nil {
			return err
		}
		if m.Skip {
			return nil
		}
		tools, err := encodeTools(m.Next.Tools)
		if err != nil {
			return err
		}
		modules, err := encodeTools(m.Next.Modules)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`UPDATE agent_skill
			 SET title = $2, description = $3, body = $4, tools = $5::jsonb, enabled = $6,
			     version = version + CASE WHEN $7::boolean THEN 1 ELSE 0 END,
			     update_user = $8, update_time = now(), output_schema = $9::jsonb, modules = $10::jsonb
			 WHERE id = $1`,
			id, m.Next.Title, m.Next.Description, m.Next.Body, tools, m.Next.Enabled, m.BumpVersion, basedata.OperatorArg(ctx),
			dbx.NilIfEmpty(string(m.Next.OutputSchema)), modules); err != nil {
			return fmt.Errorf("update agent skill: %w", err)
		}
		return nil
	})
}

// SoftDelete implements biz.SkillWriter.
func (r *skillRepo) SoftDelete(ctx context.Context, id string) error {
	tag, err := r.data.Pool.Exec(ctx,
		"UPDATE agent_skill SET delete_time = now(), update_user = $2, update_time = now() WHERE id = $1 AND delete_time IS NULL",
		id, basedata.OperatorArg(ctx))
	if err != nil {
		return fmt.Errorf("delete agent skill: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrSkillNotFound
	}
	return nil
}

// Get implements biz.SkillReader（含正文）。
func (r *skillRepo) Get(ctx context.Context, id string) (*biz.Skill, error) {
	s, err := scanSkill(r.data.Pool.QueryRow(ctx,
		"SELECT "+skillColumns+", body FROM agent_skill WHERE id = $1 AND delete_time IS NULL", id).Scan, true)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrSkillNotFound, "get agent skill")
	}
	return s, nil
}

// List implements biz.SkillReader（不含正文），按名称升序。
func (r *skillRepo) List(ctx context.Context, filter biz.SkillFilter, page, pageSize int64) ([]*biz.Skill, int64, error) {
	cond := dbx.Where().Alive().Keyword([]string{"name", "title", "description"}, filter.Keyword)
	if filter.Enabled != nil {
		cond.And("enabled = ?", *filter.Enabled)
	}
	items := make([]*biz.Skill, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "agent skills", Select: skillColumns, From: "agent_skill", Where: cond,
		Sort: dbx.Sort{"": "name"}, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			s, err := scanSkill(rows.Scan, false)
			if err != nil {
				return err
			}
			items = append(items, s)
			return nil
		},
	})
	if err != nil {
		return nil, 0, err
	}
	return items, total, nil
}
