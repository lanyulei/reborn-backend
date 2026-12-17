package data

import (
	"context"
	"encoding/json"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.RevisionRepo  = (*revisionRepo)(nil)
	_ biz.ReferenceRepo = (*referenceRepo)(nil)
)

// revisionColumns 修订查询列序。敏感变量的密文（secret_variables）不读出，只读已取值的名字。
const revisionColumns = `id::text, stack_id::text, seq, template_version_id::text, variables, secret_names, refs, upgrade, note,
	create_time, COALESCE(create_user::text, '')`

func scanRevision(scan func(dest ...any) error) (*biz.Revision, error) {
	var (
		r     biz.Revision
		vars  dbx.JSON[map[string]json.RawMessage]
		names dbx.JSON[[]string]
		refs  dbx.JSON[[]pc.ReferenceSnapshot]
	)
	if err := scan(&r.ID, &r.StackID, &r.Seq, &r.TemplateVersionID, &vars, &names, &refs, &r.Upgrade, &r.Note,
		&r.CreateTime, &r.CreateUser); err != nil {
		return nil, err
	}
	r.Variables, r.SecretNames, r.Refs = vars.V, names.V, refs.V
	return &r, nil
}

type revisionRepo struct {
	data *basedata.Data
}

// NewRevisionRepo new a revisionRepo.
func NewRevisionRepo(data *basedata.Data) *revisionRepo { return &revisionRepo{data: data} }

// Create implements biz.RevisionRepo。沿用（carryFrom 非空）时密文与名字在 SQL 里从同一个栈的那个修订原样复制：
// 密文不经过应用进程。序号取栈内最大值加一——调用方持有栈行的排它锁，唯一索引 uk_provision_revision_seq 兜底。
func (r *revisionRepo) Create(ctx context.Context, tx txrun.Tx, rev *biz.Revision, sealed []byte, carryFrom, actor string) error {
	if carryFrom != "" && sealed != nil {
		return fmt.Errorf("insert provision revision: sealed secrets and carry-over are mutually exclusive")
	}
	vars := rev.Variables
	if vars == nil {
		vars = map[string]json.RawMessage{}
	}
	refs := rev.Refs
	if refs == nil {
		refs = []pc.ReferenceSnapshot{}
	}
	err := tx.QueryRow(ctx,
		`INSERT INTO provision_revision (id, stack_id, seq, template_version_id, variables, secret_variables, secret_names,
		   refs, upgrade, note, create_user)
		 SELECT $1, $2, COALESCE((SELECT max(seq) FROM provision_revision WHERE stack_id = $2), 0) + 1, $3, $4,
		        CASE WHEN $10::uuid IS NULL THEN $5::bytea ELSE c.secret_variables END,
		        CASE WHEN $10::uuid IS NULL THEN $6::jsonb ELSE COALESCE(c.secret_names, '[]'::jsonb) END,
		        $7, $8, $9, $11
		   FROM (SELECT 1) one
		   LEFT JOIN provision_revision c ON c.id = $10::uuid AND c.stack_id = $2
		 RETURNING seq`,
		rev.ID, rev.StackID, rev.TemplateVersionID, dbx.JSON[map[string]json.RawMessage]{V: vars}, sealed,
		dbx.JSON[[]string]{V: orEmpty(rev.SecretNames)}, dbx.JSON[[]pc.ReferenceSnapshot]{V: refs},
		rev.Upgrade, rev.Note, dbx.NilIfEmpty(carryFrom), dbx.NilIfEmpty(actor)).Scan(&rev.Seq)
	if err != nil {
		return fmt.Errorf("insert provision revision: %w", err)
	}
	return nil
}

// Get implements biz.RevisionRepo.
func (r *revisionRepo) Get(ctx context.Context, id string) (*biz.Revision, error) {
	item, err := scanRevision(queryer(ctx, r.data).QueryRow(ctx,
		"SELECT "+revisionColumns+" FROM provision_revision WHERE id = $1", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get provision revision")
	}
	return item, nil
}

// Latest implements biz.RevisionRepo.
func (r *revisionRepo) Latest(ctx context.Context, stackID string) (*biz.Revision, error) {
	item, err := scanRevision(queryer(ctx, r.data).QueryRow(ctx,
		"SELECT "+revisionColumns+" FROM provision_revision WHERE stack_id = $1 ORDER BY seq DESC LIMIT 1", stackID).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get latest provision revision")
	}
	return item, nil
}

// List implements biz.RevisionRepo.
func (r *revisionRepo) List(ctx context.Context, stackID string, page, pageSize int64) ([]*biz.Revision, int64, error) {
	items := make([]*biz.Revision, 0, pageSize)
	total, err := dbx.Page(ctx, queryer(ctx, r.data), dbx.PageQuery{
		Name: "provision revisions", Select: revisionColumns, From: "provision_revision",
		Where: dbx.Where().And("stack_id = ?", stackID),
		Sort:  dbx.Sort{"": "seq DESC"}, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			item, err := scanRevision(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, item)
			return nil
		},
	})
	return items, total, err
}

type referenceRepo struct {
	data *basedata.Data
}

// NewReferenceRepo new a referenceRepo.
func NewReferenceRepo(data *basedata.Data) *referenceRepo { return &referenceRepo{data: data} }

// referenceGraphLock 改引用图的事务级建议锁键。
const referenceGraphLock = "provision:stack_reference:graph"

// List implements biz.ReferenceRepo.
func (r *referenceRepo) List(ctx context.Context, stackID string) ([]biz.Reference, error) {
	rows, err := queryer(ctx, r.data).Query(ctx,
		`SELECT variable, source_stack_id::text, output FROM provision_stack_reference WHERE stack_id = $1 ORDER BY variable`, stackID)
	if err != nil {
		return nil, fmt.Errorf("list provision stack references: %w", err)
	}
	defer rows.Close()
	refs := make([]biz.Reference, 0, 8)
	for rows.Next() {
		var ref biz.Reference
		if err := rows.Scan(&ref.Variable, &ref.SourceStackID, &ref.Output); err != nil {
			return nil, fmt.Errorf("scan provision stack reference: %w", err)
		}
		refs = append(refs, ref)
	}
	return refs, rows.Err()
}

// LockGraph implements biz.ReferenceRepo.
func (r *referenceRepo) LockGraph(ctx context.Context, tx txrun.Tx) error {
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", referenceGraphLock); err != nil {
		return fmt.Errorf("lock provision reference graph: %w", err)
	}
	return nil
}

// Replace implements biz.ReferenceRepo。整组替换：先删后插，一条 INSERT 带全部行（unnest）。
func (r *referenceRepo) Replace(ctx context.Context, tx txrun.Tx, stackID string, refs []biz.Reference, actor string) error {
	if _, err := tx.Exec(ctx, "DELETE FROM provision_stack_reference WHERE stack_id = $1", stackID); err != nil {
		return fmt.Errorf("clear provision stack references: %w", err)
	}
	if len(refs) == 0 {
		return nil
	}
	ids := make([]string, len(refs))
	vars := make([]string, len(refs))
	sources := make([]string, len(refs))
	outputs := make([]string, len(refs))
	for i, ref := range refs {
		id, err := idgen.NewID()
		if err != nil {
			return fmt.Errorf("new provision stack reference id: %w", err)
		}
		ids[i], vars[i], sources[i], outputs[i] = id, ref.Variable, ref.SourceStackID, ref.Output
	}
	_, err := tx.Exec(ctx,
		`INSERT INTO provision_stack_reference (id, stack_id, variable, source_stack_id, output, create_user)
		 SELECT u.id, $2, u.variable, u.source, u.output, $6
		   FROM unnest($1::uuid[], $3::text[], $4::uuid[], $5::text[]) AS u(id, variable, source, output)`,
		ids, stackID, vars, sources, outputs, dbx.NilIfEmpty(actor))
	switch {
	case dbx.IsForeignKeyViolation(err):
		return biz.Invalid("a referenced stack does not exist")
	case dbx.IsUniqueViolation(err, "uk_provision_stack_reference_variable"):
		return biz.Invalid("a variable can only reference one output")
	case err != nil:
		return fmt.Errorf("insert provision stack references: %w", err)
	}
	return nil
}

// Edges implements biz.ReferenceRepo.
func (r *referenceRepo) Edges(ctx context.Context, stackIDs []string) (map[string][]string, error) {
	edges := make(map[string][]string, len(stackIDs))
	if len(stackIDs) == 0 {
		return edges, nil
	}
	rows, err := queryer(ctx, r.data).Query(ctx,
		`SELECT DISTINCT r.stack_id::text, r.source_stack_id::text
		   FROM provision_stack_reference r
		   JOIN provision_stack u ON u.id = r.stack_id AND u.delete_time IS NULL
		   JOIN provision_stack d ON d.id = r.source_stack_id AND d.delete_time IS NULL
		  WHERE r.stack_id = ANY($1::uuid[])`, stackIDs)
	if err != nil {
		return nil, fmt.Errorf("list provision reference edges: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var from, to string
		if err := rows.Scan(&from, &to); err != nil {
			return nil, fmt.Errorf("scan provision reference edge: %w", err)
		}
		edges[from] = append(edges[from], to)
	}
	return edges, rows.Err()
}

// Dependents implements biz.ReferenceRepo.
func (r *referenceRepo) Dependents(ctx context.Context, stackID string, includeDestroyed bool) (int, error) {
	var n int
	err := queryer(ctx, r.data).QueryRow(ctx,
		`SELECT count(DISTINCT r.stack_id)
		   FROM provision_stack_reference r
		   JOIN provision_stack u ON u.id = r.stack_id AND u.delete_time IS NULL
		  WHERE r.source_stack_id = $1 AND ($2 OR u.status <> $3)`, stackID, includeDestroyed, pc.StackDestroyed).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("count provision stack dependents: %w", err)
	}
	return n, nil
}

// ReferencedBy implements biz.ReferenceRepo。只看未删除、未销毁的上层栈：已销毁的栈不会再拿这些输出去做计划。
func (r *referenceRepo) ReferencedBy(ctx context.Context, stackID string, outputs []string) ([]biz.ReferenceTo, error) {
	rows, err := queryer(ctx, r.data).Query(ctx,
		`SELECT u.id::text, u.name, r.variable, r.output, COALESCE(u.project_id::text, '')
		   FROM provision_stack_reference r
		   JOIN provision_stack u ON u.id = r.stack_id AND u.delete_time IS NULL AND u.status <> $2
		  WHERE r.source_stack_id = $1 AND ($3::text[] IS NULL OR r.output = ANY($3::text[]))
		  ORDER BY u.name, r.variable`, stackID, pc.StackDestroyed, nilIfEmptyTexts(outputs))
	if err != nil {
		return nil, fmt.Errorf("list provision stack dependents: %w", err)
	}
	defer rows.Close()
	out := make([]biz.ReferenceTo, 0, 8)
	for rows.Next() {
		var to biz.ReferenceTo
		if err := rows.Scan(&to.StackID, &to.StackName, &to.Variable, &to.Output, &to.ProjectID); err != nil {
			return nil, fmt.Errorf("scan provision stack dependent: %w", err)
		}
		out = append(out, to)
	}
	return out, rows.Err()
}

// nilIfEmptyTexts 空切片换成 NULL（`IS NULL` 即不限），供 `= ANY($n::text[])` 的可选过滤用。
func nilIfEmptyTexts(v []string) any {
	if len(v) == 0 {
		return nil
	}
	return v
}
