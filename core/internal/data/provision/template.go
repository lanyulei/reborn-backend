package data

import (
	"context"
	"errors"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.TemplateRepo        = (*templateRepo)(nil)
	_ biz.TemplateVersionRepo = (*templateVersionRepo)(nil)
)

const templateColumns = `id::text, name, layer, description, enabled, version, create_time, update_time`

func scanTemplate(scan func(dest ...any) error) (*biz.Template, error) {
	var t biz.Template
	if err := scan(&t.ID, &t.Name, &t.Layer, &t.Description, &t.Enabled, &t.Version, &t.CreateTime, &t.UpdateTime); err != nil {
		return nil, err
	}
	return &t, nil
}

type templateRepo struct {
	data *basedata.Data
}

// NewTemplateRepo new a templateRepo.
func NewTemplateRepo(data *basedata.Data) *templateRepo { return &templateRepo{data: data} }

// List implements biz.TemplateRepo.
func (r *templateRepo) List(ctx context.Context, keyword, layer string, page, pageSize int64) ([]*biz.Template, int64, error) {
	cond := dbx.Where().Alive().Keyword([]string{"name", "description"}, keyword)
	if layer != "" {
		cond.And("layer = ?", layer)
	}
	items := make([]*biz.Template, 0, pageSize)
	total, err := dbx.Page(ctx, queryer(ctx, r.data), dbx.PageQuery{
		Name: "provision templates", Select: templateColumns, From: "provision_template", Where: cond,
		Sort: dbx.NewestFirst, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			item, err := scanTemplate(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, item)
			return nil
		},
	})
	return items, total, err
}

// Get implements biz.TemplateRepo.
func (r *templateRepo) Get(ctx context.Context, id string) (*biz.Template, error) {
	item, err := scanTemplate(queryer(ctx, r.data).QueryRow(ctx,
		"SELECT "+templateColumns+" FROM provision_template WHERE id = $1 AND delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get provision template")
	}
	return item, nil
}

func templateWriteErr(err error, what string) error {
	if dbx.IsUniqueViolation(err, "uk_provision_template_name") {
		return biz.ErrNameExists
	}
	return fmt.Errorf("%s provision template: %w", what, err)
}

// Create implements biz.TemplateRepo.
func (r *templateRepo) Create(ctx context.Context, tx txrun.Tx, t *biz.Template, actor string) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO provision_template (id, name, layer, description, enabled, create_user, update_user)
		 VALUES ($1, $2, $3, $4, $5, $6, $6)`,
		t.ID, t.Name, t.Layer, t.Description, t.Enabled, dbx.NilIfEmpty(actor))
	if err != nil {
		return templateWriteErr(err, "insert")
	}
	return nil
}

// Update implements biz.TemplateRepo.
func (r *templateRepo) Update(ctx context.Context, tx txrun.Tx, t *biz.Template, expectVersion int32, actor string) error {
	if err := lockVersion(ctx, tx, "provision_template", t.ID, expectVersion); err != nil {
		return err
	}
	_, err := tx.Exec(ctx,
		`UPDATE provision_template SET name = $2, layer = $3, description = $4, enabled = $5,
		   version = version + 1, update_time = now(), update_user = $6
		 WHERE id = $1`,
		t.ID, t.Name, t.Layer, t.Description, t.Enabled, dbx.NilIfEmpty(actor))
	if err != nil {
		return templateWriteErr(err, "update")
	}
	return nil
}

// Delete implements biz.TemplateRepo.
func (r *templateRepo) Delete(ctx context.Context, tx txrun.Tx, id, actor string) error {
	return softDelete(ctx, tx, "provision_template", "template_id", id, actor, "the template is still used by stacks")
}

// versionHead 模板版本的列表列序（不含文件内容）；versionColumns 追加文件内容。
const (
	versionHead = `id::text, template_id::text, label, note, files_sha256::text, variables, providers, protected_types,
	run_timeout_s, create_time, COALESCE(create_user::text, '')`
	versionColumns = versionHead + `, files`
)

func scanVersion(scan func(dest ...any) error, withFiles bool) (*biz.TemplateVersion, error) {
	var (
		v         biz.TemplateVersion
		variables dbx.JSON[[]pc.Variable]
		providers dbx.JSON[[]string]
		protected dbx.JSON[[]string]
		files     dbx.JSON[map[string]string]
	)
	dest := []any{&v.ID, &v.TemplateID, &v.Label, &v.Note, &v.FilesSHA256, &variables, &providers, &protected, &v.RunTimeoutS, &v.CreateTime, &v.CreateUser}
	if withFiles {
		dest = append(dest, &files)
	}
	if err := scan(dest...); err != nil {
		return nil, err
	}
	v.Variables, v.Providers, v.ProtectedTypes, v.Files = variables.V, providers.V, protected.V, files.V
	return &v, nil
}

type templateVersionRepo struct {
	data *basedata.Data
}

// NewTemplateVersionRepo new a templateVersionRepo.
func NewTemplateVersionRepo(data *basedata.Data) *templateVersionRepo {
	return &templateVersionRepo{data: data}
}

// Create implements biz.TemplateVersionRepo.
func (r *templateVersionRepo) Create(ctx context.Context, tx txrun.Tx, v *biz.TemplateVersion, actor string) error {
	if err := lockAlive(ctx, tx, "provision_template", v.TemplateID, "FOR SHARE"); err != nil {
		return dbx.OrNotFoundf(err, biz.ErrNotFound, "lock provision template")
	}
	variables := v.Variables
	if variables == nil {
		variables = []pc.Variable{}
	}
	_, err := tx.Exec(ctx,
		`INSERT INTO provision_template_version (id, template_id, label, note, files, files_sha256, variables, providers,
		   protected_types, run_timeout_s, create_user)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
		v.ID, v.TemplateID, v.Label, v.Note, dbx.JSON[map[string]string]{V: v.Files}, v.FilesSHA256,
		dbx.JSON[[]pc.Variable]{V: variables}, dbx.JSON[[]string]{V: orEmpty(v.Providers)},
		dbx.JSON[[]string]{V: orEmpty(v.ProtectedTypes)}, v.RunTimeoutS, dbx.NilIfEmpty(actor))
	if dbx.IsUniqueViolation(err, "uk_provision_template_version_label") {
		return biz.ErrNameExists
	}
	if err != nil {
		return fmt.Errorf("insert provision template version: %w", err)
	}
	return nil
}

// List implements biz.TemplateVersionRepo.
func (r *templateVersionRepo) List(ctx context.Context, templateID string, page, pageSize int64) ([]*biz.TemplateVersion, int64, error) {
	items := make([]*biz.TemplateVersion, 0, pageSize)
	total, err := dbx.Page(ctx, queryer(ctx, r.data), dbx.PageQuery{
		Name: "provision template versions", Select: versionHead, From: "provision_template_version",
		Where: dbx.Where().And("template_id = ?", templateID),
		Sort:  dbx.NewestFirst, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			item, err := scanVersion(rows.Scan, false)
			if err != nil {
				return err
			}
			items = append(items, item)
			return nil
		},
	})
	return items, total, err
}

// Get implements biz.TemplateVersionRepo.
func (r *templateVersionRepo) Get(ctx context.Context, id string) (*biz.TemplateVersion, error) {
	item, err := scanVersion(queryer(ctx, r.data).QueryRow(ctx,
		"SELECT "+versionColumns+" FROM provision_template_version WHERE id = $1", id).Scan, true)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get provision template version: %w", err)
	}
	return item, nil
}

// orEmpty nil 切片换成空切片：jsonb 列写 `[]` 而不是 JSON null。
func orEmpty(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}
