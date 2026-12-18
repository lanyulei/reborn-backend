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

// templateColumns 模板的列序（t = provision_template）；带最新版本与版本数（服务目录与申请表单要用）。
const templateColumns = `t.id::text, t.name, t.layer, t.category, t.description, t.builtin, t.apply_roles, t.enabled, t.version,
	t.create_time, t.update_time,
	COALESCE((SELECT v.id::text FROM provision_template_version v WHERE v.template_id = t.id ORDER BY v.create_time DESC, v.id DESC LIMIT 1), ''),
	COALESCE((SELECT v.label FROM provision_template_version v WHERE v.template_id = t.id ORDER BY v.create_time DESC, v.id DESC LIMIT 1), ''),
	(SELECT count(*) FROM provision_template_version v WHERE v.template_id = t.id)`

func scanTemplate(scan func(dest ...any) error) (*biz.Template, error) {
	var t biz.Template
	var roles dbx.JSON[[]string]
	if err := scan(&t.ID, &t.Name, &t.Layer, &t.Category, &t.Description, &t.Builtin, &roles, &t.Enabled, &t.Version,
		&t.CreateTime, &t.UpdateTime, &t.LatestVersionID, &t.LatestLabel, &t.VersionCount); err != nil {
		return nil, err
	}
	t.ApplyRoles = roles.V
	return &t, nil
}

type templateRepo struct {
	data *basedata.Data
}

// NewTemplateRepo new a templateRepo.
func NewTemplateRepo(data *basedata.Data) *templateRepo { return &templateRepo{data: data} }

// List implements biz.TemplateRepo。keyword 匹配名称与说明；builtinOnly 只列内置的（服务目录把它们单列）。
func (r *templateRepo) List(ctx context.Context, f biz.TemplateFilter) ([]*biz.Template, int64, error) {
	page, pageSize := f.Page, f.PageSize
	cond := dbx.Where().Alive().Keyword([]string{"t.name", "t.description"}, f.Keyword)
	if f.Layer != "" {
		cond.And("t.layer = ?", f.Layer)
	}
	if f.Category != "" {
		cond.And("t.category = ?", f.Category)
	}
	if f.BuiltinOnly {
		cond.And("t.builtin = true")
	}
	if f.EnabledOnly {
		cond.And("t.enabled = true")
	}
	items := make([]*biz.Template, 0, pageSize)
	total, err := dbx.Page(ctx, queryer(ctx, r.data), dbx.PageQuery{
		Name: "provision templates", Select: templateColumns, From: "provision_template t", Where: cond,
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
		"SELECT "+templateColumns+" FROM provision_template t WHERE t.id = $1 AND t.delete_time IS NULL", id).Scan)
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
		`INSERT INTO provision_template (id, name, layer, category, description, builtin, apply_roles, enabled, create_user, update_user)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $9)`,
		t.ID, t.Name, t.Layer, t.Category, t.Description, t.Builtin, dbx.JSON[[]string]{V: orEmpty(t.ApplyRoles)}, t.Enabled, dbx.NilIfEmpty(actor))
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
		`UPDATE provision_template SET name = $2, layer = $3, category = $4, description = $5, apply_roles = $6, enabled = $7,
		   version = version + 1, update_time = now(), update_user = $8
		 WHERE id = $1`,
		t.ID, t.Name, t.Layer, t.Category, t.Description, dbx.JSON[[]string]{V: orEmpty(t.ApplyRoles)}, t.Enabled, dbx.NilIfEmpty(actor))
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
	run_timeout_s, create_time, COALESCE(create_user::text, ''),
	pricing, validate_status, COALESCE(validate_run_id::text, ''), validate_report, validate_time`
	versionColumns = versionHead + `, files`
)

func scanVersion(scan func(dest ...any) error, withFiles bool) (*biz.TemplateVersion, error) {
	var (
		v         biz.TemplateVersion
		variables dbx.JSON[[]pc.Variable]
		providers dbx.JSON[[]string]
		protected dbx.JSON[[]string]
		files     dbx.JSON[map[string]string]
		pricing   dbx.JSON[*pc.Pricing]
		report    dbx.JSON[[]pc.Diagnostic]
	)
	dest := []any{
		&v.ID, &v.TemplateID, &v.Label, &v.Note, &v.FilesSHA256, &variables, &providers, &protected, &v.RunTimeoutS,
		&v.CreateTime, &v.CreateUser, &pricing, &v.ValidateStatus, &v.ValidateRunID, &report, &v.ValidateTime,
	}
	if withFiles {
		dest = append(dest, &files)
	}
	if err := scan(dest...); err != nil {
		return nil, err
	}
	v.Variables, v.Providers, v.ProtectedTypes, v.Files = variables.V, providers.V, protected.V, files.V
	v.Pricing, v.ValidateReport = pricing.V, report.V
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
	// validate_status：需要校验的写成「校验中」（调用方随即建校验运行）；nil 表示不校验（迁移预置的内置模板
	// 在预置迁移里另建校验运行）。
	status := v.ValidateStatus
	if status == "" {
		status = biz.ValidateNone
	}
	_, err := tx.Exec(ctx,
		`INSERT INTO provision_template_version (id, template_id, label, note, files, files_sha256, variables, providers,
		   protected_types, run_timeout_s, create_user, pricing, validate_status)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)`,
		v.ID, v.TemplateID, v.Label, v.Note, dbx.JSON[map[string]string]{V: v.Files}, v.FilesSHA256,
		dbx.JSON[[]pc.Variable]{V: variables}, dbx.JSON[[]string]{V: orEmpty(v.Providers)},
		dbx.JSON[[]string]{V: orEmpty(v.ProtectedTypes)}, v.RunTimeoutS, dbx.NilIfEmpty(actor),
		dbx.JSON[*pc.Pricing]{V: v.Pricing}, status)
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

// StartValidation implements biz.TemplateVersionRepo。
func (r *templateVersionRepo) StartValidation(ctx context.Context, tx txrun.Tx, versionID, runID string) (bool, error) {
	n, err := tx.Exec(ctx,
		`UPDATE provision_template_version SET validate_status = $3, validate_run_id = $2::uuid
		 WHERE id = $1 AND (validate_status IS NULL OR validate_status <> $3)`, versionID, runID, biz.ValidatePending)
	if err != nil {
		return false, fmt.Errorf("start provision template validation: %w", err)
	}
	return n == 1, nil
}

// FinishValidation implements biz.TemplateVersionRepo。
func (r *templateVersionRepo) FinishValidation(ctx context.Context, tx txrun.Tx, versionID, runID, status string, report []pc.Diagnostic) error {
	n, err := tx.Exec(ctx,
		`UPDATE provision_template_version SET validate_status = $3, validate_report = $4::jsonb, validate_time = now()
		 WHERE id = $1 AND validate_run_id = $2::uuid`, versionID, runID, status,
		dbx.JSON[[]pc.Diagnostic]{V: orEmptyDiag(report)})
	if err != nil {
		return fmt.Errorf("finish provision template validation: %w", err)
	}
	if n != 1 {
		// 这条运行已被后发起的校验取代：结果丢弃（页面上以最新一次为准）。
		return biz.ErrNotFound
	}
	return nil
}

// SavePricing implements biz.TemplateVersionRepo。
func (r *templateVersionRepo) SavePricing(ctx context.Context, tx txrun.Tx, versionID string, p *pc.Pricing) error {
	if _, err := tx.Exec(ctx, `UPDATE provision_template_version SET pricing = $2 WHERE id = $1`, versionID,
		dbx.JSON[*pc.Pricing]{V: p}); err != nil {
		return fmt.Errorf("save provision template pricing: %w", err)
	}
	return nil
}

// orEmptyDiag nil 诊断换成空数组。
func orEmptyDiag(d []pc.Diagnostic) []pc.Diagnostic {
	if d == nil {
		return []pc.Diagnostic{}
	}
	return d
}

// orEmpty nil 切片换成空切片：jsonb 列写 `[]` 而不是 JSON null。
func orEmpty(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}
