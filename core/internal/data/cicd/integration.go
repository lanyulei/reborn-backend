package data

import (
	"context"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.CredentialRepo = (*credentialRepo)(nil)
	_ biz.ScmSourceRepo  = (*scmSourceRepo)(nil)
	_ biz.RegistryRepo   = (*registryRepo)(nil)
)

// ---------------------------------------------------------------------------
// 凭据
// ---------------------------------------------------------------------------

type credentialRepo struct {
	data *basedata.Data
}

// NewCredentialRepo new a credentialRepo.
func NewCredentialRepo(data *basedata.Data) *credentialRepo { return &credentialRepo{data: data} }

//nolint:gosec // G101 误报：这是列名清单，不含凭据
const credentialColumns = `id::text, COALESCE(project_id::text, ''), name, kind, username, protected, description, version, create_time, update_time, COALESCE(update_user::text, '')`

func scanCredential(scan func(dest ...any) error) (*biz.Credential, error) {
	var c biz.Credential
	if err := scan(&c.ID, &c.ProjectID, &c.Name, &c.Kind, &c.Username, &c.Protected, &c.Description, &c.Version, &c.CreateTime, &c.UpdateTime, &c.UpdateUser); err != nil {
		return nil, err
	}
	return &c, nil
}

// List implements biz.CredentialRepo.
func (r *credentialRepo) List(ctx context.Context, projectID, keyword string) ([]*biz.Credential, error) {
	cond := dbx.Where().Alive().Keyword([]string{"name", "description"}, keyword)
	if projectID == "" {
		cond.Raw("project_id IS NULL")
	} else {
		cond.And("project_id = ?", projectID)
	}
	where, args := cond.Build()
	rows, err := r.data.Pool.Query(ctx, "SELECT "+credentialColumns+" FROM cicd_credential WHERE "+where+" ORDER BY name", args...)
	if err != nil {
		return nil, fmt.Errorf("list cicd credentials: %w", err)
	}
	defer rows.Close()
	var items []*biz.Credential
	for rows.Next() {
		c, err := scanCredential(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan cicd credential: %w", err)
		}
		items = append(items, c)
	}
	return items, rows.Err()
}

// Get implements biz.CredentialRepo.
func (r *credentialRepo) Get(ctx context.Context, id string) (*biz.Credential, error) {
	c, err := scanCredential(r.data.Pool.QueryRow(ctx, "SELECT "+credentialColumns+" FROM cicd_credential WHERE id = $1 AND delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrCredentialNotFound, "get cicd credential")
	}
	return c, nil
}

// Create implements biz.CredentialRepo.
func (r *credentialRepo) Create(ctx context.Context, c *biz.Credential, sealed []byte, actor string) error {
	_, err := r.data.Pool.Exec(ctx,
		`INSERT INTO cicd_credential (id, project_id, name, kind, username, secret, protected, description, create_user, update_user)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $9)`,
		c.ID, dbx.NilIfEmpty(c.ProjectID), c.Name, c.Kind, c.Username, sealed, c.Protected, c.Description, dbx.NilIfEmpty(actor))
	if err != nil {
		if dbx.IsUniqueViolation(err, "uk_cicd_credential_name") {
			return biz.ErrCredentialExists
		}
		return fmt.Errorf("insert cicd credential: %w", err)
	}
	return nil
}

// Update implements biz.CredentialRepo.
func (r *credentialRepo) Update(ctx context.Context, c *biz.Credential, secret biz.SecretChange, expectVersion int32, actor string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := lockVersion(ctx, tx, "cicd_credential", c.ID, expectVersion, biz.ErrCredentialNotFound); err != nil {
			return err
		}
		_, err := tx.Exec(ctx,
			`UPDATE cicd_credential SET name = $2, kind = $3, username = $4, protected = $5, description = $6,
			   secret = CASE WHEN $7 THEN $8 ELSE secret END, version = version + 1, update_time = now(), update_user = $9 WHERE id = $1`,
			c.ID, c.Name, c.Kind, c.Username, c.Protected, c.Description, secret.Set, secret.Sealed, dbx.NilIfEmpty(actor))
		if err != nil {
			if dbx.IsUniqueViolation(err, "uk_cicd_credential_name") {
				return biz.ErrCredentialExists
			}
			return fmt.Errorf("update cicd credential: %w", err)
		}
		return nil
	})
}

// Delete implements biz.CredentialRepo（软删并覆盖密文）。
func (r *credentialRepo) Delete(ctx context.Context, id, actor string) error {
	tag, err := r.data.Pool.Exec(ctx,
		"UPDATE cicd_credential SET delete_time = now(), delete_user = $2, secret = ''::bytea, version = version + 1 WHERE id = $1 AND delete_time IS NULL", id, dbx.NilIfEmpty(actor))
	if err != nil {
		return fmt.Errorf("delete cicd credential: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrCredentialNotFound
	}
	return nil
}

// ---------------------------------------------------------------------------
// 代码源
// ---------------------------------------------------------------------------

type scmSourceRepo struct {
	data *basedata.Data
}

// NewScmSourceRepo new a scmSourceRepo.
func NewScmSourceRepo(data *basedata.Data) *scmSourceRepo { return &scmSourceRepo{data: data} }

const scmColumns = `s.id::text, s.name, s.kind, s.base_url, s.token IS NOT NULL, s.ca_cert, s.enabled, s.description, s.version, s.create_time, s.update_time,
	COALESCE(s.update_user::text, ''), (SELECT count(*) FROM cicd_application a WHERE a.scm_source_id = s.id AND a.delete_time IS NULL),
	s.oauth_client_id, s.oauth_client_secret IS NOT NULL`

func scanSCM(scan func(dest ...any) error) (*biz.ScmSource, error) {
	var s biz.ScmSource
	if err := scan(&s.ID, &s.Name, &s.Kind, &s.BaseURL, &s.HasToken, &s.CACert, &s.Enabled, &s.Description, &s.Version, &s.CreateTime, &s.UpdateTime, &s.UpdateUser, &s.AppCount,
		&s.OAuthClientID, &s.HasOAuthSecret); err != nil {
		return nil, err
	}
	return &s, nil
}

// List implements biz.ScmSourceRepo.
func (r *scmSourceRepo) List(ctx context.Context, keyword string) ([]*biz.ScmSource, error) {
	where, args := dbx.Where().Alive("s").Keyword([]string{"s.name", "s.base_url"}, keyword).Build()
	rows, err := r.data.Pool.Query(ctx, "SELECT "+scmColumns+" FROM cicd_scm_source s WHERE "+where+" ORDER BY s.name", args...)
	if err != nil {
		return nil, fmt.Errorf("list cicd scm sources: %w", err)
	}
	defer rows.Close()
	var items []*biz.ScmSource
	for rows.Next() {
		s, err := scanSCM(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan cicd scm source: %w", err)
		}
		items = append(items, s)
	}
	return items, rows.Err()
}

// Get implements biz.ScmSourceRepo.
func (r *scmSourceRepo) Get(ctx context.Context, id string) (*biz.ScmSource, error) {
	s, err := scanSCM(r.data.Pool.QueryRow(ctx, "SELECT "+scmColumns+" FROM cicd_scm_source s WHERE s.id = $1 AND s.delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrSCMNotFound, "get cicd scm source")
	}
	return s, nil
}

// Secrets implements biz.ScmSourceRepo.
func (r *scmSourceRepo) Secrets(ctx context.Context, id string) (token, webhookSecret []byte, err error) {
	err = r.data.Pool.QueryRow(ctx, "SELECT token, webhook_secret FROM cicd_scm_source WHERE id = $1 AND delete_time IS NULL", id).Scan(&token, &webhookSecret)
	if err != nil {
		return nil, nil, dbx.OrNotFoundf(err, biz.ErrSCMNotFound, "read cicd scm secrets")
	}
	return token, webhookSecret, nil
}

// OAuthSecret implements biz.ScmSourceRepo.
func (r *scmSourceRepo) OAuthSecret(ctx context.Context, id string) ([]byte, error) {
	var sealed []byte
	if err := r.data.Pool.QueryRow(ctx, "SELECT oauth_client_secret FROM cicd_scm_source WHERE id = $1 AND delete_time IS NULL", id).Scan(&sealed); err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrSCMNotFound, "read cicd scm oauth secret")
	}
	return sealed, nil
}

// Create implements biz.ScmSourceRepo.
func (r *scmSourceRepo) Create(ctx context.Context, s *biz.ScmSource, token, webhookSecret, oauthSecret []byte, actor string) error {
	_, err := r.data.Pool.Exec(ctx,
		`INSERT INTO cicd_scm_source (id, name, kind, base_url, token, webhook_secret, ca_cert, enabled, description, create_user, update_user,
		   oauth_client_id, oauth_client_secret)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $10, $11, $12)`,
		s.ID, s.Name, s.Kind, s.BaseURL, token, webhookSecret, s.CACert, s.Enabled, s.Description, dbx.NilIfEmpty(actor),
		s.OAuthClientID, nilIfNoBytes(oauthSecret))
	if err != nil {
		if dbx.IsUniqueViolation(err, "uk_cicd_scm_source_name") {
			return biz.ErrSCMExists
		}
		return fmt.Errorf("insert cicd scm source: %w", err)
	}
	return nil
}

// Update implements biz.ScmSourceRepo.
func (r *scmSourceRepo) Update(ctx context.Context, s *biz.ScmSource, token, webhookSecret, oauthSecret biz.SecretChange, expectVersion int32, actor string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := lockVersion(ctx, tx, "cicd_scm_source", s.ID, expectVersion, biz.ErrSCMNotFound); err != nil {
			return err
		}
		_, err := tx.Exec(ctx,
			`UPDATE cicd_scm_source SET name = $2, base_url = $3, ca_cert = $4, enabled = $5, description = $6,
			   token = CASE WHEN $7 THEN $8 ELSE token END, webhook_secret = CASE WHEN $9 THEN $10 ELSE webhook_secret END,
			   oauth_client_id = $12, oauth_client_secret = CASE WHEN $13 THEN $14 ELSE oauth_client_secret END,
			   version = version + 1, update_time = now(), update_user = $11 WHERE id = $1`,
			s.ID, s.Name, s.BaseURL, s.CACert, s.Enabled, s.Description, token.Set, token.Sealed, webhookSecret.Set, webhookSecret.Sealed, dbx.NilIfEmpty(actor),
			s.OAuthClientID, oauthSecret.Set, nilIfNoBytes(oauthSecret.Sealed))
		if err != nil {
			if dbx.IsUniqueViolation(err, "uk_cicd_scm_source_name") {
				return biz.ErrSCMExists
			}
			return fmt.Errorf("update cicd scm source: %w", err)
		}
		return nil
	})
}

// Delete implements biz.ScmSourceRepo.
func (r *scmSourceRepo) Delete(ctx context.Context, id, actor string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		var n int
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM cicd_application WHERE scm_source_id = $1 AND delete_time IS NULL", id).Scan(&n); err != nil {
			return fmt.Errorf("count cicd scm apps: %w", err)
		}
		if n > 0 {
			return fmt.Errorf("%w: %d application(s)", biz.ErrSCMInUse, n)
		}
		tag, err := tx.Exec(ctx, "UPDATE cicd_scm_source SET delete_time = now(), delete_user = $2, token = NULL, webhook_secret = NULL, oauth_client_secret = NULL, version = version + 1 WHERE id = $1 AND delete_time IS NULL", id, dbx.NilIfEmpty(actor))
		if err != nil {
			return fmt.Errorf("delete cicd scm source: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrSCMNotFound
		}
		return nil
	})
}

// nilIfNoBytes 空密文落 NULL（列语义：NULL = 未配置）。
func nilIfNoBytes(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return b
}

// ---------------------------------------------------------------------------
// 镜像仓库
// ---------------------------------------------------------------------------

type registryRepo struct {
	data *basedata.Data
}

// NewRegistryRepo new a registryRepo.
func NewRegistryRepo(data *basedata.Data) *registryRepo { return &registryRepo{data: data} }

const registryColumns = `g.id::text, g.name, g.kind, g.server, g.prefix, g.username, g.secret IS NOT NULL, g.insecure, g.enabled, g.description, g.version,
	g.create_time, g.update_time, COALESCE(g.update_user::text, ''), (SELECT count(*) FROM cicd_application a WHERE a.registry_id = g.id AND a.delete_time IS NULL)`

func scanRegistry(scan func(dest ...any) error) (*biz.Registry, error) {
	var g biz.Registry
	if err := scan(&g.ID, &g.Name, &g.Kind, &g.Server, &g.Prefix, &g.Username, &g.HasSecret, &g.Insecure, &g.Enabled, &g.Description, &g.Version,
		&g.CreateTime, &g.UpdateTime, &g.UpdateUser, &g.AppCount); err != nil {
		return nil, err
	}
	return &g, nil
}

// List implements biz.RegistryRepo.
func (r *registryRepo) List(ctx context.Context, keyword string) ([]*biz.Registry, error) {
	where, args := dbx.Where().Alive("g").Keyword([]string{"g.name", "g.server"}, keyword).Build()
	rows, err := r.data.Pool.Query(ctx, "SELECT "+registryColumns+" FROM cicd_registry g WHERE "+where+" ORDER BY g.name", args...)
	if err != nil {
		return nil, fmt.Errorf("list cicd registries: %w", err)
	}
	defer rows.Close()
	var items []*biz.Registry
	for rows.Next() {
		g, err := scanRegistry(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan cicd registry: %w", err)
		}
		items = append(items, g)
	}
	return items, rows.Err()
}

// Get implements biz.RegistryRepo.
func (r *registryRepo) Get(ctx context.Context, id string) (*biz.Registry, error) {
	g, err := scanRegistry(r.data.Pool.QueryRow(ctx, "SELECT "+registryColumns+" FROM cicd_registry g WHERE g.id = $1 AND g.delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrRegistryNotFound, "get cicd registry")
	}
	return g, nil
}

// Create implements biz.RegistryRepo.
func (r *registryRepo) Create(ctx context.Context, g *biz.Registry, sealed []byte, actor string) error {
	_, err := r.data.Pool.Exec(ctx,
		`INSERT INTO cicd_registry (id, name, kind, server, prefix, username, secret, insecure, enabled, description, create_user, update_user)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $11)`,
		g.ID, g.Name, g.Kind, g.Server, g.Prefix, g.Username, dbx.NilIfEmptyBytes(sealed), g.Insecure, g.Enabled, g.Description, dbx.NilIfEmpty(actor))
	if err != nil {
		if dbx.IsUniqueViolation(err, "uk_cicd_registry_name") {
			return biz.ErrRegistryExists
		}
		return fmt.Errorf("insert cicd registry: %w", err)
	}
	return nil
}

// Update implements biz.RegistryRepo.
func (r *registryRepo) Update(ctx context.Context, g *biz.Registry, secret biz.SecretChange, expectVersion int32, actor string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := lockVersion(ctx, tx, "cicd_registry", g.ID, expectVersion, biz.ErrRegistryNotFound); err != nil {
			return err
		}
		_, err := tx.Exec(ctx,
			`UPDATE cicd_registry SET name = $2, kind = $3, server = $4, prefix = $5, username = $6, insecure = $7, enabled = $8, description = $9,
			   secret = CASE WHEN $10 THEN $11 ELSE secret END, version = version + 1, update_time = now(), update_user = $12 WHERE id = $1`,
			g.ID, g.Name, g.Kind, g.Server, g.Prefix, g.Username, g.Insecure, g.Enabled, g.Description, secret.Set, dbx.NilIfEmptyBytes(secret.Sealed), dbx.NilIfEmpty(actor))
		if err != nil {
			if dbx.IsUniqueViolation(err, "uk_cicd_registry_name") {
				return biz.ErrRegistryExists
			}
			return fmt.Errorf("update cicd registry: %w", err)
		}
		return nil
	})
}

// Delete implements biz.RegistryRepo.
func (r *registryRepo) Delete(ctx context.Context, id, actor string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		var n int
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM cicd_application WHERE registry_id = $1 AND delete_time IS NULL", id).Scan(&n); err != nil {
			return fmt.Errorf("count cicd registry apps: %w", err)
		}
		if n > 0 {
			return fmt.Errorf("%w: %d application(s)", biz.ErrRegistryInUse, n)
		}
		tag, err := tx.Exec(ctx, "UPDATE cicd_registry SET delete_time = now(), delete_user = $2, secret = NULL, version = version + 1 WHERE id = $1 AND delete_time IS NULL", id, dbx.NilIfEmpty(actor))
		if err != nil {
			return fmt.Errorf("delete cicd registry: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrRegistryNotFound
		}
		return nil
	})
}
