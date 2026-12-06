package biz

import (
	"context"
	"strings"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// CredentialUsecase 凭据：项目级（须项目管理档）与全局（须超管）；密文只写不读。
type CredentialUsecase struct {
	repo   CredentialRepo
	scopes *ScopeUsecase
	sealer SecretSealer
	dir    Directory
	names  ProjectRepo
}

// NewCredentialUsecase new a CredentialUsecase.
func NewCredentialUsecase(repo CredentialRepo, scopes *ScopeUsecase, sealer SecretSealer, dir Directory, names ProjectRepo) *CredentialUsecase {
	return &CredentialUsecase{repo: repo, scopes: scopes, sealer: sealer, dir: dir, names: names}
}

// requireManage 项目级凭据须项目管理档；全局凭据须超管。
func (uc *CredentialUsecase) requireManage(ctx context.Context, userID, projectID string) error {
	if projectID == "" {
		access, err := uc.scopes.Resolve(ctx, userID)
		if err != nil {
			return err
		}
		if !access.Admin {
			return detail(ErrForbidden, "global credentials can only be managed by administrators")
		}
		return nil
	}
	_, err := uc.scopes.Require(ctx, userID, projectID, cc.LevelAdmin)
	return err
}

// List 项目级凭据须查看档；全局凭据任何有项目授权的人都可以看名字。
func (uc *CredentialUsecase) List(ctx context.Context, userID, projectID, keyword string) ([]*Credential, error) {
	if projectID != "" {
		if _, err := uc.scopes.Require(ctx, userID, projectID, cc.LevelView); err != nil {
			return nil, err
		}
	} else {
		access, err := uc.scopes.Resolve(ctx, userID)
		if err != nil {
			return nil, err
		}
		if !access.Admin && len(access.Levels) == 0 {
			return nil, nil
		}
	}
	items, err := uc.repo.List(ctx, projectID, strings.TrimSpace(keyword))
	if err != nil {
		return nil, err
	}
	uc.fill(ctx, items)
	return items, nil
}

func (uc *CredentialUsecase) fill(ctx context.Context, items []*Credential) {
	var users, projects []string
	for _, c := range items {
		if c.UpdateUser != "" {
			users = append(users, c.UpdateUser)
		}
		if c.ProjectID != "" {
			projects = append(projects, c.ProjectID)
		}
	}
	userNames, _ := uc.dir.UserNames(ctx, users)
	projectNames, _ := uc.names.Names(ctx, projects)
	for _, c := range items {
		c.UpdateUserName = userNames[c.UpdateUser]
		c.ProjectName = projectNames[c.ProjectID]
	}
}

func (in *CredentialInput) normalize(create bool) error {
	in.Name = strings.TrimSpace(in.Name)
	in.Username = strings.TrimSpace(in.Username)
	in.Description = strings.TrimSpace(in.Description)
	switch {
	case !cc.ValidEnvName(in.Name):
		return detail(ErrCredentialInvalid, "name must be a valid environment variable name not starting with REBORN_ / CI_")
	case !cc.ValidCredentialKind(in.Kind):
		return detail(ErrCredentialInvalid, "unknown credential kind")
	case in.Kind == cc.CredentialUserPass && in.Username == "":
		return detail(ErrCredentialInvalid, "username is required")
	case create && (in.Secret == nil || *in.Secret == ""):
		return detail(ErrCredentialInvalid, "secret is required")
	case in.Secret != nil && len(*in.Secret) > 64<<10:
		return detail(ErrCredentialInvalid, "secret is too long")
	}
	return nil
}

// Create 新建凭据。
func (uc *CredentialUsecase) Create(ctx context.Context, userID string, in CredentialInput) (*Credential, error) {
	if err := uc.requireManage(ctx, userID, in.ProjectID); err != nil {
		return nil, err
	}
	if err := in.normalize(true); err != nil {
		return nil, err
	}
	sealed, err := uc.sealer.Seal(*in.Secret)
	if err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	c := &Credential{ID: id, ProjectID: in.ProjectID, Name: in.Name, Kind: in.Kind, Username: in.Username, Protected: in.Protected, Description: in.Description}
	if err := uc.repo.Create(ctx, c, sealed, userID); err != nil {
		return nil, err
	}
	return uc.repo.Get(ctx, id)
}

// Update 编辑凭据（归属项目不可改）；secret 不传 = 保留原值。
func (uc *CredentialUsecase) Update(ctx context.Context, userID, id string, in CredentialInput, version int32) (*Credential, error) {
	cur, err := uc.repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := uc.requireManage(ctx, userID, cur.ProjectID); err != nil {
		return nil, err
	}
	in.ProjectID = cur.ProjectID
	if err := in.normalize(false); err != nil {
		return nil, err
	}
	var change SecretChange
	if in.Secret != nil && *in.Secret != "" {
		sealed, err := uc.sealer.Seal(*in.Secret)
		if err != nil {
			return nil, err
		}
		change = SecretChange{Set: true, Sealed: sealed}
	}
	c := &Credential{ID: id, ProjectID: cur.ProjectID, Name: in.Name, Kind: in.Kind, Username: in.Username, Protected: in.Protected, Description: in.Description}
	if err := uc.repo.Update(ctx, c, change, version, userID); err != nil {
		return nil, err
	}
	return uc.repo.Get(ctx, id)
}

// Delete 删除凭据。
func (uc *CredentialUsecase) Delete(ctx context.Context, userID, id string) error {
	cur, err := uc.repo.Get(ctx, id)
	if err != nil {
		return err
	}
	if err := uc.requireManage(ctx, userID, cur.ProjectID); err != nil {
		return err
	}
	return uc.repo.Delete(ctx, id, userID)
}
