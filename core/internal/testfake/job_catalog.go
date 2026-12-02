package testfake

import (
	"context"
	"slices"
	"sort"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/job"
)

// ---------------------------------------------------------------------------
// 凭据
// ---------------------------------------------------------------------------

type jobCredentialView struct{ s *JobStore }

// Credentials 凭据仓储视图。
func (s *JobStore) Credentials() interface {
	biz.CredentialReader
	biz.CredentialWriter
} {
	return jobCredentialView{s}
}

func (v jobCredentialView) view(c *jobCredential) *biz.Credential {
	out := c.Credential
	out.HasBecomeSecret = len(c.becomeSecret) > 0
	for _, t := range v.s.templates {
		if t.CredentialID == c.ID {
			out.TemplateCount++
		}
	}
	return &out
}

func (v jobCredentialView) sorted() []*jobCredential {
	out := make([]*jobCredential, 0, len(v.s.credentials))
	for _, c := range v.s.credentials {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID > out[j].ID })
	return out
}

func (v jobCredentialView) List(_ context.Context, f biz.CredentialFilter, page, pageSize int64) ([]*biz.Credential, int64, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	var items []*biz.Credential
	for _, c := range v.sorted() {
		if jobContains(f.Keyword, c.Name, c.Username, c.Description) && (f.Type == nil || *f.Type == c.Type) {
			items = append(items, v.view(c))
		}
	}
	out, total := jobPage(items, page, pageSize)
	return out, total, nil
}

func (v jobCredentialView) Get(_ context.Context, id string) (*biz.Credential, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	c := v.s.credentials[id]
	if c == nil {
		return nil, biz.ErrCredentialNotFound
	}
	return v.view(c), nil
}

func (v jobCredentialView) ListOptions(context.Context) ([]*biz.Credential, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	var items []*biz.Credential
	for _, c := range v.sorted() {
		items = append(items, v.view(c))
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Name < items[j].Name })
	return items, nil
}

func (v jobCredentialView) nameTaken(name, exceptID string) bool {
	for _, c := range v.s.credentials {
		if c.Name == name && c.ID != exceptID {
			return true
		}
	}
	return false
}

func (v jobCredentialView) Create(_ context.Context, c *biz.Credential, secret, becomeSecret []byte, actor string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if v.nameTaken(c.Name, "") {
		return biz.ErrCredentialNameExists
	}
	row := &jobCredential{Credential: *c, secret: secret, becomeSecret: becomeSecret}
	row.Version, row.CreateTime, row.UpdateTime, row.UpdateUser = 1, v.s.now(), v.s.now(), actor
	v.s.credentials[c.ID] = row
	return nil
}

func (v jobCredentialView) Update(_ context.Context, c *biz.Credential, secret, becomeSecret biz.SecretChange, expectVersion int32, actor string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	cur := v.s.credentials[c.ID]
	switch {
	case cur == nil:
		return biz.ErrCredentialNotFound
	case cur.Version != expectVersion:
		return biz.ErrVersionConflict
	case v.nameTaken(c.Name, c.ID):
		return biz.ErrCredentialNameExists
	}
	created := cur.CreateTime
	cur.Credential = *c
	cur.Version, cur.CreateTime, cur.UpdateTime, cur.UpdateUser = expectVersion+1, created, v.s.now(), actor
	if secret.Set {
		cur.secret = secret.Sealed
	}
	if becomeSecret.Set {
		cur.becomeSecret = becomeSecret.Sealed
	}
	return nil
}

func (v jobCredentialView) Delete(_ context.Context, id, _ string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if v.s.credentials[id] == nil {
		return biz.ErrCredentialNotFound
	}
	if names := v.s.templatesUsing(func(t *biz.Template) bool { return t.CredentialID == id }); len(names) > 0 {
		return biz.InUse(biz.ErrCredentialInUse, names, len(names))
	}
	delete(v.s.credentials, id)
	return nil
}

func (s *JobStore) templatesUsing(match func(*biz.Template) bool) []string {
	var names []string
	for _, t := range s.templates {
		if match(t) {
			names = append(names, t.Name)
		}
	}
	sort.Strings(names)
	return names
}

// ---------------------------------------------------------------------------
// 项目
// ---------------------------------------------------------------------------

type jobProjectView struct{ s *JobStore }

// Projects 项目仓储视图。
func (s *JobStore) Projects() interface {
	biz.ProjectReader
	biz.ProjectWriter
} {
	return jobProjectView{s}
}

func (v jobProjectView) view(p *jobProject) *biz.Project {
	out := p.Project
	out.HasSecret = len(p.secret) > 0
	for _, t := range v.s.templates {
		if t.ProjectID == p.ID {
			out.TemplateCount++
		}
	}
	return &out
}

func (v jobProjectView) all() []*biz.Project {
	out := make([]*biz.Project, 0, len(v.s.projects))
	for _, p := range v.s.projects {
		out = append(out, v.view(p))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID > out[j].ID })
	return out
}

func (v jobProjectView) List(_ context.Context, keyword string, page, pageSize int64) ([]*biz.Project, int64, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	var items []*biz.Project
	for _, p := range v.all() {
		if jobContains(keyword, p.Name, p.RepoURL, p.Description) {
			items = append(items, p)
		}
	}
	out, total := jobPage(items, page, pageSize)
	return out, total, nil
}

func (v jobProjectView) Get(_ context.Context, id string) (*biz.Project, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	p := v.s.projects[id]
	if p == nil {
		return nil, biz.ErrProjectNotFound
	}
	return v.view(p), nil
}

func (v jobProjectView) ListOptions(context.Context) ([]*biz.Project, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	items := v.all()
	sort.Slice(items, func(i, j int) bool { return items[i].Name < items[j].Name })
	return items, nil
}

func (v jobProjectView) nameTaken(name, exceptID string) bool {
	for _, p := range v.s.projects {
		if p.Name == name && p.ID != exceptID {
			return true
		}
	}
	return false
}

func (v jobProjectView) Create(_ context.Context, p *biz.Project, secret []byte, actor string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if v.nameTaken(p.Name, "") {
		return biz.ErrProjectNameExists
	}
	row := &jobProject{Project: *p, secret: secret}
	row.Version, row.CreateTime, row.UpdateTime, row.UpdateUser = 1, v.s.now(), v.s.now(), actor
	v.s.projects[p.ID] = row
	return nil
}

func (v jobProjectView) Update(_ context.Context, p *biz.Project, secret biz.SecretChange, expectVersion int32, actor string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	cur := v.s.projects[p.ID]
	switch {
	case cur == nil:
		return biz.ErrProjectNotFound
	case cur.Version != expectVersion:
		return biz.ErrVersionConflict
	case v.nameTaken(p.Name, p.ID):
		return biz.ErrProjectNameExists
	}
	created := cur.CreateTime
	cur.Project = *p
	cur.Version, cur.CreateTime, cur.UpdateTime, cur.UpdateUser = expectVersion+1, created, v.s.now(), actor
	if secret.Set {
		cur.secret = secret.Sealed
	}
	return nil
}

func (v jobProjectView) Delete(_ context.Context, id, _ string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if v.s.projects[id] == nil {
		return biz.ErrProjectNotFound
	}
	if names := v.s.templatesUsing(func(t *biz.Template) bool { return t.ProjectID == id }); len(names) > 0 {
		return biz.InUse(biz.ErrProjectInUse, names, len(names))
	}
	delete(v.s.projects, id)
	return nil
}

// ---------------------------------------------------------------------------
// 作业模板
// ---------------------------------------------------------------------------

type jobTemplateView struct{ s *JobStore }

// Templates 作业模板仓储视图。
func (s *JobStore) Templates() interface {
	biz.TemplateReader
	biz.TemplateWriter
} {
	return jobTemplateView{s}
}

func (v jobTemplateView) view(t *biz.Template) *biz.Template {
	out := *t
	out.Params, out.Target.CIIDs = slices.Clone(t.Params), slices.Clone(t.Target.CIIDs)
	if p := v.s.projects[t.ProjectID]; p != nil {
		out.ProjectName, out.ProjectRef = p.Name, p.Ref
	}
	if c := v.s.credentials[t.CredentialID]; c != nil {
		out.CredentialName = c.Name
	}
	return &out
}

func (v jobTemplateView) List(_ context.Context, f biz.TemplateFilter, page, pageSize int64) ([]*biz.Template, int64, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	var items []*biz.Template
	for _, t := range v.s.templates {
		if jobContains(f.Keyword, t.Name, t.Playbook, t.Description) && (f.ProjectID == "" || f.ProjectID == t.ProjectID) &&
			(f.Enabled == nil || *f.Enabled == t.Enabled) {
			items = append(items, v.view(t))
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID > items[j].ID })
	out, total := jobPage(items, page, pageSize)
	return out, total, nil
}

func (v jobTemplateView) Get(_ context.Context, id string) (*biz.Template, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	t := v.s.templates[id]
	if t == nil {
		return nil, biz.ErrTemplateNotFound
	}
	return v.view(t), nil
}

func (v jobTemplateView) check(t *biz.Template) error {
	if v.s.projects[t.ProjectID] == nil {
		return biz.TemplateInvalid("the selected project no longer exists")
	}
	if v.s.credentials[t.CredentialID] == nil {
		return biz.TemplateInvalid("the selected credential no longer exists")
	}
	for _, other := range v.s.templates {
		if other.Name == t.Name && other.ID != t.ID {
			return biz.ErrTemplateNameExists
		}
	}
	return nil
}

func (v jobTemplateView) Create(_ context.Context, t *biz.Template, actor string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if err := v.check(t); err != nil {
		return err
	}
	row := *t
	row.Version, row.CreateTime, row.UpdateTime, row.UpdateUser = 1, v.s.now(), v.s.now(), actor
	v.s.templates[t.ID] = &row
	return nil
}

func (v jobTemplateView) Update(_ context.Context, t *biz.Template, expectVersion int32, actor string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	cur := v.s.templates[t.ID]
	if cur == nil {
		return biz.ErrTemplateNotFound
	}
	if err := v.check(t); err != nil {
		return err
	}
	if cur.Version != expectVersion {
		return biz.ErrVersionConflict
	}
	row := *t
	row.Version, row.CreateTime, row.UpdateTime, row.UpdateUser = expectVersion+1, cur.CreateTime, v.s.now(), actor
	v.s.templates[t.ID] = &row
	return nil
}

func (v jobTemplateView) Delete(_ context.Context, id, _ string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if v.s.templates[id] == nil {
		return biz.ErrTemplateNotFound
	}
	delete(v.s.templates, id)
	return nil
}
