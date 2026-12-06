package biz

import (
	"context"
	"fmt"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// 流水线与模板版本的衔接：可用模板列表（内置 0 版 + 库里的 released / 可见 canary）、按引用渲染、升级提示与升级。

// Templates 可用模板：每个 key 一条——对调用方可见的 canary 版本优先，其次当前 released 版本，否则内置的 0 版；
// 只存在于库里的新 key 排在内置模板之后。projectID 非空时只按该项目判断灰度可见性。
func (uc *PipelineUsecase) Templates(ctx context.Context, userID, projectID string) ([]*Template, error) {
	access, err := uc.d.Scopes.Resolve(ctx, userID)
	if err != nil {
		return nil, err
	}
	var ids []string
	if projectID != "" {
		if access.Level(projectID) == 0 {
			ids = []string{}
		} else {
			ids = []string{projectID}
		}
	} else {
		ids, _ = VisibleProjectIDs(access, "")
	}
	visible, err := uc.d.Templates.Visible(ctx, ids, ids == nil)
	if err != nil {
		return nil, err
	}
	best := map[string]*TemplateVersion{}
	for _, v := range visible {
		cur := best[v.Key]
		switch {
		case cur == nil, v.Status == TemplateCanary && cur.Status != TemplateCanary,
			v.Status == cur.Status && v.Version > cur.Version:
			best[v.Key] = v
		}
	}
	out := make([]*Template, 0, len(templates)+len(best))
	for _, t := range Templates() {
		if v := best[t.Key]; v != nil {
			out = append(out, v.template())
			delete(best, t.Key)
			continue
		}
		t.Version, t.Ref, t.Status = 0, TemplateRef(t.Key, 0), TemplateBuiltin
		out = append(out, t)
	}
	extra := make([]*TemplateVersion, 0, len(best))
	for _, v := range best {
		extra = append(extra, v)
	}
	sortTemplates(extra)
	for _, v := range extra {
		out = append(out, v.template())
	}
	return out, nil
}

// resolveTemplate 按引用取模板：<key> = 当前 released（没有则内置）；<key>@0 = 内置；<key>@N = 库里的版本——
// 只接受 released，以及对 projectID 灰度可见的 canary；draft / withdrawn / 对该项目不可见的 canary 视为不存在。
func (uc *PipelineUsecase) resolveTemplate(ctx context.Context, ref, projectID string) (*Template, error) {
	key, ver, ok := ParseTemplateRef(ref)
	if !ok {
		return nil, detail(ErrPipelineInvalid, "unknown template %q", ref)
	}
	switch {
	case ver > 0:
		v, err := uc.d.Templates.ByRef(ctx, key, ver)
		if err != nil {
			return nil, err
		}
		switch v.Status {
		case TemplateReleased:
		case TemplateCanary:
			if projectID == "" || !containsStr(v.CanaryProjects, projectID) {
				return nil, detail(ErrTemplateNotFound, "template %s is not available to this project", ref)
			}
		default:
			return nil, detail(ErrTemplateNotFound, "template %s is %s", ref, v.Status)
		}
		return v.template(), nil
	case ver < 0:
		latest, err := uc.d.Templates.LatestReleased(ctx)
		if err != nil {
			return nil, err
		}
		if v := latest[key]; v != nil {
			return v.template(), nil
		}
	}
	t := TemplateByKey(key)
	if t == nil {
		return nil, detail(ErrPipelineInvalid, "unknown template %q", ref)
	}
	t.Version, t.Ref, t.Status = 0, TemplateRef(key, 0), TemplateBuiltin
	return t, nil
}

// RenderTemplate 渲染模板为 YAML 并编译；返回实际使用的引用 <key>@<version>。projectID 用于灰度版本的可见性判断
// （userID 非空时须对该项目有查看档）；空 = 只接受 released / 内置。
func (uc *PipelineUsecase) RenderTemplate(ctx context.Context, userID, projectID, ref string, params map[string]string) (yamlText string, spec *cc.Spec, resolved string, err error) {
	if userID != "" && projectID != "" {
		if _, err := uc.d.Scopes.Require(ctx, userID, projectID, cc.LevelView); err != nil {
			return "", nil, "", err
		}
	}
	t, err := uc.resolveTemplate(ctx, ref, projectID)
	if err != nil {
		return "", nil, "", err
	}
	yamlText, err = t.Render(params)
	if err != nil {
		return "", nil, "", err
	}
	spec, issues := CompileYAML(yamlText)
	if len(issues) > 0 {
		return "", nil, "", fmt.Errorf("template %s renders an invalid pipeline: %s", t.Ref, issues[0].Error())
	}
	return yamlText, spec, t.Ref, nil
}

// templateUpgradeAvailable 流水线引用的模板是否有更新的 released 版本。
func templateUpgradeAvailable(ref string, latest map[string]*TemplateVersion) bool {
	if ref == "" || latest == nil {
		return false
	}
	key, ver, ok := ParseTemplateRef(ref)
	if !ok {
		return false
	}
	v := latest[key]
	return v != nil && v.Version > ver
}

// UpgradeTemplate 把来自模板的流水线升级到该模板最新的 released 版本：用保存的参数重新渲染并走 Update（定义历史记录差异）。
func (uc *PipelineUsecase) UpgradeTemplate(ctx context.Context, userID, id string) (*Pipeline, error) {
	cur, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, cur.ProjectID, cc.LevelDevelop); err != nil {
		return nil, err
	}
	key, ver, ok := ParseTemplateRef(cur.TemplateRef)
	if !ok || cur.Source != cc.SourcePlatform {
		return nil, detail(ErrTemplateState, "this pipeline was not created from a template")
	}
	latest, err := uc.d.Templates.LatestReleased(ctx)
	if err != nil {
		return nil, err
	}
	v := latest[key]
	if v == nil || v.Version <= ver {
		return nil, detail(ErrTemplateState, "no newer released version of template %q", key)
	}
	yamlText, err := v.template().Render(cur.TemplateParams)
	if err != nil {
		return nil, err
	}
	in := PipelineInput{
		Badge: cur.BadgeToken != "", ProjectID: cur.ProjectID, AppID: cur.AppID, Name: cur.Name, Source: cc.SourcePlatform, YAML: yamlText,
		Variables: cur.Variables, GroupName: cur.GroupName, Tags: cur.Tags, Owner: cur.Owner, Enabled: cur.Enabled, IsMain: cur.IsMain,
		Description: cur.Description, TemplateRef: v.Ref(), TemplateParams: cur.TemplateParams,
	}
	return uc.Update(ctx, userID, id, in, cur.Version)
}
