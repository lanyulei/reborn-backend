package biz

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/idgen"
)

func (uc *DocumentUsecase) Get(ctx context.Context, userID, id, headingPath string) (*Document, error) {
	doc, _, acc, err := uc.require(ctx, userID, id, LevelRead)
	if err != nil {
		return nil, err
	}
	if !draftVisible(doc, userID, acc) {
		return nil, ErrDocumentNotFound
	}
	out, err := uc.decorateOne(ctx, doc, acc)
	if err != nil {
		return nil, err
	}
	links, err := uc.links.ListByDocument(ctx, doc.ID)
	if err != nil {
		return nil, err
	}
	out.Links = links
	out.Headings = Headings(doc.Content)
	if headingPath != "" {
		section, ok := Section(doc.Content, headingPath)
		if !ok {
			return nil, ErrSectionNotFound
		}
		out.Content = section
	}
	return out, nil
}

// List 分页列表：只取可见空间；待审核列表只取管理级别的空间；从未发布的草稿只对负责人与写权限空间可见。
func (uc *DocumentUsecase) List(ctx context.Context, userID string, f DocumentFilter, page, pageSize int64) ([]*Document, int64, error) {
	acc, err := uc.spaces.Resolve(ctx, userID)
	if err != nil {
		return nil, 0, err
	}
	f.Unrestricted = acc.Unrestricted()
	if !f.Unrestricted {
		minLevel := LevelRead
		if f.ReviewPending {
			minLevel = LevelManage
		}
		f.SpaceIDs = acc.IDs(minLevel)
		if f.SpaceID != "" && !slices.Contains(f.SpaceIDs, f.SpaceID) {
			return []*Document{}, 0, nil
		}
		if len(f.SpaceIDs) == 0 {
			return []*Document{}, 0, nil
		}
		f.HideDrafts, f.DraftOwnerID, f.DraftSpaceIDs = true, userID, acc.IDs(LevelWrite)
	}
	items, total, err := uc.docs.List(ctx, f, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	if err := uc.decorate(ctx, items, acc); err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// ListVersions 版本列表（需读权限）。
func (uc *DocumentUsecase) ListVersions(ctx context.Context, userID, id string) ([]*Version, error) {
	if _, _, _, err := uc.require(ctx, userID, id, LevelRead); err != nil {
		return nil, err
	}
	items, err := uc.versions.List(ctx, id)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(items))
	for _, v := range items {
		ids = append(ids, v.PublishUser)
	}
	names, err := uc.userNames(ctx, ids)
	if err != nil {
		return nil, err
	}
	for _, v := range items {
		v.PublishUserName = names[v.PublishUser]
	}
	return items, nil
}

// GetVersion 版本内容（需读权限）。
func (uc *DocumentUsecase) GetVersion(ctx context.Context, userID, id string, version int32) (*Version, error) {
	if _, _, _, err := uc.require(ctx, userID, id, LevelRead); err != nil {
		return nil, err
	}
	v, err := uc.versions.Get(ctx, id, version)
	if err != nil {
		return nil, err
	}
	names, err := uc.userNames(ctx, []string{v.PublishUser})
	if err != nil {
		return nil, err
	}
	v.PublishUserName = names[v.PublishUser]
	return v, nil
}

// Rollback 以历史版本正文发布新版本（需写权限；归档文档不可）。空间要求发布审核时，非管理者的回滚
// 改为「把历史版本提交审核」。
func (uc *DocumentUsecase) Rollback(ctx context.Context, userID, id string, version int32) (*Document, error) {
	doc, space, acc, err := uc.require(ctx, userID, id, LevelWrite)
	if err != nil {
		return nil, err
	}
	if doc.Status == DocStatusArchived {
		return nil, ErrInvalidState
	}
	// 有待审核的草稿时不回滚：回滚会用历史版本盖掉它，提交人的修改就此丢失。先处理完那次审核。
	if doc.ReviewState == ReviewPending {
		return nil, ErrInvalidState
	}
	v, err := uc.versions.Get(ctx, id, version)
	if err != nil {
		return nil, err
	}
	note := fmt.Sprintf("回滚到 v%d", version)
	// 空间要求发布审核、而操作人不是管理者：回滚也是一次发布，同样走审核——把历史版本放进草稿并提交，
	// 而不是直接发布（否则有写权限的人可以借回滚绕过审核，把任意历史内容发布出去）。
	if space.ReviewRequired && acc.Level(space.ID) < LevelManage {
		title, content := v.Title, v.Content
		doc.DraftTitle, doc.DraftContent = &title, &content
		if _, err := uc.publishOrSubmit(ctx, doc, space, userID, acc.Level(space.ID), note); err != nil {
			return nil, err
		}
		return uc.decorateOne(ctx, doc, acc)
	}
	if err := uc.publishContent(ctx, doc, space, userID, v.Title, v.Content, note); err != nil {
		return nil, err
	}
	return uc.decorateOne(ctx, doc, acc)
}

// AddLink 添加关联（需写权限）。
func (uc *DocumentUsecase) AddLink(ctx context.Context, userID, id, targetType, targetID, targetName string) (*Link, error) {
	doc, _, _, err := uc.require(ctx, userID, id, LevelWrite)
	if err != nil {
		return nil, err
	}
	if _, ok := linkTargetTypes[targetType]; !ok || strings.TrimSpace(targetID) == "" {
		return nil, ErrInvalidArgument
	}
	existing, err := uc.links.ListByDocument(ctx, doc.ID)
	if err != nil {
		return nil, err
	}
	if len(existing) >= maxLinksPerDocument {
		return nil, ErrInvalidArgument
	}
	lid, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	l := &Link{ID: lid, DocumentID: doc.ID, TargetType: targetType, TargetID: strings.TrimSpace(targetID), TargetName: strings.TrimSpace(targetName), CreateUser: userID, CreateTime: uc.now()}
	if err := uc.links.Create(ctx, l); err != nil {
		return nil, err
	}
	return l, nil
}

// RemoveLink 移除关联（需写权限）。
func (uc *DocumentUsecase) RemoveLink(ctx context.Context, userID, id, linkID string) error {
	if _, _, _, err := uc.require(ctx, userID, id, LevelWrite); err != nil {
		return err
	}
	return uc.links.Delete(ctx, id, linkID)
}

// RelatedDocument 与对象相关的文档。
type RelatedDocument struct {
	DocumentID    string
	Title         string
	SpaceName     string
	Summary       string
	Linked        bool
	LinkID        string
	ReviewOverdue bool
}

// ListRelated 与对象相关的文档：显式关联在前，再按 query 语义检索补足（排除已关联的）。
func (uc *DocumentUsecase) ListRelated(ctx context.Context, userID, targetType, targetID, query string, limit int) ([]*RelatedDocument, error) {
	acc, err := uc.spaces.Resolve(ctx, userID)
	if err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = DefaultTopK
	}
	visible := acc.IDs(LevelRead)
	if !acc.Unrestricted() && len(visible) == 0 {
		return []*RelatedDocument{}, nil
	}
	linked, err := uc.links.ListByTarget(ctx, targetType, targetID, acc.Unrestricted(), visible)
	if err != nil {
		return nil, err
	}
	now := uc.now()
	out := make([]*RelatedDocument, 0, limit)
	seen := map[string]struct{}{}
	for _, l := range linked {
		if len(out) >= limit {
			break
		}
		seen[l.DocumentID] = struct{}{}
		out = append(out, &RelatedDocument{
			DocumentID: l.DocumentID, Title: l.Title, SpaceName: l.SpaceName, Summary: l.Summary, Linked: true, LinkID: l.LinkID,
			ReviewOverdue: l.ReviewAt != nil && l.ReviewAt.Before(now),
		})
	}
	if q := strings.TrimSpace(query); q != "" && len(out) < limit {
		// 权限视图上面已解析过：直接沿用，检索不再解析一遍（同一用户、同一请求，口径相同）。
		res, err := uc.search.searchAs(ctx, acc, userID, SearchSourceRelated, SearchInput{Query: q, TopK: limit, ExcludeHelp: true}, uc.search.now())
		if err != nil {
			return nil, err
		}
		for _, h := range res.Hits {
			if len(out) >= limit {
				break
			}
			if _, dup := seen[h.DocumentID]; dup {
				continue
			}
			seen[h.DocumentID] = struct{}{}
			out = append(out, &RelatedDocument{DocumentID: h.DocumentID, Title: h.Title, SpaceName: h.SpaceName, Summary: h.Snippet, ReviewOverdue: h.ReviewOverdue})
		}
	}
	return out, nil
}

// Overview 首页概览。
type Overview struct {
	Recent        []*Document
	Mine          []*Document
	PendingReview []*Document
	ReviewDue     []*Document
	SpaceCount    int32
	DocumentCount int64
}

// GetOverview 概览：最近发布、我负责的、待我审核、即将 / 已到复审期。
func (uc *DocumentUsecase) GetOverview(ctx context.Context, userID string) (*Overview, error) {
	acc, err := uc.spaces.Resolve(ctx, userID)
	if err != nil {
		return nil, err
	}
	out := &Overview{Recent: []*Document{}, Mine: []*Document{}, PendingReview: []*Document{}, ReviewDue: []*Document{}}
	// 空间数、文档数与「最近发布」都不计帮助文档：概览讲的是团队自己沉淀的内容，同步进来的产品说明不该把它盖住。
	readable := acc.IDs(LevelRead)
	if !acc.Unrestricted() {
		out.SpaceCount = clampInt32(len(readable) - acc.helpCount(readable))
		if len(readable) == 0 {
			return out, nil
		}
	} else {
		all, err := uc.spaces.repo.List(ctx, "", "")
		if err != nil {
			return nil, err
		}
		out.SpaceCount = clampInt32(len(all) - len(acc.help))
	}
	count, err := uc.docs.CountVisible(ctx, acc.Unrestricted(), readable)
	if err != nil {
		return nil, err
	}
	out.DocumentCount = count
	published := DocStatusPublished
	query := func(f DocumentFilter) ([]*Document, error) {
		f.Unrestricted = acc.Unrestricted()
		if f.SpaceIDs == nil && !f.Unrestricted {
			f.SpaceIDs = readable
		}
		items, _, err := uc.docs.List(ctx, f, 1, maxOverviewItems)
		return items, err
	}
	if out.Recent, err = query(DocumentFilter{Status: &published, OrderByPublish: true, ExcludeHelp: true}); err != nil {
		return nil, err
	}
	if out.Mine, err = query(DocumentFilter{OwnerID: userID}); err != nil {
		return nil, err
	}
	manage := acc.IDs(LevelManage)
	if acc.Unrestricted() || len(manage) > 0 {
		if out.PendingReview, err = query(DocumentFilter{ReviewPending: true, SpaceIDs: manage}); err != nil {
			return nil, err
		}
	}
	due := uc.now().Add(reviewNoticeAhead)
	if out.ReviewDue, err = query(DocumentFilter{OwnerID: userID, Status: &published, ReviewDueBefore: &due}); err != nil {
		return nil, err
	}
	// 四个列表合并后装饰一次：装饰按文档逐个原地补字段、与文档在哪个列表里无关，分四次做只是把
	// 「列全部空间 + 查负责人名」重复四遍。
	if err := uc.decorate(ctx, slices.Concat(out.Recent, out.Mine, out.PendingReview, out.ReviewDue), acc); err != nil {
		return nil, err
	}
	return out, nil
}

// ---------- 导入任务用的内部入口（权限已在创建任务时判定） ----------

// ingestPublishMode 导入任务的发布方式，与手动建档 / 发布（publishOrSubmit）同一口径：要发布且空间要求审核、创建者又不是
// 管理级别时转为提交审核；否则直接发布。
