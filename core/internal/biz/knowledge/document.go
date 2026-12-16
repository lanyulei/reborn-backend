package biz

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/secretscan"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 通知事件类型（notify 管道按 event_type 路由）。
const (
	// EventReviewPending 文档提交审核，通知空间负责人（载荷 events.KnowledgeReviewPending）。
	EventReviewPending = events.KnowledgeReviewPendingEvent
	// EventReviewDue 文档复审到期（前 7 天与到期后），通知文档负责人（载荷 events.KnowledgeReviewDue）。
	EventReviewDue = events.KnowledgeReviewDueEvent
	// EventReviewRejected / EventReviewApproved 审核结果，通知提交人与文档负责人（载荷 events.KnowledgeReviewResult）。
	EventReviewRejected = events.KnowledgeReviewRejectedEvent
	EventReviewApproved = events.KnowledgeReviewApprovedEvent
	// NotifyBizID 通知事件的业务标识。
	NotifyBizID = "knowledge"
)

// DocumentUsecase 知识文档用例：草稿 / 发布 / 审核 / 版本 / 归档 / 关联 / 概览。
type DocumentUsecase struct {
	spaces   *SpaceUsecase
	search   *SearchUsecase
	docs     DocumentRepo
	versions VersionRepo
	chunks   ChunkRepo
	links    LinkRepo
	index    IndexRepo
	files    Files
	txm      txrun.Manager
	notify   biznotify.NotificationWriter
	dir      Directory
	now      func() time.Time
}

// DocumentDeps 文档用例的依赖。
type DocumentDeps struct {
	Spaces   *SpaceUsecase
	Search   *SearchUsecase
	Docs     DocumentRepo
	Versions VersionRepo
	Chunks   ChunkRepo
	Links    LinkRepo
	Index    IndexRepo
	Files    Files
	Txm      txrun.Manager
	Notify   biznotify.NotificationWriter
	Dir      Directory
}

// NewDocumentUsecase new a DocumentUsecase.
func NewDocumentUsecase(d DocumentDeps) *DocumentUsecase {
	return &DocumentUsecase{
		spaces: d.Spaces, search: d.Search, docs: d.Docs, versions: d.Versions, chunks: d.Chunks, links: d.Links, index: d.Index,
		files: d.Files, txm: d.Txm, notify: d.Notify, dir: d.Dir, now: time.Now,
	}
}

// CreateDocumentInput 新建文档入参。
type CreateDocumentInput struct {
	SpaceID   string
	Title     string
	Slug      string
	Content   string
	Tags      []string
	Summary   string
	OwnerID   string
	Source    string
	SourceRef string
	Publish   bool
}

// Create 新建文档（需空间写权限）；Publish 为 true 时随即发布（空间要求审核时转为待审核）。
func (uc *DocumentUsecase) Create(ctx context.Context, userID string, in CreateDocumentInput) (*Document, error) {
	// 帮助文档只由同步任务写入（它不做密钥扫描，见 checkContentOf）：接口不接受这个来源。
	if in.Source == SourceHelp {
		return nil, ErrInvalidArgument
	}
	space, acc, err := uc.spaces.Require(ctx, userID, in.SpaceID, LevelWrite)
	if err != nil {
		return nil, err
	}
	doc, err := uc.create(ctx, userID, space, in, "")
	if err != nil {
		return nil, err
	}
	if in.Publish {
		if _, err := uc.publishOrSubmit(ctx, doc, space, userID, acc.Level(space.ID), ""); err != nil {
			return nil, err
		}
	}
	return uc.decorateOne(ctx, doc, acc)
}

// create 落草稿（不做权限判定）；fileID 非空时在同一事务里把导入源文件绑定到文档。
func (uc *DocumentUsecase) create(ctx context.Context, actor string, space *Space, in CreateDocumentInput, fileID string) (*Document, error) {
	doc, auto, err := uc.newDocument(actor, space, in)
	if err != nil {
		return nil, err
	}
	var bind func(ctx context.Context, tx txrun.Tx) error
	if fileID != "" {
		bind = func(ctx context.Context, tx txrun.Tx) error {
			return uc.files.Bind(ctx, tx, actor, BusinessType, doc.ID, []string{fileID})
		}
	}
	if err := uc.insertDocument(ctx, doc, auto, bind); err != nil {
		return nil, err
	}
	return doc, nil
}

// newDocument 组装草稿（校验正文、标签、标题，生成 ID 与 slug）；返回 slug 是否自动生成。
func (uc *DocumentUsecase) newDocument(actor string, space *Space, in CreateDocumentInput) (*Document, bool, error) {
	if err := checkContentOf(in.Source, in.Content); err != nil {
		return nil, false, err
	}
	tags, err := normalizeTags(in.Tags)
	if err != nil {
		return nil, false, err
	}
	title := strings.TrimSpace(in.Title)
	if title == "" {
		return nil, false, ErrInvalidArgument
	}
	owner := in.OwnerID
	if owner == "" {
		owner = actor
	}
	source := in.Source
	if source == "" {
		source = SourceManual
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, false, err
	}
	now := uc.now()
	doc := &Document{
		ID: id, SpaceID: space.ID, Title: title, Status: DocStatusDraft, Content: in.Content, Summary: in.Summary, Tags: tags,
		Source: source, SourceRef: in.SourceRef, OwnerID: owner, CreateUser: actor, UpdateUser: actor, CreateTime: now, UpdateTime: now,
	}
	auto := in.Slug == ""
	doc.Slug = in.Slug
	if auto {
		doc.Slug = slugify(title, id)
	}
	return doc, auto, nil
}

// insertDocument 落库：then 非 nil 时与插入同一事务执行（绑定附件、随即发布）；自动 slug 冲突时追加后缀整体重试一次。
func (uc *DocumentUsecase) insertDocument(ctx context.Context, doc *Document, autoSlug bool, then func(ctx context.Context, tx txrun.Tx) error) error {
	insert := func(ctx context.Context) error {
		if then == nil {
			return uc.docs.Create(ctx, doc)
		}
		return uc.txm.WithinTx(ctx, func(tx txrun.Tx) error {
			if err := uc.docs.Create(txrun.NewContext(ctx, tx), doc); err != nil {
				return err
			}
			return then(ctx, tx)
		})
	}
	err := insert(ctx)
	if errors.Is(err, ErrSlugExists) && autoSlug {
		doc.Slug = doc.Slug + "-" + strings.ReplaceAll(doc.ID, "-", "")[:6]
		err = insert(ctx)
	}
	return err
}

// DocumentPatch 保存草稿入参（nil = 不改）。
type DocumentPatch struct {
	Title         *string
	Content       *string
	Tags          *[]string
	Summary       *string
	OwnerID       *string
	ReviewAt      *time.Time
	ClearReviewAt bool
	// BaseUpdateTime 编辑所基于的 update_time；非 nil 时文档已被他人修改（update_time 不同）即返回 ErrDocumentConflict。
	BaseUpdateTime *time.Time
}

// Update 保存草稿：已发布文档的标题 / 正文改动只落草稿字段，其它元数据即时生效；归档文档不可改。
func (uc *DocumentUsecase) Update(ctx context.Context, userID, id string, p DocumentPatch) (*Document, error) {
	doc, _, acc, err := uc.require(ctx, userID, id, LevelWrite)
	if err != nil {
		return nil, err
	}
	if doc.Status == DocStatusArchived {
		return nil, ErrInvalidState
	}
	if p.Content != nil {
		if err := checkContent(*p.Content); err != nil {
			return nil, err
		}
	}
	if p.Title != nil && strings.TrimSpace(*p.Title) == "" {
		return nil, ErrInvalidArgument
	}
	switch doc.Status {
	case DocStatusPublished:
		if p.Title != nil {
			t := strings.TrimSpace(*p.Title)
			if t == doc.Title {
				doc.DraftTitle = nil
			} else {
				doc.DraftTitle = &t
			}
		}
		if p.Content != nil {
			c := *p.Content
			if c == doc.Content {
				doc.DraftContent = nil
			} else {
				doc.DraftContent = &c
			}
		}
	default:
		if p.Title != nil {
			doc.Title = strings.TrimSpace(*p.Title)
		}
		if p.Content != nil {
			doc.Content = *p.Content
		}
	}
	if p.Tags != nil {
		tags, err := normalizeTags(*p.Tags)
		if err != nil {
			return nil, err
		}
		doc.Tags = tags
	}
	if p.Summary != nil {
		doc.Summary = *p.Summary
	}
	if p.OwnerID != nil {
		if err := uc.spaces.checkUsers(ctx, []string{*p.OwnerID}); err != nil {
			return nil, err
		}
		doc.OwnerID = *p.OwnerID
	}
	if p.ClearReviewAt {
		doc.ReviewAt = nil
		doc.ReviewNotifyTime = nil
	} else if p.ReviewAt != nil {
		t := *p.ReviewAt
		doc.ReviewAt = &t
		doc.ReviewNotifyTime = nil
	}
	doc.UpdateUser = userID
	doc.UpdateTime = uc.now()
	err = uc.txm.WithinTx(ctx, func(tx txrun.Tx) error {
		tctx := txrun.NewContext(ctx, tx)
		if p.BaseUpdateTime != nil {
			// 行锁 + 比对与下面的写入同一事务：其间不会再有别的保存插进来。
			if err := uc.docs.LockUnchanged(tctx, doc.ID, *p.BaseUpdateTime); err != nil {
				return err
			}
		}
		if err := uc.docs.Update(tctx, doc, doc.Version); err != nil {
			return err
		}
		if p.ClearReviewAt || p.ReviewAt != nil {
			if err := uc.docs.ResetReviewNotified(tctx, doc.ID); err != nil {
				return err
			}
		}
		if p.Tags == nil {
			return nil
		}
		return uc.docs.SetTags(tctx, doc.ID, doc.Tags)
	})
	if err != nil {
		return nil, err
	}
	return uc.decorateOne(ctx, doc, acc)
}

// Publish 发布：空间要求审核且操作者不是管理级别时转为待审核（返回 pending=true）。
func (uc *DocumentUsecase) require(ctx context.Context, userID, id string, level int32) (*Document, *Space, *Access, error) {
	doc, err := uc.docs.Get(ctx, id)
	if err != nil {
		return nil, nil, nil, err
	}
	acc, err := uc.spaces.Resolve(ctx, userID)
	if err != nil {
		return nil, nil, nil, err
	}
	lv := acc.Level(doc.SpaceID)
	if lv == LevelNone {
		return nil, nil, nil, ErrDocumentNotFound
	}
	if lv < level {
		return nil, nil, nil, ErrForbidden
	}
	space, err := uc.spaces.repo.Get(ctx, doc.SpaceID)
	if err != nil {
		return nil, nil, nil, err
	}
	space.Level = lv
	return doc, space, acc, nil
}

// requireOwnerOrManage 文档负责人或空间管理级别。
func (uc *DocumentUsecase) requireOwnerOrManage(ctx context.Context, userID, id string) (*Document, *Space, *Access, error) {
	doc, space, acc, err := uc.require(ctx, userID, id, LevelRead)
	if err != nil {
		return nil, nil, nil, err
	}
	if doc.OwnerID != userID && acc.Level(space.ID) < LevelManage {
		return nil, nil, nil, ErrForbidden
	}
	return doc, space, acc, nil
}

// draftVisible 从未发布的草稿只对负责人与空间写权限可见（只读成员看不到别人的半成品，也不暴露其存在）。
func draftVisible(doc *Document, userID string, acc *Access) bool {
	return doc.Status != DocStatusDraft || doc.OwnerID == userID || acc.Level(doc.SpaceID) >= LevelWrite
}

// decorateOne 补展示字段（空间名、负责人名、级别；草稿正文按权限隐藏）。
func (uc *DocumentUsecase) decorateOne(ctx context.Context, doc *Document, acc *Access) (*Document, error) {
	if err := uc.decorate(ctx, []*Document{doc}, acc); err != nil {
		return nil, err
	}
	return doc, nil
}

func (uc *DocumentUsecase) decorate(ctx context.Context, docs []*Document, acc *Access) error {
	if len(docs) == 0 {
		return nil
	}
	// 只取这批文档涉及的空间的名称（去重后按主键查），不再每次把全部空间整行列出来。
	spaceIDs := make([]string, 0, len(docs))
	ids := make([]string, 0, len(docs))
	for _, d := range docs {
		spaceIDs = append(spaceIDs, d.SpaceID)
		ids = append(ids, d.OwnerID)
	}
	spaceNames, err := uc.spaces.repo.Names(ctx, slices.Compact(slices.Sorted(slices.Values(spaceIDs))))
	if err != nil {
		return err
	}
	names, err := uc.userNames(ctx, ids)
	if err != nil {
		return err
	}
	for _, d := range docs {
		d.SpaceName = spaceNames[d.SpaceID]
		d.OwnerName = names[d.OwnerID]
		d.Level = acc.Level(d.SpaceID)
		if d.Level < LevelWrite {
			// 审核意见（提交说明 / 驳回原因）与草稿同口径：只给能编辑的人。
			d.DraftContent, d.DraftTitle, d.ReviewNote = nil, nil, ""
		}
	}
	return nil
}

func (uc *DocumentUsecase) userNames(ctx context.Context, ids []string) (map[string]string, error) {
	ids = slices.Compact(slices.Sorted(slices.Values(ids)))
	if len(ids) == 0 {
		return map[string]string{}, nil
	}
	return uc.dir.UserNames(ctx, ids)
}

// notifyReviewPending 提交审核通知空间负责人（失败只记录，不影响主流程；通知写在独立事务）。
func (uc *DocumentUsecase) notifyReviewPending(ctx context.Context, doc *Document, space *Space, actor string) {
	if space.OwnerID == "" || space.OwnerID == actor {
		return
	}
	payload := events.KnowledgeReviewPending{
		DocumentID: doc.ID, Title: doc.Title, Space: space.Name, Submitter: actor, Path: "/knowledge/doc/" + doc.ID,
	}
	_ = uc.txm.WithinTx(ctx, func(tx txrun.Tx) error {
		_, err := uc.notify.NotifyEvent(ctx, tx, biznotify.Notice{
			BizID: NotifyBizID, Severity: 1,
			Title: "知识文档待审核：" + doc.Title, Payload: payload, Recipients: []string{space.OwnerID},
			DedupKey: EventReviewPending + ":" + doc.ID + ":" + uc.now().Format("2006-01-02"),
		})
		return err
	})
}

// notifyReviewResult 审核结果通知提交人与文档负责人（审核人自己除外；失败只记录，不影响主流程；通知写在
// 独立事务）。submitter 取审核前文档的最后修改人：提交审核时即提交人，待审核期间别人又改过则是那个人。
func (uc *DocumentUsecase) notifyReviewResult(ctx context.Context, doc *Document, space *Space, reviewer, submitter string, approved bool, note string) {
	recipients := make([]string, 0, 2)
	for _, id := range []string{submitter, doc.OwnerID} {
		if id != "" && id != reviewer && !slices.Contains(recipients, id) {
			recipients = append(recipients, id)
		}
	}
	if len(recipients) == 0 {
		return
	}
	payload := events.KnowledgeReviewResult{
		DocumentID: doc.ID, Title: doc.Title, Space: space.Name, Reviewer: reviewer, Approved: approved, Note: note,
		Path: "/knowledge/doc/" + doc.ID,
	}
	title := "知识文档审核被驳回：" + doc.Title
	if approved {
		title = "知识文档审核通过：" + doc.Title
	}
	_ = uc.txm.WithinTx(ctx, func(tx txrun.Tx) error {
		_, err := uc.notify.NotifyEvent(ctx, tx, biznotify.Notice{
			BizID: NotifyBizID, Severity: 1, Title: title, Payload: payload, Recipients: recipients,
			// 同一篇文档可以在一天内被多次驳回 / 通过，每次都要通知：去重键带到秒。
			DedupKey: payload.EventName() + ":" + doc.ID + ":" + uc.now().UTC().Format("20060102T150405"),
		})
		return err
	})
}

// buildChunks 分块并补齐标识字段。
func buildChunks(docID, spaceID string, version int32, title, content string) ([]*Chunk, error) {
	chunks := Split(title, content)
	for _, c := range chunks {
		id, err := idgen.NewID()
		if err != nil {
			return nil, err
		}
		c.ID, c.DocumentID, c.SpaceID, c.Version = id, docID, spaceID, version
	}
	return chunks, nil
}

// checkContent 正文长度与密钥扫描。
func checkContent(content string) error {
	if len(content) > MaxContentBytes {
		return ErrContentTooLarge
	}
	if findings := secretscan.Scan(content); len(findings) > 0 {
		f := findings[0]
		return ErrSecretDetected.WithMetadata(map[string]string{"line": fmt.Sprint(f.Line), "kind": f.Kind, "count": fmt.Sprint(len(findings))})
	}
	return nil
}

// checkContentOf 按文档来源校验正文。帮助文档只校验长度：它们是随前端公开发布的产品说明，任何人不登录就能读到，
// 里面的口令字样都是示例（如流水线配置里的 `key_password: COSIGN_PASSWORD`）；拿密钥扫描拦它不增加任何保护，
// 只会让带示例的那几篇永远进不了知识库。其余来源照常做密钥扫描。
func checkContentOf(source, content string) error {
	if source != SourceHelp {
		return checkContent(content)
	}
	if len(content) > MaxContentBytes {
		return ErrContentTooLarge
	}
	return nil
}

// normalizeTags 去空白、去重、限制数量与长度。
func normalizeTags(tags []string) ([]string, error) {
	out := make([]string, 0, len(tags))
	seen := map[string]struct{}{}
	for _, t := range tags {
		t = strings.TrimSpace(t)
		if t == "" {
			continue
		}
		if runeLen(t) > 32 {
			return nil, ErrInvalidArgument
		}
		if _, dup := seen[t]; dup {
			continue
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	if len(out) > maxTags {
		return nil, ErrInvalidArgument
	}
	return out, nil
}

// slugify 由标题生成 URL 片段：小写字母数字保留、其余折叠为连字符；中文等无可用字符时取 doc-<id 前 8 位>。
func slugify(title, id string) string {
	var b strings.Builder
	lastDash := true
	for _, r := range strings.ToLower(title) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
			lastDash = false
		case unicode.IsSpace(r), r == '-', r == '_', r == '.', r == '/':
			if !lastDash {
				b.WriteByte('-')
				lastDash = true
			}
		}
	}
	s := strings.Trim(b.String(), "-")
	if len(s) > 64 {
		s = strings.Trim(s[:64], "-")
	}
	if len(s) < 2 {
		return "doc-" + strings.ReplaceAll(id, "-", "")[:8]
	}
	return s
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
