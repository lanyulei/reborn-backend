package biz

import (
	"context"
	"fmt"
	"strings"

	"github.com/lanyulei/reborn/backend/core/internal/pkg/txrun"
)

func ingestPublishMode(want bool, space *Space, level int32) (publish, submit bool) {
	if !want {
		return false, false
	}
	if space.ReviewRequired && level < LevelManage {
		return false, true
	}
	return true, false
}

// ingestCreate 导入新建：建草稿、绑定源文件、记录任务 → 文档（then）、（要发布时）发布或提交审核，同一事务——任一步失败整体回滚，
// 重试不会留下半截文档或「文件已绑定」的死局。level 是创建者在空间的级别，决定发布还是提交审核。返回分块数。
func (uc *DocumentUsecase) ingestCreate(ctx context.Context, actor string, space *Space, in CreateDocumentInput, fileID string, level int32,
	then func(ctx context.Context, tx txrun.Tx, docID string) error,
) (*Document, int, error) {
	in.Source, in.SourceRef = SourceImport, fileID
	doc, auto, err := uc.newDocument(actor, space, in)
	if err != nil {
		return nil, 0, err
	}
	publish, submit := ingestPublishMode(in.Publish, space, level)
	if submit {
		doc.ReviewState, doc.ReviewNote = ReviewPending, "导入"
	}
	n := 0
	err = uc.insertDocument(ctx, doc, auto, func(ctx context.Context, tx txrun.Tx) error {
		if err := uc.files.Bind(ctx, tx, actor, BusinessType, doc.ID, []string{fileID}); err != nil {
			return err
		}
		if then != nil {
			if err := then(ctx, tx, doc.ID); err != nil {
				return err
			}
		}
		if !publish {
			return nil
		}
		if err := uc.publishContentTx(ctx, tx, doc, space, actor, doc.Title, doc.Content, "导入"); err != nil {
			return err
		}
		n = len(Split(doc.Title, doc.Content))
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	if submit {
		uc.notifyReviewPending(ctx, doc, space, actor)
	}
	return doc, n, nil
}

// ingestReplace 导入覆盖：把解析结果写入既有文档（已发布文档落草稿，publish 时随即发布或提交审核），与绑定源文件同一事务。
func (uc *DocumentUsecase) ingestReplace(ctx context.Context, actor string, space *Space, docID, title, content string, publish bool, fileID string, level int32) (*Document, int, error) {
	doc, err := uc.docs.Get(ctx, docID)
	if err != nil {
		return nil, 0, err
	}
	if doc.SpaceID != space.ID || doc.Status == DocStatusArchived {
		return nil, 0, ErrInvalidState
	}
	if err := checkContent(content); err != nil {
		return nil, 0, err
	}
	publish, submit := ingestPublishMode(publish, space, level)
	now := uc.now()
	n := 0
	err = uc.txm.WithinTx(ctx, func(tx txrun.Tx) error {
		if doc.Status == DocStatusPublished {
			doc.DraftTitle, doc.DraftContent = &title, &content
		} else {
			doc.Title, doc.Content = title, content
		}
		if submit {
			doc.ReviewState, doc.ReviewNote = ReviewPending, "导入"
		}
		doc.UpdateUser, doc.UpdateTime = actor, now
		if err := uc.docs.Update(txrun.NewContext(ctx, tx), doc, doc.Version); err != nil {
			return err
		}
		if err := uc.files.Bind(ctx, tx, actor, BusinessType, doc.ID, []string{fileID}); err != nil {
			return err
		}
		if !publish {
			return nil
		}
		if err := uc.publishContentTx(ctx, tx, doc, space, actor, title, content, "导入"); err != nil {
			return err
		}
		n = len(Split(title, content))
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	if submit {
		uc.notifyReviewPending(ctx, doc, space, actor)
	}
	return doc, n, nil
}

// ingestResume 导入任务重领时文档已由上一次建好（任务 → 文档在建档事务里记下）：不再建档 / 绑定，只补没做完的发布
// 或提交审核；已发布的直接返回。返回分块数（未发布为 0）。
func (uc *DocumentUsecase) ingestResume(ctx context.Context, actor string, space *Space, doc *Document, publish bool, level int32) (*Document, int, error) {
	if doc.Status == DocStatusPublished {
		return doc, len(Split(doc.Title, doc.Content)), nil
	}
	publish, submit := ingestPublishMode(publish, space, level)
	switch {
	case publish:
		if err := uc.publishContent(ctx, doc, space, actor, doc.Title, doc.Content, "导入"); err != nil {
			return nil, 0, err
		}
		return doc, len(Split(doc.Title, doc.Content)), nil
	case submit && doc.ReviewState != ReviewPending:
		doc.ReviewState, doc.ReviewNote = ReviewPending, "导入"
		doc.UpdateUser, doc.UpdateTime = actor, uc.now()
		if err := uc.docs.Update(ctx, doc, doc.Version); err != nil {
			return nil, 0, err
		}
		uc.notifyReviewPending(ctx, doc, space, actor)
	}
	return doc, 0, nil
}

// ---------- 助手页内上下文 ----------

// maxContextChars 拼进系统提示的正文上限。
const maxContextChars = 6000

// Describe 为助手页内上下文描述一篇文档（需读权限）：标题、空间、摘要、标签、目录与正文开头。
// 返回所属模块名（预加载工具用）与描述文本。
func (uc *DocumentUsecase) Describe(ctx context.Context, userID, id string) (module, text string, err error) {
	doc, err := uc.Get(ctx, userID, id, "")
	if err != nil {
		return "", "", err
	}
	var b strings.Builder
	fmt.Fprintf(&b, "用户正在查看知识文档《%s》（文档 ID：%s，所属空间：%s", doc.Title, doc.ID, doc.SpaceName)
	if doc.Version > 0 {
		fmt.Fprintf(&b, "，版本 v%d", doc.Version)
	}
	b.WriteString("）。\n")
	if s := firstNonEmpty(doc.Summary, doc.AISummary); s != "" {
		b.WriteString("摘要：" + s + "\n")
	}
	if len(doc.Tags) > 0 {
		b.WriteString("标签：" + strings.Join(doc.Tags, "、") + "\n")
	}
	if len(doc.Headings) > 0 {
		b.WriteString("目录：\n")
		for i, h := range doc.Headings {
			if i >= 40 {
				b.WriteString("- …\n")
				break
			}
			b.WriteString("- " + h + "\n")
		}
	}
	content := []rune(doc.Content)
	if len(content) > maxContextChars {
		content = content[:maxContextChars]
	}
	b.WriteString("正文（可能被截断；需要某一节的完整内容时用 KnowledgeService_GetDocument 带 heading_path 获取）：\n")
	b.WriteString(string(content))
	return "knowledge", b.String(), nil
}

// ---------- 内部辅助 ----------

// require 取文档并要求对其空间至少 level（不可见按不存在）。
