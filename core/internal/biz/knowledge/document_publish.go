package biz

import (
	"context"
	"time"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

func (uc *DocumentUsecase) Publish(ctx context.Context, userID, id, note string) (*Document, bool, error) {
	doc, space, acc, err := uc.require(ctx, userID, id, LevelWrite)
	if err != nil {
		return nil, false, err
	}
	pending, err := uc.publishOrSubmit(ctx, doc, space, userID, acc.Level(space.ID), note)
	if err != nil {
		return nil, false, err
	}
	out, err := uc.decorateOne(ctx, doc, acc)
	return out, pending, err
}

// publishOrSubmit 发布或提交审核。
func (uc *DocumentUsecase) publishOrSubmit(ctx context.Context, doc *Document, space *Space, actor string, level int32, note string) (bool, error) {
	if doc.Status == DocStatusArchived {
		return false, ErrInvalidState
	}
	if doc.Status == DocStatusPublished && !doc.HasDraft() {
		return false, ErrInvalidState
	}
	if space.ReviewRequired && level < LevelManage {
		if doc.ReviewState == ReviewPending {
			return true, nil
		}
		doc.ReviewState = ReviewPending
		doc.ReviewNote = note
		doc.UpdateUser = actor
		doc.UpdateTime = uc.now()
		if err := uc.docs.Update(ctx, doc, doc.Version); err != nil {
			return false, err
		}
		uc.notifyReviewPending(ctx, doc, space, actor)
		return true, nil
	}
	title, content := doc.Title, doc.Content
	if doc.DraftTitle != nil {
		title = *doc.DraftTitle
	}
	if doc.DraftContent != nil {
		content = *doc.DraftContent
	}
	return false, uc.publishContent(ctx, doc, space, actor, title, content, note)
}

// publishContent 以给定标题 / 正文发布新版本：写版本、更新文档、整篇替换分块、排队索引任务，同一事务。
func (uc *DocumentUsecase) publishContent(ctx context.Context, doc *Document, space *Space, actor, title, content, note string) error {
	return uc.txm.WithinTx(ctx, func(tx txrun.Tx) error {
		return uc.publishContentTx(ctx, tx, doc, space, actor, title, content, note)
	})
}

// publishContentTx 在调用方事务内发布（导入路径与建档 / 绑定附件同一事务）。
func (uc *DocumentUsecase) publishContentTx(ctx context.Context, tx txrun.Tx, doc *Document, space *Space, actor, title, content, note string) error {
	if err := checkContentOf(doc.Source, content); err != nil {
		return err
	}
	now := uc.now()
	chunks, err := buildChunks(doc.ID, space.ID, doc.Version+1, title, content)
	if err != nil {
		return err
	}
	vid, err := idgen.NewID()
	if err != nil {
		return err
	}
	version := &Version{ID: vid, DocumentID: doc.ID, Version: doc.Version + 1, Title: title, Content: content, Note: note, PublishUser: actor, CreateTime: now}
	tctx := txrun.NewContext(ctx, tx)
	if err := uc.versions.CreateTx(ctx, tx, version); err != nil {
		return err
	}
	prev := doc.Version
	doc.Status, doc.Title, doc.Content = DocStatusPublished, title, content
	doc.DraftTitle, doc.DraftContent = nil, nil
	doc.ReviewState, doc.ReviewNote = ReviewNone, ""
	doc.Version = version.Version
	doc.PublishTime = &now
	doc.IndexStatus = IndexPending
	if len(chunks) == 0 {
		doc.IndexStatus = IndexDone
	}
	reviewChanged := space.ReviewDays > 0
	if reviewChanged {
		at := now.Add(time.Duration(space.ReviewDays) * 24 * time.Hour)
		doc.ReviewAt = &at
		doc.ReviewNotifyTime = nil
	}
	doc.UpdateUser, doc.UpdateTime = actor, now
	if err := uc.docs.Update(tctx, doc, prev); err != nil {
		return err
	}
	if reviewChanged {
		if err := uc.docs.ResetReviewNotified(tctx, doc.ID); err != nil {
			return err
		}
	}
	if err := uc.docs.SetIndexStatus(tctx, doc.ID, doc.IndexStatus); err != nil {
		return err
	}
	if err := uc.chunks.ReplaceTx(ctx, tx, doc.ID, chunks); err != nil {
		return err
	}
	if len(chunks) == 0 {
		return uc.index.DeleteTx(ctx, tx, doc.ID)
	}
	return uc.index.UpsertTx(ctx, tx, doc.ID, doc.Version)
}

// Review 审核待发布文档（需管理级别）：通过即发布，驳回退回。
func (uc *DocumentUsecase) Review(ctx context.Context, userID, id string, approved bool, note string) (*Document, error) {
	doc, space, acc, err := uc.require(ctx, userID, id, LevelManage)
	if err != nil {
		return nil, err
	}
	if doc.ReviewState != ReviewPending {
		return nil, ErrInvalidState
	}
	submitter := doc.UpdateUser
	if approved {
		title, content := doc.Title, doc.Content
		if doc.DraftTitle != nil {
			title = *doc.DraftTitle
		}
		if doc.DraftContent != nil {
			content = *doc.DraftContent
		}
		if err := uc.publishContent(ctx, doc, space, userID, title, content, note); err != nil {
			return nil, err
		}
	} else {
		doc.ReviewState, doc.ReviewNote = ReviewNone, note
		doc.UpdateUser, doc.UpdateTime = userID, uc.now()
		if err := uc.docs.Update(ctx, doc, doc.Version); err != nil {
			return nil, err
		}
	}
	uc.notifyReviewResult(ctx, doc, space, userID, submitter, approved, note)
	return uc.decorateOne(ctx, doc, acc)
}

// ConfirmReview 确认文档仍然有效：复审时间顺延一个周期（空间无周期则清除）。文档负责人或空间写权限。
func (uc *DocumentUsecase) ConfirmReview(ctx context.Context, userID, id string) (*Document, error) {
	doc, space, acc, err := uc.require(ctx, userID, id, LevelRead)
	if err != nil {
		return nil, err
	}
	if doc.OwnerID != userID && acc.Level(space.ID) < LevelWrite {
		return nil, ErrForbidden
	}
	if doc.Status != DocStatusPublished {
		return nil, ErrInvalidState
	}
	now := uc.now()
	if space.ReviewDays > 0 {
		at := now.Add(time.Duration(space.ReviewDays) * 24 * time.Hour)
		doc.ReviewAt = &at
	} else {
		doc.ReviewAt = nil
	}
	doc.ReviewNotifyTime = nil
	doc.UpdateUser, doc.UpdateTime = userID, now
	err = uc.txm.WithinTx(ctx, func(tx txrun.Tx) error {
		tctx := txrun.NewContext(ctx, tx)
		if err := uc.docs.Update(tctx, doc, doc.Version); err != nil {
			return err
		}
		return uc.docs.ResetReviewNotified(tctx, doc.ID)
	})
	if err != nil {
		return nil, err
	}
	return uc.decorateOne(ctx, doc, acc)
}

// Archive 归档：同事务删索引（文档负责人或空间管理级别）。
func (uc *DocumentUsecase) Archive(ctx context.Context, userID, id string) (*Document, error) {
	doc, _, acc, err := uc.requireOwnerOrManage(ctx, userID, id)
	if err != nil {
		return nil, err
	}
	if doc.Status == DocStatusArchived {
		return nil, ErrInvalidState
	}
	err = uc.txm.WithinTx(ctx, func(tx txrun.Tx) error {
		tctx := txrun.NewContext(ctx, tx)
		doc.Status = DocStatusArchived
		doc.ReviewState, doc.ReviewNote = ReviewNone, ""
		doc.IndexStatus = IndexNone
		doc.UpdateUser, doc.UpdateTime = userID, uc.now()
		if err := uc.docs.Update(tctx, doc, doc.Version); err != nil {
			return err
		}
		if err := uc.docs.SetIndexStatus(tctx, doc.ID, doc.IndexStatus); err != nil {
			return err
		}
		if err := uc.chunks.DeleteTx(ctx, tx, doc.ID); err != nil {
			return err
		}
		return uc.index.DeleteTx(ctx, tx, doc.ID)
	})
	if err != nil {
		return nil, err
	}
	return uc.decorateOne(ctx, doc, acc)
}

// Restore 恢复归档文档：发布过的回到已发布并重建索引，否则回到草稿。
func (uc *DocumentUsecase) Restore(ctx context.Context, userID, id string) (*Document, error) {
	doc, space, acc, err := uc.requireOwnerOrManage(ctx, userID, id)
	if err != nil {
		return nil, err
	}
	if doc.Status != DocStatusArchived {
		return nil, ErrInvalidState
	}
	if doc.Version == 0 {
		doc.Status = DocStatusDraft
		doc.UpdateUser, doc.UpdateTime = userID, uc.now()
		if err := uc.docs.Update(ctx, doc, doc.Version); err != nil {
			return nil, err
		}
		return uc.decorateOne(ctx, doc, acc)
	}
	chunks, err := buildChunks(doc.ID, space.ID, doc.Version, doc.Title, doc.Content)
	if err != nil {
		return nil, err
	}
	err = uc.txm.WithinTx(ctx, func(tx txrun.Tx) error {
		tctx := txrun.NewContext(ctx, tx)
		doc.Status = DocStatusPublished
		doc.IndexStatus = IndexPending
		doc.UpdateUser, doc.UpdateTime = userID, uc.now()
		if err := uc.docs.Update(tctx, doc, doc.Version); err != nil {
			return err
		}
		if err := uc.docs.SetIndexStatus(tctx, doc.ID, doc.IndexStatus); err != nil {
			return err
		}
		if err := uc.chunks.ReplaceTx(ctx, tx, doc.ID, chunks); err != nil {
			return err
		}
		return uc.index.UpsertTx(ctx, tx, doc.ID, doc.Version)
	})
	if err != nil {
		return nil, err
	}
	return uc.decorateOne(ctx, doc, acc)
}

// Delete 软删：同事务删索引、释放附件。
func (uc *DocumentUsecase) Delete(ctx context.Context, userID, id string) error {
	doc, _, _, err := uc.requireOwnerOrManage(ctx, userID, id)
	if err != nil {
		return err
	}
	return uc.remove(ctx, doc.ID)
}

// remove 软删一篇文档并同事务删索引、释放附件（不做权限判定：接口删除与帮助文档下线共用）。
func (uc *DocumentUsecase) remove(ctx context.Context, id string) error {
	return uc.txm.WithinTx(ctx, func(tx txrun.Tx) error {
		if err := uc.docs.SoftDelete(txrun.NewContext(ctx, tx), id, uc.now()); err != nil {
			return err
		}
		if err := uc.chunks.DeleteTx(ctx, tx, id); err != nil {
			return err
		}
		if err := uc.index.DeleteTx(ctx, tx, id); err != nil {
			return err
		}
		return uc.files.Release(ctx, tx, BusinessType, id)
	})
}

// Get 文档详情（需读权限）：headingPath 非空只取该节；草稿正文仅写权限可见；从未发布的草稿只有负责人与写权限可见。
