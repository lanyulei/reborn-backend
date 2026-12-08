package biz

import (
	"context"

	"github.com/lanyulei/reborn/backend/kit/paging"
)

// 备注、钉住、时间线
// ---------------------------------------------------------------------------

// AddComment 备注（有读权限即可）。
func (uc *IncidentUsecase) AddComment(ctx context.Context, userID, id, text string, fileIDs []string) (*Event, error) {
	text = cleanText(text)
	if text == "" || len(text) > maxCommentBytes {
		return nil, invalid("comment must be 1-%d bytes", maxCommentBytes)
	}
	var out *Event
	_, err := uc.mutate(ctx, id, ActorUser, userID, func(ctx context.Context, m *mutation) error {
		if m.inc.Status == StatusMerged {
			return ErrStateInvalid
		}
		fileIDs = uniq(fileIDs)
		if len(fileIDs) > 0 {
			if err := uc.x.Files.BindTx(ctx, m.tx, userID, m.inc.ID, fileIDs); err != nil {
				return err
			}
		}
		out = m.event(EventComment, EventDetail{Text: text, FileIDs: fileIDs})
		m.touch()
		m.hook("comment", map[string]any{"text": truncate(text, 2000)})
		return nil
	})
	return out, err
}

// AddSystemNote 以平台身份在时间线上写一条说明（别的域把与本故障有关的结论写回来，如智能体运行的结论）。不走成员权限
// ——调用方是受信的后台循环，不是用户请求；已合并的故障不再接受（ErrStateInvalid）。超长的截断。
func (uc *IncidentUsecase) AddSystemNote(ctx context.Context, id, text string) error {
	text = truncateBytes(cleanText(text), maxCommentBytes)
	if text == "" {
		return invalid("note is empty")
	}
	_, err := uc.mutate(ctx, id, ActorSystem, "", func(ctx context.Context, m *mutation) error {
		if m.inc.Status == StatusMerged {
			return ErrStateInvalid
		}
		m.event(EventComment, EventDetail{Text: text})
		m.touch()
		return nil
	})
	return err
}

// PinEvent 钉住 / 取消钉住（处理人以上）。
func (uc *IncidentUsecase) PinEvent(ctx context.Context, userID, id, eventID string, pinned bool) (*Event, error) {
	ev, err := uc.d.Events.Get(ctx, id, eventID)
	if err != nil {
		return nil, err
	}
	_, err = uc.userMutate(ctx, userID, id, func(ctx context.Context, m *mutation, a access) error {
		if !a.canHandle() {
			return ErrForbidden
		}
		return uc.d.Events.SetPinnedTx(ctx, m.tx, id, eventID, pinned)
	})
	if err != nil {
		return nil, err
	}
	ev.Pinned = pinned
	return ev, nil
}

// TimelineItem 带操作者显示名的时间线记录。
type TimelineItem struct {
	*Event
	ActorName string
	// Names 细节里引用的用户 / 故障 / 建议的显示名。
	Names map[string]string
}

// ListTimeline 时间线（按时间升序）。
func (uc *IncidentUsecase) ListTimeline(ctx context.Context, id string, filter TimelineFilter, page, pageSize int64) ([]*TimelineItem, int64, error) {
	if _, err := uc.d.Incidents.Get(ctx, id); err != nil {
		return nil, 0, err
	}
	page, pageSize = paging.Normalize(page, min(pageSize, timelineMaxPageSize))
	if pageSize < 1 {
		pageSize = paging.DefaultPageSize
	}
	events, total, err := uc.d.Events.List(ctx, id, filter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	items, err := uc.timelineItems(ctx, events)
	return items, total, err
}

// timelineItems 补齐显示名。
func (uc *IncidentUsecase) timelineItems(ctx context.Context, events []*Event) ([]*TimelineItem, error) {
	ns := &nameSet{viewer: SystemActor} // 时间线只解析人与故障编号，不读资源
	for _, ev := range events {
		ns.user(ev.ActorID, ev.Detail.UserID)
		ns.incident(ev.Detail.IncidentID)
	}
	if err := uc.resolve(ctx, ns); err != nil {
		return nil, err
	}
	out := make([]*TimelineItem, 0, len(events))
	for _, ev := range events {
		out = append(out, &TimelineItem{Event: ev, ActorName: ns.get("user", ev.ActorID), Names: ns.names})
	}
	return out, nil
}

// ---------------------------------------------------------------------------
