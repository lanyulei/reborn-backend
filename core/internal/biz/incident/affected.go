package biz

import (
	"context"
	"slices"

	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// maxAffectedCIs 一个故障记录的受影响资源个数上限。
const maxAffectedCIs = 500

// checkAffected 校验操作人要新加进「受影响资源」的资源：必须存在、且在操作人的资源管理数据范围之内。
//
// 受影响资源不只是展示信息——处置预案的作业靶标只能取自它（及其上游），而作业由代理账号执行。不校验
// 的话，能编辑故障的人可以把自己管不到的主机填进来、再借预案在上面执行作业。
//
// 只校验新加的：告警带进来的、别人之前加的资源不要求当前操作人也能看到（否则范围小的人没法编辑故障）。
// 须在事务之外调用（读 CMDB 走连接池里的其它连接）。
func (uc *IncidentUsecase) checkAffected(ctx context.Context, userID string, added []string) error {
	if len(added) == 0 {
		return nil
	}
	if len(added) > maxAffectedCIs || slices.ContainsFunc(added, func(id string) bool { return !idgen.IsUUID(id) }) {
		return errAffectedUnavailable()
	}
	allows, err := uc.d.CMDB.Viewer(ctx, userID)
	if err != nil {
		return err
	}
	for batch := range slices.Chunk(added, MaxCardsPerLookup) {
		cards, err := uc.d.CMDB.Cards(ctx, batch)
		if err != nil {
			return err
		}
		if len(cards) != len(batch) {
			return errAffectedUnavailable()
		}
		for _, c := range cards {
			if !slices.Contains(batch, c.ID) || !allows(c.ModelCode, c.Env) {
				return errAffectedUnavailable()
			}
		}
	}
	return nil
}

// errAffectedUnavailable 资源不存在与无权不作区分（不泄露范围外资源是否存在）。
func errAffectedUnavailable() error {
	return invalid("an affected resource does not exist or is outside your data scope")
}

// addedTo 返回 want 里不在 have 中的项（保持 want 的顺序）。
func addedTo(want, have []string) []string {
	var out []string
	for _, id := range want {
		if !slices.Contains(have, id) {
			out = append(out, id)
		}
	}
	return out
}
