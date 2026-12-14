package biz

import (
	bizcost "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
)

// NewCostLineRetention 解析 cost.line_retention（账单明细的保留期）：整段或该项不配置 = 永久保留（与这一项出现之前相同）；
// 取值校验见 bizcost.NewLineRetention，不合法时装配失败。
func NewCostLineRetention(c *conf.Cost) (bizcost.LineRetention, error) {
	return bizcost.NewLineRetention(c.GetLineRetention().AsDuration())
}
