package data

import (
	"strconv"

	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
)

// 状态字面量拼进语句而不作参数（部分索引谓词 `WHERE status = 1` 与执行计划不变），取值只来自 kit/monitorcontract。
var (
	sqlAlertFiring = strconv.Itoa(int(mc.AlertFiring))
	sqlCmdPending  = strconv.Itoa(int(mc.CmdPending))
)
