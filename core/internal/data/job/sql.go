package data

import (
	"strconv"

	"github.com/lanyulei/reborn/backend/kit/jobcontract"
)

// 执行状态的字面量拼进语句而不作参数（部分索引谓词与执行计划不变），取值只来自 kit/jobcontract。
var (
	sqlActiveStatuses = jobcontract.SQLActiveStatuses
	sqlStatusSuccess  = strconv.Itoa(int(jobcontract.StatusSuccess))
	sqlStatusUnknown  = strconv.Itoa(int(jobcontract.StatusUnknown))
)
