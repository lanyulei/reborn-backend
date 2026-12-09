package biz

// 权限目录的一部分：见 catalog.go 的 permissionCatalog（各模块的文件按同一顺序拼接）。

// catalogOncall 值班管理的菜单与元素。
var catalogOncall = []MenuSpec{
	{
		Code: "oncall.calendar",
		Name: "值班日历",
		DefaultOps: []string{
			"/oncall.v1.OncallScheduleService/ListShifts",
			"/oncall.v1.OncallScheduleService/GetCurrentDuty",
			"/oncall.v1.OncallScheduleService/ListSchedules",
			"/oncall.v1.OncallGroupService/ListGroups",
			"/oncall.v1.OncallGroupService/ListGroupMembers",
			"/oncall.v1.OncallGroupService/ListUserCandidates",
		},
		Elements: []ElementSpec{
			{
				Code: "oncall.calendar.override",
				Name: "替班 / 撤销替班",
				Ops: []string{
					"/oncall.v1.OncallScheduleService/CreateOverride",
					"/oncall.v1.OncallScheduleService/RevokeOverride",
				},
			},
			{
				Code: "oncall.calendar.share",
				Name: "管理我的公共地址",
				Ops: []string{
					"/oncall.v1.OncallShareService/ListShareLinks",
					"/oncall.v1.OncallShareService/CreateShareLink",
					"/oncall.v1.OncallShareService/GetShareLinkToken",
					"/oncall.v1.OncallShareService/ResetShareLink",
					"/oncall.v1.OncallShareService/DeleteShareLink",
				},
			},
		},
	},
	{
		Code: "oncall.group",
		Name: "值班分组",
		DefaultOps: []string{
			"/oncall.v1.OncallGroupService/ListGroups",
			"/oncall.v1.OncallGroupService/GetGroup",
			"/oncall.v1.OncallGroupService/ListGroupMembers",
			"/oncall.v1.OncallGroupService/ListChangeLogs",
			"/oncall.v1.OncallScheduleService/ListSchedules",
			"/oncall.v1.OncallScheduleService/GetSchedule",
			"/oncall.v1.OncallScheduleService/GetCurrentDuty",
			"/oncall.v1.OncallScheduleService/PreviewSchedule",
			"/oncall.v1.OncallScheduleService/GetNotificationStatus",
			"/oncall.v1.OncallShareService/ListShareLinks",
		},
		Elements: []ElementSpec{
			{Code: "oncall.group.create", Name: "新建分组", Ops: []string{"/oncall.v1.OncallGroupService/CreateGroup"}},
			{Code: "oncall.group.edit", Name: "编辑分组", Ops: []string{"/oncall.v1.OncallGroupService/UpdateGroup"}},
			{Code: "oncall.group.delete", Name: "删除分组", Ops: []string{"/oncall.v1.OncallGroupService/DeleteGroup"}},
			{
				Code: "oncall.group.member",
				Name: "管理分组成员",
				Ops: []string{
					"/oncall.v1.OncallGroupService/ListUserCandidates",
					"/oncall.v1.OncallGroupService/AddGroupMembers",
					"/oncall.v1.OncallGroupService/UpdateGroupMember",
					"/oncall.v1.OncallGroupService/RemoveGroupMember",
				},
			},
			{
				Code: "oncall.group.schedule",
				Name: "管理值班表",
				Ops: []string{
					"/oncall.v1.OncallScheduleService/CreateSchedule",
					"/oncall.v1.OncallScheduleService/UpdateSchedule",
					"/oncall.v1.OncallScheduleService/UpdateScheduleStatus",
					"/oncall.v1.OncallScheduleService/DeleteSchedule",
					"/oncall.v1.OncallScheduleService/SendScheduleNotification",
					"/oncall.v1.OncallScheduleService/ListScheduleNotificationResults",
				},
			},
			{
				Code: "oncall.group.share",
				Name: "管理公共地址",
				Ops: []string{
					"/oncall.v1.OncallShareService/CreateShareLink",
					"/oncall.v1.OncallShareService/GetShareLinkToken",
					"/oncall.v1.OncallShareService/ResetShareLink",
					"/oncall.v1.OncallShareService/DeleteShareLink",
				},
			},
		},
	},
}
