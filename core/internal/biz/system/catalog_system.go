package biz

// 权限目录的一部分：见 catalog.go 的 permissionCatalog（各模块的文件按同一顺序拼接）。

// catalogSystem 系统管理（用户 / 角色 / 部门 …）的菜单与元素。
var catalogSystem = []MenuSpec{
	{
		Code: "system.user",
		Name: "用户管理",
		// 部门列表：用户页的部门筛选与所属部门选择依赖部门树。
		DefaultOps: []string{
			"/system.v1.UserService/ListUsers",
			"/system.v1.DeptService/ListDepts",
		},
		Elements: []ElementSpec{
			{
				Code: "system.user.create",
				Name: "新建用户",
				Ops:  []string{"/system.v1.UserService/CreateUser"},
			},
			{
				Code: "system.user.edit",
				Name: "编辑用户",
				Ops: []string{
					"/system.v1.UserService/GetUser",
					"/system.v1.UserService/UpdateUser",
				},
			},
			{
				Code: "system.user.status",
				Name: "变更用户状态",
				Ops:  []string{"/system.v1.UserService/UpdateUserStatus"},
			},
			{
				Code: "system.user.reset_password",
				Name: "重置密码",
				Ops:  []string{"/system.v1.UserService/ResetUserPassword"},
			},
			{
				Code: "system.user.reset_mfa",
				Name: "重置二次验证",
				Ops:  []string{"/system.v1.UserService/ResetUserMfa"},
			},
			{
				Code: "system.user.bind_role",
				Name: "角色绑定",
				Ops: []string{
					"/system.v1.UserService/ListUserRoles",
					"/system.v1.UserService/BindUserRoles",
					"/system.v1.RoleService/ListRoles",
				},
			},
			{
				Code: "system.user.delete",
				Name: "删除用户",
				Ops:  []string{"/system.v1.UserService/DeleteUser"},
			},
		},
	},
	{
		Code: "system.role",
		Name: "角色管理",
		DefaultOps: []string{
			"/system.v1.RoleService/ListRoles",
		},
		Elements: []ElementSpec{
			{
				Code: "system.role.create",
				Name: "新建角色",
				Ops:  []string{"/system.v1.RoleService/CreateRole"},
			},
			{
				Code: "system.role.edit",
				Name: "编辑角色",
				Ops: []string{
					"/system.v1.RoleService/GetRole",
					"/system.v1.RoleService/UpdateRole",
				},
			},
			{
				Code: "system.role.grant",
				Name: "角色授权",
				Ops: []string{
					"/system.v1.RoleService/GetRolePermissions",
					"/system.v1.RoleService/SetRolePermissions",
					"/system.v1.RoleService/ListPermissionCatalog",
					"/system.v1.RoleService/ListOperations",
					// 容器平台数据范围（角色在哪些集群的哪些命名空间有什么档位）与选择集群用的集群列表。
					"/k8s.v1.K8sScopeService/GetRoleScope",
					"/k8s.v1.K8sScopeService/ReplaceRoleScope",
					"/k8s.v1.K8sClusterService/ListClusters",
				},
			},
			{
				Code: "system.role.delete",
				Name: "删除角色",
				Ops:  []string{"/system.v1.RoleService/DeleteRole"},
			},
		},
	},
	{
		Code: "system.dept",
		Name: "部门管理",
		// 成员抽屉与负责人/成员选择走部门域自己的最小披露接口，不附带完整用户列表。
		DefaultOps: []string{
			"/system.v1.DeptService/ListDepts",
			"/system.v1.DeptService/ListDeptMembers",
			"/system.v1.DeptService/ListUserCandidates",
		},
		Elements: []ElementSpec{
			{
				Code: "system.dept.create",
				Name: "新建部门",
				Ops:  []string{"/system.v1.DeptService/CreateDept"},
			},
			{
				Code: "system.dept.edit",
				Name: "编辑部门",
				// 编辑表单可同时调整上级部门，移动与更新一并授权
				Ops: []string{
					"/system.v1.DeptService/GetDept",
					"/system.v1.DeptService/UpdateDept",
					"/system.v1.DeptService/MoveDept",
				},
			},
			{
				Code: "system.dept.member",
				Name: "管理部门成员",
				Ops: []string{
					"/system.v1.DeptService/AddDeptMembers",
					"/system.v1.DeptService/RemoveDeptMember",
				},
			},
			{
				Code: "system.dept.delete",
				Name: "删除部门",
				Ops:  []string{"/system.v1.DeptService/DeleteDept"},
			},
		},
	},
}

// catalogSystemAdmin 系统管理（系统状态 / 配置 / 插件）的菜单与元素。
var catalogSystemAdmin = []MenuSpec{
	{
		Code: "system.status",
		Name: "系统状态",
		DefaultOps: []string{
			"/system.v1.SystemStatusService/GetSystemStatusOverview",
		},
		// 只读总览（依赖 / 可选能力 / 结构版本），页内无功能元素
	},
	{
		Code: "system.config",
		Name: "系统配置",
		// 纯可见性菜单：GetSystemConfig/GetSystemLogo 匿名免检、不在
		// 可授权枚举内，无页面默认接口
		Elements: []ElementSpec{
			{
				Code: "system.config.edit",
				Name: "编辑系统配置",
				// 更新配置与上传 logo 同属编辑动作，一并授权
				Ops: []string{
					"/system.v1.SystemConfigService/UpdateSystemConfig",
					"/system.v1.SystemConfigService/UploadSystemLogo",
				},
			},
		},
	},
	{
		Code: "system.identity",
		Name: "登录方式",
		// 三方登录身份源（OIDC / LDAP / 飞书 / 钉钉 / 企业微信）的管理页。登录页与个人设置里的账号绑定走
		// 匿名 / 自助接口，不在可授权枚举内。
		DefaultOps: []string{
			"/system.v1.IdentityProviderService/ListIdentityProviders",
		},
		Elements: []ElementSpec{
			{
				Code: "system.identity.create",
				Name: "新建登录方式",
				Ops:  []string{"/system.v1.IdentityProviderService/CreateIdentityProvider"},
			},
			{
				Code: "system.identity.edit",
				Name: "编辑登录方式",
				Ops:  []string{"/system.v1.IdentityProviderService/UpdateIdentityProvider"},
			},
			{
				Code: "system.identity.status",
				Name: "启停登录方式",
				Ops:  []string{"/system.v1.IdentityProviderService/SetIdentityProviderEnabled"},
			},
			{
				Code: "system.identity.delete",
				Name: "删除登录方式",
				Ops:  []string{"/system.v1.IdentityProviderService/DeleteIdentityProvider"},
			},
		},
	},
	{
		Code: "system.plugin",
		Name: "插件管理",
		// 插件包登记页（kit/plugin 的管理面）：列表带在线实例汇总，详情带各宿主实例的状态；
		// 同页还展示各宿主实例发现的文件、宿主心跳与操作记录（都是只读）。
		// 启停与重启直接影响宿主上的插件进程，各自单独成元素，可独立授予。
		// 「登记已发现的文件」既可能新建也可能升级已有的包，新建与编辑两个元素都带它。
		DefaultOps: []string{
			"/plugin.v1.PluginBundleService/ListBundles",
			"/plugin.v1.PluginBundleService/GetBundle",
			"/plugin.v1.PluginBundleService/ListDiscoveries",
			"/plugin.v1.PluginBundleService/ListHosts",
			"/plugin.v1.PluginBundleService/ListAudits",
		},
		Elements: []ElementSpec{
			{
				Code: "system.plugin.create",
				Name: "新建插件包",
				Ops: []string{
					"/plugin.v1.PluginBundleService/RegisterDiscovery",
				},
			},
			{
				Code: "system.plugin.edit",
				Name: "编辑插件包",
				Ops: []string{
					"/plugin.v1.PluginBundleService/UpdateBundle",
					"/plugin.v1.PluginBundleService/RegisterDiscovery",
				},
			},
			{
				Code: "system.plugin.toggle",
				Name: "启停插件包",
				Ops:  []string{"/plugin.v1.PluginBundleService/SetBundleEnabled"},
			},
			{
				Code: "system.plugin.restart",
				Name: "重启插件包",
				Ops:  []string{"/plugin.v1.PluginBundleService/RestartBundle"},
			},
			{
				Code: "system.plugin.delete",
				Name: "删除插件包",
				Ops:  []string{"/plugin.v1.PluginBundleService/DeleteBundle"},
			},
		},
	},
}
