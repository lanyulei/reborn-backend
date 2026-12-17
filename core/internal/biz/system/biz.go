// system 域 biz providers：用户/角色/认证/授权/系统配置/登录日志。
// 域内代码同包（package biz）互引，跨域经顶层 internal/biz 聚合装配。
package biz

import "github.com/google/wire"

// ProviderSet is system 域 biz providers.
var ProviderSet = wire.NewSet(wire.Struct(new(UserDeps), "*"), NewUserUsecase, NewRoleUsecase, NewDeptUsecase, NewDirectoryUsecase, NewAdminDirectory, NewOperationHolders, NewSystemConfigUsecase, NewPermissionUsecase, NewAuthzUsecase, NewPasswordHasher, NewTokenSigner, wire.Struct(new(AuthDeps), "*"), NewAuthUsecase, NewAuthorizer, NewLoginLogUsecase, NewAvatarUsecase, NewOperationRegistryUsecase, NewOperationLogUsecase, NewOperationLogRecorder,
	// 强制修改预置初始口令的开关与判定；系统状态总览（依赖 / 可选能力 / 结构版本）。
	// 三方登录：身份源管理、跳转授权 / LDAP 登录与账号绑定。
	wire.Struct(new(IdentityProviderDeps), "*"), NewIdentityProviderUsecase, wire.Struct(new(ExternalAuthDeps), "*"), NewExternalAuthUsecase,
	NewPasswordChangeGate, wire.Struct(new(StatusDeps), "*"), NewStatusUsecase,
	// 登录二次验证：部署参数、认证 / 授权链路上的判定、登录第二步与验证方式管理。
	NewMfaSettings, NewMfaGate, wire.Struct(new(MfaDeps), "*"), NewMfaUsecase)
