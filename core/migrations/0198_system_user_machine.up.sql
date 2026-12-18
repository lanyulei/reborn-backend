-- 0198 机器账号标记（迁移 0197 已被资源编排占用，顺延一号）：security.mfa.require 强制开启二次验证的范围是「人」。机器账号（builtin_agent 这类
-- 种子账号：口令列不是合法哈希、不能交互登录、只以委托令牌活动）没有可失窃的第二因子，不适用强制开启，
-- MFA 门槛（MfaGate.Required 与登录 / 外部登录 / Profile 的提示位）对 machine 账号一律放行。
-- 标记只能由迁移种子写入：不进用户管理的创建 / 编辑接口，避免被用来给真人豁免强制策略。

ALTER TABLE "system_user" ADD COLUMN machine boolean NOT NULL DEFAULT false;

COMMENT ON COLUMN "system_user".machine IS '机器账号：不能交互登录、不适用强制二次验证（security.mfa.require）；只能由迁移种子写入，不经接口授予';

UPDATE "system_user" SET machine = true
WHERE id = '018f3e1a-5b10-7000-8000-000000000001' AND username = 'builtin_agent';
