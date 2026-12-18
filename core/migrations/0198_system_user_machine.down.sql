-- 0198 回滚：去掉机器账号标记。

ALTER TABLE "system_user" DROP COLUMN IF EXISTS machine;
