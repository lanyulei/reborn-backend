-- 0118 回滚：去掉会话污染标记。
ALTER TABLE assistant_conversation DROP COLUMN IF EXISTS tainted;
