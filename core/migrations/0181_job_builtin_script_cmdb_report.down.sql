-- 0181 回退：只删除没被动过的内置脚本（固定 ID；版本仍是 1、没有修改人、未删除），与 0145 的回退口径相同。
DELETE FROM job_script
WHERE id = '018f3e1a-5b14-7000-8000-000000000008'::uuid
  AND name LIKE 'builtin\_%' AND version = 1 AND update_user IS NULL AND update_time = create_time AND delete_time IS NULL;
