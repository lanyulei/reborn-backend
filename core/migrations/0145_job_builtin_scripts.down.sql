-- 0145 回退：只删除没被动过的内置脚本（按固定 ID；版本仍是 1、没有修改人、未删除）。改过的保留；
-- 用户自建的同名脚本不受影响。已提交的执行记录里固化了脚本内容，不依赖脚本库里的行。

DELETE FROM job_script
WHERE id = ANY (ARRAY['018f3e1a-5b14-7000-8000-000000000001', '018f3e1a-5b14-7000-8000-000000000002', '018f3e1a-5b14-7000-8000-000000000003', '018f3e1a-5b14-7000-8000-000000000004', '018f3e1a-5b14-7000-8000-000000000005', '018f3e1a-5b14-7000-8000-000000000006', '018f3e1a-5b14-7000-8000-000000000007']::uuid[])
  AND name LIKE 'builtin\_%' AND version = 1 AND update_user IS NULL AND update_time = create_time AND delete_time IS NULL;
