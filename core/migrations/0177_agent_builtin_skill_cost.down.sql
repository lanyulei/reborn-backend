-- 0177 回退：删除本次追加的内置技能（按固定 ID；用户自建的同名技能不受影响）。

DELETE FROM agent_skill WHERE id = ANY (ARRAY['018f3e1a-5b11-7000-8000-000000000008']::uuid[]);
