-- 0143 回退：删除四个预置角色及其授权。只删本迁移写入的那几行（固定主键），而且只在角色没有被用起来时删：
-- 已经绑定给用户的保留（连同授权），被别的表引用着的（按角色划的数据范围等，外键）也保留——回退不应该让在用的
-- 账号突然失去权限。管理员在这些角色上改过的授权随角色一起删除（角色都不在了，授权没有意义）。
DO $$
DECLARE
    rid uuid;
BEGIN
    FOREACH rid IN ARRAY ARRAY[
        '01a1b987-129c-7186-9a25-92bd159a7670',
        '01a1b987-129c-7186-9a25-92bd159a7671',
        '01a1b987-129c-7186-9a25-92bd159a7672',
        '01a1b987-129c-7186-9a25-92bd159a7673'
    ]::uuid[]
    LOOP
        CONTINUE WHEN EXISTS (SELECT 1 FROM system_user_role WHERE role_id = rid);
        -- 每个角色一个子事务：删角色那一步撞上外键时整组回滚（授权不会被单独删掉），继续处理下一个。
        BEGIN
            DELETE FROM system_permission WHERE role_id = rid;
            DELETE FROM system_grant WHERE role_id = rid;
            DELETE FROM system_role WHERE id = rid;
        EXCEPTION WHEN foreign_key_violation THEN
            RAISE NOTICE 'preset role % is still referenced, kept', rid;
        END;
    END LOOP;
END $$;
