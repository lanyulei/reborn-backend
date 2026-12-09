-- 0151 回滚：删掉登录失败计数表（回到各实例内存计数）。
DROP TABLE IF EXISTS system_login_throttle;
