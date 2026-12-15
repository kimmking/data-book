-- CDC 专用账号：权限最小集（第 6 章坑 8 反例对照）
-- 券商生产上不要给 root。这里给的是"能跑通 CDC"的最小集合。
USE mysql;

DROP USER IF EXISTS 'cdc_user'@'%';
CREATE USER 'cdc_user'@'%' IDENTIFIED BY 'cdc_pwd_2026';

-- ① 复制权限：读 binlog 必须
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'cdc_user'@'%';
-- ② 业务库只读：快照阶段要 SELECT
GRANT SELECT ON trade.* TO 'cdc_user'@'%';
-- ③ Flink CDC 3.7 incremental snapshot 需要写位点表（可选，写在自己的库）
CREATE DATABASE IF NOT EXISTS cdc_meta;
GRANT ALL PRIVILEGES ON cdc_meta.* TO 'cdc_user'@'%';
-- ④ 少数场景需要（不建议）：RELOAD 用于 FLUSH TABLES WITH READ LOCK
-- GRANT RELOAD ON *.* TO 'cdc_user'@'%';

FLUSH PRIVILEGES;
SHOW GRANTS FOR 'cdc_user'@'%';
