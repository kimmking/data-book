-- 造数前置：数字辅助表 + 清空 deal
USE trade;
SET SESSION sql_log_bin = 0;

TRUNCATE TABLE deal;

DROP TABLE IF EXISTS nums;
CREATE TABLE nums (n INT NOT NULL PRIMARY KEY) ENGINE=InnoDB;

-- 10^5 行：0..99,999。每批取 10,000 个 a.n × 200 个 b.n = 200 万行
INSERT INTO nums (n)
WITH RECURSIVE s AS (SELECT 0 AS n UNION ALL SELECT n + 1 FROM s WHERE n < 9)
SELECT a.n + b.n * 10 + c.n * 100 + d.n * 1000 + e.n * 10000
FROM s a, s b, s c, s d, s e;

SELECT COUNT(*) AS nums_rows FROM nums;
