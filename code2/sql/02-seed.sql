-- 卷二 POC：最小种子数据（正表）
-- 大批量 deal 数据用 code2/loadgen/gen-deal.sql 生成，不放在这里
USE trade;

-- 递归 CTE 默认上限 1000，20 万行要放开（8.0 起是会话级变量）
SET SESSION cte_max_recursion_depth = 1000000;

SET @start = UNIX_TIMESTAMP('2026-12-15 09:30:00');

-- 1,000 个资金账户
INSERT INTO account (account_id, branch_id, cust_name, id_no, balance, frozen, status, opened_at)
WITH RECURSIVE seq AS (
  SELECT 1 AS n UNION ALL SELECT n + 1 FROM seq WHERE n < 1000
)
SELECT
  10000000 + n,
  (n % 60) + 1,
  CONCAT('客户', LPAD(n, 4, '0')),
  CONCAT('31010', LPAD(n, 4, '0'), '****', LPAD(n % 10000, 4, '0')),
  100000 + n * 37.5,
  0,
  1,
  '2024-01-01 00:00:00' + INTERVAL (n % 700) DAY
FROM seq;

-- 持仓：每个账户 3 只
INSERT INTO position (account_id, symbol, qty, avail_qty, cost, mkt_value)
WITH RECURSIVE seq AS (
  SELECT 1 AS n UNION ALL SELECT n + 1 FROM seq WHERE n < 1000
)
SELECT
  10000000 + n,
  ELT(1 + (n % 3), '600519', '000001', '300750'),
  100 * (1 + n % 50),
  100 * (1 + n % 50),
  10.0 + (n % 200) * 0.37,
  0
FROM seq;

-- 成交：20 万行，够做增量与切换校验；千万级用 loadgen 生成
INSERT INTO deal (deal_id, order_id, account_id, symbol, market, side, price, qty,
                  amount, fee, trade_time, settle_date, status)
WITH RECURSIVE seq AS (
  SELECT 1 AS n UNION ALL SELECT n + 1 FROM seq WHERE n < 200000
)
SELECT
  900000000000 + n,
  800000000000 + n,
  10000000 + (n % 1000) + 1,
  ELT(1 + (n % 5), '600519', '000001', '300750', '601318', '000858'),
  ELT(1 + (n % 3), 'SH', 'SZ', 'SH'),
  ELT(1 + (n % 2), 'B', 'S'),
  ROUND(10 + (n % 5000) * 0.01, 3),
  100 * (1 + n % 100),
  ROUND((10 + (n % 5000) * 0.01) * 100 * (1 + n % 100), 2),
  ROUND((10 + (n % 5000) * 0.01) * 100 * (1 + n % 100) * 0.0003, 2),
  FROM_UNIXTIME(@start + (n % 14000)) + INTERVAL (n % 1000) * 0.001 SECOND,
  '2026-12-15',
  0
FROM seq;

SELECT 'account' AS t, COUNT(*) AS c FROM account
UNION ALL SELECT 'position', COUNT(*) FROM position
UNION ALL SELECT 'deal', COUNT(*) FROM deal;
