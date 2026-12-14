-- 单批造数：由 gen-deal.sh 用 sed 替换 __LO__ / __HI__ 后执行
-- 每批 (HI-LO) × 200 行；deal_id 顺序递增，避免随机主键导致的索引页分裂
SET SESSION sql_log_bin = 0;
SET SESSION unique_checks = 0;

INSERT INTO deal (deal_id, order_id, account_id, symbol, market, side, price, qty,
                  amount, fee, trade_time, settle_date, status)
SELECT 900000000000 + a.n * 200 + b.n + 1,
       800000000000 + a.n * 200 + b.n + 1,
       10000000 + (a.n * 200 + b.n) % 1000 + 1,
       ELT(1 + (a.n % 5), '600519', '000001', '300750', '601318', '000858'),
       ELT(1 + (a.n % 3), 'SH', 'SZ', 'SH'),
       ELT(1 + (b.n % 2), 'B', 'S'),
       ROUND(10 + (a.n % 5000) * 0.01, 3),
       100 * (1 + (a.n + b.n) % 100),
       ROUND((10 + (a.n % 5000) * 0.01) * 100 * (1 + (a.n + b.n) % 100), 2),
       ROUND((10 + (a.n % 5000) * 0.01) * 100 * (1 + (a.n + b.n) % 100) * 0.0003, 2),
       FROM_UNIXTIME(UNIX_TIMESTAMP('2026-12-15 09:30:00') + (a.n % 14000))
         + INTERVAL (b.n % 1000) * 0.001 SECOND,
       '2026-12-15',
       0
FROM nums a, nums b
WHERE a.n >= __LO__ AND a.n < __HI__ AND b.n < 200;
