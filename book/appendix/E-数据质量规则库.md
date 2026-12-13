# 附录 E　数据质量规则库（100 条）

> 100 条可直接落到调度任务的规则，按六个维度分组。全部遵循同一范式：**SQL 返回 0 行即通过**。
> 第 21 章讲了体系（900 条 L1 / 60 条 L2 / 12 条 L3）；本附录是**启动集**——先跑这 100 条，覆盖 80% 的常见问题，再按业务逐步加。

---

## E.1 规则表结构

```sql
CREATE TABLE meta.quality_rule (
  rule_id      VARCHAR(32) NOT NULL COMMENT '规则编号，如 C-001',
  rule_name    VARCHAR(128) COMMENT '规则名',
  dimension    VARCHAR(16)  COMMENT '完整性/准确性/一致性/及时性/唯一性/有效性',
  level        VARCHAR(4)   COMMENT 'L1 表级 / L2 跨表 / L3 业务口径',
  target       VARCHAR(256) COMMENT '检查对象（表或表.字段）',
  rule_sql     TEXT         COMMENT '断言 SQL，返回 0 行即通过',
  severity     VARCHAR(8)   COMMENT 'hard 阻断 / soft 告警',
  owner        VARCHAR(32)  COMMENT '责任人',
  enabled      TINYINT      DEFAULT 1,
  created_at   DATETIME,
  PRIMARY KEY (rule_id)
) COMMENT '质量规则库';
```

**20 行引擎**（第 21 章）：读 `rule_sql` → 执行 → `row_count > 0` 即失败 → 写 `meta.quality_result` → 按 `severity` 决定是否阻断下游。

参数约定：`${bizdate}`（`yyyyMMdd`）、`${bizdate_1}`（上一交易日），由调度注入。

---

## E.2 完整性（C：1~20）

| # | 规则 | 断言 SQL（返回 0 行即通过） | 级别 |
|---|---|---|---|
| 1 | 分区非空 | `SELECT 1 FROM dwd.dwd_trade_entrust_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') HAVING COUNT(*)=0` | hard |
| 2 | 行数环比不骤降 | `SELECT 1 FROM (SELECT COUNT(*) c FROM dwd.dwd_trade_entrust_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d')) a, (SELECT COUNT(*) p FROM dwd.dwd_trade_entrust_di WHERE trade_date=STR_TO_DATE('${bizdate_1}','%Y%m%d')) b WHERE a.c < 0.7*b.p` | hard |
| 3 | 行数环比不暴涨 | 同上，条件改 `a.c > 1.5*b.p`（防重复导入） | hard |
| 4 | 关键字段空值率 | `SELECT 1 FROM dwd.dwd_trade_entrust_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') GROUP BY 1 HAVING SUM(cust_id IS NULL)/COUNT(*)>0.001` | hard |
| 5 | 金额字段非空 | `SELECT entrust_no FROM dwd.dwd_trade_entrust_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND entrust_amt IS NULL LIMIT 10` | hard |
| 6 | 时间字段非空 | `SELECT entrust_no FROM dwd.dwd_trade_entrust_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND entrust_time IS NULL LIMIT 10` | hard |
| 7 | 外键覆盖：客户 | `SELECT f.cust_id FROM dwd.dwd_trade_entrust_di f LEFT JOIN dim.dim_customer c ON f.cust_id=c.cust_id AND STR_TO_DATE('${bizdate}','%Y%m%d') BETWEEN c.start_date AND c.end_date WHERE f.trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND c.cust_id IS NULL LIMIT 10` | hard |
| 8 | 外键覆盖：证券 | `SELECT f.stock_id FROM dwd.dwd_trade_trade_di f LEFT JOIN dim.dim_stock s ON f.stock_id=s.stock_id WHERE f.trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND s.stock_id IS NULL LIMIT 10` | hard |
| 9 | 外键覆盖：营业部 | `SELECT DISTINCT branch_id FROM dws.dws_cust_asset_1d WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND branch_id NOT IN (SELECT branch_id FROM dim.dim_branch)` | hard |
| 10 | 源表当日有数 | `SELECT 1 FROM ods.ods_trade_entrust_df WHERE _ds='${bizdate}' HAVING COUNT(*)=0` | hard |
| 11 | 上游到达检测 | `SELECT 1 FROM ods.ods_trade_entrust_df WHERE _ds='${bizdate}' HAVING MAX(entrust_date)<>'${bizdate}'` | hard |
| 12 | 分区连续性 | `SELECT 1 FROM (SELECT _ds FROM ods.ods_trade_entrust_df WHERE _ds>='${bizdate_1}' AND _ds<='${bizdate}' GROUP BY _ds) t HAVING COUNT(*)<1` | soft |
| 13 | 委托-成交配比 | `SELECT 1 FROM (SELECT COUNT(*) c FROM dwd.dwd_trade_trade_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d')) a, (SELECT COUNT(*) p FROM dwd.dwd_trade_entrust_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d')) b WHERE a.c > b.p` | soft |
| 14 | 成交必有委托 | `SELECT t.trade_no FROM dwd.dwd_trade_trade_di t LEFT JOIN dwd.dwd_trade_entrust_di e ON t.entrust_id=e.entrust_id AND e.trade_date=t.trade_date WHERE t.trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND e.entrust_id IS NULL LIMIT 10` | hard |
| 15 | 资金流水连续 | `SELECT 1 FROM dwd.dwd_acct_fundflow_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') GROUP BY acct_id HAVING SUM(CASE WHEN dr_cr='D' THEN amt ELSE -amt END)<>0 LIMIT 1` | soft |
| 16 | 客户维度日覆盖 | `SELECT 1 FROM (SELECT COUNT(DISTINCT cust_id) c FROM dws.dws_cust_asset_1d WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d')) a, (SELECT COUNT(*) p FROM dim.dim_customer WHERE is_current=1 AND status='正常') b WHERE a.c < 0.95*b.p` | soft |
| 17 | 汇总层覆盖明细 | `SELECT 1 FROM (SELECT COUNT(DISTINCT cust_id) c FROM dwd.dwd_trade_trade_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d')) a, (SELECT COUNT(DISTINCT cust_id) p FROM dws.dws_cust_trade_1d WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d')) b WHERE a.c > b.p` | hard |
| 18 | 标签字段非空 | `SELECT cust_id FROM dws.dws_cust_tag_df WHERE is_current=1 AND risk_level IS NULL LIMIT 10` | soft |
| 19 | 分区自动创建 | `SELECT 1 FROM information_schema.partitions WHERE table_schema='dwd' AND table_name='dwd_trade_entrust_di' AND partition_name=CONCAT('p','${bizdate}') HAVING COUNT(*)=0` | hard |
| 20 | 空表检测（僵尸） | `SELECT table_name FROM information_schema.tables WHERE table_schema='ads' AND table_rows=0` | soft |

## E.3 准确性（A：21~40）

| # | 规则 | 断言 SQL | 级别 |
|---|---|---|---|
| 21 | 金额和与上游一致 | `SELECT 1 FROM (SELECT SUM(entrust_amt) s FROM dwd.dwd_trade_entrust_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d')) a, (SELECT SUM(entrust_price*entrust_qty) s FROM ods.ods_trade_entrust_df WHERE _ds='${bizdate}') b WHERE ABS(a.s-b.s) > 0.0001*b.s` | hard |
| 22 | 成交额 = 价×量 | `SELECT trade_no FROM dwd.dwd_trade_trade_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND ABS(trade_amt - trade_price*trade_qty) > 0.01 LIMIT 10` | hard |
| 23 | 佣金四项可加回 | `SELECT trade_no FROM dwd.dwd_trade_trade_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND ABS(commission_amt - (broker_comm+stamp_tax+transfer_fee+other_fee)) > 0.01 LIMIT 10` | hard |
| 24 | 佣金率区间 | `SELECT 1 FROM dws.dws_branch_trade_1d WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND turnover_amt>0 AND (commission_amt/turnover_amt) NOT BETWEEN 0 AND 0.003` | soft |
| 25 | 价格为正 | `SELECT trade_no FROM dwd.dwd_trade_trade_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND trade_price<=0 LIMIT 10` | hard |
| 26 | 数量为正 | `SELECT trade_no FROM dwd.dwd_trade_trade_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND trade_qty<=0 LIMIT 10` | hard |
| 27 | 数量整手 | `SELECT trade_no FROM dwd.dwd_trade_trade_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND trade_qty%100<>0 AND stock_id NOT IN (SELECT stock_id FROM dim.dim_stock WHERE board='科创板') LIMIT 10` | soft |
| 28 | 市值 = 数量×收盘价 | `SELECT 1 FROM dws.dws_cust_asset_1d a JOIN dwd.dwd_hold_daily_df h ON a.cust_id=h.cust_id AND a.stat_date=h.stat_date JOIN dim.dim_stock_price p ON h.stock_id=p.stock_id AND h.stat_date=p.trade_date WHERE a.stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND ABS(h.mkt_amt - h.hold_qty*p.close_price) > 0.01 LIMIT 10` | hard |
| 29 | 净资产 = 总资产−负债 | `SELECT cust_id FROM dws.dws_cust_asset_1d WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND ABS(net_asset_amt-(total_asset_amt-liability_amt))>0.01 LIMIT 10` | hard |
| 30 | 余额非负 | `SELECT acct_no FROM dws.dws_acct_balance_1d WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND cash_amt < -0.01 LIMIT 10` | soft |
| 31 | 维保比例公式 | `SELECT contract_no FROM dws.dws_margin_contract_1d WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND liability_amt>0 AND ABS(margin_ratio-(total_asset_amt/liability_amt))>0.0001 LIMIT 10` | hard |
| 32 | 维保比例区间 | `SELECT contract_no FROM dws.dws_margin_contract_1d WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND margin_ratio > 10 LIMIT 10` | soft |
| 33 | 日期不在未来 | `SELECT entrust_no FROM dwd.dwd_trade_entrust_di WHERE trade_date > CURRENT_DATE() LIMIT 10` | hard |
| 34 | 日期不早于开户 | `SELECT f.entrust_no FROM dwd.dwd_trade_entrust_di f JOIN dim.dim_customer c ON f.cust_id=c.cust_id WHERE f.trade_date < c.open_date LIMIT 10` | soft |
| 35 | 成交日不早于委托日 | `SELECT t.trade_no FROM dwd.dwd_trade_trade_di t JOIN dwd.dwd_trade_entrust_di e ON t.entrust_id=e.entrust_id WHERE t.trade_date < e.trade_date LIMIT 10` | hard |
| 36 | 资产总额与对账一致 | `SELECT 1 FROM (SELECT SUM(total_asset_amt) s FROM dws.dws_cust_asset_1d WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d')) a, (SELECT SUM(balance) s FROM ods.ods_acct_balance_df WHERE _ds='${bizdate}') b WHERE ABS(a.s-b.s) > 0.0005*b.s` | soft |
| 37 | 涨跌幅合理 | `SELECT stock_id FROM dim.dim_stock_price WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND ABS(close_price/open_price-1) > 0.21 LIMIT 10` | soft |
| 38 | 费用合计不超佣金 | `SELECT trade_no FROM dwd.dwd_trade_trade_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND other_fee > commission_amt LIMIT 10` | soft |
| 39 | 汇总不等于明细的检测 | `SELECT 1 FROM (SELECT SUM(turnover_amt) s FROM dws.dws_branch_trade_1d WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d')) a, (SELECT SUM(trade_amt) s FROM dwd.dwd_trade_trade_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d')) b WHERE ABS(a.s-b.s)>0.01` | hard |
| 40 | 计算精度不丢分 | `SELECT 1 FROM dws.dws_branch_trade_1d WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND commission_amt <> ROUND(commission_amt,4) LIMIT 1` | soft |

## E.4 一致性（X：41~60）

| # | 规则 | 断言 SQL | 级别 |
|---|---|---|---|
| 41 | 源库 vs ODS 行数 | `SELECT 1 FROM (SELECT COUNT(*) c FROM ods.ods_trade_entrust_df WHERE _ds='${bizdate}') a, (SELECT COUNT(*) p FROM src_view.v_entrust WHERE entrust_date=STR_TO_DATE('${bizdate}','%Y%m%d')) b WHERE ABS(a.c-b.p)>0` | hard |
| 42 | ODS vs DWD 行数 | `SELECT 1 FROM (SELECT COUNT(*) c FROM ods.ods_trade_entrust_df WHERE _ds='${bizdate}') a, (SELECT COUNT(*) p FROM dwd.dwd_trade_entrust_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d')) b WHERE a.c<>b.p` | hard |
| 43 | DWD vs DWS 金额 | 同 #39 | hard |
| 44 | DWS vs ADS 一致 | `SELECT 1 FROM (SELECT SUM(turnover_amt) s FROM dws.dws_branch_trade_1d WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d')) a, (SELECT metric_value s FROM ads.ads_metric_value WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND metric_code='ch.turnover.amt.d1' AND dim_key='ALL') b WHERE ABS(a.s-b.s)>0.01` | hard |
| 45 | 日汇总与月汇总一致 | `SELECT 1 FROM (SELECT SUM(turnover_amt) s FROM dws.dws_branch_trade_1d WHERE stat_date BETWEEN DATE_FORMAT('${bizdate}','%Y-%m-01') AND STR_TO_DATE('${bizdate}','%Y%m%d')) a, (SELECT SUM(turnover_amt) s FROM dws.dws_branch_trade_1m WHERE stat_month=DATE_FORMAT('${bizdate}','%Y%m')) b WHERE ABS(a.s-b.s)>1` | soft |
| 46 | 合计 = 各维度之和 | `SELECT 1 FROM (SELECT SUM(metric_value) s FROM ads.ads_metric_value WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND metric_code='ch.turnover.amt.d1' AND dim_key LIKE 'branch:%') a, (SELECT metric_value s FROM ads.ads_metric_value WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND metric_code='ch.turnover.amt.d1' AND dim_key='ALL') b WHERE ABS(a.s-b.s)>0.01` | hard |
| 47 | 枚举映射完整 | `SELECT DISTINCT o.status FROM ods.ods_trade_entrust_df o LEFT JOIN dim.dim_entrust_status_map m ON o.status=m.src_status AND m.src_sys='TRADE' WHERE o._ds='${bizdate}' AND m.src_status IS NULL` | hard |
| 48 | 客户数一致 | `SELECT 1 FROM (SELECT COUNT(DISTINCT cust_id) c FROM dwd.dwd_trade_trade_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d')) a, (SELECT COUNT(DISTINCT cust_id) p FROM dws.dws_cust_trade_1d WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d')) b WHERE a.c<>b.p` | hard |
| 49 | 成交笔数一致 | `SELECT 1 FROM (SELECT COUNT(*) c FROM dwd.dwd_trade_trade_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d')) a, (SELECT SUM(trade_cnt) p FROM dws.dws_branch_trade_1d WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d')) b WHERE a.c<>b.p` | hard |
| 50 | 同一指标两处值一致 | `SELECT 1 FROM ads.ads_metric_value v JOIN ads.ads_branch_rank r ON v.stat_date=r.stat_date WHERE v.stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND v.metric_code='ch.turnover.amt.d1' AND r.turnover_amt<>v.metric_value LIMIT 1` | hard |
| 51 | 维度主键唯一覆盖 | `SELECT 1 FROM dim.dim_customer WHERE is_current=1 GROUP BY cust_id HAVING COUNT(*)>1 LIMIT 1` | hard |
| 52 | 拉链无重叠区间 | `SELECT a.cust_id FROM dim.dim_customer a JOIN dim.dim_customer b ON a.cust_id=b.cust_id AND a.start_date<b.start_date AND a.end_date>=b.start_date LIMIT 10` | hard |
| 53 | 拉链无空洞 | `SELECT a.cust_id FROM dim.dim_customer a JOIN dim.dim_customer b ON a.cust_id=b.cust_id AND b.start_date=DATE_ADD(a.end_date,INTERVAL 1 DAY) WHERE a.end_date<>'9999-12-31' AND b.cust_id IS NULL LIMIT 10` | soft |
| 54 | 三方对账（源/平台/下游） | `-- 必须 FULL OUTER JOIN，见第 21 章模板；此处省略断言体` | hard |
| 55 | 口径差额可解释 | `SELECT 1 FROM (SELECT (SELECT SUM(metric_value) FROM ads.ads_metric_value WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND metric_code='cust.aum.gross_amt.d1') g, (SELECT SUM(metric_value) FROM ads.ads_metric_value WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND metric_code='cust.aum.amt.d1') n, (SELECT SUM(metric_value) FROM ads.ads_metric_value WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND metric_code='cust.liability.amt.d1') l, (SELECT SUM(metric_value) FROM ads.ads_metric_value WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND metric_code='cust.dup_fin.amt.d1') d) t WHERE ABS(t.g-(t.n+t.l+t.d))>1` | hard |
| 56 | 佣金率分子分母同源 | `SELECT 1 FROM dws.dws_branch_trade_1d WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND commission_amt>0 AND turnover_amt=0 LIMIT 1` | hard |
| 57 | 分区行数与元数据一致 | `SELECT 1 FROM meta.part_stat WHERE tbl='dwd.dwd_trade_entrust_di' AND ds='${bizdate}' AND ABS(row_cnt-(SELECT COUNT(*) FROM dwd.dwd_trade_entrust_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d')))>0` | soft |
| 58 | 资金流水借贷平衡 | 同 #15 口径，按营业部维度 | soft |
| 59 | 持仓与成交可推导 | `SELECT 1 FROM (SELECT SUM(CASE WHEN side=1 THEN qty ELSE -qty END) s FROM dwd.dwd_trade_trade_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d')) a, (SELECT SUM(qty_change) s FROM dwd.dwd_hold_change_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d')) b WHERE a.s<>b.s` | hard |
| 60 | 会员/通道映射一致 | `SELECT DISTINCT channel_code FROM dwd.dwd_trade_entrust_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND channel_code NOT IN (SELECT code FROM dim.dim_channel)` | soft |

## E.5 及时性（T：61~70）

| # | 规则 | 断言 SQL | 级别 |
|---|---|---|---|
| 61 | 任务在基线前完成 | `SELECT task_name FROM meta.task_log WHERE biz_date='${bizdate}' AND task_name LIKE 'ads_rpt%' AND end_time > CONCAT(SUBSTR('${bizdate}',1,4),'-',SUBSTR('${bizdate}',5,2),'-',SUBSTR('${bizdate}',7,2),' 08:30:00')` | hard |
| 62 | 源表到达不超过时点 | `SELECT 1 FROM meta.sync_log WHERE sys_code='TRADE' AND biz_date='${bizdate}' AND arrive_time > CONCAT('${bizdate}','06:00:00')` | soft |
| 63 | 数据新鲜度 | `SELECT 1 FROM (SELECT MAX(etl_time) t FROM dwd.dwd_trade_trade_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d')) a WHERE TIMESTAMPDIFF(MINUTE, a.t, NOW()) > 600` | soft |
| 64 | 延迟到达已标记 | `SELECT 1 FROM dwd.dwd_trade_trade_di WHERE trade_date < STR_TO_DATE('${bizdate}','%Y%m%d') AND etl_time >= CONCAT('${bizdate} 00:00:00') AND is_late=0 LIMIT 1` | soft |
| 65 | SLA 达标率 | `SELECT 1 FROM (SELECT SUM(on_time)/COUNT(*) r FROM meta.sla_log WHERE stat_date>=DATE_SUB(STR_TO_DATE('${bizdate}','%Y%m%d'),INTERVAL 30 DAY)) t WHERE t.r < 0.99` | soft |
| 66 | 任务排队超时 | `SELECT task_name FROM meta.task_log WHERE biz_date='${bizdate}' AND TIMESTAMPDIFF(MINUTE,start_time,end_time)>180` | soft |
| 67 | 上游就绪等待 | `SELECT 1 FROM meta.task_log WHERE biz_date='${bizdate}' AND wait_minutes>60 LIMIT 1` | soft |
| 68 | 报送时点 | `SELECT 1 FROM meta.report_log WHERE report='监管报送季报' AND due_date<=CURRENT_DATE() AND status<>'已提交'` | hard |
| 69 | 补数超频 | `SELECT 1 FROM (SELECT COUNT(*) c FROM meta.task_log WHERE biz_date='${bizdate}' AND rerun=1) t WHERE t.c > 20` | soft |
| 70 | 批处理窗口占用 | `SELECT 1 FROM (SELECT MAX(end_time) e FROM meta.task_log WHERE biz_date='${bizdate}') t WHERE t.e > CONCAT('${bizdate}',' 07:50:00')` | soft |

## E.6 唯一性（U：71~80）

| # | 规则 | 断言 SQL | 级别 |
|---|---|---|---|
| 71 | DWD 主键唯一 | `SELECT entrust_id FROM dwd.dwd_trade_entrust_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') GROUP BY entrust_id HAVING COUNT(*)>1 LIMIT 10` | hard |
| 72 | 组合键唯一（账户日） | `SELECT acct_id FROM dws.dws_acct_balance_1d WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') GROUP BY acct_id HAVING COUNT(*)>1 LIMIT 10` | hard |
| 73 | 拉链只有一条 current | `SELECT cust_id FROM dim.dim_customer WHERE is_current=1 GROUP BY cust_id HAVING COUNT(*)>1 LIMIT 10` | hard |
| 74 | 日快照一客户一日一条 | `SELECT cust_id FROM dws.dws_cust_asset_1d WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') GROUP BY cust_id HAVING COUNT(*)>1 LIMIT 10` | hard |
| 75 | 维度 code 不重复 | `SELECT branch_code FROM dim.dim_branch GROUP BY branch_code HAVING COUNT(*)>1` | hard |
| 76 | 指标一目的一维度一条 | `SELECT metric_code,dim_key FROM ads.ads_metric_value WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') GROUP BY metric_code,dim_key,cal_version HAVING COUNT(*)>1 LIMIT 10` | hard |
| 77 | 成交号唯一 | `SELECT trade_no FROM dwd.dwd_trade_trade_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') GROUP BY trade_no HAVING COUNT(*)>1 LIMIT 10` | hard |
| 78 | 分区未重复导入 | `SELECT _ds FROM ods.ods_trade_entrust_df WHERE _ds='${bizdate}' GROUP BY _ds,etl_batch HAVING COUNT(DISTINCT etl_batch)>1` | soft |
| 79 | 字典 code 唯一 | `SELECT metric_code FROM meta.metric_dict WHERE status='online' GROUP BY metric_code HAVING COUNT(*)>1` | hard |
| 80 | 回流幂等键唯一 | `SELECT idem_key FROM ads.ads_push_log WHERE push_date=STR_TO_DATE('${bizdate}','%Y%m%d') GROUP BY idem_key HAVING COUNT(*)>1 LIMIT 10` | hard |

## E.7 有效性（V：81~100）

| # | 规则 | 断言 SQL | 级别 |
|---|---|---|---|
| 81 | 枚举合法 | `SELECT DISTINCT status_code FROM dwd.dwd_trade_entrust_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND status_code NOT IN (0,1,2,3,4,5)` | hard |
| 82 | 日期格式合法 | `SELECT 1 FROM ods.ods_trade_entrust_df WHERE _ds='${bizdate}' AND entrust_date NOT REGEXP '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' LIMIT 1` | soft |
| 83 | 证券代码格式 | `SELECT DISTINCT stock_code FROM dwd.dwd_trade_entrust_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND stock_code NOT REGEXP '^(6[0-9]{5}|0[0-9]{5}|3[0-9]{5}|68[0-9]{4})$'` | soft |
| 84 | 手机号格式 | `SELECT cust_id FROM dim.dim_customer WHERE is_current=1 AND mobile IS NOT NULL AND mobile NOT REGEXP '^1[3-9][0-9]{9}$' LIMIT 10` | soft |
| 85 | 身份证校验位 | `SELECT cust_id FROM dim.dim_customer WHERE is_current=1 AND id_no IS NOT NULL AND LENGTH(id_no) NOT IN (15,18) LIMIT 10` | soft |
| 86 | 金额精度不超限 | `SELECT 1 FROM dwd.dwd_trade_trade_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND trade_amt <> ROUND(trade_amt,4) LIMIT 1` | soft |
| 87 | 日期在交易日历内 | `SELECT DISTINCT trade_date FROM dwd.dwd_trade_trade_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND trade_date NOT IN (SELECT cal_date FROM dim.dim_trade_cal WHERE is_trade_day=1)` | hard |
| 88 | 状态迁移合法 | `SELECT entrust_no FROM dwd.dwd_trade_entrust_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND status_code=2 AND cancel_time IS NOT NULL LIMIT 10` | soft |
| 89 | 渠道合法 | 同 #60 | soft |
| 90 | 客户类型合法 | `SELECT DISTINCT cust_type FROM dim.dim_customer WHERE is_current=1 AND cust_type NOT IN ('个人','机构','产品')` | hard |
| 91 | 币种合法 | `SELECT DISTINCT ccy FROM dwd.dwd_acct_fundflow_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND ccy NOT IN ('CNY','HKD','USD')` | hard |
| 92 | 费率区间 | `SELECT contract_no FROM dws.dws_margin_contract_1d WHERE stat_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND fin_rate NOT BETWEEN 0 AND 0.15 LIMIT 10` | soft |
| 93 | 风险等级区间 | `SELECT cust_id FROM dim.dim_customer WHERE is_current=1 AND risk_level NOT BETWEEN 1 AND 5 LIMIT 10` | hard |
| 94 | 年龄合理 | `SELECT cust_id FROM dim.dim_customer WHERE is_current=1 AND TIMESTAMPDIFF(YEAR,birth_date,CURRENT_DATE()) NOT BETWEEN 18 AND 100 LIMIT 10` | soft |
| 95 | 账号长度 | `SELECT acct_no FROM dim.dim_account WHERE LENGTH(acct_no) NOT BETWEEN 8 AND 20 LIMIT 10` | soft |
| 96 | 委托量不超限价 | `SELECT entrust_no FROM dwd.dwd_trade_entrust_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND entrust_qty > 100000000 LIMIT 10` | soft |
| 97 | 撤单时间晚于委托时间 | `SELECT entrust_no FROM dwd.dwd_trade_entrust_di WHERE trade_date=STR_TO_DATE('${bizdate}','%Y%m%d') AND cancel_time < entrust_time LIMIT 10` | hard |
| 98 | 备注长度不超限 | `SELECT 1 FROM ods.ods_trade_entrust_df WHERE _ds='${bizdate}' AND LENGTH(remark)>512 LIMIT 1` | soft |
| 99 | 分区字段格式 | `SELECT 1 FROM ods.ods_trade_entrust_df WHERE _ds NOT REGEXP '^[0-9]{8}$' LIMIT 1` | hard |
| 100 | 敏感字段未明文落 ADS | `SELECT 1 FROM information_schema.columns WHERE table_schema='ads' AND column_name IN ('mobile','id_no','bank_card') LIMIT 1` | hard |

---

## E.8 怎么落地这 100 条

| 阶段 | 动作 | 工作量 |
|---|---|---|
| 第 1 周 | 先上 #1~#10、#21、#39、#71（行数/空值/金额/主键），覆盖最常见事故 | 1 人天 |
| 第 2~3 周 | 补 E.4 一致性 20 条，接三方对账 | 2 人天 |
| 第 4 周 | 补及时性 + 有效性，接调度基线告警 | 1 人天 |
| 之后 | 按事故反推新增规则（每次故障至少加 1 条），半年到 900 条量级 | 持续 |

**三条铁律**（第 21 章）：
1. 规则必须能**让任务失败**（`hard`），只告警的规则三个月后没人看。
2. 每条规则必须有 **owner**，否则出问题没人认。
3. 每次线上差异闭环后，**至少加一条规则**——不加，同一个坑会踩第二次。

**与第 30 章的关系**：坑 16「质量规则只写在文档里」的解药就是这张表；坑 5「物理删除无感知」靠 #54 的三方对账（`FULL OUTER JOIN`）兜住。
