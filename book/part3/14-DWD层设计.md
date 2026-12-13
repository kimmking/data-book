# 第 14 章　DWD 层设计：明细事实表

> DWD 是全书的承重层。它要解决四个问题：12 套库怎么映射成 10 个主题域、状态码怎么归一、金额单位怎么统一、脏数据往哪去。这一章给三张核心事实表的完整 DDL + ETL + 校验 SQL，可以直接改成自己的表用。

---

## 14.1 本章要解决的问题

1. 12 套源库怎么映射成 10 个主题域？映射原则是什么？
2. 清洗规则库包含哪些规则？每条规则放哪一层？
3. 三张核心事实表（委托、成交、资金流水）怎么建、怎么算、怎么验？
4. 脏数据怎么分流而不丢？
5. DWD 的粒度声明怎么写才不会含糊？

---

## 14.2 12 套库 → 10 个主题域

![图 14-1　12 套源库到 10 个主题域的映射：一个源库可能喂多个域，一个域也可能吃多个源库](fig:dwd-mapping)

### 14.2.1 映射原则

**原则一：按业务过程分域，不按源系统分域。**
`trade` 库既提供委托（交易域）也提供资金流水（资金域），不能因为同库就放一起。

**原则二：一个主题域内的事实表粒度必须可比。**
交易域里委托、成交、撤单都是"事件级"，能放在一起分析。如果把"客户日汇总"也放进来，粒度就乱了。

**原则三：不适合任何域的，建新域，不硬塞。**

### 14.2.2 完整映射表

| 主题域 | 源系统 | 事实表 | 粒度 | 日均行数 |
|---|---|---|---|---|
| **客户** | acct, crm | `dwd_acct_open_di`<br>`dwd_acct_close_di` | 一次开户<br>一次销户 | 1,200<br>80 |
| **交易** | trade, opt, margin | `dwd_trade_entrust_di`<br>`dwd_trade_deal_di`<br>`dwd_trade_cancel_di` | 一笔委托<br>一笔成交<br>一笔撤单 | 180 万<br>165 万<br>21 万 |
| **资产** | trade, acct, bank | `dwd_position_snapshot_df`<br>`dwd_customer_asset_df` | 客户×标的×日<br>客户×日 | 1,100 万<br>302 万 |
| **资金** | bank, acct | `dwd_fund_flow_di`<br>`dwd_bank_transfer_di` | 一笔资金变动<br>一笔银证转账 | 95 万<br>8 万 |
| **信用** | margin | `dwd_margin_contract_df`<br>`dwd_margin_trade_di` | 一个合约（累积）<br>一笔两融交易 | 42 万<br>6 万 |
| **产品** | am, crm | `dwd_prod_order_di`<br>`dwd_prod_holding_df` | 一笔申赎<br>客户×产品×日 | 8,000<br>18 万 |
| **行情** | mkt | `dwd_quote_daily_df` | 标的×日 | 1.2 万 |
| **渠道** | app, crm | `dwd_app_event_di`<br>`dwd_campaign_expose_di` | 一次事件<br>一次曝光 | 800 万<br>40 万 |
| **佣金** | trade, am, fin | `dwd_commission_di` | 一笔佣金 | 165 万 |
| **合规** | comp, trade | `dwd_comp_alert_di`<br>`dwd_suitability_check_di` | 一次预警<br>一次适当性校验 | 300<br>2.4 万 |

**合计 18 张事实表**，覆盖第 3 章的 120 个指标。

### 14.2.3 为什么合规单独成域

券商有"从业人员交易监控""客户适当性管理""异常交易监控"三类合规需求，数据来源跨交易、HR、CRM。如果塞进交易域，会导致交易域事实表混入非交易事件；单独成域，规则清晰。

---

## 14.3 清洗规则库

### 14.3.1 五类规则

| 类别 | 规则 | 处理 | 位置 |
|---|---|---|---|
| **去重** | 同一主键多条记录 | 取 `_ts` 最新 | DWD |
| **空值** | 关键字段为空 | 填默认值或分流 | DWD |
| **异常值** | 超出业务范围 | 置 NULL + 标记 | DWD |
| **状态归一** | 12 种码值 → 6 种 | 查映射表 | DWD |
| **单位统一** | 分/厘 → 元 | 转换 | DWD |

### 14.3.2 规则清单（可直接实现）

```sql
-- R01 委托去重：同一 entrust_no 保留最新
ROW_NUMBER() OVER (PARTITION BY entrust_no ORDER BY _ts DESC) = 1

-- R02 成交去重：业务上 deal_no 唯一，源有重复录入
ROW_NUMBER() OVER (PARTITION BY deal_no ORDER BY _ts DESC) = 1

-- R03 价格异常：<= 0 或 > 10000 元 视为异常（A 股）
CASE WHEN price_amt <= 0 OR price_amt > 10000 THEN NULL ELSE price_amt END

-- R04 数量异常：非整数或 < 0
CASE WHEN quantity < 0 THEN NULL ELSE quantity END

-- R05 金额单位：源为"分"，转"元"
price_amt = CAST(price_fen AS DECIMAL(18,4)) / 100

-- R06 时间格式：源为 HHMMSS 整数，转 DATETIME
CONCAT(entrust_date, ' ',
       LPAD(FLOOR(entrust_time/10000), 2, '0'), ':',
       LPAD(FLOOR(entrust_time/100)%100, 2, '0'), ':',
       LPAD(entrust_time%100, 2, '0'))

-- R07 时区：源为 UTC，转东八区
CONVERT_TZ(update_time, '+00:00', '+08:00')

-- R08 状态归一：查 dim_entrust_status_map
COALESCE(m.std_status, 'UNKNOWN')

-- R09 客户类型归一
CASE cust_type WHEN '1' THEN 'IND' WHEN '2' THEN 'INST' WHEN 'P' THEN 'IND' WHEN 'I' THEN 'INST' ELSE 'UNKNOWN' END

-- R10 买卖方向归一
CASE bs_flag WHEN '1' THEN 'BUY' WHEN '2' THEN 'SELL' WHEN 'B' THEN 'BUY' WHEN 'S' THEN 'SELL' ELSE 'UNKNOWN' END
```

**每条规则都要有"标记列"**，方便事后统计"多少条被清洗了"：

```sql
  clean_flag  VARCHAR(64) COMMENT '清洗标记：R03价格异常,R06时间格式;为空表示无清洗'
```

这是第 21 章质量体系的数据基础——**能统计"清洗率"，才能发现源系统质量劣化**。

### 14.3.3 脏数据分流

清洗后的异常记录不能丢，进"脏数据表"：

```sql
CREATE TABLE dwd.dwd_trade_deal_err (
  src_row      STRING    COMMENT '原始行（JSON）',
  err_rule     VARCHAR(32),
  err_desc     VARCHAR(256),
  _ds          DATE
) COMMENT '成交事实脏数据：规则未通过的原始记录，供人工核查';
```

**关键设计**：存"原始行 + 规则名"，不存"清洗后的值"。这样人工能判断"是规则太严还是数据真错"。

---

## 14.4 案例一：委托事实表

### 14.4.1 DDL

```sql
CREATE TABLE IF NOT EXISTS dwd.dwd_trade_entrust_di (
  entrust_sk     BIGINT        COMMENT '代理键 = CRC32(entrust_no)',
  entrust_no     VARCHAR(32)   NOT NULL COMMENT '委托编号（源唯一）',
  client_id      VARCHAR(16)   COMMENT '客户号',
  cust_sk        BIGINT        COMMENT '客户代理键（关联 dim_customer_zip）',
  branch_id      VARCHAR(16)   COMMENT '营业部（取自客户当时归属）',
  security_id    VARCHAR(16)   COMMENT '证券代码',
  market         VARCHAR(8)    COMMENT '市场 SSE/SZSE/BSE/HKEX',
  bs_flag        VARCHAR(8)    COMMENT '买卖 BUY/SELL/UNKNOWN',
  price_amt      DECIMAL(18,4) COMMENT '委托价格（元）',
  quantity       BIGINT        COMMENT '委托数量（股）',
  filled_qty     BIGINT        COMMENT '已成交数量（股）',
  status         VARCHAR(16)   COMMENT '标准状态 PENDING/SUBMITTED/PARTIAL/FILLED/CANCELLED/REJECTED/UNKNOWN',
  is_terminal    TINYINT       COMMENT '是否终态 1/0',
  entrust_time   DATETIME      COMMENT '委托时刻（东八区）',
  entrust_date   DATE          COMMENT '委托日期（交易日）',
  clean_flag     VARCHAR(128)  COMMENT '清洗标记，逗号分隔规则号',
  _ds            DATE          NOT NULL COMMENT '数据日期分区'
) ENGINE=OLAP
DUPLICATE KEY(entrust_no)
PARTITION BY RANGE(_ds) ()
DISTRIBUTED BY HASH(client_id) BUCKETS 64
PROPERTIES (
  "dynamic_partition.enable"="true",
  "dynamic_partition.time_unit"="DAY",
  "dynamic_partition.start"="-1095",
  "dynamic_partition.end"="3",
  "dynamic_partition.prefix"="p",
  "replication_num"="3"
)
COMMENT '委托事实表：一行=一笔委托；粒度委托级；含近 3 日非终态重抽';
```

### 14.4.2 ETL SQL

```sql
INSERT INTO dwd.dwd_trade_entrust_di
WITH src AS (
  SELECT entrust_no, client_id, security_id, bs_flag,
         price, quantity, filled_quantity, status,
         entrust_time, entrust_date, update_time,
         ROW_NUMBER() OVER (PARTITION BY entrust_no ORDER BY _ts DESC) AS rn
  FROM ods.ods_trade_entrust
  WHERE _ds = '${bizdate}'
),
dedup AS (
  SELECT * FROM src WHERE rn = 1
),
mapped AS (
  SELECT
    d.entrust_no,
    d.client_id,
    d.security_id,
    -- R09 市场归一
    CASE
      WHEN d.security_id LIKE '6%'  THEN 'SSE'
      WHEN d.security_id LIKE '0%'  THEN 'SZSE'
      WHEN d.security_id LIKE '8%'  THEN 'BSE'
      WHEN d.security_id LIKE 'HK%' THEN 'HKEX'
      ELSE 'UNKNOWN'
    END AS market,
    -- R10 方向归一
    CASE d.bs_flag
      WHEN '1' THEN 'BUY' WHEN 'B' THEN 'BUY' WHEN '0' THEN 'BUY'
      WHEN '2' THEN 'SELL' WHEN 'S' THEN 'SELL' WHEN '1 ' THEN 'BUY'
      ELSE 'UNKNOWN'
    END AS bs_flag,
    -- R05 价格单位（分→元）+ R03 异常值
    CASE
      WHEN CAST(NULLIF(TRIM(d.price),'') AS DECIMAL(18,4)) / 100 <= 0
        OR CAST(NULLIF(TRIM(d.price),'') AS DECIMAL(18,4)) / 100 > 10000
      THEN NULL
      ELSE CAST(NULLIF(TRIM(d.price),'') AS DECIMAL(18,4)) / 100
    END AS price_amt,
    -- R04 数量
    CASE WHEN CAST(NULLIF(TRIM(d.quantity),'') AS BIGINT) < 0 THEN NULL
         ELSE CAST(NULLIF(TRIM(d.quantity),'') AS BIGINT) END AS quantity,
    CAST(NULLIF(TRIM(d.filled_quantity),'') AS BIGINT) AS filled_qty,
    -- R08 状态归一
    COALESCE(m.std_status, 'UNKNOWN') AS status,
    COALESCE(m.is_terminal, 0)        AS is_terminal,
    -- R06 时间格式
    CAST(CONCAT(d.entrust_date, ' ',
      LPAD(FLOOR(CAST(d.entrust_time AS INT)/10000), 2, '0'), ':',
      LPAD(FLOOR(CAST(d.entrust_time AS INT)/100)%100, 2, '0'), ':',
      LPAD(CAST(d.entrust_time AS INT)%100, 2, '0')
    ) AS DATETIME) AS entrust_time,
    CAST(d.entrust_date AS DATE) AS entrust_date,
    -- 清洗标记
    CONCAT_WS(',',
      IF(d.price IS NULL OR TRIM(d.price)='', 'R03空价格', NULL),
      IF(m.std_status IS NULL, 'R08未映射状态', NULL)
    ) AS clean_flag
  FROM dedup d
  LEFT JOIN dim.dim_entrust_status_map m
    ON m.src_system = 'trade' AND m.src_status = d.status
)
SELECT
  CRC32(m.entrust_no)                     AS entrust_sk,
  m.entrust_no,
  m.client_id,
  c.cust_sk,
  c.branch_id,
  m.security_id, m.market, m.bs_flag,
  m.price_amt, m.quantity, m.filled_qty,
  m.status, m.is_terminal,
  m.entrust_time, m.entrust_date,
  m.clean_flag,
  '${bizdate}' AS _ds
FROM mapped m
-- 关键：按"委托日期"关联当时有效的客户维度版本
LEFT JOIN dim.dim_customer_zip c
  ON m.client_id = c.client_id
 AND m.entrust_date >= c.start_date
 AND m.entrust_date <  c.end_date;
```

**三个关键点**：

1. **`dim_customer_zip` 的 join 带时间条件**（第 12 章的坑）；
2. **`entrust_sk` 用 `CRC32(entrust_no)`**，保证可重算；
3. **`clean_flag` 记录清洗动作**，便于质量统计。

### 14.4.3 校验 SQL

```sql
-- 校验 1：行数一致（DWD vs ODS 去重后）
SELECT
  (SELECT COUNT(DISTINCT entrust_no) FROM ods.ods_trade_entrust WHERE _ds='${bizdate}') AS ods_cnt,
  (SELECT COUNT(*) FROM dwd.dwd_trade_entrust_di WHERE _ds='${bizdate}') AS dwd_cnt;
-- 必须相等

-- 校验 2：金额和一致（允许 0.01 误差）
SELECT
  (SELECT ROUND(SUM(CAST(price AS DECIMAL(18,4)))/100 * CAST(quantity AS BIGINT), 2)
     FROM ods.ods_trade_entrust WHERE _ds='${bizdate}') AS ods_amt,
  (SELECT ROUND(SUM(price_amt * quantity), 2)
     FROM dwd.dwd_trade_entrust_di WHERE _ds='${bizdate}') AS dwd_amt;

-- 校验 3：状态分布（对比源系统）
SELECT status, COUNT(*) cnt FROM dwd.dwd_trade_entrust_di
WHERE _ds='${bizdate}' GROUP BY 1 ORDER BY 2 DESC;
-- 与源系统 status 分布应该是同一形状

-- 校验 4：清洗率（超过 1% 要告警）
SELECT
  ROUND(SUM(clean_flag <> '') / COUNT(*) * 100, 2) AS clean_pct
FROM dwd.dwd_trade_entrust_di WHERE _ds='${bizdate}';

-- 校验 5：终态一致性（已成交的必须有成交量）
SELECT COUNT(*) FROM dwd.dwd_trade_entrust_di
WHERE _ds='${bizdate}' AND status='FILLED' AND filled_qty = 0;
-- 必须为 0
```

**校验 4 是最有价值的一条**：清洗率突增说明源系统有问题（字段格式变了、新增状态码），比"任务失败"更早发现问题。

---

## 14.5 案例二：成交事实表

### 14.5.1 与委托表的三个差异

| 项 | 委托 | 成交 |
|---|---|---|
| 粒度 | 一笔委托 | 一笔成交（一笔委托可对应多笔成交） |
| 佣金 | 无 | 有（含规费拆分） |
| 唯一键 | `entrust_no` | `deal_no`（不能用 entrust_no） |

### 14.5.2 DDL（节选关键字段）

```sql
CREATE TABLE dwd.dwd_trade_deal_di (
  deal_sk        BIGINT        COMMENT '代理键 = CRC32(deal_no)',
  deal_no        VARCHAR(32)   COMMENT '成交编号',
  entrust_no     VARCHAR(32)   COMMENT '关联委托编号（多对一）',
  client_id      VARCHAR(16),
  cust_sk        BIGINT,
  branch_id      VARCHAR(16),
  security_id    VARCHAR(16),
  market         VARCHAR(8),
  bs_flag        VARCHAR(8),
  deal_price_amt DECIMAL(18,4) COMMENT '成交价格（元）',
  deal_qty       BIGINT        COMMENT '成交数量（股）',
  deal_amt       DECIMAL(18,4) COMMENT '成交金额（元）= 价格 × 数量',
  commission_amt DECIMAL(18,4) COMMENT '佣金（元）',
  stamp_tax_amt  DECIMAL(18,4) COMMENT '印花税（元，卖出方）',
  transfer_fee_amt DECIMAL(18,4) COMMENT '过户费（元）',
  exchange_fee_amt DECIMAL(18,4) COMMENT '经手费+证管费（元）',
  deal_time      DATETIME,
  deal_date      DATE,
  clean_flag     VARCHAR(128),
  _ds            DATE
) ENGINE=OLAP
DUPLICATE KEY(deal_no)
PARTITION BY RANGE(_ds) ()
DISTRIBUTED BY HASH(client_id) BUCKETS 64
COMMENT '成交事实表：一行=一笔成交；粒度为成交级；含费用四项拆分';
```

**为什么要拆四项费用**：佣金率分析（第 7 章三口径）必须能区分"毛佣金"和"净佣金"，净佣金 = 佣金 − 经手费 − 证管费 − 过户费。如果只存一个"佣金总额"，净佣金率永远算不准。

### 14.5.3 ETL 关键片段：费用拆分

```sql
SELECT
  d.deal_no,
  d.entrust_no,
  ...
  CAST(d.deal_price AS DECIMAL(18,4)) / 100                     AS deal_price_amt,
  CAST(d.deal_qty AS BIGINT)                                    AS deal_qty,
  CAST(d.deal_price AS DECIMAL(18,4)) / 100 * CAST(d.deal_qty AS BIGINT) AS deal_amt,
  -- 佣金：源可能含规费，需按费率反算拆分
  CAST(d.commission AS DECIMAL(18,4)) / 100                     AS commission_amt,
  CAST(d.stamp_tax  AS DECIMAL(18,4)) / 100                     AS stamp_tax_amt,
  -- 过户费：沪市 0.001%，深市 0（2023 年后统一 0.001%）
  ROUND(CAST(d.deal_price AS DECIMAL(18,4)) / 100 * CAST(d.deal_qty AS BIGINT) * 0.00001, 4) AS transfer_fee_amt,
  -- 经手费 0.00341% + 证管费 0.002% = 0.00541%（双边）
  ROUND(CAST(d.deal_price AS DECIMAL(18,4)) / 100 * CAST(d.deal_qty AS BIGINT) * 0.0000541, 4) AS exchange_fee_amt
FROM ods.ods_trade_deal d ...
```

**注意**：费率会变（监管调整），**不能写死在 SQL 里**，应该从参数表读：

```sql
-- 正确做法
LEFT JOIN dim.dim_fee_rate r
  ON r.market = m.market AND r.fee_type = 'exchange'
 AND m.deal_date BETWEEN r.eff_start AND r.eff_end
```

第 17 章的"SQL 工程化"会讲参数化的更多用法。

---

## 14.6 案例三：资金流水事实表

### 14.6.1 特殊之处：多来源合并

资金流水有三个来源：银行（存管）、账户系统（内部划转）、交易（清算交收）。三者的 `flow_type` 编码不同，需要归一。

```sql
-- 资金流水类型归一
INSERT INTO dim.dim_flow_type_map VALUES
('bank',  '01', '银证转入',   'TRANSFER_IN'),
('bank',  '02', '银证转出',   'TRANSFER_OUT'),
('bank',  '03', '结息',       'INTEREST'),
('acct',  'I',  '内部转入',   'INTERNAL_IN'),
('acct',  'O',  '内部转出',   'INTERNAL_OUT'),
('trade', 'B',  '买入交收',   'SETTLE_BUY'),
('trade', 'S',  '卖出交收',   'SETTLE_SELL'),
('trade', 'D',  '分红派息',   'DIVIDEND'),
('trade', 'F',  '费用扣收',   'FEE');
```

**归一后的价值**：能做"客户资金流入流出结构分析"，这是第 16 章的一个核心指标链。

### 14.6.2 一个多来源合并的坑

三个来源的 `amount` 方向约定不同：

| 来源 | 正数表示 | 负数表示 |
|---|---|---|
| bank | 转入 | 转出 |
| acct | 转入 | 转出 |
| trade | **交收金额（总是正）** | 无 |

交易来源没有方向，方向要看 `flow_type`（`SETTLE_BUY` 是流出，`SETTLE_SELL` 是流入）。所以合并时必须符号化：

```sql
SELECT
  flow_id, client_id,
  CASE
    WHEN src='trade' AND flow_type='SETTLE_BUY' THEN -amount_amt
    WHEN src='trade' AND flow_type='SETTLE_SELL' THEN  amount_amt
    ELSE amount_amt
  END AS signed_amt
FROM (...)
```

**如果不做符号化**，"客户资金净流入"会把买入和卖出都算成正数，结果全错但看起来"合理"。

---

## 14.7 常见坑

1. **DWD 里放聚合**。粒度一变，所有下游都要改。
2. **join 维度不带时间条件**。数据翻倍（第 12 章）。
3. **金额单位只在部分表转换**。有的表是分，有的是元，汇总时差 100 倍。
4. **状态未映射的记录直接丢**。丢的是数据，也是问题线索。应该标 `UNKNOWN` + 进脏数据表。
5. **佣金不拆规费**。净佣金率永远算不准。
6. **多个来源合并不统一符号**。净流入全错。
7. **不记录清洗标记**。无法统计清洗率，也无法发现源质量劣化。
8. **代理键用序列**。重跑结果不一致。

---

## 14.8 小结与下一章

1. **12 库 → 10 域 → 18 张事实表**，按业务过程分域，不按源系统分域。
2. 清洗规则库 5 类 10 条，**每条都要有标记列**，便于统计清洗率。
3. 脏数据必须分流保存，存"原始行 + 规则名"。
4. 三张核心表的共同要点：**去重 + 归一 + 单位统一 + 维度带时间 join + 校验五项**。
5. 费用拆分、符号化这类"看起来细节"的处理，决定了上层指标能不能算准。

下一章：**DWS 层**。汇总粒度怎么设计、宽表什么时候该宽、预聚合四板斧怎么选、302 万客户 × 每日快照怎么压。

---

## 本章产出物

**产出物 1：12 库 → 10 域映射表**（见 14.2.2，18 张事实表）

**产出物 2：清洗规则库 R01~R10**（见 14.3.2）

**产出物 3：委托事实表完整三件套**（DDL + ETL + 5 条校验，见 14.4）

**产出物 4：成交事实表费用拆分逻辑**（见 14.5.3）

**产出物 5：资金流水符号化规则**（见 14.6.2）

---

## 工具小抄

**统计清洗率（每日监控）**

```sql
SELECT _ds, COUNT(*) total,
       SUM(clean_flag <> '') cleaned,
       ROUND(SUM(clean_flag <> '')/COUNT(*)*100, 3) pct
FROM dwd.dwd_trade_entrust_di
WHERE _ds >= DATE_SUB('${bizdate}', INTERVAL 7 DAY)
GROUP BY 1 ORDER BY 1;
```

**查未映射状态（每天必看）**

```sql
SELECT status, COUNT(*) FROM dwd.dwd_trade_entrust_di
WHERE _ds='${bizdate}' AND status='UNKNOWN' GROUP BY 1;
```

**抽样核对单笔（定位问题用）**

```sql
SELECT 'ods' src, entrust_no, price, quantity, status FROM ods.ods_trade_entrust
WHERE _ds='${bizdate}' AND entrust_no='2026030900123456'
UNION ALL
SELECT 'dwd', entrust_no, price_amt, quantity, status FROM dwd.dwd_trade_entrust_di
WHERE _ds='${bizdate}' AND entrust_no='2026030900123456';
```

**dealt 与委托的勾稽（成交笔数 × 成交金额 vs 委托已成交量）**

```sql
SELECT
  (SELECT SUM(filled_qty) FROM dwd.dwd_trade_entrust_di WHERE _ds='${bizdate}') AS entrust_filled,
  (SELECT SUM(deal_qty)   FROM dwd.dwd_trade_deal_di    WHERE _ds='${bizdate}') AS deal_qty;
-- 必须相等
```

**书签**

- Kimball《数据仓库工具箱》第 3 章（事务事实表设计）
- A 股交易费率标准（佣金/印花税/过户费/经手费）
- 附录 E 质量规则库 100 条（DWD 部分）
