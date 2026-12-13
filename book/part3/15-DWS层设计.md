# 第 15 章　DWS 层设计：汇总与物化

> DWS 是"口径的唯一落点"。所有报表的同一个指标，都应该在这里算好，ADS 只做拼接。这一章解决四件事：汇总粒度怎么分三层、宽表什么时候该宽、预聚合四板斧怎么选、302 万客户 × 每日快照怎么压到能查。

---

## 15.1 本章要解决的问题

1. 汇总粒度怎么设计？1d / 1m / 全历史三层怎么分工？
2. 宽表还是星型？为什么"宽表治百病"是反模式？
3. Rollup、物化视图、Bitmap、预计算 Cube 四种预聚合，分别用在哪？
4. 302 万客户 × 每日快照，怎么在 3 秒内出数？
5. 怎么证明汇总表和明细表的数一致？

---

## 15.2 汇总粒度：三层分工

| 层 | 粒度 | 表名 | 行数量级 | 用途 |
|---|---|---|---|---|
| 日粒度 | 维度组合 × 日 | `dws_xxx_1d` | 百万~千万 | 日报、趋势 |
| 月粒度 | 维度组合 × 月 | `dws_xxx_1m` | 万~十万 | 月报、考核 |
| 累计 | 维度组合 × 截至日 | `dws_xxx_td` | 与 1d 同级 | MTD/YTD、同比环比 |

### 15.2.1 三层不是三份数据，是三种视角

`dws_customer_1d`（客户×日）、`dws_customer_1m`（客户×月）、`dws_customer_td`（客户×截至日）三张表里，同一客户有大量重复的度量值。看起来浪费，但**查询模式完全不同**：

- 日报查 `1d`（一行一天）；
- 月报查 `1m`（一行一月，不用 sum 30 天）；
- "今年以来"查 `td`（一行就是答案，不用扫描 200 个分区）。

**三层的存储代价**：`1m` 是 `1d` 的 1/30，`td` 与 `1d` 同级。合计约 1.5 倍 `1d` 的存储，换来的是**查询从扫 200 个分区变成扫 1 行**。

### 15.2.2 维度组合的选择：先看查询，不看业务

`dws` 表的维度组合（哪些字段做分组键）不能"想当然"，要看查询模式：

```sql
-- 从查询日志里统计最常用的维度组合
SELECT
  REGEXP_EXTRACT_ALL(sql, 'group by ([a-z_, ]+)') AS grp,
  COUNT(*) AS cnt
FROM meta.query_log
WHERE query_time >= DATE_SUB(CURDATE(), INTERVAL 30 DAY)
  AND sql LIKE '%dws%'
GROUP BY 1 ORDER BY 2 DESC LIMIT 10;
```

华信证券统计后的结果：87% 的查询是"营业部 + 日期 + 客户类型"，所以 `dws_acct_branch_1d` 用这三个维度做分组键。剩下 13% 走明细或即席查询。

**一条判据：一个维度组合覆盖 80% 以上查询才建表**，否则维护成本大于收益。

---

## 15.3 宽表 vs 星型：什么时候该宽

| 模型 | 结构 | 优点 | 缺点 |
|---|---|---|---|
| **星型** | DWS 事实 + 维度 join | 灵活（任意维度组合）、存储省 | 每次查询要 join，慢 |
| **宽表** | 所有常用维度打平到一张表 | 查询快（无 join）、简单 | 维度变化要重刷、存储放大、只能按打平的维度查 |

### 15.3.1 判断标准

| 条件 | 选宽表 | 选星型 |
|---|---|---|
| 维度数量 | ≤ 8 个，且固定 | > 8 个，或经常新增 |
| 查询模式 | 固定（报表模板化） | 探索式（自助 BI） |
| 维度变化频率 | 低（季度级） | 高（每周新增标签） |
| 数据量 | 百万~千万行 | 亿级以上 |

### 15.3.2 "宽表治百病"是反模式

常见做法：把所有维度（30 个）都打平到一张宽表，所有查询都查它。问题：

1. **存储放大 5~10 倍**（30 个维度字符串重复存储）；
2. **维度一变就要全表重刷**（新增一个客户标签，重刷 3 年的表）；
3. **不能按未打平的维度查**（用户想要一个没预料到的组合，只能回到明细）。

华信证券的做法：**DWS 用星型，只对 3 张"高频固定报表"建宽表**（ADS 层做，不走 DWS）。

---

## 15.4 预聚合四板斧

![图 15-1　四种预聚合手段的适用边界：不是越复杂越好，先看查询模式再说](fig:preagg)

### 15.4.1 Rollup（上卷表）

**做法**：用更高粒度再存一份汇总。

```
dws_customer_1d（客户×日，302 万 × 244 = 7.4 亿行/年）
  ↓ Rollup
dws_branch_1d（营业部×日，68 × 244 = 1.7 万行/年）
  ↓ Rollup
dws_company_1d（公司×日，244 行/年）
```

**适用**：维度层级明确（营业部→分公司→总部），且高层级查询占比高。

**代价**：多两张表，多两个调度节点。收益：公司级报表从"扫 7.4 亿行"变成"扫 244 行"。

### 15.4.2 物化视图

**做法**：StarRocks 的异步物化视图，自动刷新、自动改写查询。

```sql
CREATE MATERIALIZED VIEW dws.mv_branch_daily
DISTRIBUTED BY HASH(branch_id) BUCKETS 8
REFRESH ASYNC EVERY(INTERVAL 1 DAY)
AS
SELECT branch_id, stat_date,
       SUM(commission_amt) commission_amt,
       SUM(deal_cnt) deal_cnt,
       COUNT(DISTINCT client_id) active_client_cnt
FROM dws.dws_customer_1d
GROUP BY branch_id, stat_date;
```

**适用**：查询模式稳定、聚合逻辑简单（sum/count）。

**优势**：不用改 SQL，优化器自动改写（透明加速）。**这是它相对 Rollup 的最大价值**——已有报表不用动。

**局限**：`COUNT(DISTINCT)` 在物化视图里支持有限，复杂窗口函数不支持。

### 15.4.3 Bitmap（精确去重）

**做法**：用 Bitmap 类型存"去重后的 ID 集合"，多个 Bitmap 可以 `OR` 求并集。

```sql
-- 建表时用 bitmap
CREATE TABLE dws.dws_client_active_1d (
  stat_date DATE,
  branch_id VARCHAR(16),
  client_bitmap BITMAP BITMAP_UNION COMMENT '活跃客户 ID 集合'
) ENGINE=OLAP
AGGREGATE KEY(stat_date, branch_id)
DISTRIBUTED BY HASH(branch_id) BUCKETS 8;

-- 写入
INSERT INTO dws.dws_client_active_1d
SELECT stat_date, branch_id, TO_BITMAP(CAST(client_id AS BIGINT))
FROM dwd.dwd_trade_deal_di WHERE _ds='${bizdate}'
GROUP BY 1,2;

-- 查询：跨日去重（这是 COUNT(DISTINCT) 做不到的）
SELECT BITMAP_UNION_COUNT(client_bitmap) AS mau
FROM dws.dws_client_active_1d
WHERE stat_date BETWEEN '2026-03-01' AND '2026-03-31';
```

**适用**：去重计数（活跃客户数、UV、成交客户数），尤其是**跨周期去重**。

**为什么关键**：`SUM(日活)` ≠ 月活（同一客户多天活跃会重复算）。用 Bitmap 存集合，跨日 `OR` 后去重，结果精确。

**代价**：Bitmap 存储比整数大（每个客户 1 bit，302 万客户 = 378 KB/维度组合/天），且只能存整数 ID（`client_id` 要转成 `BIGINT`）。

### 15.4.4 预计算 Cube

**做法**：把所有可能的维度组合都算好（2^n 个组合）。

**适用**：维度少（≤ 5 个）、查询完全不可预测（自助 BI）。

**代价**：5 个维度 = 32 个组合，存储放大 32 倍。**只在维度极少且查询极散时用**，本案例没用。

### 15.4.5 四板斧对比

| 手段 | 解决什么 | 存储代价 | 透明（不用改 SQL） | 适用场景 |
|---|---|---|---|---|
| Rollup | 高层级聚合慢 | 1.05 倍（高层级很小） | 否（要改表名） | 层级明确 |
| 物化视图 | 固定聚合重复算 | 1.2 倍 | **是** | 报表固定 |
| Bitmap | 跨周期去重 | 1.3 倍 | 否 | 活跃/UV 类 |
| Cube | 任意组合 | 32 倍 | 是 | 维度 ≤ 5、查询极散 |

**推荐顺序**：先 Bitmap（解决去重）→ 再物化视图（透明加速）→ 再 Rollup（解决高层级）→ Cube 基本不用。

---

## 15.5 302 万客户 × 每日快照怎么压

这是本案例最典型的性能问题：`dws_customer_1d` 一年 7.4 亿行，查"某营业部某月 AUM 趋势"要扫 30 个分区。

### 15.5.1 四层压缩

| 措施 | 效果 | 实现 |
|---|---|---|
| **分区裁剪** | 扫 30 分区而非全表 | `WHERE stat_date BETWEEN` |
| **排序键** | 同营业部数据物理相邻 | `ORDER BY (branch_id, stat_date)` |
| **物化视图** | 营业部级预聚合 | 见 15.4.2 |
| **Bitmap** | 活跃客户数不用 count distinct | 见 15.4.3 |

### 15.5.2 实测效果

| 查询 | 优化前 | 优化后 | 手段 |
|---|---|---|---|
| 单营业部单月 AUM 趋势 | 8.2 秒 | 0.9 秒 | 排序键 + 分区裁剪 |
| 68 营业部月度排名 | 21 秒 | 1.4 秒 | 物化视图 |
| 月活跃客户数 | 34 秒（count distinct） | 0.3 秒 | Bitmap |
| 单客户 3 年资产曲线 | 6.5 秒 | 1.1 秒 | 排序键（client_id 前缀） |

### 15.5.3 排序键怎么选

StarRocks 的 `ORDER BY`（前缀索引）决定数据物理顺序，**只有前缀能被有效利用**：

```sql
-- 方案 A：按 branch_id 排序（营业部报表快）
ORDER BY (branch_id, stat_date, client_id)

-- 方案 B：按 client_id 排序（客户视角快）
ORDER BY (client_id, stat_date)
```

本案例 87% 的查询按营业部，所以选 A。**这是一个必须做的取舍**，不能两全。折中方案是建两张表（一张按营业部排序、一张按客户排序），存储翻倍——只有在客户视角查询占 30% 以上时才值得。

---

## 15.6 汇总与明细的一致性怎么证明

这是 DWS 层最重要的质量问题：**汇总数必须能被明细数复算出来**。

### 15.6.1 三条校验

```sql
-- 校验 1：总量一致（汇总 = 明细 sum）
SELECT
  (SELECT SUM(commission_amt) FROM dwd.dwd_trade_deal_di WHERE _ds='${bizdate}') AS dwd_amt,
  (SELECT SUM(commission_amt) FROM dws.dws_customer_1d  WHERE _ds='${bizdate}') AS dws_amt;
-- 差 < 0.01

-- 校验 2：维度合计一致（各营业部之和 = 公司合计）
SELECT SUM(branch_amt) FROM (
  SELECT branch_id, SUM(aum_total) branch_amt
  FROM dws.dws_customer_1d WHERE _ds='${bizdate}' GROUP BY 1
) t;
-- 应等于公司级汇总

-- 校验 3：不可加指标（维保比例）不能 sum
SELECT
  SUM(maintain_ratio) AS wrong_way,                        -- 错
  SUM(collateral_amt) / SUM(liability_amt) AS right_way     -- 对
FROM dws.dws_margin_1d WHERE _ds='${bizdate}';
```

**校验 3 是最容易出错的**：维保比例、佣金率、转化率都是"比率型"，**不能 sum 也不能 avg**，必须用"分子和 / 分母和"重算。

### 15.6.2 一致性证明的"三件套"

| 产物 | 内容 | 频率 |
|---|---|---|
| 校验 SQL | 上述三条，挂在调度里 | 每日 |
| 差异报告 | 差异 > 阈值时输出差异明细 | 每日 |
| 口径说明 | 每个指标的分子分母定义 | 变更时更新 |

---

## 15.7 案例：三张核心汇总表

### 15.7.1 客户日汇总

```sql
CREATE TABLE dws.dws_customer_1d (
  stat_date      DATE,
  client_id      VARCHAR(16),
  branch_id      VARCHAR(16),
  cust_type      VARCHAR(8)     COMMENT 'IND/INST',
  risk_level     VARCHAR(8),
  aum_trade      DECIMAL(18,2)  COMMENT '交易口径资产（元）',
  aum_total      DECIMAL(18,2)  COMMENT '全口径（元）',
  aum_net        DECIMAL(18,2)  COMMENT '净值（元）',
  aum_perf       DECIMAL(18,2)  COMMENT '考核口径（元）',
  cash_available DECIMAL(18,2)  COMMENT '可用资金（元）',
  margin_liab    DECIMAL(18,2)  COMMENT '两融负债（元）',
  commission_amt DECIMAL(18,2)  COMMENT '当日佣金（元）',
  deal_cnt       BIGINT         COMMENT '当日成交笔数',
  is_active      TINYINT        COMMENT '当日是否活跃（有成交）',
  _ds            DATE
) ENGINE=OLAP
PRIMARY KEY(stat_date, client_id)
PARTITION BY RANGE(_ds) ()
ORDER BY (branch_id, stat_date, client_id)
DISTRIBUTED BY HASH(client_id) BUCKETS 32
COMMENT '客户日汇总：一行=一个客户一天；AUM 四口径见指标字典 v1';
```

ETL：

```sql
INSERT INTO dws.dws_customer_1d
SELECT
  a.stat_date,
  a.client_id,
  c.branch_id,
  c.cust_type,
  c.risk_level,
  a.market_value                                     AS aum_trade,
  a.market_value + a.cash_available + a.cash_in_transit + a.wealth_holding AS aum_total,
  a.market_value + a.cash_available + a.cash_in_transit + a.wealth_holding - a.margin_liab AS aum_net,
  a.aum_perf_calc                                    AS aum_perf,
  a.cash_available,
  a.margin_liab,
  COALESCE(d.commission_amt, 0)                      AS commission_amt,
  COALESCE(d.deal_cnt, 0)                            AS deal_cnt,
  IF(COALESCE(d.deal_cnt,0) > 0, 1, 0)               AS is_active,
  '${bizdate}'                                       AS _ds
FROM dwd.dwd_customer_asset_df a
JOIN dim.dim_customer_v c ON a.cust_sk = c.cust_sk
LEFT JOIN (
  SELECT client_id, SUM(commission_amt) commission_amt, COUNT(*) deal_cnt
  FROM dwd.dwd_trade_deal_di WHERE _ds='${bizdate}' GROUP BY 1
) d ON a.client_id = d.client_id
WHERE a._ds = '${bizdate}';
```

### 15.7.2 产品日汇总

```sql
CREATE TABLE dws.dws_prod_1d (
  stat_date      DATE,
  prod_id        VARCHAR(32),
  prod_type      VARCHAR(16)   COMMENT '基金/理财/资管/信托',
  sale_amt       DECIMAL(18,2) COMMENT '当日销量（元）',
  redeem_amt     DECIMAL(18,2) COMMENT '当日赎回（元）',
  holding_amt    DECIMAL(18,2) COMMENT '保有量（元）',
  holder_cnt     BIGINT        COMMENT '持有人数',
  revenue_amt    DECIMAL(18,2) COMMENT '代销收入（元）',
  _ds            DATE
) ENGINE=OLAP
PRIMARY KEY(stat_date, prod_id)
DISTRIBUTED BY HASH(prod_id) BUCKETS 8
COMMENT '产品日汇总：一行=一个产品一天';
```

### 15.7.3 渠道日汇总（含 Bitmap）

```sql
CREATE TABLE dws.dws_channel_1d (
  stat_date      DATE,
  channel        VARCHAR(16)   COMMENT 'APP/网厅/柜台/API',
  visit_uv       BIGINT        COMMENT '访问去重人数',
  active_client_bitmap BITMAP BITMAP_UNION COMMENT '活跃客户集合（支持跨日去重）',
  deal_client_cnt BIGINT       COMMENT '成交客户数',
  _ds            DATE
) ENGINE=OLAP
AGGREGATE KEY(stat_date, channel)
DISTRIBUTED BY HASH(channel) BUCKETS 4
COMMENT '渠道日汇总：活跃客户用 Bitmap 存集合，支持月度去重';
```

**为什么渠道汇总需要 Bitmap**：第 3 章的需求里有"月活跃客户数"，如果用 `COUNT(DISTINCT)` 每天算，然后 sum 三十天，会重复计数。用 Bitmap 存每天集合，月底 `OR` 一次即可（15.4.3）。

---

## 15.8 常见坑

1. **汇总表存明细**。膨胀 10 倍，且粒度混乱。
2. **比率型指标做 sum/avg**。维保比例、佣金率必须分子和/分母和。
3. **维度组合拍脑袋定**。不看查询日志，建了一堆没人用的表。
4. **宽表化过度**。30 个维度打平，存储 10 倍，改一个维度全刷。
5. **不做一致性校验**。汇总和明细差额 3%，没人知道。
6. **排序键选错**。87% 查询按营业部，却按客户排序。
7. **物化视图刷新时间与调度冲突**。刷新任务和 ETL 抢资源。
8. **Bitmap 存非整数 ID**。`client_id` 是字符串但用了 `VARCHAR` 做 Bitmap，报错或精度丢失。

---

## 15.9 小结与下一章

1. **三层粒度（1d/1m/td）是三种查询视角**，不是三份冗余数据。
2. **维度组合看查询日志定**，覆盖 80% 以上才建表。
3. **DWS 用星型，宽表只在 ADS 层对固定报表建**。
4. **预聚合推荐顺序**：Bitmap（去重）→ 物化视图（透明加速）→ Rollup（高层级）→ Cube（基本不用）。
5. **比率型指标不能 sum**，这是汇总层最常见的错误。
6. 一致性靠三条校验（总量、维度合计、不可加指标）+ 每日跑。

下一章：**ADS 层与指标平台化**。AUM、佣金率、维持担保比例三条指标链，从定义到 SQL 到调度，完整走一遍。

---

## 本章产出物

**产出物 1：三层粒度设计表**

| 表 | 粒度 | 行数/年 | 用途 |
|---|---|---|---|
| dws_customer_1d | 客户×日 | 7.4 亿 | 日报、明细下钻 |
| dws_customer_1m | 客户×月 | 2,470 万 | 月报、考核 |
| dws_customer_td | 客户×截至日 | 7.4 亿 | YTD/同比 |
| dws_branch_1d | 营业部×日 | 1.7 万 | 分公司报表 |
| dws_prod_1d | 产品×日 | 若干万 | 产品分析 |
| dws_channel_1d | 渠道×日 | 千级 | 渠道分析（Bitmap） |

**产出物 2：预聚合手段选型表**（见 15.4.5）

**产出物 3：一致性校验三件套 SQL**（见 15.6.1）

**产出物 4：三张核心汇总表 DDL + ETL**（见 15.7）

---

## 工具小抄

**查看物化视图状态**

```sql
SHOW MATERIALIZED VIEWS FROM dws;
REFRESH MATERIALIZED VIEW dws.mv_branch_daily;
```

**Bitmap 跨周期去重（月活）**

```sql
SELECT BITMAP_UNION_COUNT(active_client_bitmap) AS mau
FROM dws.dws_channel_1d
WHERE stat_date BETWEEN '2026-03-01' AND '2026-03-31';
```

**比率型指标的正确算法**

```sql
-- 错
SELECT AVG(maintain_ratio) FROM dws.dws_margin_1d WHERE _ds='${bizdate}';
-- 对
SELECT SUM(collateral_amt)/SUM(liability_amt) FROM dws.dws_margin_1d WHERE _ds='${bizdate}';
```

**查排序键是否生效**

```sql
EXPLAIN SELECT ... ;   -- 看是否出现 partition/sort key 过滤
SHOW CREATE TABLE dws.dws_customer_1d;  -- 确认 ORDER BY
```

**书签**

- StarRocks 物化视图（异步物化、查询改写规则）
- StarRocks Bitmap（`bitmap_union` / `bitmap_union_count`）
- Kimball《数据仓库工具箱》第 7 章（汇总与聚集导航）
