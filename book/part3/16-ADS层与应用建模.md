# 第 16 章　ADS 层与应用建模

> ADS 是最后一层，也是最容易变成"垃圾场"的一层——每来一个报表就建一张表，两年后 300 张表，75% 没人用。这一章讲三件事：ADS 该建三种表（不是无限多）、指标怎么平台化、三条核心指标链从定义到 SQL 到调度怎么走通。

---

## 16.1 本章要解决的问题

1. ADS 层到底该有几种表？为什么不能"一报表一表"？
2. 原子指标、派生指标、复合指标怎么拆？拆完怎么复用？
3. 大范围统计（去重、TopN、排名）的三条路怎么选？
4. AUM、佣金率、维持担保比例三条指标链，怎么从定义走到可运行？

---

## 16.2 三种 ADS 表，不要第四种

| 类型 | 结构 | 数量 | 用途 | 更新 |
|---|---|---|---|---|
| **报表宽表** | 一行 = 报表的一行（含所有展示字段） | 与报表一一对应（38 张） | 固定报表、导出 | 每日覆盖 |
| **指标结果表** | 一行 = 一个指标的取值（含维度、时间、值） | 与指标数量相关（~40 张） | 指标平台、API、大屏 | 每日覆盖 |
| **标签表** | 一行 = 一个客户的标签集合 | 1~3 张 | 营销、风控、回流 | 每日/每周 |

**第四种不该存在**：临时表、中间表、个人表。这些应该在 DWD/DWS 里，或者用完即删。

### 16.2.1 报表宽表 vs 指标结果表

两者容易混，区别在**查询模式**：

| | 报表宽表 | 指标结果表 |
|---|---|---|
| 一行代表 | 报表的一行（客户/营业部/产品） | 一个指标在某维度组合下的值 |
| 查法 | `SELECT * WHERE stat_date=...` | `SELECT metric_value WHERE metric_code='aum_total' AND ...` |
| 适合 | 固定格式的报表、导出 | 灵活组合、API、大屏 |
| 缺点 | 加一个指标要改表结构 | 查多个指标要 pivot |

**本案例的做法**：38 张报表用宽表（`ads_rpt_*`），核心 40 个指标用结果表（`ads_metric_value`）。大屏和 API 走结果表。

### 16.2.2 指标结果表的表结构

```sql
CREATE TABLE ads.ads_metric_value (
  metric_code   VARCHAR(64)   COMMENT '指标编码，见指标字典',
  stat_date     DATE          COMMENT '统计日期',
  dim_type      VARCHAR(16)   COMMENT '维度类型：branch/prod/channel/company',
  dim_id        VARCHAR(32)   COMMENT '维度值',
  metric_value  DECIMAL(24,6) COMMENT '指标值',
  metric_unit   VARCHAR(8)    COMMENT '单位：元/%/户/笔',
  cal_version   VARCHAR(16)   COMMENT '口径版本，如 aum_v1.2',
  _ds           DATE
) ENGINE=OLAP
PRIMARY KEY(metric_code, stat_date, dim_type, dim_id)
PARTITION BY RANGE(_ds) ()
DISTRIBUTED BY HASH(dim_id) BUCKETS 16
COMMENT '指标结果表（长表）：一行=一个指标在某维度某日的一个值';
```

**关键字段是 `cal_version`**：口径变更时（比如 AUM 从 v1.1 到 v1.2），新旧值可以并存，报表能标注"口径变更"。没有这个字段，口径一变，历史数据全部"变形"，你无法解释"为什么上个月的数和去年年报不一样"。

---

## 16.3 指标平台化：原子、派生、复合

### 16.3.1 三层指标

| 层 | 定义 | 例子 | 计算位置 |
|---|---|---|---|
| **原子指标** | 业务过程 + 度量 + 聚合方式，不可再拆 | `commission_amt`（佣金金额）的 sum | DWD → DWS |
| **派生指标** | 原子指标 + 修饰词/时间 | `aum_total_end`（期末全口径 AUM） | DWS |
| **复合指标** | 多个派生指标运算 | `comm_rate_gross` = 佣金 / 成交额 | ADS |

**拆分的价值**：38 张报表里的 247 个指标条目，拆完后只有 **42 个原子指标 + 78 个派生指标 + 29 个复合指标**。原子指标在 DWS 算一次，所有报表共用。

### 16.3.2 指标定义的四要素

每个指标必须写清四件事，缺一不可：

```
指标编码：aum_total_end
中文名：期末全口径客户资产
四要素：
  ① 度量：证券市值 + 可用资金 + 在途资金 + 理财保有
  ② 聚合：时点值（期末取最后一天，不可跨日求和）
  ③ 维度：客户 / 营业部 / 公司 / 产品
  ④ 时间：日 / 月 / 季 / 年（期末值）
口径版本：aum_v1.2（2026-03 起，含理财保有）
```

**第 ② 条"聚合方式"最容易被忽略**：`aum_total_end` 是"时点值"，跨日不能求和，跨营业部可以求和。写清这一点，下游才不会犯"把 30 天 AUM 加起来当月末"的错。

### 16.3.3 指标字典（落库）

```sql
CREATE TABLE meta.metric_dict (
  metric_code   VARCHAR(64) PRIMARY KEY,
  metric_name   VARCHAR(128),
  metric_level  VARCHAR(8)   COMMENT 'atomic/derived/composite',
  formula       VARCHAR(1024) COMMENT '公式（可读）',
  agg_type      VARCHAR(16)  COMMENT 'sum/avg/end/max/count_distinct',
  dim_scope     VARCHAR(256),
  time_scope    VARCHAR(64),
  unit          VARCHAR(8),
  cal_version   VARCHAR(16),
  owner         VARCHAR(64)  COMMENT '口径负责人',
  src_table     VARCHAR(128),
  status        VARCHAR(16)  COMMENT 'active/deprecated'
) COMMENT '指标字典：所有指标的唯一登记处';
```

**42 个原子指标必须全部登记**，且 `formula` 字段要能被人读懂（不是 SQL 片段，是自然语言公式）。第 22 章会讲怎么让这份字典"活起来"（变更流程、影响分析）。

---

## 16.4 大范围统计：三条路

![图 16-1　三条指标链的落地路径：定义在字典，计算在 DWS/ADS，调度在 DAG](fig:metric-chain)

### 16.4.1 三条路的对比

| 路径 | 做法 | 耗时 | 精度 | 适用 |
|---|---|---|---|---|
| **每次实时算** | 查询时扫明细 | 10 秒~5 分钟 | 精确 | 低频、结果不需要缓存 |
| **预聚合** | 提前算好存在 DWS | 0.3~2 秒 | 精确 | 高频、维度固定 |
| **近似算法** | HLL / HyperLogLog | 0.1 秒 | 误差 0.8% | 超大规模去重（> 1 亿） |

### 16.4.2 决策树

```
这个统计是"去重计数"吗？
├─ 否 → 是"求和/聚合"吗？
│        ├─ 是 → 维度固定且高频？→ 预聚合（DWS）
│        │        维度随机且低频？→ 实时算（DWD）
│        └─ 否（TopN/排名）→ 预聚合 + 排序键
└─ 是 → 去重规模？
         ├─ < 1 亿 → Bitmap（精确）
         ├─ 1 亿~10 亿 → Bitmap（看内存）或 HLL（误差 0.8%）
         └─ > 10 亿 → HLL
```

**本案例全部用 Bitmap**（客户数 302 万，远小于 1 亿），精度优先。

### 16.4.3 TopN 与排名

"营业部排名前 10"这类需求，有两条路：

```sql
-- 路径 A：查询时排名（每次算）
SELECT branch_id, aum_total,
       ROW_NUMBER() OVER (ORDER BY aum_total DESC) AS rk
FROM dws.dws_branch_1d WHERE stat_date='${bizdate}'
ORDER BY rk LIMIT 10;

-- 路径 B：预计算排名（每日算好存 ADS）
INSERT INTO ads.ads_branch_rank_1d
SELECT stat_date, branch_id, aum_total,
       ROW_NUMBER() OVER (PARTITION BY stat_date ORDER BY aum_total DESC) AS rk,
       RANK() OVER (PARTITION BY stat_date ORDER BY aum_total DESC) AS rk_dense
FROM dws.dws_branch_1d WHERE stat_date='${bizdate}';
```

**选 B 的理由**：排名涉及排序，68 个营业部无所谓，但如果是 3000 个产品排名，每次排序要 2 秒。预计算后查询是 0.05 秒。

---

## 16.5 三条指标链完整走一遍

### 16.5.1 指标链一：AUM（四口径）

**第 1 步：定义（写进字典）**

```sql
INSERT INTO meta.metric_dict VALUES
('aum_total_end','期末全口径客户资产','derived',
 '证券市值 + 可用资金 + 在途资金 + 理财保有','end','客户/营业部/公司','日/月/季/年','元','aum_v1.2','财务部 李','dws_customer_1d','active'),
('aum_net_end','期末客户资产净值','derived',
 '全口径 − 两融负债','end','客户/营业部/公司','日/月/季/年','元','aum_v1.2','财务部 李','dws_customer_1d','active'),
('aum_trade_end','期末交易口径资产','derived',
 '证券市值（含两融担保物）','end','客户/营业部/公司','日','元','aum_v1.2','交易部 王','dws_customer_1d','active'),
('aum_perf_end','期末考核口径资产','derived',
 '期初 + 净流入 + 市值变动','end','客户/营业部','月','元','aum_v1.2','零售部 张','dws_customer_1d','active');
```

**第 2 步：计算（DWS 已算好，ADS 只取）**

```sql
INSERT INTO ads.ads_metric_value
SELECT 'aum_total_end', stat_date, 'branch', branch_id,
       SUM(aum_total), '元', 'aum_v1.2', '${bizdate}'
FROM dws.dws_customer_1d WHERE _ds='${bizdate}'
GROUP BY stat_date, branch_id

UNION ALL
SELECT 'aum_net_end', stat_date, 'branch', branch_id,
       SUM(aum_net), '元', 'aum_v1.2', '${bizdate}'
FROM dws.dws_customer_1d WHERE _ds='${bizdate}'
GROUP BY stat_date, branch_id;
```

**第 3 步：校验（口径自洽）**

```sql
-- 全口径 − 净值 = 两融负债 + 重复计算理财
SELECT
  (SELECT metric_value FROM ads.ads_metric_value
    WHERE metric_code='aum_total_end' AND stat_date='${bizdate}' AND dim_type='company') AS total,
  (SELECT metric_value FROM ads.ads_metric_value
    WHERE metric_code='aum_net_end'   AND stat_date='${bizdate}' AND dim_type='company') AS net,
  (SELECT SUM(margin_liab) FROM dws.dws_customer_1d WHERE _ds='${bizdate}') AS liab;
-- 差额应等于 liab + 重复理财部分
```

**第 4 步：调度**

AUM 链挂在"客户日汇总"之后、"报表"之前：

```
dws_customer_1d  →  ads_metric_value(aum)  →  ads_rpt_branch_daily
```

### 16.5.2 指标链二：佣金率（三口径）

**定义**：

| 指标 | 公式 | 用途 |
|---|---|---|
| `comm_rate_gross` | 佣金收入 / 成交金额 | 行业对比 |
| `comm_rate_net` | （佣金 − 经手费 − 证管费 − 过户费）/ 成交金额 | 利润分析 |
| `comm_rate_alloc` | 分仓佣金 / 分仓成交额 | 机构业务 |

**计算**（注意分子分母必须在同一粒度）：

```sql
INSERT INTO ads.ads_metric_value
SELECT 'comm_rate_net', stat_date, 'branch', branch_id,
       ROUND(
         (SUM(commission_amt) - SUM(exchange_fee_amt) - SUM(transfer_fee_amt))
         / NULLIF(SUM(deal_amt), 0) * 10000, 4),   -- 转成 bp
       'bp', 'comm_v1.1', '${bizdate}'
FROM dwd.dwd_trade_deal_di WHERE _ds='${bizdate}'
GROUP BY stat_date, branch_id;
```

**三个坑**：
1. **分母为 0**。某营业部当天无成交，除法报错或变 NULL。必须 `NULLIF`。
2. **单位**。佣金率用 bp（万分之一），不是 %。`* 10000` 别忘。
3. **比率的聚合方式**。`comm_rate` 不能跨营业部 sum 或 avg，必须分子和/分母和重算（第 15 章的坑）。

### 16.5.3 指标链三：维持担保比例

这是券商最容易算错的指标，因为有三种算法：

```sql
-- 算法 A：账户级（(现金+证券市值)/(融资余额+融券市值)）
-- 算法 B：合约级（单合约的担保比）
-- 算法 C：监管口径（含其他资产折算）
```

**必须明确"哪个口径"**，否则风控部和业务部永远不一致。

本案例选**账户级**（监管最常查），且明确标注：

```sql
INSERT INTO ads.ads_metric_value
SELECT 'maintain_ratio_acct', stat_date, 'customer', client_id,
       ROUND((cash_amt + collateral_mv) / NULLIF(liability_amt, 0) * 100, 2),
       '%', 'margin_v1.0', '${bizdate}'
FROM dws.dws_margin_1d
WHERE _ds='${bizdate}' AND liability_amt > 0;
```

**关键：`liability_amt > 0`**。无负债客户的维保比例无意义（除零），必须排除。这个条件漏了，报表会出现一堆 `NULL` 或 `Infinity`。

---

## 16.6 ADS 层的治理：防止变成垃圾场

三条规则：

| 规则 | 做法 | 效果 |
|---|---|---|
| **登记制** | 新建 ADS 表必须登记（报表名、需求编号、责任人、引用 DWS 表） | 没有登记的表不允许建 |
| **引用监控** | 每月统计每张 ADS 表的查询次数 | 3 个月 0 查询 → 下线 |
| **生命周期** | ADS 表保留 1 年，超期归档 | 控制存储 |

华信证券上线 12 个月后的数据：建了 46 张 ADS 表，其中 38 张是报表（在用），8 张是实验性的（3 个月后下线了 5 张）。

**"下线"这个动作很重要**：大多数团队的 ADS 层只增不减，三年后 200 张表，没人敢删。规定"3 个月 0 查询就下线"，这个数字才可控。

---

## 16.7 常见坑

1. **一报表一表，不做抽象**。38 张报表 38 张表，改一个口径改 38 处。
2. **指标不登记**。同一个"客户数"在不同表里有 6 个算法。
3. **比率型指标 sum/avg**。维保比例、佣金率全错。
4. **分母不判零**。无成交营业部报错或出现 `Infinity`。
5. **口径变更不留版本**。历史数据"变形"，无法解释。
6. **ADS 直读 ODS**。绕过 DWS，口径又散了。
7. **不监控引用**。垃圾表越来越多。
8. **时点值跨日求和**。AUM 月末值 = 30 天 sum？错得离谱。

---

## 16.8 小结与下一章

1. **ADS 只有三种表**：报表宽表、指标结果表、标签表。临时表不该在这一层。
2. **指标拆三层**：42 原子 + 78 派生 + 29 复合，原子只算一次。
3. **指标四要素**：度量、聚合方式、维度、时间。聚合方式最容易被漏。
4. **大范围统计决策树**：去重用 Bitmap，聚合用预聚合，TopN 预计算。
5. **三条指标链的共同要求**：分子分母同粒度、判零、比率不 sum、口径带版本。

第 3 篇结束。下一章进入第 4 篇：**开发与调度**。第一件事是把 SQL 当代码写——模板、参数、幂等、性能。

---

## 本章产出物

**产出物 1：ADS 三种表设计**（见 16.2）

**产出物 2：指标字典表 DDL + 42 个原子指标清单**（见 16.3.3）

**产出物 3：三条指标链的完整定义与 SQL**（见 16.5）

**产出物 4：ADS 治理三规则**（见 16.6）

**产出物 5：指标命名与编码规范**

```
原子：{业务}_{度量}                 commission_amt, deal_cnt
派生：{业务}_{度量}_{修饰}_{时间}   aum_total_end, active_client_cnt_1d
复合：{业务}_{比率}                 comm_rate_net, maintain_ratio_acct
编码小写，下划线分隔，不超过 32 字符
```

---

## 工具小抄

**查指标字典**

```sql
SELECT metric_code, metric_name, formula, agg_type, cal_version
FROM meta.metric_dict WHERE status='active' ORDER BY metric_level, metric_code;
```

**查某维度某指标的历史趋势**

```sql
SELECT stat_date, metric_value
FROM ads.ads_metric_value
WHERE metric_code='aum_total_end' AND dim_type='company' AND dim_id='ALL'
  AND stat_date >= DATE_SUB('${bizdate}', INTERVAL 30 DAY)
ORDER BY stat_date;
```

**校验比率型指标（分母为 0 的记录）**

```sql
SELECT COUNT(*) FROM dwd.dwd_trade_deal_di
WHERE _ds='${bizdate}' AND (deal_amt = 0 OR deal_amt IS NULL);
-- 应为 0；非 0 说明有零金额成交，比率会出问题
```

**查 ADS 表引用次数（治理用）**

```sql
SELECT table_name, COUNT(*) qry_cnt, MAX(query_time) last_qry
FROM meta.query_log
WHERE query_time >= DATE_SUB(CURDATE(), INTERVAL 90 DAY)
  AND sql LIKE '%ads.%'
GROUP BY 1 ORDER BY 2 ASC;
-- 排在最后且 last_qry 很老的，就是候选下线对象
```

**书签**

- StarRocks 窗口函数（`ROW_NUMBER` / `RANK` 差异）
- 证监会《证券公司风险控制指标管理办法》（维保比例口径）
- 附录 C 指标命名规范
