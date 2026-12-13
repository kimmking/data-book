# 第 17 章　SQL 工程化

> 数仓 90% 的代码是 SQL，但绝大多数团队的 SQL 停留在"脚本"水平：硬编码日期、没有幂等、改一次口径改 38 个文件。这一章把 SQL 当代码管：模板化、参数化、幂等、可测试、可优化。

---

## 17.1 本章要解决的问题

1. SQL 怎么写才算"工程化"？模板和参数怎么设计？
2. 幂等四种做法，各自代价是什么？怎么选？
3. 交易日历驱动的参数怎么算（T-1 到底怎么来）？
4. 性能优化十条，哪几条收益最大？
5. 慢 SQL 治理的 30 条清单。

---

## 17.2 四个工程化要求

| 要求 | 反例 | 正例 |
|---|---|---|
| **参数化** | `WHERE stat_date='2026-03-09'` | `WHERE stat_date='${bizdate}'` |
| **幂等** | `INSERT INTO ... SELECT` | `INSERT OVERWRITE PARTITION` |
| **可读** | 200 行嵌套子查询 | CTE 分段 + 注释 |
| **可测** | 上线才知道对不对 | 有基准数据集 + 断言 |

### 17.2.1 参数体系

一套 SQL 只需要 5 个参数，多了就是设计有问题：

| 参数 | 含义 | 示例值 | 来源 |
|---|---|---|---|
| `${bizdate}` | 业务日期（T） | 2026-03-09 | 调度传入 |
| `${bizdate_1}` | 上一交易日 | 2026-03-06 | 查日历表 |
| `${bizmonth}` | 业务月份 | 2026-03 | 由 bizdate 推 |
| `${bizdate_m1}` | 上月同一序号交易日 | 2026-02-06 | 查日历表 |
| `${run_id}` | 本次运行标识 | 20260309_0230_a1b2 | 调度生成 |

**关键点：`bizdate_1` 不是 `bizdate - 1`**，是上一交易日（第 12 章的坑）。所有涉及"上一日"的逻辑都必须走日历表。

```sql
-- 参数准备节点（DAG 的第一个节点，Shell）
BIZDATE=$1
PREV=$(mysql -h10.1.20.41 -P9030 -uroot -N -B -e \
  "SELECT prev_trade_date FROM dim.dim_trade_cal WHERE cal_date='$BIZDATE'")
M1=$(mysql -h10.1.20.41 -P9030 -uroot -N -B -e \
  "SELECT same_seq_prev_month FROM dim.dim_trade_cal WHERE cal_date='$BIZDATE'")
echo "bizdate=$BIZDATE bizdate_1=$PREV bizdate_m1=$M1"
```

---

## 17.3 幂等四法

| 方法 | 写法 | 代价 | 适用 |
|---|---|---|---|
| **分区覆盖** | `INSERT OVERWRITE PARTITION(_ds='${bizdate}')` | 最低 | 按日分区表（首选） |
| **主键 upsert** | `INSERT INTO`（主键模型自动覆盖） | 低 | DWS / DIM |
| **先删后插** | `DELETE WHERE _ds=...` + `INSERT` | 中（大事务） | 不支持 overwrite 时 |
| **MERGE** | `MERGE INTO ... ON ...` | 中高 | 需要按业务键更新 |

### 17.3.1 为什么分区覆盖是首选

```sql
-- 幂等：跑 1 次和跑 100 次结果一样
INSERT OVERWRITE TABLE dwd.dwd_trade_entrust_di PARTITION(_ds='${bizdate}')
SELECT ... FROM ods.ods_trade_entrust WHERE _ds='${bizdate}';
```

三个优点：① 不需要事务；② 失败时旧数据还在（原子替换）；③ 性能最好（直接覆盖分区文件）。

### 17.3.2 一个常见的"假幂等"

```sql
-- 假幂等：先删后插，但删除失败/插入失败会导致数据丢失
DELETE FROM dws.dws_customer_1d WHERE _ds='${bizdate}';
INSERT INTO dws.dws_customer_1d SELECT ...;
```

如果 `DELETE` 成功、`INSERT` 失败，当天数据就空了，而且任务标记为失败后重跑会"看起来成功"（因为表是空的，insert 0 行也算成功）。

**修正**：用中间表 + 原子替换：

```sql
-- 1. 写中间表
INSERT OVERWRITE TABLE dws.dws_customer_1d_tmp PARTITION(_ds='${bizdate}') SELECT ...;
-- 2. 校验（行数 > 0，且与昨日偏差 < 20%）
-- 3. 原子替换
INSERT OVERWRITE TABLE dws.dws_customer_1d PARTITION(_ds='${bizdate}')
SELECT * FROM dws.dws_customer_1d_tmp WHERE _ds='${bizdate}';
```

### 17.3.3 MERGE 的使用边界

StarRocks 3.x 支持 `MERGE INTO`，但只适合小批量（万级）。千万级以上用 `INSERT OVERWRITE` 全量重算更快。

---

## 17.4 SQL 模板

一份标准 DWD 任务模板（可直接用）：

```sql
-- ============================================================
-- 任务：dwd_trade_entrust_di
-- 描述：委托事实表，一行 = 一笔委托
-- 上游：ods.ods_trade_entrust
-- 下游：dws.dws_customer_1d, ads.ads_rpt_branch_daily
-- 作者：kimmking    创建：2026-03-01    版本：v1.3
-- 变更：v1.3 2026-03-09 增加 clean_flag 统计
-- ============================================================
SET @bizdate = '${bizdate}';

INSERT OVERWRITE TABLE dwd.dwd_trade_entrust_di PARTITION(_ds='${bizdate}')
WITH src AS (
    SELECT *
    FROM ods.ods_trade_entrust
    WHERE _ds = '${bizdate}'
),
dedup AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY entrust_no ORDER BY _ts DESC) AS rn
    FROM src
),
cleaned AS (
    SELECT
        entrust_no,
        client_id,
        -- R05 价格：分 → 元；R03 异常值置空
        CASE WHEN CAST(price AS DECIMAL(18,4))/100 BETWEEN 0.001 AND 10000
             THEN CAST(price AS DECIMAL(18,4))/100 END AS price_amt,
        CAST(quantity AS BIGINT) AS quantity,
        CAST(filled_quantity AS BIGINT) AS filled_qty,
        COALESCE(m.std_status, 'UNKNOWN') AS status,
        COALESCE(m.is_terminal, 0) AS is_terminal,
        CAST(CONCAT(entrust_date, ' ', SUBSTR(LPAD(entrust_time, 6, '0'), 1, 2), ':',
             SUBSTR(LPAD(entrust_time, 6, '0'), 3, 2), ':',
             SUBSTR(LPAD(entrust_time, 6, '0'), 5, 2)) AS DATETIME) AS entrust_time,
        CAST(entrust_date AS DATE) AS entrust_date
    FROM dedup d
    LEFT JOIN dim.dim_entrust_status_map m
           ON m.src_system = 'trade' AND m.src_status = d.status
    WHERE d.rn = 1
)
SELECT
    CRC32(c.entrust_no) AS entrust_sk,
    c.entrust_no, c.client_id, cu.cust_sk, cu.branch_id,
    c.price_amt, c.quantity, c.filled_qty,
    c.status, c.is_terminal, c.entrust_time, c.entrust_date,
    '${bizdate}' AS _ds
FROM cleaned c
LEFT JOIN dim.dim_customer_zip cu
       ON c.client_id = cu.client_id
      AND c.entrust_date >= cu.start_date
      AND c.entrust_date <  cu.end_date;
```

模板的六段式：**头部注释 → 参数 → 源（CTE）→ 去重 → 清洗 → 输出**。每段职责单一，好定位问题。

---

## 17.5 性能优化十条（按收益排序）

| # | 手段 | 典型收益 | 说明 |
|---|---|---|---|
| 1 | **分区裁剪** | 10~100× | `WHERE _ds=...` 必写；分区字段不能做函数运算 |
| 2 | **谓词下推** | 2~10× | 过滤条件写在子查询内，别等 join 后过滤 |
| 3 | **避免 `SELECT *`** | 1.5~3× | 列存只读需要的列 |
| 4 | **广播小表** | 3~20× | 维度表 < 100 MB 自动广播 |
| 5 | **join 顺序** | 1.5~5× | 小表在前，大表在后（CBO 会优化，但显式更好） |
| 6 | **数据倾斜处理** | 5~50× | 热点 key 加盐 / 拆分 |
| 7 | **预聚合** | 10~100× | 第 15 章的四板斧 |
| 8 | **去 `COUNT(DISTINCT)`** | 5~30× | 改 Bitmap |
| 9 | **排序键（ORDER BY）** | 1.5~5× | 按高频过滤键排序 |
| 10 | **限制并发** | 稳定 | 单用户并发查询 ≤ 5 |

### 17.5.1 数据倾斜的处理

现象：一个任务 90% 时间卡在最后一个 reduce。

```sql
-- 诊断：看 join 键的分布
SELECT branch_id, COUNT(*) cnt FROM ods.ods_trade_entrust
WHERE _ds='${bizdate}' GROUP BY 1 ORDER BY 2 DESC LIMIT 10;
-- 如果某个 branch_id 占了 40%，就是倾斜
```

三种处理：

```sql
-- 方案 A：加盐（大表侧散列，小表侧复制）
SELECT ...
FROM (SELECT *, CONCAT(client_id, '_', CAST(RAND()*10 AS INT)) AS salt FROM big_table) b
JOIN (SELECT *, salt FROM small_table LATERAL VIEW EXPLODE(SEQUENCE(0,9)) t AS salt) s
  ON b.salt = s.salt AND b.client_id = s.client_id;

-- 方案 B：热点值单独处理，其余走常规 join
-- 方案 C：如果热点是"未知"或"空值"，直接过滤掉
```

### 17.5.2 一个真实的优化案例

某任务原耗时 22 分钟，优化后 3 分钟：

| 步骤 | 改动 | 耗时 |
|---|---|---|
| 原版 | 全表 join + count distinct | 22 分钟 |
| 改 1 | 加 `WHERE _ds` 分区裁剪 | 14 分钟 |
| 改 2 | `COUNT(DISTINCT client_id)` → Bitmap | 8 分钟 |
| 改 3 | 维度表广播（加 hint） | 5 分钟 |
| 改 4 | 去掉一个无用的 `ORDER BY` | 3 分钟 |

**注意第 4 步**：`ORDER BY` 在数仓里几乎总是无意义的（结果集顺序不影响下游），但会触发全局排序，代价极大。

---

## 17.6 慢 SQL 治理清单（30 条）

前 10 条是"必查"，后 20 条是"遇到再查"。

```
【必查】
01  WHERE 是否带分区条件（_ds）
02  是否用了 SELECT *
03  是否存在 COUNT(DISTINCT) 大字段
04  join 的两侧是否都有过滤条件
05  是否对大表做了 ORDER BY / DISTRIBUTE BY
06  子查询是否可以改为 join
07  是否有笛卡尔积（join 条件缺失）
08  维度表是否可广播（< 100 MB）
09  是否有无谓的类型转换（导致索引失效）
10  是否重复扫描同一张大表（可 CTE 复用）

【常见】
11  是否存在 NOT IN（改 LEFT JOIN ... IS NULL）
12  OR 条件是否拆成 UNION ALL
13  字符串函数包在 where 里（如 DATE_FORMAT(dt,'%Y')='2026'）
14  LIKE '%xx%' 前缀通配
15  隐式类型转换（VARCHAR 与 INT 比较）
16  大表 join 大表前是否先聚合
17  是否可以用近似算法（HLL）
18  分区数是否过多（> 5000 分区元数据慢）
19  分桶数是否与数据量匹配
20  是否有小文件问题（大量 < 10 MB 的分区）

【边缘】
21  统计信息是否过期（ANALYZE TABLE）
22  CBO 是否选错 join 顺序（加 hint）
23  是否可物化视图改写
24  结果集是否过大（> 100 万行建议导出）
25  是否可用预聚合表
26  并发是否过高（> 10 同时查询）
27  是否有锁等待（DDL 期间）
28  BE 节点是否负载不均
29  compaction 是否积压
30  磁盘 IO 是否打满
```

---

## 17.7 常见坑

1. **日期硬编码**。换个月就要改代码。
2. **`bizdate - 1` 当 T-1**。周末、节假日全错。
3. **假幂等**（先删后插，中间失败丢数据）。
4. **不做中间表校验**。空表覆盖了正确数据。
5. **`SELECT *`**。列存下浪费 3 倍 IO。
6. **在 where 里对分区字段做函数**。分区裁剪失效。
7. **`COUNT(DISTINCT)` 上亿行**。慢 30 倍。
8. **SQL 没有版本管理**。改了不知道谁改的、为什么改。
9. **一个文件写 500 行**。无法评审、无法复用。
10. **不写任务头部注释**。半年后没人知道这个任务干什么。

---

## 17.8 小结与下一章

1. **5 个参数够用**，`bizdate_1` 必须查日历表。
2. **分区覆盖是首选幂等方式**，先删后插是假幂等。
3. **六段式模板**：注释 → 参数 → 源 → 去重 → 清洗 → 输出。
4. **性能优化前四条收益最大**：分区裁剪、谓词下推、避免 `SELECT *`、广播小表。
5. **`ORDER BY` 在数仓里几乎总是无用的**。

下一章：**调度系统设计**。DAG 怎么排、补数怎么不重复、日终窗口怎么卡、基线怎么管。

---

## 本章产出物

**产出物 1：DWD 任务模板**（见 17.4，改表名可用）

**产出物 2：参数准备脚本**（见 17.2.1）

**产出物 3：幂等四法对照表**（见 17.3）

**产出物 4：慢 SQL 治理清单 30 条**（见 17.6）

---

## 工具小抄

**查分区裁剪是否生效**

```sql
EXPLAIN SELECT ... FROM dwd.dwd_trade_entrust_di WHERE _ds='2026-03-09';
-- 看 partitions= 后是否是 1 个分区
```

**查数据倾斜**

```sql
SELECT client_id, COUNT(*) c FROM ods.ods_trade_entrust
WHERE _ds='${bizdate}' GROUP BY 1 ORDER BY 2 DESC LIMIT 5;
```

**查小文件（每个分区文件数）**

```sql
SHOW PARTITIONS FROM dwd.dwd_trade_entrust_di;
-- 或用 SHOW PROC '/statistic'
```

**更新统计信息（CBO 依赖）**

```sql
ANALYZE TABLE dwd.dwd_trade_entrust_di;
```

**书签**

- StarRocks 查询优化（CBO / 广播 / 分区裁剪）
- 《SQL 反模式》相关章节
- 附录 F 检查清单（SQL 评审）
