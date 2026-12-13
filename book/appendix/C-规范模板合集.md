# 附录 C　规范模板合集

> 四份可直接复制进项目的规范：命名、建表、任务、指标。规范的作用不是"整齐好看"，是让陌生人在 3 分钟内找到他要的那张表。
> 落地方式见第 11 章（分层与开发规范）、第 19 章（评审流程）。

---

## C.1 命名规范

### C.1.1 库与 schema

| 层 | schema | 说明 |
|---|---|---|
| 贴源 | `ods` | 与源系统一一对应，不改结构 |
| 维度 | `dim` | 全公司共用 |
| 明细 | `dwd` | 清洗后原子事实 |
| 汇总 | `dws` | 轻度聚合 |
| 应用 | `ads` | 指标结果 |
| 元数据 | `meta` | 字典、血缘、质量、审计 |
| 临时 | `tmp` | 生命周期 ≤ 7 天，禁止被下游引用 |

### C.1.2 表名

```
{层}_{主题域}_{业务过程}_{粒度后缀}
```

| 粒度后缀 | 含义 | 示例 |
|---|---|---|
| `_di` | day increment，日增量（按 bizdate 分区） | `dwd_trade_entrust_di` |
| `_df` | day full，日全量快照 | `dws_cust_asset_df` |
| `_1d` | 一天一行（周期快照） | `dws_branch_trade_1d` |
| `_1m` | 一月一行 | `dws_cust_active_1m` |
| `_td` | 截至当日累计（total-to-date） | `dws_cust_aum_td` |
| `_zip` | 拉链表 | `dim_cust_risk_zip` |

**禁用**：`t_`、`tb_`、`tmp1`、`test_`、`new_`、`fix_`、拼音缩写（`khxx`）、中文表名。
**长度**：≤ 40 字符，全小写下划线，不含连续下划线。

### C.1.3 字段名

| 类别 | 规则 | 示例 |
|---|---|---|
| 主键 | `{实体}_id` / `{实体}_no` | `cust_id`、`entrust_no` |
| 金额 | `{对象}_amt`，`decimal(20,4)`，单位元 | `commission_amt` |
| 数量 | `{对象}_qty` / `_cnt` | `trade_qty`、`order_cnt` |
| 比率 | `{对象}_rate`，存小数（0.0003） | `commission_rate` |
| 比例（%） | `{对象}_ratio` | `margin_ratio` |
| 时间 | `{对象}_time`（datetime）/ `{对象}_date`（date） | `entrust_time` |
| 标志 | `is_{含义}`，`tinyint`，0/1 | `is_current`、`is_new_cust` |
| 枚举 | `{对象}_code` + 配套 `{对象}_name` | `status_code`、`status_name` |
| 分区 | `_ds`（`yyyyMMdd`） | `_ds` |
| 审计 | `etl_time`、`run_id`、`src_sys` | — |

**禁用**：`flag`、`type`、`status`（不带对象前缀）、`date1`、`amt2`、`col_1`。
**布尔字段不用 `Y/N` 字符串**，统一 `tinyint 0/1`——字符串比较在不同引擎排序规则下会出错。

### C.1.4 任务名

```
{层}_{主题域}_{动作}_{表名}_{周期}
```

| 段 | 取值 |
|---|---|
| 层 | `ods` / `dim` / `dwd` / `dws` / `ads` / `qc` / `exp` |
| 动作 | `sync` / `load` / `calc` / `check` / `export` / `push` |
| 周期 | `d` / `h` / `m` / `w` |

示例：`dwd_trade_calc_dwd_trade_entrust_di_d`、`qc_dwd_check_entrust_amt_d`、`exp_ads_export_branch_rank_d`。

### C.1.5 指标编码

```
{域}.{业务对象}.{度量}.{修饰}
```

| 段 | 示例 |
|---|---|
| 域 | `cust` / `trade` / `asset` / `risk` / `ch`（渠道） |
| 业务对象 | `aum` / `turnover` / `commission` / `margin` |
| 度量 | `amt` / `cnt` / `rate` / `ratio` |
| 修饰 | `d1`（当日）/ `m20`（近 20 日）/ `ytd` / `mom`（环比） |

示例：`cust.aum.amt.d1`、`trade.commission.rate.m1`、`risk.margin.ratio.d1`。
**指标编码一旦发布不可复用**，下线要保留记录（第 22 章）。

---

## C.2 建表规范

### C.2.1 通用要求（10 条）

1. 必须有表注释与每个字段的注释，中文，一句话说清业务含义。
2. 必须有分区（除维表与小表），分区字段统一 `_ds`。
3. 必须有 `etl_time`（写入时间），`dwd` 及以上层加 `run_id`。
4. 金额一律 `decimal(20,4)`，禁止 `float`/`double` 存金额。
5. 时间一律 `datetime`/`date`，禁止字符串存时间。
6. 主键/唯一键必须在 DDL 里显式声明（即使引擎不强制）。
7. 表名与字段名不得与保留字冲突（`order`、`desc`、`level`、`rank`）。
8. 副本数、分桶数、排序键必须在建表时想清楚并写进注释（后续变更成本高）。
9. 新建表必须登记到 `meta.tbl_dict`，含 owner 与 SLA。
10. 禁止在 `dwd` 及以上层直接引用 `ods` 表——必须经过 `dwd`。

### C.2.2 ODS 建表模板（明细模型，保真）

```sql
CREATE TABLE IF NOT EXISTS ods.ods_trade_entrust_df (
  entrust_no      VARCHAR(32)    NOT NULL COMMENT '委托编号，源库主键',
  cust_id         VARCHAR(20)    COMMENT '客户号（源库原值，不转换）',
  acct_no         VARCHAR(20)    COMMENT '资金账号',
  stock_code      VARCHAR(10)    COMMENT '证券代码',
  entrust_side    VARCHAR(4)     COMMENT '委托方向：1买 2卖（源库原值）',
  entrust_price   DECIMAL(20,4)  COMMENT '委托价格，元',
  entrust_qty     DECIMAL(20,4)  COMMENT '委托数量，股',
  status          VARCHAR(4)     COMMENT '委托状态（源库原值，不映射）',
  entrust_time    DATETIME       COMMENT '委托时间',
  update_time     DATETIME       COMMENT '源库更新时间，仅参考不做水位',
  src_sys         VARCHAR(20)    COMMENT '源系统标识',
  etl_time        DATETIME       COMMENT '入仓时间'
) ENGINE=OLAP
DUPLICATE KEY(entrust_no)
PARTITION BY RANGE(_ds) ()
DISTRIBUTED BY HASH(entrust_no) BUCKETS 16
PROPERTIES ("replication_num" = "3", "dynamic_partition.enable" = "true",
            "dynamic_partition.time_unit" = "DAY",
            "dynamic_partition.start" = "-730",
            "dynamic_partition.end" = "3",
            "dynamic_partition.prefix" = "p");
-- 说明：ODS 用 DUPLICATE KEY 保留原始重复，不做去重、不改码值、不补字段
```

### C.2.3 DWD 建表模板（明细事实，清洗后）

```sql
CREATE TABLE IF NOT EXISTS dwd.dwd_trade_entrust_di (
  entrust_id      BIGINT         NOT NULL COMMENT '代理键：CRC32(entrust_no)',
  entrust_no      VARCHAR(32)    NOT NULL COMMENT '委托编号（退化维度）',
  cust_id         BIGINT         COMMENT '客户代理键，关联 dim_customer',
  acct_id         BIGINT         COMMENT '账户代理键',
  stock_id        BIGINT         COMMENT '证券代理键',
  trade_date      DATE           COMMENT '委托日期（交易日）',
  entrust_side    TINYINT        COMMENT '方向：1买 2卖',
  entrust_price   DECIMAL(20,4)  COMMENT '委托价格，元',
  entrust_qty     DECIMAL(20,4)  COMMENT '委托数量，股',
  entrust_amt     DECIMAL(20,4)  COMMENT '委托金额 = 价格 × 数量，元',
  status_code     TINYINT        COMMENT '归一化状态：0已报 1部成 2全成 3部撤 4全撤 5废单',
  entrust_time    DATETIME       COMMENT '委托时间',
  cancel_time     DATETIME       COMMENT '撤单时间，未撤为 NULL',
  channel_code    TINYINT        COMMENT '渠道：1柜台 2APP 3网厅 4API',
  run_id          VARCHAR(40)    COMMENT 'ETL 运行标识',
  etl_time        DATETIME       COMMENT '入仓时间'
) ENGINE=OLAP
PRIMARY KEY(entrust_id)
PARTITION BY RANGE(trade_date) ()
DISTRIBUTED BY HASH(entrust_id) BUCKETS 16
ORDER BY (trade_date, cust_id, stock_id)
PROPERTIES ("replication_num" = "3");
-- 说明：DWD 用 PRIMARY KEY 保证幂等重跑；ORDER BY 按 87% 查询的过滤顺序排
```

### C.2.4 DWS 建表模板（汇总，可加）

```sql
CREATE TABLE IF NOT EXISTS dws.dws_cust_asset_1d (
  stat_date        DATE          NOT NULL COMMENT '统计日期（交易日）',
  cust_id          BIGINT        NOT NULL COMMENT '客户代理键',
  branch_id        BIGINT        COMMENT '营业部代理键',
  total_asset_amt  DECIMAL(20,4) COMMENT '总资产 = 现金 + 证券市值',
  cash_amt         DECIMAL(20,4) COMMENT '现金余额',
  secu_mkt_amt     DECIMAL(20,4) COMMENT '证券市值',
  liability_amt    DECIMAL(20,4) COMMENT '负债合计（两融等）',
  net_asset_amt    DECIMAL(20,4) COMMENT '净资产 = 总资产 - 负债',
  run_id           VARCHAR(40)   COMMENT 'ETL 运行标识',
  etl_time         DATETIME      COMMENT '入仓时间'
) ENGINE=OLAP
PRIMARY KEY(stat_date, cust_id)
PARTITION BY RANGE(stat_date) ()
DISTRIBUTED BY HASH(cust_id) BUCKETS 8
PROPERTIES ("replication_num" = "3");
-- 说明：只存可加度量。佣金率这类比率不落库，在 ADS 用 分子/分母 算
```

### C.2.5 ADS 建表模板（指标结果，带版本）

```sql
CREATE TABLE IF NOT EXISTS ads.ads_metric_value (
  stat_date     DATE          NOT NULL COMMENT '统计日期',
  metric_code   VARCHAR(64)   NOT NULL COMMENT '指标编码，见 meta.metric_dict',
  dim_key       VARCHAR(128)  NOT NULL COMMENT '维度组合键，如 branch:0012|cust_type:1',
  metric_value  DECIMAL(24,6) COMMENT '指标值',
  cal_version   VARCHAR(16)   NOT NULL COMMENT '口径版本，如 v2',
  run_id        VARCHAR(40)   COMMENT 'ETL 运行标识',
  etl_time      DATETIME      COMMENT '入仓时间'
) ENGINE=OLAP
PRIMARY KEY(stat_date, metric_code, dim_key, cal_version)
PARTITION BY RANGE(stat_date) ()
DISTRIBUTED BY HASH(metric_code) BUCKETS 8
PROPERTIES ("replication_num" = "3");
```

### C.2.6 禁止事项（DDL 版负面清单）

| 禁止 | 原因 |
|---|---|
| `float`/`double` 存金额 | 精度丢失，对账永远差几分钱 |
| `varchar` 存日期 | 无法分区裁剪，比较规则依赖引擎 |
| 无分区的大表 | 重跑只能全表覆盖，窗口扛不住 |
| `SELECT *` 建表 | 源表加字段会静默改变结构 |
| 在 `ods` 做清洗 | 破坏保真，回溯时没有原始依据 |
| 在 `ads` 直接 join `ods` | 绕过所有治理，血缘断裂 |
| 一表多粒度混存 | 聚合时必然重复计数 |

---

## C.3 任务（SQL）模板

### C.3.1 六段式骨架

```sql
-- ============ 0. 任务头 ============
-- 任务名: dwd_trade_calc_dwd_trade_entrust_di_d
-- 责任人: xxx    周期: 天    基线: 06:30
-- 上游: ods.ods_trade_entrust_df(_ds=${bizdate})
-- 下游: dws.dws_cust_trade_1d, ads.ads_branch_rank
-- 变更: 2026-11-20 增加 channel_code 映射（工单 DQ-1182）

-- ============ 1. 参数 ============
SET @bizdate     = '${bizdate}';        -- yyyyMMdd
SET @bizdate_1   = '${bizdate_1}';      -- 上一交易日
SET @bizmonth    = '${bizmonth}';       -- yyyyMM
SET @run_id      = '${run_id}';

-- ============ 2. 清理（幂等） ============
DELETE FROM dwd.dwd_trade_entrust_di WHERE trade_date = STR_TO_DATE(@bizdate,'%Y%m%d');

-- ============ 3. 装载 ============
INSERT INTO dwd.dwd_trade_entrust_di
SELECT CRC32(o.entrust_no) AS entrust_id,
       o.entrust_no,
       c.cust_id,
       ...
FROM ods.ods_trade_entrust_df o
LEFT JOIN dim.dim_customer c
       ON o.cust_id = c.cust_no
      AND STR_TO_DATE(@bizdate,'%Y%m%d') BETWEEN c.start_date AND c.end_date
WHERE o._ds = @bizdate;

-- ============ 4. 校验（不通过即失败） ============
-- 见 C.3.2

-- ============ 5. 收尾 ============
INSERT INTO meta.task_log(task_name, biz_date, run_id, rows_out, end_time)
VALUES ('dwd_trade_calc_dwd_trade_entrust_di_d', @bizdate, @run_id, @@row_count, NOW());
```

**要点**：清理必须在装载前（否则重跑翻倍）；维度关联必须带有效期区间（否则历史被篡改）；校验必须能让任务失败（否则等于没校验）。

### C.3.2 必带的三段校验

```sql
-- (1) 行数不为 0，且与上游同量级（防空跑）
SELECT COUNT(*) FROM dwd.dwd_trade_entrust_di WHERE trade_date = STR_TO_DATE(@bizdate,'%Y%m%d')
HAVING COUNT(*) = 0 OR COUNT(*) < 0.7 * (
  SELECT COUNT(*) FROM ods.ods_trade_entrust_df WHERE _ds = @bizdate_1);

-- (2) 金额和与上游一致（容差 0.01%）
SELECT ABS(
  (SELECT SUM(entrust_amt) FROM dwd.dwd_trade_entrust_di WHERE trade_date = STR_TO_DATE(@bizdate,'%Y%m%d'))
- (SELECT SUM(entrust_price*entrust_qty) FROM ods.ods_trade_entrust_df WHERE _ds = @bizdate)
) > 0.0001 * (SELECT SUM(entrust_price*entrust_qty) FROM ods.ods_trade_entrust_df WHERE _ds = @bizdate);

-- (3) 主键唯一
SELECT entrust_id FROM dwd.dwd_trade_entrust_di
WHERE trade_date = STR_TO_DATE(@bizdate,'%Y%m%d')
GROUP BY entrust_id HAVING COUNT(*) > 1 LIMIT 1;
```

三段都遵循"**返回 0 行即通过**"，第 21 章的 20 行引擎直接跑。

---

## C.4 指标定义模板

### C.4.1 指标字典登记 YAML

```yaml
metric_code: cust.aum.amt.d1
name: 客户总资产
domain: asset
type: atomic                 # atomic | derived | composite
unit: 元
additive: false              # 总资产跨客户不可加（去重后才有意义）
definition: |
  stat_date 当日收盘后，客户名下全部证券市值 + 现金余额。
  证券市值按当日收盘价计算；现金余额含可用与冻结。
formula: total_asset_amt = secu_mkt_amt + cash_amt
grain: [stat_date, cust_id]
source: dws.dws_cust_asset_1d
owner: 数据部-张xx
sla: T+1 08:30
cal_version: v2
changelog:
  - v1 2026-06-01 上线，仅含普通账户
  - v2 2026-09-15 纳入两融信用账户，口径变更导致环比 +2.3%
aliases:                     # 禁止别名裸写在 SQL 里
  - 客户资产规模
  - AUM
```

### C.4.2 四口径 AUM 的登记方式

第 7 章的四个口径不是四张表，是**同一个 `metric_code` 的四个 `cal_version` + 修饰词**：

| 口径 | metric_code | 说明 |
|---|---|---|
| 核心 AUM | `cust.aum.amt.d1` | 不含重复理财、不含负债 |
| 全量 AUM | `cust.aum.gross_amt.d1` | 含所有产品，含重复计算 |
| 净资产 | `cust.aum.net_amt.d1` | 总资产 − 负债 |
| 日均 AUM | `cust.aum.amt.m20` | 近 20 交易日日均 |

差额必须可解释：`全量 − 核心 = 负债 + 重复理财`（第 7 章案例：614.9 − 572.2 = 38.2 + 4.5 = 42.7 万）。

---

## C.5 目录与文件规范

```
data-platform/
├── ddl/                     # 建表语句，一表一文件，文件名=表名
│   ├── ods/  dim/  dwd/  dws/  ads/
├── etl/                     # SQL 任务，一任务一文件
│   ├── dwd/dwd_trade_calc_dwd_trade_entrust_di_d.sql
├── qc/                      # 质量规则 SQL，一规则一文件
├── meta/                    # 字典、血缘登记、指标 YAML
├── dags/                    # 调度定义（DS 导出的 YAML）
└── docs/                    # 盘点表、评审记录、复盘
```

**约定**：`ddl` 与 `etl` 目录结构必须与 schema 对齐；文件名必须与表名/任务名一致（否则血缘解析要靠猜）；所有变更走 MR，评审通过才合入（第 19 章）。
