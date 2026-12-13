# 附录 D　盘点表模板合集

> 四张表是全书所有工作的起点：源系统盘点、表盘点、字段盘点、需求矩阵。全部给成可直接建表的 DDL + 填写示例 + 采集脚本。
> 方法见第 6 章（源系统盘点）、第 3 章（需求盘点）、第 7 章（业务对齐）。

---

## D.1 源系统盘点表（14 列）

### D.1.1 采集 DDL

```sql
CREATE TABLE meta.src_sys_dict (
  sys_code        VARCHAR(32)  NOT NULL COMMENT '源系统编码，如 TRADE',
  sys_name        VARCHAR(64)  COMMENT '源系统中文名',
  biz_owner       VARCHAR(32)  COMMENT '业务责任人（部门-姓名）',
  tech_owner      VARCHAR(32)  COMMENT '技术责任人（厂商或 IT）',
  db_type         VARCHAR(16)  COMMENT '数据库类型：MySQL/Oracle/SQLServer',
  db_version      VARCHAR(16)  COMMENT '版本号，影响可用的同步方式',
  host            VARCHAR(64)  COMMENT '连接地址（不含账号密码）',
  tbl_cnt         INT          COMMENT '表数量',
  data_size_gb    DECIMAL(12,2) COMMENT '存量大小 GB（十进制）',
  daily_inc_gb    DECIMAL(12,2) COMMENT '日增量 GB',
  peak_qps        INT          COMMENT '业务高峰 QPS，评估抽取影响',
  sync_window     VARCHAR(64)  COMMENT '允许抽取的时间窗，如 22:00-06:00',
  sync_mode       VARCHAR(32)  COMMENT '建议同步方式：全量/增量/CDC/文件',
  prio            TINYINT      COMMENT '接入优先级 1~4',
  remark          VARCHAR(512) COMMENT '备注：特殊约定、历史包袱',
  PRIMARY KEY (sys_code)
) COMMENT '源系统盘点表';
```

### D.1.2 填写示例（华信证券 12 套库，节选）

| sys_code | sys_name | biz_owner | db_type | tbl_cnt | data_size_gb | daily_inc_gb | peak_qps | sync_window | sync_mode | prio |
|---|---|---|---|---|---|---|---|---|---|---|
| TRADE | 集中交易 | 经纪业务部-王 | MySQL 5.7 | 286 | 1,420 | 6.2 | 3,800 | 22:00-05:30 | 增量 | 1 |
| ACCT | 账户与资金 | 运营部-李 | MySQL 5.7 | 142 | 380 | 0.9 | 900 | 23:00-06:00 | 增量 | 1 |
| MARGIN | 两融 | 信用业务部-赵 | MySQL 5.7 | 96 | 260 | 1.1 | 600 | 22:30-06:00 | 增量 | 2 |
| CRM | 客户关系 | 财富管理部-周 | MySQL 8.0 | 78 | 42 | 0.2 | 120 | 全天 | 全量（表小） | 2 |
| PROD | 产品中心 | 产品部-吴 | MySQL 5.7 | 64 | 18 | 0.1 | 80 | 全天 | 全量 | 3 |
| … | | | | | | | | | | |

> 12 套库合计 1,400 张表 / 4.2 TB / 日增 15 GB（第 6 章口径）。**GB 按十进制（10^9 字节）**，与 `information_schema` 的 `data_length` 口径对齐。

### D.1.3 采集脚本（不改源库，只读）

```sql
-- 在只读账号下执行，产出可直接导入 meta.src_sys_dict 的 CSV
SELECT table_schema                                    sys_code,
       COUNT(*)                                        tbl_cnt,
       ROUND(SUM(data_length+index_length)/1e9, 2)      data_size_gb,
       MAX(table_rows)                                 max_rows,
       SUM(CASE WHEN update_time IS NULL THEN 1 ELSE 0 END) no_updtime_cnt
FROM information_schema.tables
WHERE table_schema NOT IN ('mysql','sys','information_schema','performance_schema')
GROUP BY table_schema ORDER BY data_size_gb DESC;
```

**`no_updtime_cnt` 是关键列**：这些表没法做 `update_time` 增量，必须走全量或 CDC（第 8 章的 8 个坑之一）。

---

## D.2 表盘点表

### D.2.1 采集 DDL

```sql
CREATE TABLE meta.tbl_dict (
  tbl_key       VARCHAR(128) NOT NULL COMMENT '源系统.库.表名',
  sys_code      VARCHAR(32)  NOT NULL COMMENT '源系统编码',
  tbl_name      VARCHAR(128) NOT NULL COMMENT '表名',
  tbl_comment   VARCHAR(512) COMMENT '表注释（源库原值）',
  biz_meaning   VARCHAR(512) COMMENT '业务含义（人写的，比注释重要）',
  row_cnt       BIGINT       COMMENT '最新行数',
  data_size_gb  DECIMAL(12,2) COMMENT '表大小 GB',
  pk_cols       VARCHAR(256) COMMENT '主键列（逗号分隔），无主键记 NONE',
  has_updtime   TINYINT      COMMENT '是否有可靠 update_time',
  upd_cols      VARCHAR(256) COMMENT '增量判据列（更新列/自增列）',
  partition_col VARCHAR(64)  COMMENT '源表分区/时间字段',
  del_flag_col  VARCHAR(64)  COMMENT '逻辑删除标志列',
  is_phy_del    TINYINT      COMMENT '是否存在物理删除（1=是，需对账兜底）',
  domain        VARCHAR(32)  COMMENT '归属数据域：trade/acct/asset/cust/risk/ch/prod',
  layer_plan    VARCHAR(16)  COMMENT '落层计划：ODS/DWD/DWS/不接入',
  prio          TINYINT      COMMENT '优先级 1~4',
  owner         VARCHAR(32)  COMMENT '平台侧 owner',
  PRIMARY KEY (tbl_key)
) COMMENT '表盘点字典';
```

### D.2.2 一张表怎么填（示例）

| 列 | 值 | 说明 |
|---|---|---|
| tbl_key | `TRADE.trade.t_entrust` | 三段式，全局唯一 |
| biz_meaning | 客户委托流水，一行一次委托，含撤单与废单 | 自己写，不要抄源库注释 |
| row_cnt | 812,400,000 | 8.1 亿行 |
| pk_cols | `entrust_no` | 有主键才能做 upsert |
| has_updtime | 1 | 但会被清算批量刷新 → 见下 |
| upd_cols | `entrust_no`（自增序）+ `status` | 双条件，不用 `update_time` |
| partition_col | `entrust_date` | 天然可按日切 |
| del_flag_col | `NULL` | 无逻辑删除 → `is_phy_del=1` |
| domain | trade | 交易域 |
| layer_plan | ODS→DWD | 不需要进 DWS 明细，只出汇总 |
| prio | 1 | 第一批必接 |

> `has_updtime=1` 但 `upd_cols` 不写 `update_time`——这正是第 8 章坑 3 的落地表达：**字段存在 ≠ 可用于水位**。

### D.2.3 批量生成初稿（`tools/gen_dict.py` 做的事）

```python
# 思路：连源库只读账号，把 information_schema 三张表 join 成一行一表的初稿
# 关键：初稿的 biz_meaning / domain / layer_plan 一律留空，必须人工填
# 原因：这三个字段是"人判断"，自动化填出来的都是垃圾
for t in tables:
    rows.append({
        'tbl_key': f"{sys}.{schema}.{table}",
        'tbl_comment': comment,
        'row_cnt': table_rows,
        'pk_cols': ','.join(pk) or 'NONE',
        'has_updtime': 1 if 'update_time' in cols else 0,
        'biz_meaning': '',      # 人工
        'domain': '',           # 人工
        'layer_plan': '',       # 人工
    })
```

**效率参考**：1,400 张表，脚本生成初稿 10 分钟；人工填 3 个字段，2 人 × 3 天；然后按 `prio` 收敛到 210 个表族（第 6 章）。

### D.2.4 收敛规则：1,400 → 210 表族

| 规则 | 处理 | 减少 |
|---|---|---|
| 月分表/日分表（`t_xxx_202611`） | 合并为一个表族，按分区接入 | −620 |
| 历史备份表（`_bak`/`_copy`/`_old`） | 不接入，登记原因 | −180 |
| 配置/字典表（< 1 万行） | 合并为一张"参数大表"或直接进 DIM | −210 |
| 无人访问的死表（查 `information_schema` 无近期查询） | 不接入，观察 3 个月 | −150 |
| 厂商中间表（`tmp_*`/`int_*`） | 不接入，源头重算 | −130 |
| **剩余需接入** | | **≈ 210** |

---

## D.3 字段盘点表

### D.3.1 采集 DDL

```sql
CREATE TABLE meta.col_dict (
  tbl_key       VARCHAR(128) NOT NULL COMMENT '所属表',
  col_name      VARCHAR(128) NOT NULL COMMENT '字段名',
  col_type      VARCHAR(64)  COMMENT '源库类型',
  col_comment   VARCHAR(512) COMMENT '源库注释',
  biz_meaning   VARCHAR(512) COMMENT '业务含义（人工）',
  is_pk         TINYINT      COMMENT '是否主键',
  is_nullable   TINYINT      COMMENT '是否可空',
  null_ratio    DECIMAL(6,4) COMMENT '实测空值率',
  distinct_cnt  BIGINT       COMMENT '实测基数，判断是否适合做维度',
  sample_vals   VARCHAR(256) COMMENT '采样值（脱敏后）',
  value_domain  VARCHAR(512) COMMENT '取值域/枚举映射',
  is_sensitive  TINYINT      COMMENT '是否敏感（1=需脱敏）',
  level         VARCHAR(4)   COMMENT '分级 L1~L4',
  is_used       TINYINT      COMMENT '下游是否实际使用',
  PRIMARY KEY (tbl_key, col_name)
) COMMENT '字段盘点字典';
```

### D.3.2 字段盘点的四个必测指标

| 指标 | 采法 | 用途 |
|---|---|---|
| 空值率 | `SUM(col IS NULL)/COUNT(*)` | > 30% 的字段要考虑是否值得接入 |
| 基数 | `COUNT(DISTINCT col)` | 基数 < 50 → 适合枚举/维度；接近行数 → 是标识 |
| 枚举分布 | `GROUP BY col ORDER BY 2 DESC LIMIT 20` | 判断码值含义，防"未知状态" |
| 脏值样例 | `WHERE col NOT REGEXP '^[0-9]{6}$' LIMIT 20` | 提前发现格式不一致 |

### D.3.3 一次采完（示例 SQL）

```sql
SELECT 'cust_id' col, COUNT(*) total,
       ROUND(SUM(cust_id IS NULL)/COUNT(*),4)          null_ratio,
       COUNT(DISTINCT cust_id)                          distinct_cnt,
       MIN(cust_id), MAX(cust_id)
FROM trade.t_entrust WHERE entrust_date = '2026-11-20'
UNION ALL
SELECT 'status', COUNT(*), ROUND(SUM(status IS NULL)/COUNT(*),4),
       COUNT(DISTINCT status), MIN(status), MAX(status)
FROM trade.t_entrust WHERE entrust_date = '2026-11-20';
-- 枚举分布另跑：SELECT status, COUNT(*) FROM ... GROUP BY status ORDER BY 2 DESC;
```

**经验值**：一个 100 字段的核心表，4 个指标全测完约 15 分钟（在只读从库上跑）；不测直接接入，返工概率 > 60%。

### D.3.4 敏感字段识别（对应第 23 章四级）

| 正则/规则 | 判定 | 级别 |
|---|---|---|
| `^(1[3-9]\d{9})$` | 手机号 | L3 |
| `^\d{17}[\dXx]$` | 身份证 | L4 |
| `^\d{16,19}$` 且前缀为卡 BIN | 银行卡 | L4 |
| 字段名含 `addr`/`email`/`name`/`birth` | 需人工确认 | L2~L3 |
| 字段名含 `amt`/`bal`/`qty`/`price` | 金额类，**不脱敏**，靠行权限 | L2 |

---

## D.4 需求矩阵（报表 → 指标 → 事实表）

### D.4.1 采集 DDL

```sql
CREATE TABLE meta.req_matrix (
  req_id        VARCHAR(32)  NOT NULL COMMENT '需求编号',
  req_name      VARCHAR(128) COMMENT '需求名（报表/看板/接口）',
  req_type      VARCHAR(16)  COMMENT 'report/dashboard/api/export/push',
  requester     VARCHAR(32)  COMMENT '提出人（部门-姓名）',
  biz_value     VARCHAR(512) COMMENT '业务价值：不用这个数会怎样',
  freq          VARCHAR(16)  COMMENT '频率：日/周/月/实时',
  sla           VARCHAR(32)  COMMENT '要求产出时间，如 T+1 08:30',
  metric_codes  VARCHAR(512) COMMENT '涉及指标编码，逗号分隔',
  fact_tables   VARCHAR(512) COMMENT '落到哪些事实表',
  dims          VARCHAR(512) COMMENT '维度组合',
  prio          TINYINT      COMMENT 'P0~P3',
  status        VARCHAR(16)  COMMENT '待评估/开发中/已上线/已下线',
  online_date   DATE         COMMENT '上线日期',
  adopt_cnt_30d INT          COMMENT '近 30 天访问次数（判断是否真被用）',
  PRIMARY KEY (req_id)
) COMMENT '需求矩阵：报表-指标-事实表 三元对应';
```

### D.4.2 填写示例（节选）

| req_id | req_name | req_type | freq | sla | metric_codes | fact_tables | prio | adopt_cnt_30d |
|---|---|---|---|---|---|---|---|---|
| R001 | 营业部经营日报 | report | 日 | T+1 08:30 | `ch.turnover.amt.d1`, `trade.commission.amt.d1` | `dwd_trade_trade_di`, `dwd_trade_entrust_di` | P0 | 1,840 |
| R002 | 客户资产对账单 | export | 月 | 月结 T+2 | `cust.aum.amt.d1` | `dws_cust_asset_1d` | P0 | 620 |
| R003 | 两融风险预警 | dashboard | 日 | T+1 08:00 | `risk.margin.ratio.d1` | `dws_margin_contract_1d` | P0 | 410 |
| R004 | 分支机构考核 | report | 月 | 月结 T+5 | 12 个复合指标 | `dws_branch_*` | P1 | 96 |
| R005 | 客户经理客群看板 | dashboard | 日 | T+1 09:00 | `cust.active.cnt.d30` | `dws_cust_active_1d` | P1 | 58 |
| R006 | 监管报送（季） | export | 季 | 季末 T+5 | 报送专用口径 | `ads_reg_*` | P0 | 4 |

> **`adopt_cnt_30d` 是最容易被忽略但最有用的列**：季度复盘时按它排序，后 20% 的报表进入下线候选（第 20 章存储治理、第 24 章报表四类）。

### D.4.3 从需求矩阵倒推的三条结论

第 3 章的漏斗就是这张表跑出来的：

```
38 张报表/看板/接口
  → 拆出 247 条指标条目（同名不同口径的合并前）
  → 去重得到 120 个指标（其中 42 原子 / 78 派生）
  → 反推需要 18 张事实表（其中 10 张是核心，承载 91 个指标）
  → SLA 倒推：3.5 小时窗口（04:30 → 08:00）
```

**检查一致性**：如果事实表数 > 指标数 / 4，通常说明"一需求一表"了（反模式 A3，第 30 章）。

---

## D.5 四张表的关系

```
src_sys_dict  1 ──── n  tbl_dict  1 ──── n  col_dict
                          │
                          │  (domain / layer_plan)
                          ▼
                     req_matrix ── metric_dict
                     （需求）        （口径）
```

| 表 | 回答的问题 | 谁维护 | 更新频率 |
|---|---|---|---|
| `src_sys_dict` | 有几个源、能不能连、什么时候能抽 | 架构师 | 接入时 + 每季度复核 |
| `tbl_dict` | 有哪些表、接哪些、怎么抽 | 数据开发 | 接入时 + 每月增量 |
| `col_dict` | 每个字段什么意思、能不能用 | 数据开发 + 业务 | 接入时 + 变更时 |
| `req_matrix` | 谁要什么数、什么时候要 | 数据产品 | 每周 |

**红线**：`tbl_dict.prio` 为空的表不许建 ODS 任务；`req_matrix.metric_codes` 里出现字典外指标编码，CI 直接拦（第 22 章）。
