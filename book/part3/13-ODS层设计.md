# 第 13 章　ODS 层设计：贴源与最小干预

> ODS 看起来最没技术含量——"把源表搬过来"，但它是全平台唯一能证明"数据原来长什么样"的地方。一旦 ODS 被改了值，第 21 章的对账、第 23 章的审计、监管检查，全部失去依据。这一章讲清三件事：为什么 ODS 不能做业务逻辑、8 亿行的表怎么初始化、怎么用权限把业务方挡在外面。

---

## 13.1 本章要解决的问题

1. 贴源到什么程度？哪些"顺手改一下"是必须禁止的？
2. 分区怎么设计？按日全量还是按日增量？
3. 8 亿行的表怎么初始化，能断点、能限流、不影响业务？
4. ODS 为什么不能给业务方查？靠什么强制？
5. 存储和生命周期怎么定？

---

## 13.2 贴源原则：只加元数据，不改业务值

### 13.2.1 允许的三个动作

| 动作 | 说明 |
|---|---|
| 加元数据列 | `_ds`（分区）、`_src`（来源）、`_ts`（抽取时间） |
| 类型"放宽" | 全部改成 `VARCHAR`/`STRING`，避免类型转换失败导致同步中断 |
| 字段名规范化 | 统一大小写（MySQL 表名大小写在 Linux 上敏感） |

### 13.2.2 禁止的五个动作

| 动作 | 为什么禁止 | 后果 |
|---|---|---|
| 改字段值（`1`→`买入`） | ODS 是"证据" | 对账时无法证明源值 |
| 关联补字段 | 引入业务逻辑 | 源表变化后无法追溯 |
| 过滤"明显错误" | 判断权不在数仓 | 对账笔数差，无法解释 |
| 聚合、去重 | 破坏粒度 | 无法回溯到单笔 |
| 排序、加序号 | 无意义，且不稳定 | — |

### 13.2.3 一个真实的对账场景

2026 年 5 月，三方存管对账发现"数仓的资金流水比银行少 3 笔、金额少 12.6 万"。

- 如果 ODS 保真：直接把 ODS 的 3 笔缺失记录与银行流水逐笔对比，发现是同步时 `WHERE amount > 0` 过滤掉了 3 笔负数冲正 → 改同步条件，补数，闭环。**耗时 40 分钟**。
- 如果 ODS 做过清洗（比如过滤了"测试数据"）：无法证明是同步漏了还是清洗删了 → 要重新抽数、重新比对、写报告解释。**耗时 2 天**。

**ODS 的价值不在"干净"，在"可证明"**。

### 13.2.4 类型放宽容错

```sql
-- 源：price DECIMAL(10,2)，但历史数据里有 '-' 和空串
-- ODS：用 VARCHAR(20)，同步不失败
CREATE TABLE ods.ods_trade_deal (
  price VARCHAR(20) COMMENT '源 DECIMAL(10,2)，历史有非法值，DWD 层转换',
  ...
)
```

代价：DWD 层必须做类型转换（第 14 章），且转换失败的行要有去处。收益：**同步不会因为一条脏数据整批失败**。

---

## 13.3 分区策略：三种模式

| 模式 | 做法 | 存储 | 适用 |
|---|---|---|---|
| **按日全量** | 每天存全表一份 | 大（表大小 × 天数） | 小表（< 100 万行）、需要任意时点回溯 |
| **按日增量** | 每天只存当日新增/变更 | 小 | 流水类大表 |
| **按月快照** | 每月存一份 | 中 | 低频变化、量大 |

华信证券的实际分配：

| 表 | 行数 | 分区模式 | 单分区大小 | 保留 |
|---|---|---|---|---|
| `ods_t_branch` | 68 | 按日全量 | 8 KB | 2 年 |
| `ods_acct_client` | 302 万 | 按日全量 | 120 MB | 2 年 |
| `ods_trade_entrust` | 4.2 亿 | 按日增量（含近 3 日重抽） | 800 MB | 2 年 |
| `ods_fund_flow` | 4.8 亿 | 按日增量 | 1.1 GB | 2 年 |
| `ods_quote_tick` | 8000 万 | 按日增量 | 2.3 GB | 1 年 |
| `ods_position_snapshot` | 1100 万/日 | 按日全量 | 1.4 GB | 2 年 |

**一个反直觉的结论**：`ods_position_snapshot` 是"按日全量"，尽管它每天 1100 万行。因为源表本身就是"当日快照"（清算后重算），不存在增量概念。

### 13.3.1 分区字段的三条约定

1. 字段名 `_ds`，类型 `DATE`（不是 `VARCHAR`）；
2. 分区值 = **业务日期**，不是抽取日期（`entrust_date`，不是 `now()`）；
3. 动态分区自动管理，不手工建。

**第 2 条最容易错**：如果 T 日凌晨抽 T-1 的数据，分区写 `_ds=T`（抽取日）还是 `_ds=T-1`（业务日）？

**统一用业务日**。理由：所有下游按业务日期分区，如果 ODS 用抽取日，每次 join 都要减一天，而且跨月、跨年时会错。

---

## 13.4 历史初始化：8 亿行怎么搬

### 13.4.1 三个约束

| 约束 | 具体要求 |
|---|---|
| 不停业务 | 不能在交易时段跑，且不能打爆从库 |
| 可断点 | 中断后从断点继续，不从头来 |
| 可验证 | 搬完要能证明"行数、金额和对得上" |

### 13.4.2 分批策略

按主键区间分批（不用 OFFSET，因为深分页会越来越慢）：

```sql
-- 第 1 步：确定主键范围与批次
SELECT MIN(id), MAX(id), COUNT(*) FROM trade_core.t_fund_flow;
-- 结果：1 / 480,000,000 / 480,000,000
-- 每批 100 万行 → 480 批
```

```bash
#!/bin/bash
# tools/init_table.sh —— 分批初始化大表
set -e
TABLE=$1; PK=$2; BATCH=1000000
MIN=$(mysql -N -B -e "SELECT MIN($PK) FROM $TABLE")
MAX=$(mysql -N -B -e "SELECT MAX($PK) FROM $TABLE")
CUR=$MIN

while [ "$CUR" -le "$MAX" ]; do
  END=$((CUR + BATCH - 1))
  # 跳过已完成的批次（断点续传）
  DONE=$(mysql -h10.1.20.41 -P9030 -uroot -N -B -e \
    "SELECT COUNT(*) FROM meta.init_progress WHERE tbl='$TABLE' AND batch_end=$END AND status='SUCCESS'")
  if [ "$DONE" -eq 0 ]; then
    mysql -N -B -e "SELECT * FROM $TABLE WHERE $PK BETWEEN $CUR AND $END" \
      | mysql -h10.1.20.41 -P9030 -uroot --local-infile=1 -e \
        "LOAD DATA LOCAL INFILE '/dev/stdin' INTO TABLE ods.ods_fund_flow"
    mysql -h10.1.20.41 -P9030 -uroot -e \
      "INSERT INTO meta.init_progress VALUES ('$TABLE',$END,'SUCCESS',NOW())"
  fi
  CUR=$((END + 1))
  # 每批之间歇 2 秒，给从库喘息
  sleep 2
done
```

**关键点**：
- 用主键区间而不是 `LIMIT offset`（后者在 4 亿行时单页要 30 秒）；
- 每批之间 `sleep 2`，避免持续高压；
- 进度落表，中断可续。

### 13.4.3 初始化时长估算

| 表 | 行数 | 单批耗时 | 批数 | 总时长 |
|---|---|---|---|---|
| `t_fund_flow` | 4.8 亿 | 8 秒 | 480 | 64 分钟 + 16 分钟间隔 = **80 分钟** |
| `t_entrust` | 4.2 亿 | 7 秒 | 420 | 70 分钟 |
| `t_quote_tick` | 8000 万 | 3 秒 | 80 | 4 分钟 |

**总初始化时长约 4 小时**（12 个源库并行，最长单个 80 分钟）。排在一个周末的 22:00 到次日 03:00。

### 13.4.4 初始化后的验证

三个必查项：

```sql
-- 1. 行数
SELECT (SELECT COUNT(*) FROM trade_core.t_fund_flow) AS src,
       (SELECT COUNT(*) FROM ods.ods_fund_flow WHERE _ds >= '2019-01-01') AS ods;

-- 2. 金额和（浮点比对，允许 0.01 误差）
SELECT (SELECT ROUND(SUM(amount),2) FROM trade_core.t_fund_flow) AS src,
       (SELECT ROUND(SUM(CAST(amount AS DECIMAL(18,4))),2) FROM ods.ods_fund_flow WHERE _ds>='2019-01-01') AS ods;

-- 3. 最大最小主键（确认没漏段）
SELECT MIN(id), MAX(id) FROM ods.ods_fund_flow WHERE _ds>='2019-01-01';
```

**金额和必须对**。如果行数对但金额差，通常是"金额单位"或"精度截断"问题。

---

## 13.5 ODS 查询禁区：靠权限，不靠说服

### 13.5.1 为什么必须禁止

| 风险 | 后果 |
|---|---|
| 大查询拖垮集群 | 集群 CPU 打满，所有任务受影响 |
| 直接查原始数据绕过口径 | 业务方拿到"自己的算法"的结果，第 7 章的口径努力白费 |
| 敏感数据泄露 | ODS 有明文身份证号，业务方直接查就能导出 |
| 审计无法追踪 | 查原始表的 SQL 五花八门，难以归类 |

### 13.5.2 三层强制

**第 1 层：账号权限。**

```sql
-- 创建账号时不授予 ods schema 权限
CREATE USER 'bi_ro' IDENTIFIED BY '***';
GRANT SELECT ON ads.* TO 'bi_ro';
GRANT SELECT ON dws.* TO 'bi_ro';
-- 不授予 ods 和 dwd 的权限

-- 同步账号只能写 ODS
CREATE USER 'sync_w' IDENTIFIED BY '***';
GRANT SELECT,INSERT,UPDATE,DELETE ON ods.* TO 'sync_w';
-- 不能读 dwd 及以上

-- DWD 开发账号
CREATE USER 'dw_dev' IDENTIFIED BY '***';
GRANT SELECT ON ods.* TO 'dw_dev';   -- 只读
GRANT ALL ON dwd.* TO 'dw_dev';
```

**第 2 层：查询网关拦截。**

在第 26 章的网关里加一条规则：SQL 里出现 `ods.` 前缀且不是白名单任务 → 拒绝。

```python
# 网关的简单实现
BLOCKED = ('ods.', 'dim.dim_customer_zip')  # 禁止业务方直查
def check_sql(sql, user):
    if user.role == 'bi_user' and any(b in sql.lower() for b in BLOCKED):
        raise PermissionError('ODS 层不对外开放，请使用 ADS/DWS 表')
```

**第 3 层：监控越权。**

```sql
-- 每日审计：谁查了 ODS
SELECT user, COUNT(*) cnt, MAX(query_time) last_time
FROM meta.query_log
WHERE stmt LIKE '%from ods.%' AND query_time >= CURDATE() - 1
  AND user NOT IN (SELECT user FROM meta.etl_accounts)
GROUP BY user;
```

**三层里第 1 层最有效**——没有权限，就没有讨价还价。

### 13.5.3 一个折中方案

业务方偶尔确实需要看原始明细（比如核对某笔委托）。给一条"受控通道"：

| 方式 | 限制 |
|---|---|
| 申请临时授权 | 需数据负责人审批，最长 7 天，只读单表 |
| 通过"明细查询"ADS 表 | 脱敏 + 行数限制（最多 1 万行） |

**给一条合法的路，才能封住所有非法的小路。**

---

## 13.6 存储与生命周期

| 项 | 设置 | 依据 |
|---|---|---|
| 保留期 | 2 年（动态分区 `start=-730`） | 监管要求 + 存储成本 |
| 压缩 | LZ4 | 速度优先（ODS 查询少，写多） |
| 副本 | 3 | 生产标准 |
| 归档 | 到期自动删（可选导出到对象存储） | — |

**ODS 保留 2 年 → 全平台可回溯窗口 2 年**。这条在第 5 章说过，第 20 章讲成本时会再算一次。

**要不要保留更久**：监管对交易记录的保存要求通常是 20 年，但那是**业务系统的责任**（源库自己保留），不是数仓的责任。数仓只需要保留"分析所需"的年限。这个区分要在合规评审时说清楚，否则会被要求存 20 年，成本翻 10 倍。

---

## 13.7 常见坑

1. **ODS 做了清洗**。最贵的一个坑，失去可证明性。
2. **分区用抽取日**。下游每次减一天，跨月跨年必错。
3. **初始化用 OFFSET 分页**。4 亿行时单页 30 秒。
4. **初始化不限流**。从库延迟 47 分钟（真实事故）。
5. **初始化不验证金额和**。行数对但金额错，一样是灾难。
6. **给业务方 ODS 权限**。后面所有治理都白做。
7. **全字段 VARCHAR 但 DWD 也直接用**。类型转换必须做，且要有错误分流。
8. **保留期不设**。两年后磁盘满，清理时怕删错。

---

## 13.8 小结与下一章

1. ODS 只做三件事：加元数据、放宽类型、规范字段名。**改值、补字段、过滤、聚合、排序一律禁止**。
2. 分区按业务日期，三种模式按表特征选。
3. 大表初始化：**主键区间分批 + 进度落表 + 限流 sleep + 金额和验证**。
4. ODS 禁区靠**权限三级强制**，不靠说服。
5. 保留 2 年 = 平台可回溯窗口 2 年，这个数字要写进设计文档。

下一章是本篇最重的一章：**DWD 层**。12 套库怎么映射成 10 个主题域，清洗规则库怎么写，三张核心事实表的完整 DDL + ETL + 校验 SQL。

---

## 本章产出物

**产出物 1：ODS 表 DDL 模板**（见 11.5.1，此处不重复）

**产出物 2：大表分批初始化脚本**（`tools/init_table.sh`，见 13.4.2）

**产出物 3：初始化验证三查 SQL**（行数、金额和、主键范围）

**产出物 4：权限矩阵**

| 账号 | ODS | DIM | DWD | DWS | ADS |
|---|---|---|---|---|---|
| sync_w | 读写 | — | — | — | — |
| dw_dev | 只读 | 读写 | 读写 | 读写 | 读写 |
| bi_ro | — | — | — | 只读 | 只读 |
| export_ro | — | — | — | 只读 | 只读 |

**产出物 5：保留期决策记录**

```
ODS 2 年（730 天）：分析所需 + 存储成本可接受
超过 2 年：源系统自行保留（监管 20 年要求由业务系统承担）
依据：合规评审会 2026-02-18 结论，会议纪要已归档
```

---

## 工具小抄

**查看各分区大小**

```sql
SELECT PARTITION_NAME, TABLE_ROWS, ROUND(DATA_LENGTH/1024/1024/1024,2) gb
FROM information_schema.partitions
WHERE table_schema='ods' AND table_name='ods_fund_flow'
ORDER BY PARTITION_NAME DESC LIMIT 10;
```

**查看动态分区配置**

```sql
SHOW DYNAMIC PARTITION TABLES FROM ods;
```

**限流初始化（带 sleep）**

```bash
sh tools/init_table.sh trade_core.t_fund_flow id
```

**验证初始化完整性**

```sql
SELECT COUNT(*) AS cnt, ROUND(SUM(CAST(amount AS DECIMAL(18,4))),2) AS amt
FROM ods.ods_fund_flow WHERE _ds >= '2019-01-01';
```

**书签**

- StarRocks 动态分区（`dynamic_partition.start` 负数表示保留天数）
- MySQL 深分页优化（`WHERE id > ?` vs `LIMIT offset`）
- 附录 F 上线检查清单（初始化部分）
