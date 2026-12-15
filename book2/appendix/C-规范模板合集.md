# 附录 C　实时规范模板合集

> 七件套，全部可复制：主题命名、作业命名、表命名、水位线规范、状态 TTL、DWD 建表、规则 DSL。
> 第 30 章早期信号 #6（新链路复制粘贴）的对策就是它——**每条新链路开工前，先过一遍这七份模板**。
> 与卷一附录 C 的关系：卷一是离线规范（分层/命名/调度），本附录是实时规范；重合的命名规则以本附录为准（加 `rt_` 前缀）。

---

## C.1 模板一：主题命名规范

**格式**：`<层>.<域>.<对象>[_<粒度>]`

| 段 | 取值 | 示例 |
|---|---|---|
| 层 | `ods` / `dwd` / `dws` / `ads` / `dlq` | `dwd` |
| 域 | `trade` / `margin` / `quote` / `cust` / `track` / `dq` | `trade` |
| 对象 | 业务对象名 | `deal` |
| 粒度（可选） | `_1m` / `_5m` / `_1d` / `_di` / `_df` | `_1m` |

**32 个 topic 的命名清单（节选）**：

```text
ods.trade.deal          ods.trade.entrust       ods.margin.contract
ods.quote.tick          ods.track.event         ods.cust.profile
dwd.trade.deal_di       dwd.trade.entrust_di    dwd.margin.position_di
dws.trade.cust_1m       dws.trade.cust_5m       dws.trade.cust_1d
dws.margin.risk_5m      dws.quote.symbol_1m     dws.track.session_di
ads.trade.board         ads.risk.alert_stream   ads.cust.view
ads.track.funnel_1h     ads.trade.ranking       dlq.trade.deal
```

**三条规矩**：
1. **层段必选、域段必选**——`dlq.<层>.<域>.<对象>` 与主 topic 同名加 `dlq.` 前缀（第 8 章 §8.6）。
2. **粒度后缀只给 dws/ads**——ods/dwd 不带粒度（明细即明细）。
3. **topic 名 = 表名**——`dwd.trade.deal` 落 StarRocks 表 `rt_dwd_trade_deal_di`（见 C.3），**同名是血缘的连接点**。

## C.2 模板二：作业命名规范

**格式**：`rt_<层>_<域>_<对象>_<动作>[_<版本>]`

| 段 | 取值 | 示例 |
|---|---|---|
| 前缀 | `rt_` | `rt_` |
| 层 | `ods` / `dwd` / `dws` / `ads` / `dq` | `dwd` |
| 域 | 同 C.1 | `trade` |
| 对象 | 同 C.1 | `deal` |
| 动作 | `cdc` / `dedup` / `normalize` / `agg` / `join` / `load` / `recon` | `normalize` |

**示例**：`rt_dwd_trade_deal_normalize`（成交明细状态归一）、`rt_dws_trade_cust_1m_agg`（客户 1 分钟汇总）、`rt_dq_trade_deal_recon`（成交流批对账）。

**作业台账字段（28 个作业每个必填）**：

```text
job_id        rt_dwd_trade_deal_normalize
owner         开发 A
source_topics ods.trade.deal
sink_topic    dwd.trade.deal
sink_table    rt_dwd_trade_deal_di
parallelism   12
state_ttl     2 h
checkpoint    30 s
slo           S2（P95 ≤ 60 s）
last_consumed 2026-12-15（90 天无消费即下线）
```

## C.3 模板三：表命名规范

**StarRocks 表**：`rt_<层>_<域>_<对象>[_<粒度>]`，与 topic 同名映射（C.1 规矩 3）。

```text
topic dwd.trade.deal      → 表 rt_dwd_trade_deal_di
topic dws.trade.cust_1m   → 表 rt_dws_trade_cust_1m
topic ads.risk.alert      → 表 rt_ads_risk_alert
```

**Paimon 表**：`rt_<层>_<域>_<对象>` + 分区 `dt`（明细湖，第 18 章）。

**三条规矩**：
1. **`rt_` 前缀区分卷一**——`rt_dwd_trade_deal_di` vs 卷一 `dwd_trade_deal_di`，**同一对象两处读，靠前缀区分**（第 15 章）。
2. **粒度后缀与 topic 一致**——表名后缀 = topic 粒度段，改名要同步（第 23 章变更单）。
3. **TTL 三档写进建表语句**——`7d` / `30d` / `long`，注释里标档位（第 15 章）。

## C.4 模板四：水位线规范

**默认模板**：

```sql
-- 事件时间列 + 水位线（5 秒余量，第 11 章 §11.2）
CREATE TABLE src (
  ...
  ts_ms        BIGINT,
  event_time   AS TO_TIMESTAMP_LTZ(ts_ms, 3),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (...);
```

**五条规矩**：
1. **余量 5 倍于 P99.9 延迟**：实测 P99.9 延迟 800 ms → 留 5 s（第 11 章）。
2. **事件时间列必须来自统一 `ts_ms`**——三种时间格式（债 #3）在 ODS 归一后才进水位线（第 11、16 章）。
3. **交易日历感知**：午休 90 分钟水位线不跳变——挂日历的 `calendar_watermark` UDF（第 11 章 §11.5）。
4. **迟到判据**：窗口尾 ≤ 到达时水位线即迟到，**不是回拨量 > D**（第 11 章 §11.4）。
5. **水位线停住要补记录**：事件时间停住时墙钟再走窗口也不关，要补记录推进水位线（第 11 章实测）。

## C.5 模板五：状态 TTL 规范

**默认值**：

```sql
-- 作业级（SQL Client SET 块，第 14 章）
SET 'table.exec.state.ttl' = '2 h';
```

**分场景默认值**：

| 场景 | TTL | 依据 |
|---|---|---|
| 去重（event_id） | 24 h | 埋点重试窗口（第 27 章） |
| 状态归一（委托键） | 2 h | 委托生命周期（第 16 章） |
| interval join | 随 join 范围 | 前后 1 s（第 13 章） |
| 会话切分 | 30 min + 日历 | gap 切分（第 27 章） |
| CEP pattern | **必须配 timeout** | 没有超时的 CEP 是慢动作 OOM（第 26 章） |

**三条规矩**：
1. **TTL 默认值进上线检查表**（附录 F-1），不配 TTL 的作业不许上线（复盘 #2 的教训）。
2. **状态大小日监控**：> 2× 基线告警（第 30 章信号 #4）。
3. **容量按峰值算**：`key 数 × 单 key × 2.5`（第 10 章坑 4）。

## C.6 模板六：DWD 建表模板

```sql
CREATE TABLE rt_dwd_trade_deal_di (
  deal_id        VARCHAR(64)  COMMENT '成交编号，业务键',
  entrust_no     VARCHAR(64)  COMMENT '委托编号',
  cust_id        VARCHAR(32)  COMMENT '客户号',
  symbol         VARCHAR(16)  COMMENT '证券代码',
  side           VARCHAR(4)   COMMENT 'B/S',
  price          DECIMAL(18,4) COMMENT '成交价（元）',
  qty            BIGINT       COMMENT '数量',
  amt            DECIMAL(20,4) COMMENT '金额 = price × qty',
  amt_unit       VARCHAR(8)   DEFAULT '元' COMMENT '单位契约（第 8 章 §8.1）',
  status         VARCHAR(8)   COMMENT '归一状态（0~4 与 A/B/C 统一）',
  event_time     DATETIME     COMMENT '事件时间（ts_ms 归一）',
  process_time   DATETIME     COMMENT '处理时间（双列）',
  src_topic      VARCHAR(64)  COMMENT '来源 topic',
  src_offset     BIGINT       COMMENT '来源 offset（重放记账）',
  dt             VARCHAR(10)  COMMENT '分区（init_date）',
  PRIMARY KEY (deal_id) NOT ENFORCED
)
PRIMARY KEY(deal_id)
DISTRIBUTED BY HASH(deal_id) BUCKETS 32
PROPERTIES (
  "dynamic_partition.enable" = "true",
  "dynamic_partition.time_unit" = "DAY",
  "dynamic_partition.start" = "-30",
  "dynamic_partition.end" = "3",
  "replication_num" = "3"
);
```

**五条规矩**：
1. **金额 DECIMAL 不用 DOUBLE**（第 8 章坑 2）；**单位进契约** `amt_unit`（第 8 章 §8.1）。
2. **双时间列**：event_time + process_time 都留（第 16 章）。
3. **来源记账**：`src_topic` / `src_offset` 进表，重放与对账靠它（第 22 章）。
4. **分区 30 天 + 动态分区**（TTL 三档的中档，第 15 章）。
5. **主键 = 业务键**：无主键表（债 #1）在 DWD 层补主键，去重靠状态机（第 16 章）。

## C.7 模板七：规则 DSL

**三类规则的登记格式**（第 22 章 §22.5，80 条全库见附录 E）：

```text
rule_id      R-AS-001        -- 三段编码：AS 单流断言 / CC 双流比对 / RC 流批对账
rule_name    成交金额非负
class        AS | CC | RC
exec         inline | bypass -- 拦截类内联、统计类旁路
target       dwd.trade.deal.amt
severity     hard | soft     -- hard 阻断进 DLQ，soft 告警
sql          SELECT ... HAVING SUM(amt) < 0   -- 返回 0 行即通过
owner        架构师
slo          S2
```

**规则 ID 三处统一**：告警（A9 引用 rule_id）、DLQ（error_type 带 rule_id）、对账表（dq.recon.rule_id）——**同一个 ID 三处出现**（第 22 章 §22.5）。

**三条规矩**：
1. **新增规则先旁路**：跑 7 天看误报，稳定再转内联（第 22 章 §22.4.3）。
2. **内联规则写进主作业后改不动**——改规则要发版，所以内联的 11 条必须评审（第 22 章坑）。
3. **规则库季度重算**：误报 > 30% 的规则进调优队列（第 26 章反馈闭环同源）。

---

## C.8 七件套的使用顺序

| 时机 | 用哪几件 |
|---|---|
| 新链路立项 | C.1（topic）+ C.2（作业）+ C.3（表）先定名 |
| 作业开发 | C.4（水位线）+ C.5（TTL）+ C.6（DWD 建表） |
| 质量接入 | C.7（规则 DSL） |
| 上线 gate | 全部过一遍（附录 F-1 检查清单） |

**判据**：**七件套不是文档，是 gate**——新链路复制粘贴（信号 #6）的根因就是没走 gate。每条链路开工前，owner 在台账里登记"七件套已过"。