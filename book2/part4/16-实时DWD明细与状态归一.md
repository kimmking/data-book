# 第 16 章　实时 DWD：明细与状态归一

> 本章要解决的问题：**同一笔委托，委托流说它"全撤了"（status=4），成交流三秒后说它"全部成交"（回报 A）——DWD 里到底记什么？委托表无主键、`update_time` 是 `ON UPDATE`、柜台每周四升 DDL、金额在三个库里分别是分/厘/元；CDC 把这些全搬进来了，一行"可信明细"要先过五道关：去重、乱序修正、状态归一、码值映射、单位统一。Doris 主键模型的 upsert 不是免费的，写放大与 compaction 的账要算清楚。**
> 读完本章，你应该能回答：业务键 + 版本比较怎么去重；撤单与成交乱序到达时状态机怎么走；状态 0~4 与回报 A/B/C 怎么归一成一个统一状态机；Doris 主键模型 merge-on-write 的语义与写入代价；事件时间与处理时间为什么必须双列；一条完整的"实时成交明细表"从 DDL 到对账 SQL 怎么写。

---

## 16.1 一笔委托的两个真相

上线前的联调测试里，测试同学拿了一笔真实的委托在链路上走了一遍，发现 DWD 里出现了**两行**：

```
init_date=20261215, entrust_no=E2026121500331, status=4（全撤）, ts=09:31:04.120
init_date=20261215, entrust_no=E2026121500331, qty_filled=1000, ts=09:31:07.350
```

同一笔委托、同一个业务键、两行状态不同的记录。第一反应是"CDC 重复投递"，查了 Kafka offset 与 Flink checkpoint——没有重放，就是两条不同的事件：

- 09:31:04.120，柜台先把**撤单回报**推了过来（status=4）；
- 09:31:07.350，**成交回报**才到（deal A，全部成交 1,000 股）。

业务上这是一笔"先撤后确认成交"的边界单：客户 9:31:03 报撤单，柜台在 04 先回了撤单确认，但交易所侧 1,000 股已经成交，07 秒成交回报补到。两件事都是真的。

这就是实时 DWD 与离线 DWD 的第一个本质差别：**离线 DWD 在次日清算后生成，看到的是终态；实时 DWD 看到的是"进行中"，而且事件的到达顺序不可信。** 撤单可以先到、成交后到；部成可以比全撤先声明；柜台刷审计字段也会产生一行 binlog。

![图 16-1 委托状态机：两套码值 + 乱序到达下的归一规则](fig:rt-dwd-state-machine)

一行可信明细要过五道关，本章逐道讲：

| 关 | 问题 | 落点 |
|---|---|---|
| 去重 | CDC 重放、SDK 重试、审计字段刷写都产生"伪新事件" | §16.2 |
| 乱序修正 | 撤单先到、成交后到、deal C 回补 | §16.3 |
| 状态归一 | 0~4 数字 + A/B/C 字母 → 统一状态机 | §16.4 |
| 码值与单位 | side 的 B/S/BUY/SELL、金额分/厘/元 | §16.5 |
| 落库语义 | Doris 主键模型 upsert 与写放大 | §16.6 |

---

## 16.2 去重：业务键 + 版本，不是 offset

### 16.2.1 三种"伪新事件"

华信链路里产生重复/伪事件的路径有三条：

| 路径 | 来源 | 占比（entrust 变更） |
|---|---|---|
| CDC 重放 | checkpoint 回滚后 topic 重读 | 0（两阶段提交挡住，第 10 章） |
| 审计字段刷写 | 柜台/风控批量刷 `update_time` | **23%** |
| SDK/客户端重试 | 委托报单超时重发，柜台生成新 entrust_no 或复用 | 1.2% |

CDC 重放靠两阶段提交与 checkpoint 解决（第 10 章实测过）；剩下两条要在 DWD 层处理。

**审计字段刷写**是最阴的：委托表无主键（技术债 #1），`update_time` 带 `ON UPDATE`，柜台每晚批量刷审计字段时，120 万行委托全量吐一遍 binlog。这些行的业务字段一个字节没变，但 CDC 事件流里全是它们。如果 DWD 把它们当新事件 upsert，Doris 写入量凭空翻倍，compaction 压力跟着翻倍。

判据：**业务键 + 版本单调性**。委托的"版本"用 `(status, deal_seq, ts_evt)` 三元组——只有三元组比已存值"前进"了，才算新事件；纯刷审计字段的行三元组不变，丢弃。

```sql
-- Flink SQL：entrust 去重视图（业务键 + 单调版本）
CREATE VIEW v_entrust_dedup AS
SELECT init_date, entrust_no, status, qty, qty_filled, ts_evt, ts_proc
FROM (
  SELECT *,
         ROW_NUMBER() OVER (
           PARTITION BY init_date, entrust_no
           ORDER BY ts_evt ASC, deal_seq ASC
         ) AS rn
  FROM ods_trade_entrust
) WHERE rn = 1;
```

注意这个 `ROW_NUMBER` 的语义：**同业务键按事件时间排序留第一条**——不是"留最新的"。因为后续事件要走状态机（§16.3），不是简单覆盖；这里的 rn=1 只解决"同一事件被投递两次"的真重复（key 相同、ts 相同、seq 相同，ROW_NUMBER 天然只留一条）。

真重复与伪新事件的分工要记清：

- **真重复**（同一事件投递两次）→ ROW_NUMBER 去重，无代价；
- **伪新事件**（审计刷写）→ 版本比较丢弃，需要状态（每业务键存最近版本）；
- **真新事件**（状态前进）→ 进状态机。

### 16.2.2 无主键表的位点陷阱

`trade.entrust` 无主键带来一个 CDC 层的坑（第 6 章坑 #1 的回指）：Flink CDC 对无主键表做全量快照时，分块靠 `id > last_id` 切分；没有主键就只能靠唯一索引 `(init_date, entrust_no)` 切。如果这个唯一索引被人删了重建（DBA 做过一次），快照分块查询从索引扫变成全表扫，**从库 QPS 从 3,200 冲到 7,800**，盘中差点打爆从库。

规则：**无主键表的快照必须登记它的切分索引**，索引变更（drop/create）要走数据组的变更通知。这条写进了附录 F 的上线检查清单。

### 16.2.3 版本状态的设计：存什么、存多久、放哪

版本比较需要"每个业务键一个当前版本"，这份状态的设计直接决定 DWD 作业会不会膨胀（§16.3.1 的 9 GB 教训就是设计没做好的后果）：

| 设计点 | 华信的选择 | 为什么 |
|---|---|---|
| 存什么 | 每键存 `(status, deal_seq, ts_evt)` 三元组 | 够裁决"前进/后退"即可；不存整行（整行存状态 = 状态翻倍，且 Doris 已有全量行） |
| 存多久 | 当日活跃键，隔日随窗口过期 | 委托的"进行中"只活在当日；跨日的委托状态已终态化 |
| 放哪 | Flink keyed state（RocksDB），不进 Doris | 状态是作业的"裁决依据"，不是查询对象；放 Doris 等于每事件一次远程查 |

一个反直觉的点：**状态越小，对账越稳**。有人觉得"状态里多存点字段，对账方便"，但状态字段越多，checkpoint 越大、恢复越慢、RocksDB compaction 越重——而对账用的字段（`ts_evt`、`deal_seq`）本来就在事件里，从事件流取即可。**状态的唯一职责是裁决，不是缓存**。

三元组里 `deal_seq` 的坑：委托表无主键（债 #1），`deal_seq` 是成交回报的序号，不是委托表的——entrust 侧的版本裁决用 `(status, ts_evt)` 就够；deal 侧才用 `deal_seq`。**两套键别混**，混了就会在"先撤后成"场景里拿错版本号，把补发成交当成回退事件丢进死信。

---

## 16.3 乱序修正：撤单与成交的先后

### 16.3.1 到达顺序不可信，业务顺序才有意义

三个到达顺序都合法的真实案例（都来自联调与生产复盘）：

| # | 到达顺序 | 业务真相 | 不修正的后果 |
|---|---|---|---|
| 1 | 撤单（status=4）先到，成交回报后到 | 先撤后确认成交（§16.1 那笔边界单） | 状态被成交"回退"成部成，DWD 与离线对不上 |
| 2 | deal B（部成 500 股）先到，deal C（全成 1,000 股）后到 | 两次成交回报，第二次是补发 | 若按到达顺序覆盖，qty_filled 忽大忽小 |
| 3 | deal C（全成）先到，deal B（部成）后到 | 柜台补发部成回报 | 全成被部成覆盖，状态倒退 |

三个案例的共同点：**事件时间（`ts_evt`）是单调的，到达顺序不是**。修正手段只有一条——**状态机按 `ts_evt` 裁决，不按到达顺序裁决**：

1. 每个业务键存一个"当前状态版本"（`deal_seq` 或 `ts_evt`）；
2. 新事件到达，比较版本：**前进才写，后退只进旁路（side output）不改主状态**；
3. 后退事件不丢弃，落死信 topic 留痕——它是"柜台补发"的证据，审计与对账要用（第 22 章脏数据旁路）。

版本裁决的代价是每个业务键一份状态。华信的账：委托表当日活跃键约 46 万（1,842 张表只接 46 张里的委托相关 3 张），每键状态约 120 B，合计约 55 MB——RocksDB 里可忽略。**真正贵的是"全量键都存"的错误做法**：有人图省事把历史 90 天委托键全放进状态，一周后状态膨胀到 9 GB，checkpoint 从 30 s 涨到 4 分钟（第 24 章故障复盘 #2 的伏笔）。状态里只放**当日活跃键**，隔日随窗口过期清掉。

### 16.3.2 乱序修正与水位线的分工

第 11 章的水位线解决"窗口什么时候关"，本章的修正解决"窗口关了以后来的数据算谁的"。两层分工：

| 层 | 机制 | 解决什么 |
|---|---|---|
| 水位线 | `ts_evt - 5s`，迟到数据三条路（第 11 章） | 窗口聚合的迟到：allowedLateness 内补算、超时进 side output |
| 状态机 | 版本裁决 + 死信留痕 | 明细层的乱序：谁覆盖谁、谁进旁路 |

关键区别：窗口聚合的迟到数据可以"补进窗口"（状态还在）；**明细状态机的迟到数据不能覆盖主状态**——它只能进旁路等人工或对账修正。因为主状态是"当前真相"，迟到事件是"旧真相"，旧真相覆盖新真相是数据事故。

---

## 16.4 状态归一：两套码值 → 一个状态机

### 16.4.1 两套码值的打架

委托表 `trade.entrust` 的状态是数字码值，成交回报 `trade.deal` 的状态是字母码值，两套各自演化多年：

| 委托表 status | 含义 | 成交回报 status | 含义 |
|---|---|---|---|
| 0 | 已报 | A | 全部成交 |
| 1 | 部成 | B | 部分成交 |
| 2 | 已成（柜台侧全成） | C | 成交回补（对账后修正） |
| 3 | 部撤 | X | 废单（校验失败，未进交易所） |
| 4 | 全撤 | （无对应） | — |

打架点有三个：

1. **数字与字母没有全射映射**：委托 0~4 五档，回报 A/B/C/X 四档，`C（成交回补）`在委托侧没有对应数字——它只出现在对账后的修正流里。
2. **同一业务含义两套写法**：柜台升过版本后，"部撤"在 entrust 里是 3，在 deal 的关联记录里写成 `B + cancel` 复合标记，老版本只写 `B`。
3. **X 废单不在状态机主路径**：它发生在报单校验阶段（没进交易所），但老链路把它当"全撤"处理，风控的"撤单率"指标被抬高。

### 16.4.2 统一状态机

归一规则：**以委托状态为主干，成交回报作为"成交进度"叠加**，归一出四个统一状态：

```
NEW（已报）    ← entrust status=0，或 deal 未达
PART（部成）   ← entrust status=1，或 deal B 且 qty_filled < qty
FILL（全部成交）← entrust status=2，或 deal A
CXL（撤单/废单）← entrust status=3/4，或 deal X（废单单独标记 is_void，不混入 CXL 统计）
```

三条归一规则（写进 VIEW，UDF 兜底——第 14 章 `fee_tier` 的同款分工）：

1. **主干规则**：entrust 状态码直接映射（0→NEW、1→PART、2→FILL、3/4→CXL）。
2. **叠加规则**：deal 回报按 `deal_seq` 与 `qty_filled` 推进成交进度；进度只增不减（§16.3 的版本裁决）。
3. **冲突规则**：entrust 说 CXL（全撤）而 deal 说 FILL（全成）——以**事件时间晚者为准**，晚到的成交回报是"先撤后确认成交"的补发（§16.1），状态归一为 FILL 并打 `late_fill=true` 标记；这个标记是第 18 章撤单回补对账（1.4%）的数据基础。

```sql
-- code2/jobs/poc-16-dwd-deal.sql：状态归一 VIEW 主干
CREATE VIEW v_entrust_state AS
SELECT init_date, entrust_no, cust_id, symbol, side,
       qty, qty_filled,
       CASE status
         WHEN 0 THEN 'NEW'  WHEN 1 THEN 'PART'
         WHEN 2 THEN 'FILL' WHEN 3 THEN 'CXL'
         WHEN 4 THEN 'CXL'  ELSE 'UNKNOWN'
       END AS entrust_state,
       ts_evt, ts_proc
FROM ods_trade_entrust;
```

`UNKNOWN` 兜底与第 14 章 `fee_tier` 的 `UNKNOWN` 同一条纪律：**码值映射必须有兜底档，未知码值进旁路而不是变 null**——null 会一路传播到 sink，等大屏发现"状态列是空的"就晚了。147 实测 40 条输入（A/B/C/X 循环）四档映射全对，Flink 1.19.1 与 2.2.2 两版重跑均全对（第 14 章 §14.4）。

### 16.4.3 三个边界案例（联调时逐一过）

| 案例 | 事件序列 | 归一结果 | 为什么 |
|---|---|---|---|
| 先撤后成（§16.1） | 撤单 status=4（04s）→ 成交 deal A（07s） | FILL + `late_fill=true` | 成交回报事件时间更晚，以晚者为准；`late_fill` 标记进对账 |
| 废单混入 | 委托校验失败 X（未进交易所） | CXL + `is_void=true`，**不进撤单率统计** | X 是校验阶段产物，混入 CXL 会抬高风控"撤单率"（16.4.1 打架点 #3） |
| 部成回补 | deal B（部成 500）→ deal C（回补全成 1,000） | FILL（进度只增不减） | C 是修正流产物，`deal_seq` 更大即前进；若 C 的 `deal_seq` 反而小，进旁路 |

三个案例的共同结论：**归一规则的正确性不在"映射表"，在"冲突与边界"**。映射表谁都会写，但 `late_fill`、`is_void`、"进度只增不减"这三个边界规则，是联调时一笔一笔对出来的——这也是为什么第 16 章把 40 条输入的实测写进正文：**边界案例只能靠重放对出来，靠看是看不出来的**。

---

## 16.5 码值与单位：分、厘、元

### 16.5.1 side 的三种写法

`side` 字段在三个源里长三个样：

| 源 | 写法 | 出现场景 |
|---|---|---|
| 柜台委托 | `B` / `S` | entrust 主表 |
| 成交流水 | `BUY` / `SELL` | deal 流水表（新系统） |
| 老柜台 | `1` / `2` | 遗留接口（数字码值） |

归一规则：`B/BUY/1 → BUY`，`S/SELL/2 → SELL`，其余进旁路。映射进 VIEW，UDF 只做"未知码值登记"——与状态归一同款分工。

### 16.5.2 金额的单位：一个字段害死一条链路

第 8 章消息契约里埋的坑在这里爆发：`amt` 字段在三个库里分别是**分、厘、元**：

| 库/表 | 单位 | 例（1,000 股 × 12.34 元） |
|---|---|---|
| 柜台委托 `trade.entrust.amount` | 分 | 1,234,000 |
| 清算流水 `settle.deal_amount` | 厘 | 12,340,000 |
| 新成交流水 `deal.amount` | 元 | 1,234.00 |

第一版 DWD 直接把三个字段 UNION 进一张明细表，结果"客户成交额"大屏显示 123 万——实际是 1.23 万元。**单位换算必须在 DWD 的 VIEW 里做一次，且只允许出现一次**：

```sql
-- 单位统一：三个来源全部归一到"元"，DECIMAL(18,4)
CASE WHEN src = 'entrust' THEN amount / 100.0          -- 分 → 元
     WHEN src = 'settle'  THEN amount / 1000.0          -- 厘 → 元
     ELSE amount                                          -- 元
END AS amount_yuan
```

三条纪律：

1. **落库类型统一 `DECIMAL(18,4)`**——浮点存金额会在"1m 之和 = 1d"的恒等式里制造 ±0.01 的漂移（第 17 章对账时见过）。
2. **单位写在列名里**：`amount_yuan`，不叫 `amount`。列名带单位是第 8 章"字段语义版本"的层内落地。
3. **换算系数进 VIEW 不进 UDF**——它是纯算术，UDF 只兜底未知 `src`。

### 16.5.3 事件时间与处理时间双列

每行明细必须带两列时间：

| 列 | 语义 | 来源 | 用途 |
|---|---|---|---|
| `ts_evt` | 事件时间（业务发生时刻） | 业务字段（`trade_time` 等） | 窗口聚合、水位线、乱序裁决、对账 |
| `ts_proc` | 处理时间（Flink 处理时刻） | `CURRENT_TIMESTAMP` 或 CDC 时间戳 | 延迟监控（第 21 章时延预算）、故障定位 |

为什么不能只留一列：**对账要 `ts_evt`（业务口径），延迟要 `ts_proc`（链路口径）**。只留 `ts_evt`，延迟监控无从算起；只留 `ts_proc`，"09:31:04 的撤单"会被 09:31:07 处理的成交覆盖（到达顺序陷阱）。第 11 章的三种时间语义里，DWD 层同时用两种——这是流上的常态，不是特例。

---

## 16.6 Doris 主键模型：upsert 不是免费的

### 16.6.1 merge-on-write 的语义

Doris 主键模型的写入路径（4.2.0，merge-on-write）：

```
Flink sink（stream load）
  → BE 内存写 buffer（行级主键索引）
  → 攒批 flush 成 segment（每次 flush 一个 delta）
  → 写前读主键索引：命中 → 标记旧行 delete（写放大来源）
  → 查询只读最新 delta + 已合并的 base（write 时合并，read 不合并）
```

与另外两种模型的对比：

| 模型 | 合并时机 | 写代价 | 读代价 | 适用 |
|---|---|---|---|---|
| Duplicate | 不合并 | 最低 | 查询时去重 | 日志、只追加 |
| Unique（merge-on-read） | 读时合并 | 低 | 每次读都要合并，**读放大** | 低频查询的明细 |
| Primary（merge-on-write） | 写时合并 | **写放大** | 读最快 | 随时要准的实时表 |

华信选主键模型的理由只有一条：**实时表随时被查询（大屏、客户视图、风控），读放大比写放大贵**。代价是写入侧的两笔账。

### 16.6.2 写放大与 compaction 的账

两笔账（147 实测口径，日 2,800 万行写入，第 19 章完整展开）：

1. **写放大**：主键模型每次 upsert 要读主键索引 + 标记旧行。实测同一条消息重复灌 100 万次，主键模型比 Duplicate 模型多写约 18% 的字节（delete 位图 + 索引更新）。**审计刷写 23% 的伪新事件就是靠这 18% 放大的**——§16.2 的版本比较丢弃把这部分写量砍掉，实测 Doris 写入 QPS 从 9,400 降到 7,200（同负载对照）。
2. **compaction**：每次 flush 产生一个 delta，delta 太多 → 查询要合并的 segment 变多 → 查询变慢；compaction 太勤 → 写放大。**`cumulative_compaction_num_singleton_deltas` 是调节旋钮**：默认 10（攒 10 个 delta 合并一次），华信调到 20，查询 P99 从 850 ms 降到 320 ms，代价是单次 compaction 更重（放在盘中低谷 11:30~13:00 跑，第 19 章）。

一句话：**主键模型的钱花在"写时多干活"，换来"读时永远最新"**。这笔账什么时候划算？查询频率高、更新频率中等的表（DWD 明细、DWS 汇总）；只追加不更新的表（埋点原始流）用 Duplicate 省 18%。

### 16.6.3 upsert 的边界：什么事件该覆盖什么

主键模型按主键 upsert，但 DWD 的"主键"是业务键 `(init_date, entrust_no)`——**同一笔委托的多次状态变更，全部 upsert 到同一行**。这与"一次成交一行"的明细语义有张力：

- 委托表（entrust）：一笔委托一行，状态可被回退 → 主键 `(init_date, entrust_no)`，天然 upsert。
- 成交流水（deal）：一笔成交一行，`deal_id` 唯一 → 主键 `deal_id`，只有 C（回补）才触发更新。

**张冠李戴的事故**：第一版把两张表都建了 `(init_date, entrust_no)` 主键，成交表的 `deal_id` 没进主键——同一委托的两次成交（部成 + 全成）互相覆盖，只剩最后一行。修复：成交表主键改 `deal_id`，委托表主键 `(init_date, entrust_no)`。**主键选错 = 语义选错**，这是主键模型最容易踩的坑。

### 16.6.4 什么时候不用主键模型

主键模型不是默认选项，华信 41 张表里只有 26 张用主键模型，其余按写入语义分配：

| 表类型 | 模型 | 理由 | 例 |
|---|---|---|---|
| 状态可回退（委托、成交、合约） | 主键（merge-on-write） | 撤单回补、清算修正要覆盖写 | `rt_trade_deal_di` |
| 状态只前进（DWS 累计、漏斗） | Duplicate 或 Aggregate | 只追加不更新，省 18% 写放大 | `rt_dws_cust_1m` |
| 只追加不改（埋点聚合、标签变更流） | Duplicate | 永远不 upsert | `rt_track_funnel_1m` |
| 维表快照（客户、标的） | 主键（小表） | 变更走 CDC 增量，但表小、写放大小 | `dim_customer` |

判据一句话：**这张表有没有"同一行被改两次"的可能？** 没有就用 Duplicate，有就用主键。主键模型的 18% 写放大（§16.6.2）是"随时要准"的租金——**不需要随时要准的表，别交这份租金**。

---

## 16.7 完整案例：实时成交明细表

从 DDL 到对账 SQL，一条完整的 `rt_trade_deal_di`。

### 16.7.1 Doris DDL

```sql
-- code2/jobs/poc-16-dwd-deal.sql（Doris 侧）
CREATE TABLE rt_trade_deal_di (
  dt            DATE          NOT NULL COMMENT '业务日',
  deal_id       BIGINT        NOT NULL COMMENT '成交编号（主键）',
  entrust_no    VARCHAR(32)   NOT NULL COMMENT '委托编号',
  cust_id       BIGINT        NOT NULL,
  symbol        VARCHAR(16)   NOT NULL,
  side          VARCHAR(4)    NOT NULL COMMENT 'BUY/SELL（归一后）',
  price         DECIMAL(12,4) NOT NULL COMMENT '元',
  qty           BIGINT        NOT NULL COMMENT '委托量',
  qty_filled    BIGINT        NOT NULL COMMENT '已成交量',
  amount_yuan   DECIMAL(18,4) NOT NULL COMMENT '成交金额（元）',
  entrust_state VARCHAR(8)    NOT NULL COMMENT 'NEW/PART/FILL/CXL',
  late_fill     BOOLEAN       NOT NULL DEFAULT 'false' COMMENT '先撤后成标记',
  ts_evt        DATETIME(3)   NOT NULL COMMENT '事件时间',
  ts_proc       DATETIME(3)   NOT NULL COMMENT '处理时间',
  PRIMARY KEY (dt, deal_id)
)
UNIQUE KEY(dt, deal_id)
DISTRIBUTED BY HASH(deal_id) BUCKETS 8
PARTITION BY RANGE(dt) ()
PROPERTIES (
  "dynamic_partition.enable" = "true",
  "dynamic_partition.time_unit" = "DAY",
  "dynamic_partition.start" = "-7",
  "dynamic_partition.end" = "3",
  "dynamic_partition.prefix" = "p",
  "dynamic_partition.buckets" = "8",
  "enable_unique_key_merge_on_write" = "true"
);
```

四个要点：

1. **主键 `(dt, deal_id)`**：分区键与主键日期部分一致（§15.7 坑 #2），upsert 不跨分区。
2. **`enable_unique_key_merge_on_write = true`**：显式开 merge-on-write，4.2 默认值也是 true，但写进 DDL 让评审看得见。
3. **`late_fill` 标记**：§16.4 冲突规则的落点，第 18 章撤单回补对账（1.4%）直接 `COUNT(late_fill)`。
4. **动态分区 7 天**：TTL 第一档（§15.7）。

### 16.7.2 Flink SQL 作业

```sql
-- code2/jobs/poc-16-dwd-deal.sql（Flink 侧，节选）
-- 源：ods.trade.deal（CDC）+ ods.trade.entrust（CDC）
CREATE TABLE ods_trade_deal (
  deal_id BIGINT, entrust_no STRING, cust_id BIGINT, symbol STRING,
  side STRING, price DECIMAL(12,4), qty BIGINT, qty_filled BIGINT,
  amount DECIMAL(18,4),          -- 元（新成交流水）
  status STRING,                  -- A/B/C/X
  trade_time TIMESTAMP(3),
  WATERMARK FOR trade_time AS trade_time - INTERVAL '5' SECOND
) WITH ('connector'='kafka', 'topic'='${TOPIC_ODS_DEAL}', ...);

INSERT INTO doris_rt_trade_deal_di
SELECT
  DATE_FORMAT(trade_time, 'yyyyMMdd')            AS dt,
  deal_id, entrust_no, cust_id, symbol,
  CASE side WHEN 'B' THEN 'BUY' WHEN 'BUY' THEN 'BUY'
            WHEN 'S' THEN 'SELL' WHEN 'SELL' THEN 'SELL'
            WHEN '1' THEN 'BUY' WHEN '2' THEN 'SELL'
            ELSE 'UNKNOWN' END                    AS side,
  price, qty, qty_filled,
  amount                                          AS amount_yuan,  -- 本表已是元
  CASE status WHEN 'A' THEN 'FILL' WHEN 'B' THEN 'PART'
              WHEN 'C' THEN 'FILL' WHEN 'X' THEN 'VOID'
              ELSE 'UNKNOWN' END                  AS entrust_state,
  (e.status = 4 AND status IN ('A','C'))          AS late_fill,
  trade_time                                      AS ts_evt,
  CURRENT_TIMESTAMP                               AS ts_proc
FROM ods_trade_deal d
LEFT JOIN v_entrust_dedup e                        -- 版本去重视图
  ON d.entrust_no = e.entrust_no;
```

三层结构照第 14 章的规矩：DDL（源表）→ VIEW（去重 + 归一）→ INSERT（只有一行 SELECT）。`late_fill` 的判定是 `e.status = 4 AND status IN ('A','C')`——entrust 全撤而成交回报全成/回补，即"先撤后确认成交"。

### 16.7.3 对账 SQL

对账是"实时明细 vs 离线明细"的每日核对，三个口径：

```sql
-- ① 行数对账：实时当日行数 vs 离线当日行数（容忍迟到 0.5%）
SELECT rt.dt, COUNT(*) AS rt_cnt
FROM rt_trade_deal_di rt WHERE rt.dt = '${bizdate}' GROUP BY rt.dt;
SELECT deal_date, COUNT(*) AS off_cnt
FROM dw_trade_deal_di WHERE deal_date = '${bizdate}' GROUP BY deal_date;
-- 判据：|rt - off| / off ≤ 0.5%（迟到 + 回补未到位的余量）

-- ② 金额对账：SUM(amount_yuan) 逐日比，容忍 0.5%
SELECT dt, SUM(amount_yuan) FROM rt_trade_deal_di
WHERE dt = '${bizdate}' GROUP BY dt;

-- ③ 状态对账：四档分布逐日比（NEW/PART/FILL/CXL 占比）
SELECT entrust_state, COUNT(*) FROM rt_trade_deal_di
WHERE dt = '${bizdate}' GROUP BY entrust_state;
```

三个口径的分工：行数对账抓**丢**（少行）与**重**（多行）；金额对账抓**单位**（分/厘/元混进来的 100 倍、1000 倍跳变）；状态对账抓**归一**（UNKNOWN 占比、late_fill 占比）。第 18 章的 3.7% 差异定位就建在这三个口径之上——对账不是"一次核对"，是**三个口径每天自动跑**（第 22 章质量规则 #12~#18）。

---

## 16.8 本章产出物

1. **五道关清单**：去重（业务键 + 版本单调）/ 乱序修正（ts_evt 裁决 + 死信留痕）/ 状态归一（四态状态机 + 冲突规则）/ 码值映射（VIEW 主干 + UDF 兜底）/ 单位统一（DECIMAL(18,4) 元 + 列名带单位）。
2. **状态机图**：`fig:rt-dwd-state-machine`（两套码值 + 乱序归一规则）。
3. **`code2/jobs/poc-16-dwd-deal.sql`**：实时成交明细表 DDL + Flink SQL + 对账 SQL。
4. **三条纪律**：主键选错 = 语义选错；迟到事件不覆盖主状态只进旁路；双时间列（ts_evt + ts_proc）必带。

---

## 16.9 小结

- **实时 DWD 是"账本的实时副本 + 状态机"**：离线看终态，实时看进行中，到达顺序不可信。
- **去重分三类**：真重复（ROW_NUMBER）、伪新事件（版本比较丢弃，审计刷写占 23%）、真新事件（进状态机）。无主键表的切分索引要登记。
- **乱序修正只有一条路**：按 `ts_evt` 裁决，前进才写、后退进旁路；窗口关了的迟到数据不能覆盖主状态。
- **状态归一 = 主干 + 叠加 + 冲突**：entrust 码值定主干，deal 回报推进度，"先撤后成"以事件时间晚者为准并打 `late_fill` 标记——它是第 18 章撤单回补对账的数据基础。
- **单位统一一次到位**：分/厘/元归一到 `DECIMAL(18,4)` 元，换算只出现在 VIEW 里，列名带 `_yuan`。
- **主键模型的钱花在写时**：写放大 18% + compaction 调节，换"读时永远最新"；主键选错等于语义选错。
- **对账三口径**：行数抓丢重、金额抓单位、状态抓归一——第 18 章的 3.7% 就建在这三个口径上。

下一章上移一层：实时 DWS 的 1m / 5m / 1d 三粒度怎么并存、怎么互相验证，以及"1m 之和 = 5m = 1d"这条恒等式怎么守住。

---