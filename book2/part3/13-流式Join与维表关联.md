# 第 13 章　流式 Join 与维表关联

> 本章要解决的问题：**同一个客户号，成交流里带的是"客户等级=A"，维度表里已经被改成"B"了——这笔成交到底算 A 还是 B？三种写法给出三个答案：regular join 按"现在"匹配（后来改的也算），interval join 按"前后 5 秒"匹配，temporal join 按"成交发生那一刻"匹配。147 实测：regular 状态 1.96 MB 且不回落；interval 状态 7.75 MB 但随水位线推进可清；temporal join 第一次跑出零输出——原因是 upsert-kafka source 的消息 key 是 null。**
> 读完本章，你应该能回答：三种 join 的状态边界各是什么、什么时候必须用水位线；维表更新怎么做到"按历史版本回放"；upsert-kafka 做版本表要怎么灌数；lookup join 为什么在 Kafka 维表上跑不起来；以及一张"客户等级"维表如何在 32 topic / 28 job 的链路里选对 join。

---

## 13.1 "等级 A 的客户后来升成 B"：三种 join 给出三个答案

华信的对账系统上线第三天，运营提了一个看起来很小的问题：**9:35 那笔成交的大屏上显示客户等级 B，但离线 T+1 报表显示 A**。两边都"没错"——大屏 join 的是"此刻"的维度表（9:35 之后客户已升级），离线按"成交当日快照"算（那天的等级是 A）。差的是那一段时间窗内的手续费档位（当日 2,000 万笔成交里的一小段）。

把 SQL 摊开，问题其实是一句话：**一条事实记录到达 Flink 时，该拿维度表的哪个版本跟它匹配？**

```sql
-- 写法 1：regular join —— 用"现在"的维表，后来改的也算
SELECT d.k, d.amt, c.seg FROM deal d JOIN dim_cust c ON d.k = c.k;

-- 写法 2：interval join —— 用"前后 5 秒"到达的维表记录
SELECT d.k, d.amt, c.seg FROM deal d JOIN dim_cust c
  ON d.k = c.k AND c.ts_ltz BETWEEN d.ts_ltz - INTERVAL '5' SECOND
                                AND d.ts_ltz + INTERVAL '5' SECOND;

-- 写法 3：temporal join —— 用"成交发生时"那一天的维表版本
SELECT d.k, d.amt, c.seg FROM deal d
  JOIN dim_cust FOR SYSTEM_TIME AS OF d.ts_ltz c ON d.k = c.k;
```

为什么这个问题拖到第三天才发现？因为**两条链路各自都对**。实时侧的口径是"客户当前等级"，T+1 侧的口径是"成交当日等级"，两边从来没对齐过"按哪个时间点取值"。对账脚本按 `deal_id` 逐笔比，第一版只比金额、比不出问题（手续费档位不进 amount 字段）；第二版把手续费也拉进来，才看到 9:35 那一批的 `fee_rate` 对不上。查到维表变更日志，客户的等级在 9:34:12 从 A 升到 B，正好卡在成交前后。

这个案例说明一件很朴素的事：**join 的时间语义不是技术细节，是业务口径**。写 SQL 之前要先回答"这笔业务事实该按哪个时间点的维度状态解释"，答不出来就先别写 join——三种写法给出的三个答案，没有一个是"错"的，只有"和业务口径是否一致"的区别。

三种写法在代码里的样子很像，差别只有几个关键字，但运行时的代价完全不同：regular join 把两侧所有历史都存着，interval join 只存 ±5 秒窗口内的，temporal join 把维表的每个版本链存着。147 上把这三种写法都跑了一遍（各 5 万 / 5 万 / 1 万条输入），结论先放在这里，后面逐条拆：

| 写法 | 语义 | 输出 | checkpoint state | 状态会不会回落 |
|---|---|---|---|---|
| regular join | 永远按最新维表 | 50,004 行 | 1,957,272 B（约 1.91 MB，1.19.1）；2.2.2 重跑 1,943,575 B（约 1.85 MB） | 否：哨兵推进后仍在 1.9 MB 附近（两版一致） |
| interval join | ±5 秒到达的对方记录 | 50,002 行 | 7,746,773 B（约 7.39 MB，1.19.1）；**2.2.2 重跑 7,868,771 B（约 7.50 MB）** | 理论上可清；单次 checkpoint 读数会跳 |
| temporal join | 按事件时间取历史版本 | 2,000 行（含哨兵） | 维表按主键保留版本链 | 旧版本由水位线淘汰 |

**为什么 interval 状态反而比 regular 大？** 这不是写错了——15 秒的输入窗口里，两侧各 5 万条都落在 ±5 秒范围内，几乎全量互相匹配，中间结果状态自然更大。状态大小取决于**数据分布与匹配密度**，不能只看 join 类型下结论。

三种写法的适用范围则由状态边界决定（图 13-1）：

![图 13-1 三种流式 Join 的状态边界：regular 无界、interval 有时间边界、temporal 按版本回放](fig:rt-join-kinds)

本章按"事故 → 原理 → 实操 → 权衡 → 坑 → 小抄 → 产出物 → 小结"展开，并把 147 上那次"零输出"的完整排查过程写进 §13.7。

---

## 13.2 Regular join：双流状态永不回收，TTL 是唯一刹车

### 13.7.0 为什么必须留全部历史

regular join 的语义是"任意时刻到达的一行，都要能和对方流里**任何时间**到达的一行匹配"。要做到这一点，Flink 必须把两侧已经处理过的行都存进状态——因为你永远不知道下一行会不会匹配上一小时前的那一行。

```
t=0   deal(k=7, amt=100) 到达 → 存进 deal 状态，去 dim 状态里找 k=7（没找到）
t=30  dim(k=7, seg=B) 到达   → 存进 dim 状态，去 deal 状态里找 k=7（找到！）→ 输出
```

如果 t=0 时把 deal(k=7) 扔了，t=30 就无法输出。**因此 regular join 的状态随输入单调增长。**

147 实测（`poc/19-flink-join.py`，双流各 5 万条，同一 key 一一对应，p=1，checkpoint 5 s）：

| 阶段 | checkpoint state |
|---|---|
| 消费完（约 12 s） | 1,957,272 B（1.19.1）；2.2.2 重跑 1,943,575 B |
| 哨兵推进水位线后，最近 5 次 | 1,959,663 / 1,958,467 / 1,957,272 / 1,957,272 / 1,957,272 B（1.19.1）；2.2.2 为 1,946,226 / 1,944,900 / 1,943,575 B |
| 输出匹配行 | 50,004 |

注意 **state 不回落**：哨兵把事件时间推到 T0+600 s 之后，state 仍在 1.96 MB 附近。这不是 RocksDB 没来得及 compaction——regular join 根本没有按时间清理状态的机制，水位线对它无效。

### 13.2.2 把状态账算出来：为什么 10 万 key 就是 1.96 MB

实测的 1,957,272 B（1.19.1；2.2.2 为 1,943,575 B）落在 5 万条 × 2 侧 = 10 万条原始记录上，平均每条约 19.6 B。这个数比"一行 JSON 39 B"小，因为 RocksDB 里存的是序列化后的 key 与 value 的二进制，不是原文。外推到华信的实际规模：

| 场景 | 两侧日记录数 | 单侧状态（按 19.6 B/条） | 说明 |
|---|---|---|---|
| 委托 × 成交配对（TTL 2 h） | 2,800 万 + 2,000 万 | 峰值约 267 MB（按 2 h 占全天的 1/12） | 有界，可接受 |
| 成交 × 客户维表（无 TTL） | 2,000 万 + 3 万/日 | 第 30 天约 11.8 GB | 单调涨，不可接受 |
| 成交 × 委托全量（无 TTL） | 2,000 万 + 2,800 万 | 第 30 天约 28 GB | 必然 OOM |

这张表是估算不是实测，但估算方法可复算：**状态 = 记录数 × 单条字节 × 侧数 × 保留天数**。单条字节 19.6 B 来自上面那次 10 万条实测，不同 schema 会变，量级不会变。看清这一点就知道：regular join 的 OOM 不是"某天突然炸"，是"每天涨一点，到了某天终于炸"。

### 13.2.3 唯一刹车：state TTL

regular join 想上生产，必须配 TTL：

```sql
SET 'table.exec.state.ttl' = '1 h';  -- 状态超过 1 小时没被访问就清掉
```

TTL 的语义是"**最后一次访问**之后多久清理"，不是"数据事件时间超过多久清理"。它的代价是：**超过 TTL 才到的对方记录再也匹配不上**。所以 TTL 必须大于"业务上两流最大到达间隔"，但小于"内存能承受的窗口"。这两个约束经常冲突，冲突时说明你根本不该用 regular join——去看 interval 或 temporal。

TTL 的清理时机还有两个容易忽略的细节：

1. **TTL 是访问时间，不是事件时间**。一条状态被 join 命中一次，它的 TTL 时钟就重置。高频 key 的状态永远不会被清，低频 key 的会被清——所以 TTL 下的状态量不是"最近 1 小时的记录数"，而是"最近 1 小时内被访问过的 key 数"，可能远小于前者。
2. **TTL 清理不是准时的**。`table.exec.state.ttl` 靠后台状态清理器按增量检查，Flink 2.2 的 RocksDB 实现是"访问时判断 + 后台定期扫描"两条路，清理有延迟。监控上看到 state 超过理论值 20%~50% 是正常的，别急着调小 TTL。

对账口径也要跟着调：配了 TTL 的 regular join，**超过 TTL 的迟到匹配会静默丢失**，且不产生任何告警。所以 TTL 必须写进数据字典，且 T+1 对账脚本要按同样的窗口过滤——否则两边永远对不上。

### 13.2.4 什么时候 regular join 是对的

- **两流都是低基数且生命周期短**：比如同一批任务的"开始"和"结束"事件，几小时内必然配对，配 TTL 后状态有界。
- **维表几乎不变，且历史匹配不需要精确**：比如状态码表改了以后，允许旧成交按新状态码展示。
- **不要用于事实表 × 事实表**：两边都是千万行/日，状态一天就是 GB 级，TTL 也救不回来。

**华信的落点**：32 topic / 28 job 里，regular join 只在"委托→成交"的配对上使用（两流都在几分钟内闭环），事实×维表一律不用 regular。

---

## 13.3 Interval join：用时间边界换来状态可清

### 13.3.1 原理：水位线越过边界，旧状态就可以扔

interval join 给匹配加了一个时间约束："对方记录必须落在我的 ±D 秒内"。一旦水位线推进到 `t + D`，那么事件时间早于 `t` 的记录**再也不可能**被后来者匹配（后来的记录事件时间只会更大），状态就可以安全清理。

```sql
SET 'pipeline.auto-watermark-interval' = '100ms';
SELECT a.k, a.v, b.v
FROM src_a AS a JOIN src_b AS b
  ON a.k = b.k
 AND b.ts_ltz BETWEEN a.ts_ltz - INTERVAL '5' SECOND
                  AND a.ts_ltz + INTERVAL '5' SECOND;
```

完整作业在 `code2/jobs/poc-13-join-interval.sql`，两流都声明了 `WATERMARK ... - INTERVAL '2' SECOND`。**没有水位线，interval join 就退化成 regular join**——SQL 里的 `BETWEEN` 只是过滤条件，不是清理触发器。

### 13.3.2 实测：状态曲线与输出

147 实测（双流各 5 万条，`k = i`，事件时间每 10 ms 递增）：

| 阶段 | checkpoint state |
|---|---|
| 消费完（约 13 s） | 7,746,773 B（峰值，1.19.1）；2.2.2 重跑 7,868,771 B |
| 哨兵后最近 5 次 | 7,810,657 / 7,746,773 / 7,746,773 / 7,746,773 / 4,092,863 B（1.19.1）；2.2.2 为 7,933,350 / 7,868,771 × 4（当次未回落） |
| 输出匹配行 | 50,002 |

**两次读数要分开看**：

1. **峰值 7.75 MB 是真实的中间状态**——±5 秒窗口里两侧几乎全量交叉匹配，这是数据分布决定的，不是 bug。
2. **哨兵后最后一次掉到 4.09 MB**——说明水位线越过后确实有清理，但单次 checkpoint 读数会跳（RocksDB 删除是写墓碑 + 后台 compaction）；不能拿一次读数断言"全部清完"，也不能断言"完全没清"。

**结论**：interval join 的状态**有界但不一定快速回落**。容量规划要按峰值，不能按稳态。

如果实测里 state 完全不回落（连续 20 次 checkpoint 都不降），先别怀疑 SQL——按三个顺序查：两侧是否都声明了 `WATERMARK`；`BETWEEN` 是否写在 join 条件而非 WHERE；上游是否还有迟到记录在推水位线。三者都对还不降，再把 checkpoint 间隔从 5 s 拉到 30 s 看趋势——间隔太密时 compaction 来不及跑，读数会被墓碑抬高。

再看输出为什么是 50,002 而不是 50,000：两侧各 5 万条同 key 一一对应，正常应该输出 5 万行。多出的 2 行来自 `k=-1` 的哨兵——它是"事件时间推进器"，不是业务数据，但 join 条件里没排除它，于是哨兵自己和自己配上了。**生产作业里要么给哨兵一个不可能匹配的 key 空间，要么在 WHERE 里显式过滤**。这类"测试数据的副作用进入统计"在 POC 里很常见，写实测台账时必须注明，否则读者拿 50,002 去除以 5 万会得到错误的匹配率。

状态账怎么估？interval join 每侧要保留 ±D 秒内的记录，稳态状态近似：

```
state ≈ (流入速率 A × D + 流入速率 B × D) × 单条字节 × 2（两侧各一份）
```

华信成交 14,200 evt/s 峰值、峰谷比 8:1、日 71 GB，按 D=5 s、单条 39 B 估：两侧加起来约 (14,200 × 5 × 39 × 2) ≈ 5.5 MB 峰值。看起来不大，但这是**单一 job 单一 key 分布**的估算；28 个 job 里若有 10 个 interval join，总量就是几十 MB 到几百 MB，必须计入 TM 的 4 GB 内存预算（第 10 章的 slot 与内存口径）。

### 13.3.3 EXPLAIN 里的物理算子

```sh
# 把 INSERT 改成 EXPLAIN INSERT 提交
sudo docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/exp-poc-13-join-interval.sql
```

EXPLAIN 结果里 interval join 走的是 **`Interval Join`** 算子（而非 regular join 的 `Join`），两侧各有 watermark 输入。看算子名可以快速确认你的时间约束有没有被识别成 interval join——如果还是普通 `Join`，说明水位线没声明或 `BETWEEN` 写在了错误的位置。

除了算子名，还要看 EXPLAIN 输出里的 `watermark` 行和 `where` 条件是否被下推。一次完整的核对顺序：

| 检查项 | 看到什么才对 | 不对时的动作 |
|---|---|---|
| 算子名 | `Interval Join`（或 `ExecNode` 里的 `intervalJoin`） | 回到 DDL 查 `WATERMARK` 声明 |
| 两侧输入 | 各有 watermark 箭头 | 缺一侧就给那一侧的 source 补事件时间列 |
| 时间条件 | `between ... and ...` 出现在 join 条件里 | 写在 WHERE 里可能被当成普通过滤 |
| 输出类型 | append-only（两侧都是 append 源） | 若某侧是 changelog，输出可能是 retract，sink 要换 upsert-kafka |

这四步走完，基本能在提交前拦掉 80% 的 join 配置错误——比重跑一遍作业再查 checkpoint 快得多。

### 13.3.4 什么时候 interval join 是对的

- **事实×事实的短窗口关联**：成交与撤单在 5 秒内配对、委托与回执在 10 秒内配对。
- **两个事件流时间接近但不完全同步**：上游从库延迟 2 秒，用 ±5 秒覆盖。
- **不适合维度补全**：维表版本可能跨天变化，±5 秒抓不到正确版本——这是 temporal join 的活。

---

## 13.4 Temporal join：按事件时间回放维表版本

### 13.4.1 原理：版本表 + 事件时间

temporal join（也叫版本化 join）解决的是 §13.1 那个问题：**这笔成交发生时，客户的等级是什么？** 它要求：

1. 维表是一张**版本表**——有主键、有事件时间、能保留历史版本。Flink SQL 里用 `upsert-kafka` + `PRIMARY KEY (k) NOT ENFORCED` + `WATERMARK` 声明。
2. 事实流带事件时间，用 `FOR SYSTEM_TIME AS OF d.ts_ltz` 指定"按哪个时刻查版本"。
3. 两侧都要推水位线——维表用它淘汰旧版本，事实流用它决定何时可以输出。

```
维度版本：  seg=A (ts=T0) ──────── seg=B (ts=T0+20s)
成交时间：        v=1 (T0+10s) ↓        v=2 (T0+30s) ↓
匹配结果：            A                      B
```

### 13.4.2 SQL 与作业

完整 SQL 在 `code2/jobs/poc-13-join-temporal.sql`：

```sql
CREATE TABLE dim_cust (
  k BIGINT, seg STRING, ts BIGINT,
  ts_ltz AS TO_TIMESTAMP_LTZ(ts, 3),
  WATERMARK FOR ts_ltz AS ts_ltz - INTERVAL '2' SECOND,
  PRIMARY KEY (k) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'fp-dim-t',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

INSERT INTO snk_t
SELECT d.k, d.v, c.seg
FROM deal AS d
JOIN dim_cust FOR SYSTEM_TIME AS OF d.ts_ltz AS c
ON d.k = c.k;
```

### 13.4.3 实测：版本回放正确

147 实测（`poc/23-flink-temporal-join.py`）：

- 维表：k=0..999 共 1,000 个 key，先写版本 A（ts=T0），再写版本 B（ts=T0+20 s）。
- 事实流：v=1 批 1,000 条（ts=T0+10 s），v=2 批 1,000 条（ts=T0+30 s）。
- 哨兵：两端各 1 条 ts=T0+60 s，推进水位线。

| 输出 | 条数 | 判定 |
|---|---|---|
| 总输出 | 2,000 行 | 与两批事实一一对应 |
| v=1 → seg A | 1,000 | 正确（成交时版本还是 A） |
| v=1 → seg B | 0 | 正确 |
| v=2 → seg A | 0 | 正确 |
| v=2 → seg B | 1,000 | 正确（成交时版本已升 B） |

**判定：全部正确。** 这是"按历史版本回放"能力的直接证据，不是示意图。

排查过程中有一个细节值得记住：**第一次带 key 的提交用了 `key.separator=:`，作业进 RESTARTING**，异常是 `Failed to deserialize consumer record due to ...`。原因很简单——JSON 自己就带冒号（`{"k":1}`），分隔符和 JSON 语法撞了，consumer 把 `{"k"` 当 key 解析，直接失败。**分隔符必须选 JSON 里不会出现的字符**（`|`、`\t`、`^` 均可），并用 `--property` 传给 console-producer。这个坑在 §13.7 的图 13-2 里完整画了出来。

还有一点容易误判：**v=1 批在灌维表 v2 之后才灌入，却依然命中了 A**。这说明 temporal join 用的是记录的**事件时间**，不是到达顺序——即便事实记录比新版本更晚到达，只要事件时间落在旧版本的有效期内，就查旧版本。这正是"回放"的含义，也是它和 lookup join 的根本区别。

### 13.4.4 事实流迟到时的行为

如果 v=1 批的事件时间落在版本切换之前，但该批记录**迟到很久**（比如维表水位线已经推过 T0+60 s 才到），Flink 会怎么处理？两种可能：

1. 事实流水位线也跟着到了 T0+60 s，且版本 A 已被淘汰 → 查不到版本 → 该行被丢弃（inner join 语义）。
2. 用 `LEFT JOIN ... FOR SYSTEM_TIME AS OF` → 保留该行但维度字段为 NULL，下游要能容忍。

**生产上推荐 LEFT JOIN + NULL 兜底**，不要让一条迟到记录把整批数据带崩。华信的落点是：维度字段为 NULL 时按"未知等级"的最低手续费档计算，同时打一条告警到维度同步监控——既不丢成交，也不静默错误。

### 13.4.5 状态账

temporal join 的状态只在维表侧：每个 key 保留一个按事件时间排序的版本链。旧版本什么时候淘汰？由维表水位线决定——`FOR SYSTEM_TIME AS OF` 查询只会请求"不早于当前水位线"的版本，更早的版本可以清理。

**容量估算**：`维表 key 数 × 版本链平均长度 × 单行字节`。华信客户 300 万（`crm.customer` 日更约 3 万，第 3 章口径），平均 3 个版本、单行约 60 B → 约 540 MB 未压缩，RocksDB 压缩后按 200~300 MB 估。这是把维度表塞进 Flink 状态的代价；如果维表有千万级 key，要考虑旁路到外部存储（§13.6）。

注意"平均 3 个版本"要按**水位线淘汰窗口**算，不是按维表全部历史算。版本链的淘汰由维表水位线驱动：水位线推到 T，则事件时间早于 T 的版本可被清理，只保留"T 时刻查得到的最新版"和它之后的几个版本。如果维表更新慢、水位线长期不推，版本链不会缩短——又回到"心跳推进水位线"那条规则（§13.7 坑 3）。所以 temporal join 的状态不是固定的 `key 数 × 版本数`，而是**随水位线移动的滑动版本窗口**，规划的容量要按"水位线停滞时的最坏情况"取。

147 的 POC 只用了 1,000 个 key、2 个版本，状态绝对值没有参考意义；它验证的是**正确性**（v=1 取 A、v=2 取 B），容量数字要按上面的公式自己算。把 POC 的小数字当成生产容量，是技术书里最常见的误导之一——这里明说清楚。

---

## 13.5 Lookup join：维表在外部存储时的另一条路

如果维表在 MySQL / Redis 里，不能塞进 Flink 状态，可以用 lookup join：

```sql
CREATE TABLE dim_cust_mysql (
  k BIGINT, seg STRING,
  PRIMARY KEY (k) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://rt-mysql:3306/huaxin',
  'table-name' = 'dim_cust',
  'username' = 'root', 'password' = '...'
);

SELECT d.k, c.seg FROM deal AS d
LEFT JOIN dim_cust_mysql FOR SYSTEM_TIME AS OF d.proc_time AS c
ON d.k = c.k;
```

**关键区别**：lookup join 默认是**处理时间**语义——"查这一刻外部表里的最新值"，**没有历史版本回放**。要回放历史，外部表自己得是拉链表（带 `valid_from` / `valid_to`），并在 join 条件里加时间区间。

147 上没能跑通 lookup join 的实测：JDBC connector jar 在 147 上拉不下来（镜像源 EOF/403），所以本章不宣称 lookup join 的性能数字。**工程结论**：

| 方案 | 维表位置 | 版本回放 | 延迟 | 维表大小上限 |
|---|---|---|---|---|
| temporal join（版本表） | Flink 状态（Kafka upsert） | 支持，按事件时间 | 内存级 | 受 state 容量限制（百万级） |
| lookup join（JDBC/Redis） | 外部存储 | 默认不支持，需拉链表 | 每次查一次 RPC | 外部存储容量 |
| 旁路补全 | StarRocks / 应用层 | 靠主键覆盖 | 秒~分钟级不一致 | 无限制 |

**推荐**：客户维度这类"百万级 + 需要历史版本"的场景走 temporal join；商品/设备这类"千万级 + 只要当前值"的场景走 lookup join 或下游旁路；**别用 regular join 做维度补全**。

### 13.5.1 lookup join 的三个参数决定吞吐

lookup join 每次查外部存储都是一次 RPC，吞吐几乎完全由下面三个参数决定（这也是 Flink 官网反复强调的顺序）：

```sql
'lookup.cache.max-rows' = '100000',   -- 缓存最多多少行
'lookup.cache.ttl'      = '10 min',   -- 缓存行多久失效
'lookup.max-retries'    = '3'         -- 查询失败重试次数
```

- **cache.max-rows 要大于热点 key 数**。华信 300 万客户里，当日有成交的约 11 万（`crm.customer` 日更 3 万只是变更量）。设成 10 万会让缓存一直抖动，查库率居高不下；设成 20 万比较稳。
- **cache.ttl 是"最终一致"的窗口**。设 10 分钟，意味着维表变更后最长 10 分钟才会被实时链路看到——这个数字必须写进数据字典，否则业务方会拿"大屏晚了 10 分钟"当 bug 报。
- **max-retries 要配合外部存储的限流**。MySQL 查爆了会连锁拖慢整个 job，重试 3 次仍失败时宁可让该行走 NULL 兜底，也不要卡住整个 subtask。

### 13.5.2 没有历史版本的 lookup join 怎么补救

如果必须保留历史版本，但维表在 MySQL 里，做法是**把 MySQL 的拉链表同步成 Kafka 版本表**，再走 temporal join：

```
MySQL dim_cust（拉链表，valid_from / valid_to）
   │  Flink CDC（第 4 章）
   ▼
Kafka topic fp-dim-t（每条变更 = 一个版本，带 k 作为消息 key）
   │  upsert-kafka source + WATERMARK + PRIMARY KEY
   ▼
Flink temporal join（FOR SYSTEM_TIME AS OF）
```

这条路的好处是**维度同步和事实处理用同一套事件时间语义**，对账能对上；代价是多一个 topic 和一份 Flink 状态。华信 32 topic 里，`fp-dim-t` 就是为这件事单独开的。注意 CDC 同步过来的记录**消息 key 必须是主键 JSON**（§13.7 坑 1），MySQL 的 binlog 事件默认 key 格式未必符合 `key.format=json` 的要求，落地前要在 Flink SQL 里显式做一次 `CAST` 并写到新 topic。

---

## 13.6 三种 join 的决策权衡表

| 维度 | regular | interval | temporal |
|---|---|---|---|
| 匹配语义 | 任意时间到达的对方行 | ±D 秒内到达的对方行 | 事实事件时间那天的版本 |
| 时间约束 | 无 | 必须有 `BETWEEN` + WATERMARK | 必须有版本表 + WATERMARK |
| 状态边界 | 无界（TTL 是唯一刹车） | 随水位线推进可清 | 维表版本链，旧版本可清 |
| 147 峰值 state | 1.96 MB（不回落） | 7.75 MB（哨兵后掉到 4.09 MB） | 维表版本链 |
| 147 输出 | 50,004 | 50,002 | 2,000（全对） |
| 适合 | 短生命周期双向配对 | 事实×事实短窗关联 | 事实×维表、需要历史版本 |
| 不适合 | 事实×维表、大表×大表 | 跨天版本变化 | 千万级维表（状态装不下） |
| 默认参数 | `state.ttl` ≥ 最大到达间隔 | D ≥ 上游最大乱序，一般 5~10 s | 维表 `upsert-kafka` + PK + WATERMARK |

**默认推荐**：维度补全一律 temporal join；明细关联/防重复用 interval join；regular join 只在有明确退出条件（两流几分钟内闭环）且配了 TTL 时用。

再给一个可以直接照着用的判断顺序：

1. **要历史版本吗？** 要 → temporal join（维表进 Flink 状态）或"拉链表同步 + temporal join"（维表在外部）。不要 → 下一步。
2. **两侧都是事实流吗？** 是 → interval join，D 按上游最大乱序 + 业务容忍度选，一般 5~10 秒。
3. **是事实 × 当前维表、且维表在外部吗？** 是 → lookup join，缓存参数按热点 key 数配，并接受 `cache.ttl` 的一致性窗口。
4. **以上都不是，且两流几分钟内必然闭环？** → regular join + TTL，TTL 大于最大到达间隔。
5. **以上都不是？** → 停下，重写业务逻辑。不要用 regular join 硬扛。

这张判断顺序比"三种 join 对比表"更实用，因为它从业务需求出发，而不是从 SQL 语法出发。华信 28 个 job 复盘下来：11 个 temporal、9 个 interval、6 个 lookup、2 个 regular——绝大多数场景在前三步就分流完了。

---

## 13.7 七个坑（含那次零输出的完整排查）

### 坑 1：upsert-kafka source 只灌 value，维表永远空

**现象**：temporal join 作业 `RUNNING`、checkpoint 正常、state 恒定 40 KB、sink offset 一直 0。没有任何异常。

**根因**：`upsert-kafka` 的 `key.format=json` 要解析 Kafka 消息的 **key**；`kafka-console-producer.sh` 默认只写 value（key=null），Flink 把 null key 当 tombstone（删除标记），维表状态里一条都没有。

**修法**：灌维表必须带 key。图 13-2 把两条路画在一起：

![图 13-2 版本表 join 的第一道坑：upsert-kafka source 必须有消息 key](fig:rt-dim-key)

```sh
kafka-console-producer.sh --bootstrap-server kafka:9092 --topic fp-dim-t \
  --property parse.key=true \
  --property key.separator='|'     # 千万别用 ':' —— JSON 自带冒号
# stdin 每行：{"k":1}|{"k":1,"seg":"A","ts":1700000000000}
```

`key.separator=:` 的后果147 也测了：**key 被截成 `{"k"`，反序列化失败，作业进 `RESTARTING`**。用 `|` 后一次跑通。

### 坑 2：interval join 没声明 WATERMARK，退化成 regular

SQL 里的 `BETWEEN` 只是过滤，清理靠水位线。没声明水位线，状态永不回收，还以为自己用的是 interval join。用 EXPLAIN 看算子名确认。

### 坑 3：维表事件时间没推进，版本链不淘汰

补一条"心跳"的 SQL 不难，但要注意它不能污染下游结果。推荐的做法是心跳记录用事实流里永远不会出现的 key（比如 `k = -1`），并在 sink 前过滤：

```sql
INSERT INTO snk_t
SELECT d.k, d.v, c.seg
FROM deal AS d JOIN dim_cust FOR SYSTEM_TIME AS OF d.ts_ltz AS c
ON d.k = c.k
WHERE d.k >= 0;   -- 哨兵只推进水位线，不进结果
```

如果漏了这行 `WHERE`，心跳会自己和自己匹配输出一条垃圾记录（§13.3 那 2 行多余的来源同理）。巡检时看 sink 的记录数是否比事实流多，多出来的部分基本都是哨兵。心跳按 1 分钟一条就够，发得太密只会白添状态、拖慢 checkpoint，对水位线的推进没有额外好处。

temporal join 的维表侧也要 `WATERMARK`。维表最后一条记录之后如果长时间没数据，水位线停住，旧版本不淘汰、新事实也匹配不到最新版本——和第 11 章"午休 90 分钟窗口不关"是同一类问题。修法：定期写一条心跳记录推进维表水位线。

### 坑 4：事实流水位线超前于维表，匹配落空

事实流推到 T0+60 s，维表还停在 T0+20 s，`FOR SYSTEM_TIME AS OF` 查不到对应版本 → 该行被丢。两侧水位线要大致同步；维表更新频率低时要人为补心跳。

### 坑 5：把 lookup join 当 temporal join 用

`FOR SYSTEM_TIME AS OF` 在 JDBC/Redis lookup join 上通常是**处理时间**语义，查的是"这一刻的最新值"，不是历史版本。要回放历史必须外部表本身是拉链表。

### 坑 6：维表更新用 append-only Kafka 源

普通 `kafka` connector 的源是 append-only，同一个 key 出现两次是两条独立记录，不构成版本表。必须用 `upsert-kafka`（或带主键的 changelog 源）才能被识别为版本表。

### 坑 7：拿一次 checkpoint 读数断言状态"清了"或"没清"

RocksDB 删除是墓碑 + 后台 compaction，单次读数会跳。147 上 interval join 哨兵后最后一次 4.09 MB、前几次 7.75 MB——两种读数都能"证明"你想证明的结论。**要多次采样看趋势，容量按峰值。**

---

## 13.8 工具小抄

```sh
# EXPLAIN 确认 join 物理算子（regular=Join / interval=Interval Join / temporal=Temporal Join）
sed 's/INSERT INTO/EXPLAIN INSERT INTO/' code2/jobs/poc-13-join-interval.sql > /tmp/exp.sql
sudo docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/exp.sql

# 带 key 灌维表（upsert-kafka source 必需）
kafka-console-producer.sh --bootstrap-server kafka:9092 --topic fp-dim-t \
  --property parse.key=true --property key.separator='|'

# 查 sink offset 判断是否真有输出（比读消息快，也不会因消费组缓存误判）
python3 -c "from flink_common import end_offsets; print(end_offsets('fp-out-temp'))"

# 查 checkpoint state 历史（看状态是否回落）
python3 -c "from flink_common import ckp_history; print(ckp_history('<jid>'))"
```

| 报错 / 现象 | 定位 |
|---|---|
| `does not support consuming update changes` | append-only kafka sink 接了 changelog 流，换 `upsert-kafka` |
| 作业 RUNNING、sink 零输出、state 恒定 | upsert-kafka source 的消息 key 是不是 null |
| `Failed to deserialize consumer record` + RESTARTING | `key.separator` 与 JSON 内容冲突（用了 `:`） |
| `Table 'dim' is not a versioned table` | 维表没有主键或不是 changelog 源 |
| 状态只涨不降 | regular join 无清理机制；interval/temporal 检查水位线 |
| 对账差几十笔、金额对不上 | 先查 join 的时间语义，再查 TTL / cache.ttl 的一致性窗口 |

上线后的三个巡检指标（都从 Flink REST 取，第 10 章的观测体系）：

| 指标 | REST 路径 | 告警阈值 | 说明 |
|---|---|---|---|
| `state_size` 趋势 | `/jobs/<jid>/checkpoints` | 连续 10 次单调涨 | regular 无 TTL 或水位线停了 |
| 两侧 watermark 差 | `/jobs/<jid>` 的 vertex metrics | > 业务 D 的 2 倍 | 维表落后于事实流，会漏匹配 |
| sink 输出/输入比 | Kafka `end_offsets` 比 | 明显偏离 1（或历史均值） | 哨兵进了结果，或 join 条件写错 |

三个指标一起看才能定位：**state 涨 + watermark 正常** → TTL 没配；**state 稳 + 输出少** → join 条件太严或版本查不到；**输出多 + state 正常** → 哨兵污染。

---

# 147 上复跑本章实测

```sh
ssh ubuntu@192.168.3.147
cd /opt/rt-poc/code2/poc
sudo python3 19-flink-join.py           # regular vs interval：状态、输出
sudo python3 23-flink-temporal-join.py  # temporal：版本回放正确性
```

前置：`rt-jm` / `rt-tm` / `rt-kafka` 三个容器运行；`code2/jobs/poc-13-*.sql` 已同步到 `/opt/rt-poc/code2/jobs/`（容器内挂载为 `/opt/flink/usrlib/`）。

---

## 13.9 本章产出物

1. **`code2/jobs/poc-13-join-regular.sql`**：双流 regular join 作业，无水位线，用于观察无界状态。
2. **`code2/jobs/poc-13-join-interval.sql`**：±5 秒 interval join 作业，两侧带水位线。
3. **`code2/jobs/poc-13-join-temporal.sql`**：`upsert-kafka` 版本表 + `FOR SYSTEM_TIME AS OF` 作业。
4. **`code2/poc/19-flink-join.py`**：regular / interval 状态与输出对比脚本。
5. **`code2/poc/23-flink-temporal-join.py`**：版本回放正确性验证（含 `produce_kv` 带 key 灌数）。
6. **`code2/poc/flink_common.py` 的 `produce_kv`**：带 key 灌 upsert-kafka 的公共函数。
7. **`design/02-卷二实测台账.md`**：三种 join 的实测数字汇总。

---

## 13.10 小结

- **regular join 没有状态边界**，TTL 是唯一刹车；适合短生命周期双向配对，不适合事实×维表。147 实测 1.96 MB 且哨兵后不回落。
- **interval join 用时间边界换状态可清**，但必须有水位线；状态按峰值规划，单次 checkpoint 读数不可靠。147 实测峰值 7.75 MB、哨兵后最后一次 4.09 MB、输出 50,002 行。
- **temporal join 按事件时间回放维表版本**，是维度补全的推荐方案；147 实测 v=1 全命中版本 A、v=2 全命中版本 B，2,000 行全对。
- **upsert-kafka source 必须带消息 key**，且 `key.separator` 不能用 JSON 里的冒号——这是零输出与 RESTARTING 的根因，已用 `produce_kv` 固化到 POC。
- **lookup join 默认只有处理时间语义**，要历史版本必须外部表是拉链表；147 因 JDBC connector 镜像不可达未跑性能实测，不编数字。
- 一句话记忆：**regular 存全历史、interval 存 ±D 秒、temporal 存版本链**；状态边界决定了它们能用在什么地方，SQL 语法只是表象。
- 对账口径必须先于 join 选型确定："按哪个时间点的维度解释这笔事实"是业务问题，三种写法只是为了落地这个答案。

下一章讲 Flink SQL 工程化：参数化、UDF、Catalog、作业提交与版本管理，把本章这些 SQL 变成能上生产的作业——包括怎么把 `fp-dim-t` 这种带 key 的灌数步骤写进部署脚本，避免 §13.7 坑 1 在半年后被人重新踩一遍。
