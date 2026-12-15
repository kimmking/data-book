# 第 10 章　Flink 运行模型与状态

> 本章要解决的问题：**同一条 SQL，并行度从 1 开到 4，无状态吞吐最高涨到 3.31 倍后再加并行度只多 6%；加一个 `GROUP BY`，吞吐掉到 1/5 以下；状态随写入涨到近 10 MB，只用了 10 万个 key。这三个数字是容量预算的全部起点。**
> 读完本章，你应该能回答：一个作业该开多少并行度、卡在哪个约束上；状态存在哪、多大、checkpoint 每秒吃掉多少时间；精确一次到底靠什么机制做到；反压了先看哪三个指标。

---

## 10.1 一次"并行度开 12"的压测

华信证券实时项目压测周，一个 `dwd` 聚合作业要按峰值 15,000 条/秒做预算。工程师写 SQL 时在文件开头加了一行：

```sql
SET 'parallelism.default' = '12';
```

理由很顺："15,000 ÷ 单并行度 2,500 = 6，留一倍余量，开 12。" 提交到压测环境后，`sql-client` 返回成功，但作业在 Flink UI 里一直停在初始化阶段，三个小时没吐出第一条数据。

开始排查时走了两条弯路。第一条是去翻 TaskManager 日志，没有任何异常——没有 OOM，没有反序列化错误，日志干净得像一场假故障。第二条是怀疑 Kafka 分区或位点，检查 `rt-kafka` 的 topic 列表、offset 都在，消费组也建出来了。直到打开 `http://localhost:8081/overview`，才看到关键的一行：

```
taskmanagers: 1, slots-total: 4, slots-available: 4, jobs-running: 0
```

**4 个 slot 的 TaskManager 装不下 12 个并行度的 Task。** 作业不是"慢"，是"没地方跑"。它既没有 RUNNING 也没有 FAILED，只是在调度队列里等 slot 释放——而这个集群上根本没有别的作业会释放 slot，于是一直等下去。

把 `parallelism.default` 改成 4 之后，作业几秒钟内就跑起来了。团队顺手在 147 上做了三组对照——同一份 5,000,000 条 JSON 输入（100,000 个 key、约 39 字节/条、4 分区），只改并行度，看吞吐和 checkpoint：

| 并行度 | 无状态直通（条/秒） | 相对 p=1 | 有状态聚合（条/秒） | 相对 p=1 | 状态算子吞吐 ÷ 直通 |
|---|---|---|---|---|---|
| 1 | 786,141 | 1.00× | 299,799 | 1.00× | 38.1% |
| 2 | 2,444,451 | 3.11× | 512,468 | 1.71× | 21.0% |
| 4 | 2,600,506 | 3.31× | 524,689 | 1.75× | 20.2% |

（口径：147 单机，Flink 2.2.2，1 个 TaskManager × 4 slot，Kafka 4.4.0 单副本 4 分区；吞吐取 sink topic 末尾 offset 在 10%→70% 区间的斜率，避开作业启动与收尾；详见 `code2/poc/16-flink-parallel.py`，原始数据见 `design/02-卷二实测台账.md`。）

三行表，三个反直觉的结论：

1. **并行度不是线性加速。** p=1→p=2 涨到 3.11 倍，p=2→p=4 只多 6.4%——4 分区输入与单机资源很快成为天花板。
2. **状态是有价格的。** 一加 `GROUP BY k`，p=1 吞吐掉到 38.1%，p=4 掉到 20.2%；并行度越高，状态算子占比反而越低——因为直通算子先撞到了 Kafka 上限。
3. **加并行度会让 checkpoint 变贵。** 有状态作业的 checkpoint 峰值耗时从 139 ms 涨到 278 ms（表在 §10.5）。

这里要说清楚：12 这个数字本身不是拍脑袋——后面 §10.3 会推，它是 14,200 ÷ 2,500 向上取整得 6，再乘 2（双写、维表 join、峰谷 8:1 的突发）得来的，第 7 章 `dws.trade.cust_1m` 的 12 分区就是为它准备的。**错不在 12，错在两件事**：压测集群只有 4 个 slot 却直接提交 12 并行度；而且如果上游 topic 只有 6 个分区，12 个 source subtask 有一半分不到分区。这节的教训是"算出来的并行度要同时对上 slot 与分区"，不是"所以并行度越小越好"。

第 4 章做过一个"反例"：CDC 全量快照用 4 并行度对 1 并行度拿到过 4.29× 的加速比（403 s → 同一个量级的近线性）。为什么同样是"加并行度"，一次近线性、一次几乎腰斩？因为前者的瓶颈是源库读、四个分片互不干扰；后者的瓶颈是同一台机器上的同一个 Kafka、同一块盘、同一个 CPU——**并行度只能解决"串行排队"，解决不了"共享资源被抢"。** 这一章就把这些边界讲清楚。

---

## 10.2 运行模型：JM、TM、slot、并行度、算子链

### 10.2.1 五个概念，一张图

![图 10-1 Flink 运行模型：JM/TM/slot、并行度与算子链](fig:rt-flink-runtime)

| 概念 | 是什么 | 147 压测环境里的值 | 常见误解 |
|---|---|---|---|
| JobManager（JM） | 管调度、做 checkpoint 协调、对外提供 REST（8081） | 1 个（容器 `rt-jm`） | "JM 也干活"——JM 不处理数据 |
| TaskManager（TM） | 真正跑算子的进程，提供内存与 CPU | 1 个（`rt-tm`，4 GB 进程内存） | "TM 越少越省"——TM 不够，slot 就不够 |
| slot | TM 内存的切分单位，一个 slot 装一个"任务链" | 4 个（`taskmanager.numberOfTaskSlots: 4`） | "slot = CPU 核"——它是内存隔离单位，不绑核 |
| 并行度（parallelism） | 每个算子实例的个数 | `parallelism.default` 改写为 1 / 2 / 4 | "并行度 = 线程数"——好多个算子共享 1 个 slot |
| 算子链（chain） | 数据 forward 且不 shuffle 的算子合成一个 task | 直通作业整条链就是 1 个 task | "每个算子各占一个 slot"——会链起来 |

把这五个概念讲成一句话：**一条 SQL 是一个作业；作业被拆成算子；算子在"可 chain"的地方合成 task；每个 task 的一个实例占一个 slot；一个算子在所有 slot 上的实例个数就是并行度。**

### 10.2.2 一条 SQL 被编译成什么

147 上提交 `poc-10-pipeline.sql`（Kafka source → Kafka sink，没有聚合）后，看 REST `/jobs/<jid>` 返回的顶点列表，只有**一个**顶点：

```
Source: src[1] -> snk[2]: Writer -> snk[2]: Committer
```

名字里的 `[1]`、`[2]` 是算子编号。这个顶点其实是三段串成的：source 读 Kafka、sink 的 Writer 序列化写 Kafka、sink 的 Committer 等 checkpoint 提交（为两阶段提交准备）。因为中间没有 keyBy、没有 shuffle，三段被合成一个 task。

再看有状态聚合作业 `poc-10-agg.sql`（`GROUP BY k`），数据要按 key 做 shuffle：整条流水线被拆成多个顶点，并行度 p=2 时是 source 链 + 聚合算子 + sink 链各 2 个实例。**只有发生 shuffle（keyBy / rebalance / 广播）或者算子明确不允许 chain 时，算子之间才必须切开。**

这里还有一次实测踩到的坑：**直通作业在 REST 里的 `read-records` / `write-records` 永远是 0**。我们一开始想用这两个字段判断"消费到第几条了"，轮询了十几秒全是 0，`read-records-complete` 还标着 `False`。原因说起来也简单：这两个字段是**顶点的输入/输出指标**，链首是 source 的输入（Kafka source 没有上游算子），链尾是 Committer 的输出（没有下游算子），所以两头都是 0。改成看 sink topic 的末尾 offset 才测对（§10.9 坑 2）。这个坑说明一件事：**chain 之后，"算子级指标"和"顶点级指标"不是一回事，排障时要看对层级。**

### 10.2.3 slot 怎么分、并行度被谁约束

同一条流水线的各个算子可以塞进同一个 slot（slot sharing，默认开启），所以"并行度 4 的直通作业占 4 个 slot，而不是 4×3=12 个"。但不同作业之间不共享 slot：一个并行度 12 的作业一旦提交，就要找 12 个空闲 slot；只有 4 个的集群会让它一直排队。

并行度同时受三处约束，取最小：

1. **slot 总数。** 并行度 × 并发作业数 ≤ 集群 slot 总数（第 21 章算 3 台 TM 的账）。
2. **上游 Kafka 分区数。** 一个分区只能被一个 source 子任务读。topic 4 分区、作业开 8 并行度，另外 4 个子任务永远分不到分区。
3. **下游 sink 的并发能力。** StarRocks 单 BE 的导入并发、Kafka 写分区数，都会成为上限。

147 上的对应证据在表 10.1 的第二列：p=2 → p=4，无状态吞吐只从 2,444,451 涨到 2,600,506（+6.4%），因为输入只有 4 个分区、单机 CPU 与 broker 都在抢。**并行度超过分区数之后，多出来的并行度基本在空转。**

把 slot 和内存连起来算一笔账。147 的 TM 是 4 GB 进程内存、4 个 slot，平均每个 slot 约 1 GB；一个 slot 里如果装了一条 source→聚合→sink 的链，它的 RocksDB 缓存、网络 buffer、JVM 开销都从这 1 GB 里分。**槽位不是"免费的线程"，是内存的分区。** 这也是为什么生产上"slot 数"要按内存配（每 TM 内存 ÷ 每 slot 预算），而不是按核数配。

### 10.2.4 一次提交的完整路径

在 147 上，一条 SQL 从敲命令到 RUNNING 要经过这么几步（也是排障时要一段段看的）：

1. `sql-client.sh -f data.sql` 启动一个嵌入式的 SQL 客户端进程，逐条 `SET` 改当前会话配置，逐条 DDL 在内存里建表定义。
2. 遇到 `INSERT INTO`，先把"source → 转换 → sink"编译成一个 JobGraph，再把它连同配置（并行度、checkpoint、状态后端）提交给 JobManager。
3. JM 把每个 task 放进调度队列，等有空闲 slot 后派给某个 TaskManager，由它启动线程跑算子。
4. `SET 'table.dml-sync' = 'false'` 让 `sql-client` 提交完（返回 `Job ID` 一类回执）就不等作业结束、直接退出；否则它会一直挂在前台等作业完成——跑流作业的话就是永远不退出。

在这条链路上有三个实用结论。**第一，一个 SQL 文件里写三个 `INSERT INTO` 会编译出三个作业**，不是一个 DAG 三个 sink；要在一个作业里多路输出得用 DataStream 的 side output 或 statement set。**第二，`pipeline.name` 是排障 identifier**：`flink list -r` 和 REST 的 `/jobs/overview` 都显示这个名字，没有它就只能对着随机 jid 猜作业。**第三，sql-client 里的 `SET` 只在这一次会话有效**——别人换台机器提交，或者运维重启后手工重提，忘了照抄 SET 块，作业就变成默认并行度 1、默认 checkpoint 10 分钟（见 §10.9 坑 6）。

---

## 10.3 一个作业的并行度怎么算

### 10.3.1 算式只有三行

```
并行度 = min(
  ⌈峰值吞吐 ÷ 单并行度实测能力 × 余量⌉,
  上游分区数,
  下游可写并发
)
```

华信的输入：峰值 14,200 条/秒（第 2 章口径），单并行度预算 **2,500 条/秒**（第 21 章容量表的取值）。先算"单路直通"的底线：

```
14,200 ÷ 2,500 = 5.68 → 向上取整 = 6 并行度（DWD 明细作业就是这个数，配 6 分区）
```

客户汇总作业（`dws.trade.cust_1m`）要开 12，多出来的 6 个并行度对应三份真实负载：

| 加倍的来源 | 说明 | 影响 |
|---|---|---|
| DWD 双写 | 同一份输入写两条链路（实时明细表 + 历史归档） | 写放大近 2 倍 |
| 维表 join | 客户维表 lookup 的同步查询/缓存未命中 | 单条处理时间变长 |
| 峰谷 8:1 的突发 | 9:30 开盘瞬时冲击，留约 2 倍余量 | 余量 |

所以"6 还是 12"不是二选一：**6 是无附加负载的底线，12 是算了双写、维表与余量的结论**。代价是资源：12 并行度要求上游 `dws` 主题开 12 分区（第 7 章那张表就是这么定的）、集群有 12 个可用 slot。两条缺一条，12 就会变成"排队"或"空转"——147 压测机两条都缺（4 slot、4 分区），所以只能测到 4 并行度；12 的收益要靠这张表做预算，而不是拿 4 槽机器硬测。

顺带说一句：5.68 向上取整成 6 时，"余量"不应该再偷偷乘一遍。很多团队把"向上取整"和"乘 2 倍"当成同一件事，结果是 6 变 12 变 24，这一路乘下去就是 10.1 里那台压测机上永远排队的 `parallelism.default=12` 的一个来源。**取整是数学，余量是决策，两件事要写在两个变量里。**

余量到底留多少，要结合峰谷比看。第 2 章算过，华信日均 1,800 条/秒、盘中峰值 14,200 条/秒，峰谷比 8:1。如果按峰值开并行度，盘中 4 小时之外有 80% 的 slot 在空转——这就是不少团队"开大并行度求心安"的隐性成本。按 6 并行度算，谷时每个源分区不到 300 条/秒，并行度带来的调度与 checkpoint 开销仍然存在，但它至少跟分区数对齐，没有空转的 subtask。

### 10.3.2 2,500 和 30.6 万差在哪

有心的读者会问：147 实测有状态聚合单并行度 **299,799 条/秒**（p=1），为什么生产预算只敢写 2,500？差了 120 倍。这不是保守，是口径不同——147 测的是"单机上限"，生产预算必须包含六个真实开销：

| 因素 | 147 实测 | 生产链路 | 影响 |
|---|---|---|---|
| 消息大小 | 39 B JSON | 314 B debezium-json（第 2 章实测） | 反序列化、序列化各 8 倍 |
| 作业形态 | 单个 `GROUP BY k` | 多算子链 + join + 维表 | 算子链变长 |
| 状态载体 | 100,000 key / 3.6~5.6 MB | 百万级 key + RocksDB 读盘 | 吞吐按状态命中的比例下降 |
| 网络 | loopback（TM 与 broker 同机） | 跨机 Kafka / DRPC shuffle | 多一次 RTT + 重传 |
| 下游 | Kafka（本地盘） | StarRocks 攒批导入（第 19 章） | 一次定点写入数秒 |
| 背靠背压测 | 5,000,000 条一次读完 | 全天峰谷 8:1，9:30 瞬时冲击 | 需要余量 |

**结论怎么用**：147 的数字只回答"结构性问题"（加速比次线性、状态有价、checkpoint 随并行度变贵），绝对值不能拿来当生产预算。生产预算的 2,500 条/秒/并行度是对整条链路压测出来的（第 21 章会给完整的时延与容量表）。写书时把两个数字并列，就是为了让读者看见这个差异，而不是拿 POC 的 30 万去算生产。

换个角度，"120 倍差距"里最大的一项是**瓶颈转移**。147 的无状态直通吞吐最高 260 万条/秒（p=4），已经接近 Kafka 单机单副本的写入上限（第 7 章实测 8 分区 214 万条/秒、限速 14,200 条/秒时 p99 只有 5 ms）。也就是说：**POC 测出来的不是 Flink 的能力，而是这台机器上 Kafka 的能力。** 一旦把下游换成跨机的 StarRocks 或外网 join，瓶颈立刻从"读 Kafka"转移到"写 StarRocks / 查维表"，单并行度能力也就回落到数千条/秒。这也是为什么第 21 章那条时延预算把 1,500 ms 给了 StarRocks 写入——它是整条链路上最慢的一段。

### 10.3.3 并行度之外的两个开关

- **`parallelism.default`**：整个作业的默认并行度。Flink SQL 里一条 `INSERT` 编译成一个作业，只能统一设置（DataStream API 可以给单个算子设不同并行度，这是 SQL 与 DataStream 的一条边界，第 14 章详述）。
- **slot 共享**：默认开启。一个作业内不同算子共享 slot，所以并行度 4 的直通作业占 4 个 slot 而不是 12 个；不同作业不共享 slot。

两个常被忽略的副作用。第一，slot 共享让一个作业内的 subtask 总数远大于 slot 数，但**每个 subtask 仍然要占内存**；一个 TM 塞满 slot 时 OOM 会连坐同一个 TM 上其他作业的 subtask。第二，并行度在 `sql-client` 里用 `SET` 设置，只在当前会话生效；写进 SQL 文件的那一行才是可评审、可入库的——第 14 章会把这件事工程化。

### 10.3.4 复盘：28 个作业的并行度终稿

回到 10.1 的项目。把 28 个 Flink 作业按"是不是真需要"过了一遍，终稿是这样的：

| 作业类型 | 个数 | 原并行度 | 终稿并行度 | 依据 |
|---|---|---|---|---|
| ODS 转发（无状态） | 8 | 12 | = 分区数（6 或 12） | 一个分区一个 subtask，多了空转 |
| DWD 清洗/归一 | 10 | 12 | 6 | 14,200 ÷ 2,500 ≈ 6 |
| DWS 窗口汇总 | 8 | 12 | 12（其中 4 个 6） | 双写 + 维表 + 余量，配 12 分区 |
| ADS 结果/大屏 | 2 | 12 | 3~6 | 聚合后流量小，分区也少 |

总数从 28 × 12 = 336 个并行度降到约 200 个——听起来还很多，但"12 对 6 个分区是空转、12 对 4 个 slot 是排队"这两条一消除，集群的 slot 账才算得平（第 21 章）。

还有一个经常被问的问题："既然只有 6 个分区，DWD 为什么还要 6 并行度，不能开 1 个？"——可以，但 1 并行度只有 1 条线程读 6 个分区，单并行度实测吞吐 30.6 万条/秒（147，简单聚合）听着够，但那是 39 字节/条的 POC 输入；真实 314 字节 + SQL 多算子链路下，1 并行度按 2,500 条/秒算只能扛 2,500 条/秒，离 14,200 差 5.7 倍。**并行度是跟着峰值走的，不是跟着分区数走的**；分区数的下限是并行度，上限是元数据成本（第 7 章 §7.4.3）。

---

## 10.4 状态在哪里、有多大

### 10.4.1 三类状态

| 类型 | 挂在谁身上 | 例子 | 生命周期 |
|---|---|---|---|
| keyed state | keyBy/聚合之后的每个 key | `GROUP BY k` 的计数器、窗口累加器 | 键存在期间，可配 TTL |
| operator state | 算子实例上（非 keyed） | Kafka source 的 offset、sink 的事务句柄 | 跟实例并行度绑定 |
| broadcast state | 广播到每个实例的规则集 | 风控规则、汇率表（注意：不是维表 join） | 随广播流更新 |

本章只看 keyed state；窗口的状态清理、去重怎么设 TTL 在第 12 章。

keyed state 有一个容易被忽略的性质：**它天然是按 key 分片的。** 同一个 key 永远落在同一个 subtask 上，所以每个 subtask 的状态是"总状态 ÷ 并行度"（近似），扩容时要 rebalance。这个性质带来两个后果：一是吞吐能随并行度线性扩展（只要 key 够散），二是热点 key 会造成"一个 subtask 状态特别大"的倾斜（第 17 章会讲怎么拆热点）。

### 10.4.2 HashMap 还是 RocksDB

| 维度 | HashMapStateBackend | EmbeddedRocksDBStateBackend |
|---|---|---|
| 存放位置 | JVM 堆内存 | 本地盘（LSM 树），堆里只有缓存 |
| 状态大小上限 | 受 TM 堆内存限制（OOM 风险） | 受本地盘限制（TB 级） |
| 读写开销 | 纳秒级对象访问 | 序列化 + LSM 读写，微秒级 |
| 增量 checkpoint | 不支持（全量写） | 支持（只写 SST 新文件） |
| 我们的选择 | 小状态/无状态作业 | 默认选它：状态可能超内存、要增量 checkpoint |

147 的 `docker-compose.yml` 里给 JM/TM 都配了 `state.backend: rocksdb`，checkpoint 落本地目录 `file:///opt/flink/ckp`。上一段里"有状态吞吐掉到 1/4"就是 RocksDB 下的实测——它比 HashMap 慢，用 1/4 的吞吐换"状态不受堆内存限制 + 增量 checkpoint"。

切换状态后端要在 flink-conf 里改，`sql-client` 里改不了，且改完后旧 checkpoint 不能直接恢复（要用 savepoint 或重跑）。这是一条上线前就要定死的参数：**POC 跑通之后别换状态后端，换了就得重新做全量回流。**

### 10.4.3 状态到底多大：10 万 key 的账

§10.1 的聚合作业有 100,000 个 key。checkpoint 里的 `state_size` 是（`poc/16-flink-parallel.py` 跑出，`ckp_history` 逐次记录）。**下表是 Flink 1.19.1 的逐次实验**（2.2 重跑只记录了 state_max：9.81 / 7.94 / 7.85 MB，见台账）；两个版本的峰值口径不同，不混用：

| 并行度 | 写入结束后的终值 | 每 key 字节 | 写入过程中的峰值 | 峰值每 key |
|---|---|---|---|---|
| 1 | 3,625,733 B（3.63 MB） | 36.3 B | 9,572,482 B（9.57 MB） | 95.7 B |
| 2 | 5,598,975 B（5.60 MB） | 56.0 B | 7,848,927 B（7.85 MB） | 78.5 B |
| 4 | 3,662,846 B（3.66 MB） | 36.6 B | 7,822,177 B（7.82 MB） | 78.2 B |

三点观察：

1. **每 key 只要 36~56 字节**（两个 BIGINT 累加器 + 哈希表开销），十万 key 是 3.6~5.6 MB，百万级是 36~56 MB。这个量级让 RocksDB 的单次读写不至于成为瓶颈——但千万元素级别就要重新算了（第 21 章）。
2. **峰值是终值的 2 倍上下。** 写入过程中 RocksDB 还有旧版本 SST 没合并（compaction 未发生），checkpoint 抓到的是"盘上当前所有的 SST"，所以写入结束后会回落。**别拿峰值当内存占用，也别拿终值当磁盘占用。**
3. **并行度改变状态分布。** p=2 的终值 5.6 MB 比 p=1 的 3.6 MB 大——每个并行子任务各有一个 RocksDB 实例，元数据与小段开销会放大。这是并行度带来的额外成本，虽然不大，但要算。

给自己的状态算容量就用这一行：

```
状态 ≈ key 数 × 单 key 字节数 × (1.5 ~ 2.5)
```

后面的 1.5~2.5 是 RocksDB 的放大系数（压缩级别、重复版本），147 实测落在 2.1~2.6 之间（峰值 ÷ 终值）。注意这个系数只在"持续写入的过程中"成立；如果状态长期静止，做过一次 compaction 之后就会回落到 1.x。

还有一个工程习惯要早养：**上任何带 key 的作业前，先问一句"这个 key 的基数上限是多少"。** 147 的压测里 key 是 `i % 100000`，正好 10 万；如果把 `k` 换成 `deal_id`（成交表 2,000 万行）而没有任何 TTL，一天的状态就是 20M × 36 B ≈ 720 MB（还没算峰值放大），而作业本身"看起来只是多了一行 GROUP BY"。第 12 章会讲怎么用 `table.exec.state.ttl` 给无界状态上闸。

### 10.4.4 无界状态的上闸：State TTL

不看窗口的 `GROUP BY`（比如按 `account_id` 做全天累计）在流上是**永远不回收**的：每个 key 的累加器一旦创建，除非作业重启就一直在状态里。147 里 10 万 key 是 3.6 MB，听着不大；换成 2,000 万 `deal_id` 去重，就是 720 MB 量级，再乘 RocksDB 峰值放大（§10.4.3 的 2.1~2.6 倍）就上了 GB。

Flink SQL 给无界状态的闸门是 `table.exec.state.ttl`：

```sql
-- 状态 24 小时没有任何更新就被清掉（147 未实测 TTL，配置建议）
SET 'table.exec.state.ttl' = '24h';
```

两条使用规则：**一是 TTL 必须大于"业务上还会回来更新同一个 key"的最长间隔**（比如委托状态可能跨天改，就要大于 1 个交易日）；**二是 TTL 不是免费的**——Flink 要在后台按 TTL 扫描状态并清理，TTL 越短清扫越忙。窗口聚合不需要靠 TTL 回收（水位线推过窗尾后定时器会清理，第 12 章实测：1 万 / 4 万 / 16 万 key 三档的稳态 state 是 318 KB / 1.22 MB / 71.5 KB，**不随 key 数增长**，而无窗口聚合同一份输入是 207 KB → 766 KB → 2.34 MB 单调涨），TTL 主要给"无窗口的去重/聚合/join"用。

### 10.4.5 RocksDB 的三个参数与内存预算

147 只配了 `state.backend: rocksdb` 就用起来了，因为默认值在 10 万 key 的量级足够。生产上状态大了以后，三个参数决定了"RocksDB 会不会把 TM 内存吃光或把盘写爆"：

| 参数（Flink 配置键） | 作用 | 调大 | 调小 |
|---|---|---|---|
| `state.backend.rocksdb.memory.write-buffer-size` | 写缓冲（memtable）大小 | 写合并更好，占内存 | 内存省，盘上小文件多 |
| `state.backend.rocksdb.memory.managed` | 是否由 Flink 统一内存管理 | true（默认）时按总内存算预算 | false 时要自己盯 |
| `state.backend.rocksdb.block.cache-size` | 读缓存 | 读命中高，占内存 | 读盘变多，吞吐降 |

一句实务建议：**RocksDB 的"内存预算"和"状态大小"是两个概念**——状态 3.6 MB 是说盘上的数据，写成 checkpoint 是 3.6~9.6 MB；RocksDB 的缓存、memtable、JVM 开销随并行度各自占一块 TM 堆外内存。147 的 TM 是 4 GB 进程内存、4 slot，每 slot 约 1 GB，10 万 key 的作业放进去绰绰有余；换成百万 key 的生产作业，要么加 TM 内存，要么把并行度里的 slot 数降下来给每个 slot 留更多内存。

---

## 10.5 Checkpoint 与 Savepoint

### 10.5.1 两个词先分清

| | Checkpoint | Savepoint |
|---|---|---|
| 谁触发 | Flink 按间隔自动触发 | 人手动（运维、升级、改并行度） |
| 用途 | 故障恢复（自动重放） | 有计划的运维动作（迁移、变更） |
| 生命周期 | 作业取消后默认清理（可配保留） | 显式路径保存，人不删不删 |
| 格式 | 引擎自选（可能随版本变） | 稳定格式，跨版本可用 |
| 改并行度 | 不能直接用 | 可以（必须从 savepoint 恢复） |
| 147 里 | `execution.checkpointing.interval` 设 2s/5s | 未实测（147 未做 savepoint 演练） |

checkpoint 的原理一句话：**JM 定期往数据流里注入一个 barrier，每个算子收到 barrier 就把自己当下的状态快照出去，全部成功则这个 checkpoint "完整"。** 失败恢复时，从最近一个完整 checkpoint 恢复所有状态，再把 source 的 offset 回拨、重放这段时间的数据。所以**状态一致性依赖"数据流能重放"**——Kafka 的 offset 可回拨正是它成为首选 source 的原因。

### 10.5.2 147 上 checkpoint 有多贵

现成的数据把这件事说清楚了：

| 作业 | 并行度 | 已完成的 checkpoint | 状态大小（终值） | 单次耗时（稳态） | 单次耗时（峰值） |
|---|---|---|---|---|---|
| 直通（无状态） | 1 | 3 | 943 B | 4 ms | 4 ms |
| 直通（无状态） | 2 | 2 | 1,730 B | 5 ms | 5 ms |
| 直通（无状态） | 4 | 3 | 3,304 B | 4 ms | 5 ms |
| 聚合（10 万 key） | 1 | 13 | 9.81 MB | 7~9 ms | 139 ms |
| 聚合（10 万 key） | 2 | 9 | 7.94 MB | 7~8 ms | 176 ms |
| 聚合（10 万 key） | 4 | 9 | 7.85 MB | 7~8 ms | 278 ms |

（checkpoint 间隔 2s；"稳态"= 写入停止后 RocksDB 已合并的几次；"峰值"= 写入过程中最长的一次；147 单机 RocksDB 到本地盘，不是生产网络存储。无状态作业的 2~3 次 checkpoint 里各含 1 次收尾时的失败计数，是取消瞬间未完成的 checkpoint 被计入 failed，稳态下没有失败。）

三行读法：

**第一，无状态 checkpoint 几乎免费**：约 950 B 是 Kafka offset 与算子状态，4~5 ms 收工；2s 间隔下占比 0.2%。每个 subtask 约 830~940 B（943 ÷ 1、1,730 ÷ 2、3,304 ÷ 4，Flink 2.2 实测），基本是常数。这也解释了为什么纯清洗作业可以把 checkpoint 开到 10s 甚至更低频。

**第二，有状态 checkpoint 取决于写入压力**：写入进行中单次 86~176 ms，p=4 峰值 278 ms。2s 间隔下峰值吃掉 13.9% 的时间；如果把间隔压到 500 ms，作业会被 checkpoint 拖成"checkpoint 追着作业跑"。可以对照平均耗时：p=1 平均 80 ms、p=2 平均 87 ms、p=4 平均 132 ms——**峰值比平均高 1.8~2.1 倍**，容量要按峰值算。

**第三，耗时随并行度上升。** p=4 峰值是 p=1 的 2.00 倍（278 vs 139 ms）——并行度增加，checkpoint 的协调、快照与落盘的并行度也增加，总时间反而拉长，这是"并行度不是免费"的另一面。

参数怎么配：

```sql
-- 生产建议：间隔 60s（状态大）到 10s（状态小）；本例 2s 是为了压测抓数据
SET 'execution.checkpointing.interval' = '60s';
SET 'execution.checkpointing.timeout' = '10min';      -- 单次超时，> 2× 预估耗时
SET 'execution.checkpointing.min-pause' = '30s';      -- 两次之间至少间隔，防连环
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.max-concurrent-checkpoints' = '1';
```

一条硬经验：**checkpoint 峰值耗时不能超过间隔的 1/3**。147 里 278 ms 峰值配 2s 间隔还留有余量（13.9%）；如果这个作业跑在生产、状态是百万 key（30~60 MB），单次耗时可能在秒级，间隔就必须拉到 30~60s。另一条经验是超时时间：timeout 要大于最慢一次 checkpoint 的 2 倍以上，否则一次写入高峰会打出"checkpoint 超时 → 作业重启 → 再超时"的连环失败。

### 10.5.3 Savepoint：改并行度、升级、迁移的唯一正道

savepoint 就是把上面那套快照机制手动触发一次、写到指定目录并保留。它的典型用途和注意点：

- **改并行度必须先停到 savepoint 再恢复。** 直接 cancel 再提交（从 earliest 或消费组位点重来）要么丢状态、要么重复算。147 的 POC 里每次测试都是"删 topic + 从 earliest 重来"，因为数据是合成的，但生产绝对不能这么干。
- **升级代码/改拓扑前留 savepoint。** 改了算子顺序、去掉了某个算子，恢复时旧状态里的算子对不上，Flink 会报 "Cannot map savepoint state"；要用 `--allowNonRestoredState` 显式丢弃对不上的状态（并接受后果）。
- **savepoint 依赖"状态格式"稳定。** 换状态后端（HashMap ↔ RocksDB）不兼容。

147 未做 savepoint 演练，这里给的命令是标准用法（配置建议，非实测）：

```sh
# 停到 savepoint（注意是 stop 不是 cancel）
docker exec rt-jm flink stop --savepointPath /opt/flink/ckp/sp-20261215 <jid>

# 用 savepoint 重新提交（sql-client 里可以在 SET 里配 savepoint 路径）
docker exec rt-jm ./bin/sql-client.sh -s /opt/flink/ckp/sp-20261215 -f /opt/flink/usrlib/job.sql
```

还有一个小坑：**`flink cancel` 不会保留 savepoint**。很多人以为"cancel 前 Flink 会自己存一份"——不会。要保留就必须 `stop --savepointPath`，或者提前把 `execution.checkpointing.externalized-checkpoint-retention` 配成 `RETAIN_ON_CANCELLATION`。

### 10.5.4 checkpoint 会怎样失败

147 的压测跑了 30 多次 checkpoint，没有一次真正的超时失败；唯一出现的 `failed: 1` 是无状态作业取消瞬间"进行中"的那次被计入失败。生产上 checkpoint 失败有三类，对应的排查路径完全不同：

| 形态 | 报错关键词 | 根因 | 处置 |
|---|---|---|---|
| 超时（timeout） | `Checkpoint expired before completing` | 状态大 + 落盘慢 / 反压导致 barrier 走不动 | 加间隔、加 timeout、调大网络/磁盘、开增量 checkpoint |
| 被拒绝（decline） | `Checkpoints are declined or aborted` | 上一次还没完成 / `max-concurrent-checkpoints` = 1 | 拉长间隔，找慢的一次 |
| 失败（failed） | `Could not complete snapshot` 等 | 存储写满、IO 错误、TM 挂了 | 看 `state.checkpoints.dir` 磁盘水位、查 TM 日志 |

一条经验：**checkpoint 超时几乎总是"反压 + 状态大"的并发症**——barrier 排在数据后面走不动，算子又要花时间落盘。看到超时先按 §10.7 查反压，再回来看 §10.5.2 的"峰值 × 3 ≤ 间隔"。

用 RocksDB 时还有一个省时间的开关：**增量 checkpoint**。它只上传新生成的 SST 文件、复用上次的旧文件，10 万 key 的 3.6 MB 省不了什么，但百万 key 的几十 MB 量级能把单次 checkpoint 耗时与存储写量降一个档。Flink 2.2 在 `execution.checkpointing.incremental` 开着时默认对 RocksDB 生效（配置建议，147 未单独对比测过）。

### 10.5.5 一条 checkpoint 序列的读法

把 147 上 p=2 聚合跑出的 9 次 checkpoint 按时间顺序摆开（Flink 1.19.1 实验），能看出 RocksDB 状态下 checkpoint 的真实节奏（id, 状态大小, 耗时）：

```
id1  1,968,960 B  86 ms      ← 写入中，状态刚爬到 2 MB
id2  3,906,324 B 166 ms      ← 写入中，继续涨
id3  5,873,428 B 165 ms
id4  7,848,927 B 149 ms      ← 峰值：旧版本 SST 叠在盘上
id5  3,705,635 B 152 ms      ← compaction 跑完，旧 SST 被合掉，大小回落
id6  5,598,975 B  48 ms      ← 写入收尾，耗时下降
id7  5,598,975 B   7 ms      ← 静止
id8  5,598,975 B   7 ms      ← 静止
id9  5,598,975 B   8 ms      ← 静止（终值 5.60 MB）
```

三件事一眼可见。**第一，状态大小不是单调上涨**，会随 compaction 上跳下跳（7.85 MB → 3.71 MB），所以"拿某一次 checkpoint 大小当状态占用"是错的，容量要拿峰值。**第二，耗时与"写入压力"高度相关**，写入中 86~166 ms，静止后掉到 7~8 ms——差了 20 倍；生产上业务高峰与 checkpoint 耗时是同步的，间隔要按峰值的耗时定。**第三，静止后 checkpoint 仍然要做**，只是快——所以 checkpoint 不是"设了就会在闲时也花大钱"，它花多少取决于状态变化速度。

---

## 10.6 端到端精确一次：两阶段提交

到目前，147 里的 Kafka sink 用的都是**默认模式：至少一次（at-least-once）**。作业失败重启时，从最近一次 checkpoint 恢复并重放，sink 会收到重复数据——所以第 16 章的 StarRocks 表必须用主键模型（upsert），把重复消息收敛掉。**"至少一次 + 幂等写"是实践中最常用的组合**，因为它简单、延迟低；"精确一次"只在真的不能有重复下发的场景才上。

如果要"精确一次"（下游看不到重复），就得让 **sink 参与 checkpoint 协议**，这就是两阶段提交（2PC）：

![图 10-2 checkpoint 与两阶段提交：数据何时对下游可见](fig:rt-checkpoint-2pc)

时序分四步：

1. **JM 注入 barrier**：从 source 开始，barrier 在数据流里走，算子看到 barrier 就把当前状态快照出去。
2. **sink 的 preCommit**：sink 收到 barrier 时，把它已经写出的那一批数据"预提交"（Kafka 里是开启事务但暂不 commit 事务；StarRocks 里是两阶段导入的 stage 阶段），同时把事务句柄写进 checkpoint 状态。
3. **checkpoint 完成通知**：JM 确认所有算子的状态都落盘成功后，向各算子发 `notifyCheckpointComplete`，sink 据此**提交**对应事务。
4. **失败恢复**：如果作业在 2~3 之间挂了，从上一个 checkpoint 恢复时，sink 用状态里的事务句柄把未提交的事务 **abort**，再从 checkpoint 位点重放。

这样，checkpoint 成功 ⇔ 事务提交成功，下游（`isolation.level=read_committed` 的 Kafka 消费者 / StarRocks 查询）永远看不到未提交的中间态。

Kafka sink 开 EOS 的配置（Flink SQL，配置片段，147 上未做端到端验证——单机单 broker 的事务状态日志虽然配了副本 1，但未做故障注入验证）：

```sql
CREATE TABLE snk (
  deal_id    BIGINT,
  account_id BIGINT,
  amount     DECIMAL(18,2),
  PRIMARY KEY (deal_id) NOT ENFORCED
) WITH (
  'connector' = 'kafka',
  'topic' = 'dwd.trade.deal_di',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.enable.idempotence' = 'true',
  'properties.acks' = 'all',
  'sink.delivery-guarantee' = 'exactly-once',        -- 开启两阶段提交
  'sink.transactional-id-prefix' = 'dw-deal-eos',    -- 事务前缀，重名会撞事务
  'format' = 'debezium-json',
  'debezium-json.schema-include' = 'false'
);
```

三个容易混淆的点。**第一，幂等生产者不等于精确一次。** `enable.idempotence=true` 只能消除" producer 重试导致的重复"，解决不了"Flink 从 checkpoint 重放导致的重发"。**第二，`read_committed` 是配套的。** 上游开了事务、下游还用 `read_uncommitted`，会看到预提交的数据；必须让消费端也改隔离级别。**第三，StarRocks 的两阶段提交是另一个实现。** Flink StarRocks Connector 的 `sink.semantic=exactly-once`（配合 `sink.version=V2`）走的是 StarRocks 的事务流式导入（label 化），它同样要等 checkpoint 完成才提交，同样有"可见性延迟"。

两阶段提交不是没有代价。四条必须写进设计文档：

| 代价 | 表现 | 应对 |
|---|---|---|
| 可见性延迟 | 数据要等"checkpoint 完成"才被下游看到 | 缩短 checkpoint 间隔 / 下游接受"秒级未提交不可见" |
| 事务超时 | `transaction.timeout.ms` 默认 60s，checkpoint 间隔必须更小 | 调大 `transaction.timeout.ms`，或降 interval |
| 故障重放 | 恢复时从 checkpoint 重放，期间吞吐抖动 | 余量要够（这又是 §10.3 的 1.5~2 倍） |
| 写放大 / 内存 | 事务句柄与未提交数据占用 | 别把并行度开太大（每个 sink 子任务一份事务） |

三种常见 sink 的 EOS 支持度也不一样：

| sink | 2PC 支持 | 关键配置 | 代价与注意 |
|---|---|---|---|
| Kafka | 有（事务） | `sink.delivery-guarantee=exactly-once`、`transactional-id-prefix`、下游 `isolation.level=read_committed` | 事务超时；prefix 重名会撞事务，并行度变更要换 prefix |
| StarRocks | 有（label 化事务导入） | `sink.semantic=exactly-once`、`sink.version=V2`、`sink.label-prefix` | 等 checkpoint 才可见；label 冲突要处理（第 19 章） |
| FileSystem（Paimon/Parquet） | 有（临时文件 + checkpoint 后 rename 提交） | `sink.rolling-policy`、`execution.checkpointing.interval` 决定文件多久落地 | 文件按 checkpoint 切，间隔就是"多久能查到" |
| 普通 JDBC（无事务协调） | 没有 | — | 只能靠幂等 SQL（`INSERT ... ON DUPLICATE KEY UPDATE`） |

这也是为什么**大屏查询类结果通常不上 EOS**：它要"毫秒级可见"，而 EOS 要"checkpoint 完成才可见"。一条常见组合是：明细链路用 EOS 保正确，大屏链路用 at-least-once + 幂等查询（第 16 章）。

---

## 10.7 反压：先看指标，再看日志

### 10.7.1 反压是什么

每个算子有输入缓冲和输出缓冲。下游算得慢 → 它的输入缓冲区满 → 反压信号往上游传 → 上游输出缓冲区满 → 最终传到 Kafka source，消费速度被拖慢。**反压不是故障，是"下游堵车"的信号**；持续反压才是问题。

Flink 2.2 用基于信用的流控（credit-based flow control）：下游告诉上游"我还有多少 buffer 可以收"，上游按信用发送，耗尽则停。所以反压不会丢数据，只会让上游变慢——延迟变长、lag 变大。

### 10.7.2 三个能看的指标

| 指标 | 在哪看 | 读法 |
|---|---|---|
| `inPoolUsage` / `outPoolUsage` | Flink Web UI 作业页 → Backpressure 卡片 | 持续 > 0.8 视为反压；0.01 基本空闲 |
| `accumulated-backpressured-time` | REST `/jobs/<jid>` 顶点的 metrics（147 实测字段名） | 单调增长 = 被反压 |
| `accumulated-busy-time` / `accumulated-idle-time` | 同上 | busy/idle 比说明是否在干活 |

147 上这部分是用 REST 读的。注意我们踩过的坑：直通链路的 `read-records`/`write-records` 恒为 0（§10.9 坑 2），但 `accumulated-busy-time` / `accumulated-idle-time` 是活的——在 400,000 条直通任务的轮询里，我们读到过 `accumulated-busy-time: 417.0`、`accumulated-idle-time: 11121` 的读数（毫秒）。要判断"消费到哪了"，看 sink topic 的 offset 更可靠。

### 10.7.3 反压定位三步

1. **哪一段**：Web UI 的 Backpressure 列，变红的那段算子就是堵点。
2. **哪一个子任务**：点进算子看各 subtask 的 inPoolUsage，倾斜时只有一个子任务红（热点 key，第 9 章）。
3. **为什么慢**：按算子类型对：sink 慢（StarRocks 攒批/重试）→ 看第 19 章；状态大（RocksDB 读写慢）→ §10.4；checkpoint 对齐阻塞 → §10.5；外部维表查询慢 → 第 13 章 lookup join。

反压和消费积压要联动看（第 9 章的三段法）：`lag` 涨 + 反压持续 = 处理不过来；`lag` 稳 + 延迟涨 = 可能卡在 checkpoint 或 sink 事务。还有一种容易误判的情况：**checkpoint 期间的反压**——barrier 在数据流里"塞车"，对齐期间算子会阻塞一部分输入，Web UI 上表现为间歇性红色。如果 2s 间隔、278 ms 峰值（147 p=4 实测），你会看到周期约 2s 反复出现的反压尖峰，那不是"处理不过来"，是 checkpoint 在收费。

### 10.7.4 三个典型场景的判读

- **只有 1 个 subtask 红**：倾斜（第 9 章实测过 1,000 条热点 key 全落分区 2）。处置不是加并行度，是打散 key 或二次聚合。
- **每个 subtask 都红、且周期约等于 checkpoint 间隔**：checkpoint 对齐在收费。看 §10.5.2 的峰值耗时，把间隔拉长；如果是 RocksDB 到网络存储，开增量 checkpoint。
- **全红 + sink 无输出 + checkpoint 超时**：sink 写不动（StarRocks 导入阻塞/连接池满/攒批参数）。这时 Flink 侧加并行度只会把更多数据堵在 StarRocks 门口，先把 sink 修好。

---

## 10.8 决策表

| 场景 | 并行度 | 状态后端 | checkpoint 间隔 | 语义 |
|---|---|---|---|---|
| ODS 转发（无状态） | = 分区数 | 默认即可 | 10~60s | at-least-once 足够 |
| DWD 状态归一（去重） | = 分区数 | RocksDB | 30~60s | EOS 或 at-least-once + 主键幂等 |
| DWS 窗口聚合 | = 分区数 | RocksDB | 30~60s | at-least-once + 主键 |
| 结果要秒级可见的大屏 | = 分区数 | RocksDB | 10~30s | at-least-once（不要等 EOS） |
| 状态 > 1 GB | 不因状态加并行度（会放大检查点时间） | 必须 RocksDB | 60s + 增量 checkpoint | 按需 |
| 机器 slot 不足 | 先砍并行度到 1~2，再砍作业数 | — | — | — |

### 10.8.1 参数默认值与推荐值

| 配置项 | Flink 默认 | 147 POC | 生产推荐 | 备注 |
|---|---|---|---|---|
| `parallelism.default` | 1 | 1 / 2 / 4（改写） | 按 §10.3 算，写进 SQL SET 块 | 别用终端临时 SET |
| `execution.checkpointing.interval` | 无（10 min 默认？） | 2s / 5s / 10s | 10~60s | 峰值耗时 × 3 ≤ 间隔 |
| `execution.checkpointing.mode` | EXACTLY_ONCE | EXACTLY_ONCE（compose 配置） | EXACTLY_ONCE | 与 sink 语义配套看 |
| `execution.checkpointing.timeout` | 10 min | 默认 | 10 min 或 2× 峰值耗时 | 别比间隔还短 |
| `state.backend` | hashmap | rocksdb | rocksdb（有状态） | 上线前定死，改要 savepoint |
| `table.exec.state.ttl` | 不启用 | 未设 | 无窗口有状态作业必须设 | 大于 key 最长回访间隔 |
| `pipeline.auto-watermark-interval` | 200ms | 100ms（第 11 章） | 100~200ms | 见第 11 章 |

（Flink 版本间默认值以 `flink-conf` 与官方文档为准；147 用的 2.2.2，compose 里显式写了 `execution.checkpointing.interval: 60s`、`mode: EXACTLY_ONCE`、`state.backend: rocksdb`，其余用默认。）

---

## 10.9 七个坑

**坑 1：并行度 > slot 总数，作业永远排队。** 147 上 `parallelism.default=12` 提交后作业卡在初始化阶段，`/overview` 的 `slots-available` 是 4。**提前发现**：提交前 `slots-available ≥ 并行度`。

**坑 2：算子链顶点的 `read-records`/`write-records` 是 0。** 147 实测：直通链路只有一个顶点（`Source -> Calc -> Sink Writer -> Committer`），REST 返回的 `read-records`、`write-records` 恒为 0，`read-records-complete` 还是 `False`。原因是链首是 source 的输入（Kafka source 没有 input）而链尾是 Committer（没有下游）。**提前发现**：测进度看 sink topic 的末尾 offset，或看 `accumulated-busy-time`。

**坑 3：并行度超过分区数没有收益。** 147 实测 p=2 → p=4 吞吐只涨 6.4%（2,444,451 → 2,600,506 条/秒），4 分区输入就那么多。**提前发现**：`min(并行度, 分区数)` 写在 SQL 的 SET 块注释里，评审时对照。

**坑 4：状态大小不是"key 数 × 固定值"，峰值可能是终值的 2 倍。** 147 实测（Flink 1.19.1）10 万 key：终值 3.63 MB，写入峰值 9.57 MB；Flink 2.2 的 state_max 是 9.81 MB（p=1）。**提前发现**：容量按峰值算（`key × 单key × 2.5`），checkpoint 存储与超时按时峰值配。

**坑 5：checkpoint 太频繁会被自己拖慢。** 147 实测 p=4 写入中单次 checkpoint 峰值 278 ms，2s 间隔吃掉 13.9% 的时间。**提前发现**：`峰值耗时 × 3 ≤ 间隔`。

**坑 6：`sql-client` 里的 `SET` 不落文件。** 在终端里一行行敲 SET 调试完，把 SQL 存库时漏了 SET 块，重提后并行度回到集群默认值（常见是 1）、checkpoint 回到默认 10 分钟。**提前发现**：SQL 文件的第一个非注释行必须是 SET 块，CI 里 grep 一遍。

**坑 7：换了状态后端，旧 checkpoint 不能恢复。** 从 HashMap 换 RocksDB（或反过来）之后，拿旧 checkpoint 恢复会直接报状态格式不兼容；线上切换必须走 savepoint（且状态格式兼容）或从源头重跑。**提前发现**：状态后端写进上线检查表，随作业一起冻结。

---

## 10.10 工具小抄

```sh
# 提交 / 重启一个 SQL 作业（147 上）
docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/poc-10-pipeline.sql

# Flink 概览：slot 数、可用 slot、运行中作业
curl -s http://localhost:8081/overview | python3 -m json.tool

# 某个作业的全部 checkpoint 历史（state_size / duration / status）
curl -s http://localhost:8081/jobs/<jid>/checkpoints | python3 -m json.tool

# 作业顶点列表与指标（注意链路的 read-records 可能恒为 0）
curl -s http://localhost:8081/jobs/<jid> | python3 -c "import sys,json;d=json.load(sys.stdin);print([(v['name'],v['parallelism'],v['metrics']) for v in d['vertices']])"

# 取消 / 列出作业
docker exec rt-jm flink list -r
docker exec rt-jm flink cancel <jid>

# 从 savepoint 停止（章节说明用，147 未演练）
docker exec rt-jm flink stop --savepointPath /opt/flink/ckp/sp1 <jid>
```

```sh
# 147 验证脚本（本章实测）
python3 code2/poc/16-flink-parallel.py     # 并行度 1/2/4 × 无状态/有状态，读 checkpoint 汇总

# 看某个作业 checkpoint 失败原因（返回里 counts.failed 与 latest.failed）
curl -s http://localhost:8081/jobs/<jid>/checkpoints | python3 -c "import sys,json;d=json.load(sys.stdin);print(d['counts'], d.get('latest',{}).get('failed'))"
```

```sql
-- 一份完整的 SQL 作业头（第 14 章会把它工程化）
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '2';                      -- ≤ 上游分区数、≤ slot 数
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'poc-10-agg';
SET 'execution.checkpointing.interval' = '2s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
```

---

## 10.11 本章产出物

### 10.11.1 并行度算式与华信三个作业

```
并行度 = min(ceil(峰值吞吐 ÷ 单并行度预算) × 负载系数, 上游分区数, 下游写并发)
负载系数：单路 1.0；含双写 / 维表 join / 峰谷余量取 2.0
```

| 作业 | 峰值（条/秒） | 单路 | 负载系数 | 定稿并行度 | 上游分区 |
|---|---|---|---|---|---|
| `dwd.trade.deal_di` | 14,200 | 6 | 1.0 | **6** | 6 |
| `dws.trade.cust_1m` | 14,200 | 6 | 2.0（DWD 双写 + 维表 + 余量） | **12** | 12 |
| `ads.app.dashboard_1m` | 聚合后 5,000 级 | 2 | 1.5~3 | **3~6** | 3~6 |

### 10.11.2 实测汇总（147，5,000,000 条输入）

| 项 | p=1 | p=2 | p=4 |
|---|---|---|---|
| 无状态直通（条/秒） | 786,141 | 2,444,451 | 2,600,506 |
| 有状态聚合（条/秒） | 299,799 | 512,468 | 524,689 |
| 无状态 checkpoint state_max | 943 B | 1,730 B | 3,304 B |
| 有状态 checkpoint 终值 | 3.63 MB | 5.60 MB | 3.66 MB |
| 有状态 checkpoint state_max | 9,806,706 B | 7,944,334 B | 7,848,478 B |
| checkpoint 峰值耗时 | 139 ms | 176 ms | 278 ms |
| 有状态总耗时（5M 条） | 19.1 s | 11.6 s | 10.3 s |

### 10.11.3 关联脚本与作业

| 文件 | 用途 |
|---|---|
| `code2/jobs/poc-10-pipeline.sql` | 无状态直通作业（并行度实测） |
| `code2/jobs/poc-10-agg.sql` | `GROUP BY k` 有状态聚合（upsert-kafka sink） |
| `code2/poc/16-flink-parallel.py` | 三档并行度采样、稳态斜率、checkpoint 汇总 |
| `code2/poc/flink_common.py` | 公共函数（提交、REST、offset 观测） |
| `design/02-卷二实测台账.md` §第 3 篇 | 本章原始数字 |

### 10.11.4 一页纸检查表

1. 并行度 ≤ slot 数、≤ 上游分区数、= `ceil(峰值 ÷ 单并行度预算 × 余量)`？
2. 有状态作业用 RocksDB，checkpoint 间隔 ≥ 3 × 实测峰值耗时？
3. 状态容量 = key 数 × 单 key 字节 × 2.5 估准了没有？
4. 结果可见性要求 vs EOS 的 checkpoint 延迟，选哪个？
5. 提交前 `slots-available` 够不够？提交后看 sink offset 而不是 `read-records`？

---

## 10.12 小结

- 并行度受 **slot 数、上游分区数、下游并发** 三处约束取最小；147 实测 1→2→4 是 3.11× / 3.31×，但增量全在 1→2，2→4 只多 6.4%。
- **状态有价**：加一个 `GROUP BY` 吞吐掉到 38.1%（299,799 vs 786,141 条/秒，p=1）；10 万 key 状态 3.6~5.6 MB，写入峰值 7.8~9.6 MB。
- **checkpoint 耗时随并行度变贵**：139 → 176 → 278 ms；规则是"峰值 × 3 ≤ 间隔"。
- **精确一次靠两阶段提交**：barrier 对齐 → sink 预提交 → checkpoint 完成 → 提交；代价是可见性延迟，所以大屏链路通常不用 EOS。
- **反压**看 `inPoolUsage`/`outPoolUsage` 与 `accumulated-backpressured-time`；147 上连杆路的 `read-records` 都是 0，要测进度看 sink offset。

下一章进入"事件时间"：数据到了不一定"到齐了"，水位线怎么定、late 数据去哪儿、午休 90 分钟怎么不炸窗口。
