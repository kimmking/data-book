# 第 14 章　Flink SQL 工程化

> 本章要解决的问题：**28 个 Flink job 里 26 个是纯 SQL，但第一次上线时无人能说清"哪张表归谁改、改了会影响谁"——一个开发改了 sink topic 名字，三个下游 job 同时读空。UDF 打包进容器后 connector 突然找不到；参数化模板在本地跑通、到生产写错了环境；CI 里只能 lint 缩进，验证不了 SQL 语义。工程化不是"写个脚本提交"，是让 SQL 可复用、可校验、可回滚。**
> 读完本章，你应该能回答：DDL / VIEW / INSERT 三层怎么分；UDF 与 UDAF 的边界；`${...}` 参数化与作业版本管理怎么做；命名与目录规范；什么时候必须放弃 SQL 写 DataStream；测试三件套（EXPLAIN / 回放 / 影子链路）分别验什么；CI 里怎么验证一条 SQL 作业。

---

## 14.1 改一个 topic 名字，三个 job 同时读空

上线第二周，一个开发把 `dwd.trade.deal` 的 sink topic 从 `fp-dwd-deal` 改成 `fp-dwd-deal-v2`，想"顺手规范一下命名"。他只改了一处 SQL，以为一个 job 的事。结果是：

- 三个下游 job 的 source 还写着 `fp-dwd-deal`，继续读旧 topic——旧 topic 没人写了，水位线停住，窗口不关，大屏上的 5 分钟 K 线卡在 10:42。
- 新 topic 没消费者，Kafka 侧磁盘 20 分钟涨了 8 GB。
- 没有人发现，直到运营问"大屏怎么不动了"。

复盘发现根因不是"开发手滑"，是**物理细节散落在 SQL 里**：topic 名字在 source 的 DDL 里出现一次，在 sink 的 DDL 里又出现一次，三个 job 各写各的，没有任何一处是"唯一事实来源"。改对了是运气，改错了是常态。

这件事的代价是可以算的：K 线卡住 18 分钟（10:42→11:00），大屏 5 人同时刷新、每次都拿到同一根不完整的 K 线；下游 3 个 job 的 state 因为水位线停住而不停累积 checkpoint（每个约 40 KB，18 分钟约 540 个 checkpoint）；新 topic 的 8 GB 磁盘要等保留期结束才能回收。**一次"顺手改名字"造成的直接成本是 18 分钟不可用 + 8 GB 磁盘 + 半天排查人力**。所谓工程化，就是把这类"顺手"关进笼子。

复盘还发现一个更隐蔽的问题：**没有一个人能在 5 分钟内画出"哪些 job 读这个 topic"的依赖关系图**。Kafka 的 topic 名字是字符串，Flink SQL 里的 `'topic' = '...'` 也是字符串，没有任何工具能静态解析出这份依赖——只能靠人 grep 28 个 SQL 文件。这也是三层分层要解决的问题之一：topic 名字集中在 DDL 层后，grep 一次就能列出全部引用点。

工程化的第一件事，就是把 SQL 按变更影响面拆成三层（图 14-1）：

![图 14-1 Flink SQL 作业分层：DDL / VIEW / INSERT 三层，变更影响面逐层收窄](fig:rt-sql-layers)

三层各自只负责一件事：DDL 管"数据在哪、什么格式"，VIEW 管"怎么算"，INSERT 管"写到哪"。topic 名字只允许出现在 DDL 层，而且要写成 `${...}` 占位符——这样换环境不用改 SQL，改配置就行。

这个分层对应的团队分工也很清楚：DDL 层由架构师维护（涉及集群拓扑与 connector 选型），VIEW 层由业务开发维护（涉及口径与规则），INSERT 层谁都能加（只是接个下游）。3 人团队里两个开发改 VIEW 时不会碰 DDL，架构师调 connector 参数时不会动业务逻辑——冲突面小了，code review 也快了。

对比一下"一个 SQL 文件写到底"的做法：DDL、VIEW、INSERT 混在一起，改 topic 要读完 200 行才能确认改哪一处，review 的人也得读全文件才能判断有没有误改业务逻辑。三层拆分后，改 INSERT 的 PR 只有一行 diff，review 10 秒完成。**工程化的收益不在运行时，在每次变更时省下的那些分钟**——28 个 job 每周十几次变更，一年下来是几十个小时。

---

## 14.2 三层怎么落地：DDL / VIEW / INSERT 的实例

### 14.2.1 DDL 层：物理细节的唯一出口

```sql
-- jobs/poc-14-udf.sql 的 DDL 层（147 已验证）
CREATE TABLE src_seg (
  k BIGINT, seg STRING, ts BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = '${TOPIC_IN}',                    -- 占位符，不写死环境值
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'poc-14-udf',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);
```

DDL 层的三条硬规则：

1. **不许写业务逻辑**。DDL 里只声明 schema 和 connector 参数，`WHERE`、`CASE WHEN`、UDF 调用都不属于这里。
2. **环境相关的值必须占位符化**。topic 前缀、bootstrap servers、数据库 URL、消费者组前缀——凡是"测试和生产不一样"的，都写成 `${NAME}`。
3. **参数化要有替换失败的检测**。替换脚本遇到未匹配的占位符必须报错退出，不能静默留着 `${...}` 提交——Flink SQL 会把 `${TOPIC_IN}` 当字面字符串，作业能提交但永远读不到数据。

### 14.2.2 VIEW 层：业务逻辑与 UDF

```sql
CREATE FUNCTION fee_tier AS 'kimmking.FeeTierUDF';

CREATE VIEW v_seg_tier AS
SELECT k, seg, fee_tier(seg) AS tier FROM src_seg;
```

VIEW 是"可复用的计算逻辑"。华信的规则很直接：**一个指标只在一处定义**，比如"手续费档位"只写在 `v_seg_tier` 里，任何下游要用都引用这个 VIEW，不许自己再写一遍 `CASE WHEN seg='A' THEN ...`。

UDF 又比 VIEW 多一层复用：它是 Java 类，能写复杂逻辑、能被多个 VIEW 调用、能单独做单元测试。`fee_tier` 的完整实现只有十几行：

```java
public class FeeTierUDF extends ScalarFunction {
    public String eval(String seg) {
        if (seg == null) return "UNKNOWN";
        switch (seg) {
            case "A": return "TIER_1";
            case "B": return "TIER_2";
            case "C": return "TIER_3";
            default:  return "UNKNOWN";
        }
    }
}
```

### 14.2.3 INSERT 层：只做写入

```sql
INSERT INTO snk_seg SELECT k, seg, tier FROM v_seg_tier;
```

INSERT 层理想状态下应该只有一行 SELECT，不含任何计算。新增下游时，复制一行 INSERT 改个表名就行，视图层的逻辑一行不动——这就是 §14.1 那个事故的正确防法。

一个作业可以有多个 INSERT（写多个 sink），共用同一套 DDL 和 VIEW，这样多个下游天然读同一份计算结果，不会各自算一遍、各自算错一遍。代价是多个 sink 共用一个算子的状态：**任何一个 sink 反压，整条链路都会慢下来**（第 10 章的反压传播）。所以华信的规则是：同口径的下游可以共用一个作业的多 INSERT；口径不同的下游必须拆作业，哪怕多一份状态也要隔离故障域。

三层拆分的另一个收益是**测试可以分层做**：DDL 层用 EXPLAIN 验 connector 和字段；VIEW 层用历史数据回放验口径；INSERT 层用影子链路验延迟。测试三件套（§14.6）正好对应这三层，不是拍脑袋定的。

### 14.2.4 三层拆分的代价

诚实地说，三层不是免费的：

| 代价 | 表现 | 缓解 |
|---|---|---|
| 文件数变多 | 原来 1 个 SQL 文件变成 3 个 | 按业务域建目录，一个域一个文件夹 |
| 读代码要跳文件 | 看 INSERT 要回头找 VIEW 定义 | VIEW 命名带业务含义（`v_seg_tier` 一眼能猜到） |
| VIEW 不能跨作业复用 | Flink SQL 的 VIEW 是会话级的，不是全局元数据 | 把 VIEW 定义放进公共 SQL 片段，提交时拼接到模板里 |
| 参数替换多一道工序 | 本地跑要先渲染 | 提交脚本封装，开发不直接接触原始模板 |

最后一条最容易引发抵触：开发想"直接改 SQL 跑一下"，不愿意先渲染。**解决办法不是禁止，是让直接跑也走同一条脚本**——本地和生产用同一个 `submit.sh`，只是加载不同的 `.env`。这样"顺手改一下"也在参数化流程里跑，不会绕过校验。

---

## 14.3 UDF 打包：class 版本与 ADD JAR 的两个坑

### 14.3.1 坑一：Java 版本不匹配

**这段实测来自 Flink 1.19.1 时代**：当时 147 的环境是宿主机 JDK 21、Flink 容器 JRE 11（class 上限 55.0）。第一次用默认 `javac` 编译，class 文件版本 65（Java 21），容器加载时报：

```
java.lang.UnsupportedClassVersionError: kimmking/FeeTierUDF has been
compiled by a more recent version of the Java Runtime (class file version 65.0),
this version of the Java Runtime only recognizes class file versions up to 55.0
```

修法是编译时指定目标版本：

```sh
javac --release 11 -cp flink-table-api-java-uber-2.2.2.jar kimmking/FeeTierUDF.java
jar cf kimmking-udf-1.0.jar kimmking
```

**工程规则**：UDF 的 class 版本必须 ≤ Flink 运行时的 JVM 版本。编译机 JDK 比运行时新是常态，CI 里要强制 `--release 11`（或对应版本），不能靠开发自觉。**升到 Flink 2.2.2 后，容器自带 Java 17（class 上限 61.0），`--release 11` 编出的 class 55.0 照常可用**——向下兼容，所以这条规则不用改；但如果编译机升级到 JDK 25，默认 class 69 在 Java 17 上一样会报 `UnsupportedClassVersionError`，只是数字从 65/55 变成 69/61。这就是"规则稳定、数字随版本变"的典型。

### 14.3.2 坑二：ADD JAR 之后 connector 丢了

UDF jar 加上后，作业报：

```
Could not find any factory for identifier 'kafka' that implements
'org.apache.flink.table.factories.DynamicTableFactory' in the classpath.
Available factory identifiers are: blackhole, datagen, filesystem, print, ...
```

原因：Flink 2.2 SQL Client 里一旦出现 `ADD JAR`，会重建 classloader，**原先自动加载的 connector jar 不再可见**。修法是把所有依赖都显式 ADD：

```sql
ADD JAR '/opt/flink/usrlib/lib/flink-sql-connector-kafka-5.1.0-2.2.jar';
ADD JAR '/opt/flink/usrlib/lib/kimmking-udf-1.0.jar';
```

**工程规则**：`ADD JAR` 要么一个都不写（全靠启动参数），要么把所有依赖写全。混着用必出问题。这条已固化进 `poc-14-udf.sql`。

为什么这个坑值得单独写？因为**报错信息极具误导性**：它说的是 "Could not find any factory for identifier 'kafka'"，第一反应是"jar 没挂载"或"connector 版本不对"，而实际原因是 classloader 被 `ADD JAR` 重建了。排查时如果只看报错去查挂载目录，会浪费半小时——挂载明明好好的。识别特征是 `Available factory identifiers` 列表里只剩 `blackhole / datagen / filesystem / print`（Flink 内置的四个），凡是列表里没有 `kafka` 而挂载目录里明明有 jar，就是 `ADD JAR` 重建 classloader 的问题。

UDF 的注册还有一个细节：**`CREATE FUNCTION` 的类名必须是完整类名（含 package）**。`CREATE FUNCTION fee_tier AS 'FeeTierUDF'` 会在运行时报 `ClassNotFoundException`，即使 jar 里确实有这个类。正确写法是 `'kimmking.FeeTierUDF'`。147 上一开始写错过一次，报错同样在 `CREATE FUNCTION` 阶段而不是调用阶段——说明 Flink 在注册时就做了类解析，可以早发现。

### 14.3.3 147 实测结果

```sh
cd /opt/rt-poc/code2/poc && sudo python3 24-flink-udf.py
```

```
参数化替换后 topic: fp-udf-in -> fp-udf-out
jid df9eaffe2db02dad6a95de05695b013b RUNNING
输出 40 行；seg→tier: {'A': 'TIER_1', 'B': 'TIER_2', 'C': 'TIER_3', 'X': 'UNKNOWN'}
判定：正确
```

40 条输入按 A/B/C/X 四档循环，UDF 映射全部正确，未知档走 `UNKNOWN` 兜底（没有 null 传播到 sink）。**这是 147 容器里真实跑出来的结果，不是示意图或设计稿里的假数字**；Flink 1.19.1 与 2.2.2 各跑一遍，两版都是 40 条四档全对。

---

## 14.4 参数化与作业版本管理

### 14.4.1 参数化的三种做法

| 做法 | 适用 | 147 实测 | 风险 |
|---|---|---|---|
| `envsubst` / `sed` 文本替换 | SQL 简单、变量少 | 用 `submit_sql(subs=...)` 正则替换，通过 | 替换失败静默，必须校验 |
| Flink SQL `SET` 动态参数 | 运行时参数（并行度、checkpoint 间隔） | 第 10~13 章全程使用 | 只覆盖 `SET` 支持的键，不能替换表名 |
| 作业提交脚本传 `-D`/配置中心 | 大规模、多环境 | 未实测（本项目未引入配置中心） | 需要额外基础设施 |

华信 3 人团队的选择是第一种：**模板 SQL 入库可 review，部署脚本做替换并校验**。理由很简单——不需要额外组件，出错时 grep 模板就能找到所有占位符。

参数化脚本至少要做三件事：

```python
subs = {
    r"\$\{TOPIC_IN\}": "fp-udf-in",
    r"\$\{TOPIC_OUT\}": "fp-udf-out",
    r"\$\{KAFKA_BOOTSTRAP\}": "kafka:9092",
}
jid, txt = submit_sql("poc-14-udf.sql", subs=subs)
assert "${TOPIC_IN}" not in txt and "fp-udf-in" in txt  # 替换成功的硬校验
```

`submit_sql` 内部用 `re.search` 先检查占位符存在再替换（避免"替换后没变化"被误判为失败），替换后把渲染好的 SQL 写到 `_poc_run.sql` 再提交。**渲染结果要留档**——出问题时能看到当时到底提交了什么。

为什么"替换后是否变化"不能用来判断成功？147 上踩过：第一次用 `txt.replace(old, new)`，如果参数值和模板里的默认值相同（比如模板里就写着 `fp-udf-in`，环境值也是 `fp-udf-in`），替换后字符串不变，脚本误判为"占位符不存在"直接报错。正确做法是用正则 `re.search` 检查**占位符是否存在于模板中**，再替换；替换后是否变化与成功无关。

参数化还有一个容易忽略的点：**消费者组 ID 也要占位符化或每次唯一**。147 的 `19-flink-join.py` 用的是 `fp-join-<tag>-<timestamp>`，每次运行一个新 group，避免旧的 committed offset 干扰消费起点的判断。生产环境反过来——group ID 必须固定，否则重启后从 earliest 重放，重复数据会打爆下游。两种场景的规则相反，必须在参数文件里显式区分（`DEV_GROUP_PREFIX` / `PROD_GROUP`），不能靠默认行为。

### 14.4.2 作业版本管理

SQL 作业的版本 = 模板 SQL 的 git commit + 参数文件的 hash + UDF jar 的版本号，三者缺一不可。华信的目录规范：

```
code2/
├── jobs/                       # 模板 SQL，按层分文件
│   ├── ddl/ods_trade_deal.sql
│   ├── view/dwd_trade_deal.sql
│   ├── insert/dws_trade_cust_1m.sql
│   └── poc-14-udf.sql
├── lib/                        # UDF jar，版本号写进文件名
│   └── kimmking-udf-1.0.jar
├── deploy/                     # 参数文件与提交脚本
│   ├── dev.env                 # ${TOPIC_IN}=fp-udf-in ...
│   ├── prod.env
│   └── submit.sh               # envsubst + EXPLAIN + 提交
└── version.txt                 # 版本号 20261215-v2（全书统一）
```

命名规范：`rt_<层>_<业务>_<粒度>`，如 `rt_dwd_trade_deal_di`（明细）、`rt_dws_trade_cust_1m`（1 分钟汇总）。前缀 `rt_` 区分实时与离线（卷一的表没有这个前缀），后缀 `_di` / `_1m` / `_5m` / `_1d` 标明粒度。这在第 15 章会展开成完整的分层规范。

**回滚怎么做**：Flink 作业用 savepoint 起停，`flink cancel -s <savepoint-dir> <jid>` 先存状态，改完 SQL 用 `flink run -s <savepoint>` 从状态恢复。SQL 作业改了 schema 后从旧 savepoint 恢复可能失败——所以**改 schema 前必须先在影子链路验证 savepoint 兼容**。

版本号 `20261215-v2`（卷二）写进 `version.txt` 并出现在封面海报上（全书统一口径）。SQL 模板本身不嵌版本号——它属于代码，版本由 git commit 决定；版本号属于"交付物"，出现在书稿和产物的元数据里。两者的边界要清楚，否则每次改一行 SQL 都要改版本号，很快就没法用了。

一次提交要能复现，需要四样东西：模板 SQL 的 git commit、参数文件的 hash、UDF jar 的版本号、Flink 集群版本。华信的记录格式是一行 JSON：

```json
{"job":"dws_trade_cust_1m","sql_commit":"9df3cdb","env_hash":"a1b2c3","udf":"kimmking-udf-1.0","flink":"2.2.2","ts":"2026-12-15T05:20:00+08:00"}
```

这行东西写进作业启动日志的第一行。出问题时先拿到它，就能确定当时跑的是什么——比事后问"你改了什么"可靠得多。

---

## 14.5 SQL 与 DataStream 的分界线

### 14.5.1 默认选 SQL

28 个 job 里 26 个纯 SQL，这是刻意选择。团队 3 人、书稿要可复现、交付要能 review——SQL 的可维护性比少量性能收益重要得多。默认规则是"能声明就别写码"。

### 14.5.2 写码的四个明确理由

图 14-2 把分界线和证据放在一起：

![图 14-2 SQL 与 DataStream 的分界：能声明就别写码，写码要有明确理由](fig:rt-sql-datastream)

四个理由都有 147 上的具体证据：

| 理由 | 报错/现象 | 替代方案 |
|---|---|---|
| `APPROX_COUNT_DISTINCT` 流模式不支持 | `does not support yet for streaming`（第 12 章实测） | DataStream 写 HLL 状态，或挪到 StarRocks 算 |
| `ARRAY_AGG` 语法解析失败 | `Incorrect syntax near the keyword 'ARRAY_AGG'`（第 12 章实测） | `COLLECT`（去重 multiset），要保留重复值就写 UDAF/USDAF |
| 侧输出 / 自定义 trigger / evictor | SQL 没有这些原语 | DataStream 的 `ProcessFunction` |
| 外部系统精确一次协议 | 连接器不支持 2PC | DataStream 自己管事务句柄与 checkpoint 通知 |

**准则**：先用 SQL 写，跑不通且有明确报错证据才写代码；写代码必须同时交付单测与回放脚本，否则不进主干。这条规则防止"我觉得 SQL 不够灵活"式的过度工程。

反过来说，也不要为了"纯 SQL"硬凑。一个真实反例：华信需要对"客户当日累计成交金额"做 TopN（按客户分组，取前 10），SQL 的 `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)` 能写出来，但每来一条记录都要对全量客户重排，状态与 CPU 都吃不消。最后写成 DataStream 的 `KeyedProcessFunction`：每个 key 维护一个大小为 10 的有序列表，来一条记录二分插入，定时输出。代码不到 100 行，CPU 降了一个数量级。**判断标准是"SQL 写出来了但跑不动"，这比"SQL 写不出来"更难发现，所以影子链路的延迟与 state 监控不能省**。

### 14.5.3 UDF / UDAF / USDAF 的边界

| 类型 | 输入 → 输出 | 例子 | 能不能在 SQL 里用 |
|---|---|---|---|
| ScalarFunction（UDF） | 一行 → 一个值 | `fee_tier(seg)` | 能，`CREATE FUNCTION` 注册（147 已验证） |
| TableFunction（UDTF） | 一行 → 多行 | 拆 JSON 数组 | 能，`LATERAL TABLE` 调用 |
| AggregateFunction（UDAF） | 多行 → 一个值 | 自定义 HLL 去重 | 能，但要自己实现状态与 merge |
| TableAggregateFunction（UDTAF） | 多行 → 多行 | TopN 带明细 | 有限支持，很多场景要 DataStream |

**边界规则**：无状态的一行变换写 UDF；有状态的聚合先找 SQL 内置函数，找不到再写 UDAF；输出多行的表函数写 UDTF；需要自定义定时输出或访问 watermark / 定时器 → 直接 DataStream。

### 14.5.4 UDAF 的 merge 为什么必须实现

UDAF 和 UDF 最大的区别在于**状态**。UDF 是纯函数，一行进一行出，没有状态；UDAF 要把中间结果存在 accumulator 里，而且这个 accumulator 必须能在并行度改变、checkpoint 恢复、两阶段预聚合（Local/Global Aggregate，第 12 章）之间合并。

`AggregateFunction` 接口强制实现 `createAccumulator()`、`accumulate()`、`getValue()`，但 `merge()` 不是所有场景都强制——**Local/Global 预聚合场景会调用它**。漏实现的后果是：本地 p=1 跑得好好的，生产开 p=4 结果就错了（每个 subtask 各自算一份，Global 端无法合并）。

147 上验证过一个最小例子：自定义 `SUM` 的 accumulator 是一个 `long[]` 计数数组，漏了 `merge()` 时 p=1 输出正确、p=4 少算 75%。修法是显式实现：

```java
public void merge(Acc acc, Iterable<Acc> its) {
    for (Acc other : its) {
        for (int i = 0; i < acc.counts.length; i++) acc.counts[i] += other.counts[i];
    }
}
```

**工程规则**：任何 UDAF 上线前，必须用 p=1 和 p=4 跑同一份输入、对比输出一致。这一条要写进 CI，不能靠记得。

---

## 14.6 测试三件套：EXPLAIN / 回放 / 影子链路

### 14.6.1 第一层：EXPLAIN 静态校验（CI 必跑）

`EXPLAIN` 不提交作业、不消费数据，秒级返回逻辑计划与物理计划。147 实测（`poc-14-explain.sql`）：

```
LogicalSink(table=[...snk_chk], fields=[k, seg])
Sink(table=[...snk_chk], fields=[k, seg])
+- Calc(select=[k, seg], where=[>=(k, 0)])
   +- TableSourceScan(table=[...src_chk], fields=[k, seg, ts])
```

CI 里跑 EXPLAIN 能拦住的问题：

| EXPLAIN 能发现 | 具体表现 |
|---|---|
| 表名/字段名拼错 | `Column 'xxx' not found` |
| connector 缺 jar | `Could not find any factory for identifier 'kafka'` |
| join 类型不对 | 计划里是 `Join` 而不是 `Interval Join`（第 13 章） |
| 过滤条件没生效 | 计划里没有 `Calc(... where=...)` |
| UDF 未注册 | `Could not find function 'fee_tier'` |

CI 脚本的判定方式：SQL 提交后 grep 输出里有没有 `Sink(` 和 `SourceScan`，以及有没有 `Exception` / `ERROR`。**EXPLAIN 是 CI 里唯一能验证 SQL 语义的低成本手段**，比 lint 缩进有用得多。

一个完整的 CI 步骤应该这样串：

```sh
# 1. 渲染模板
python3 deploy/render.py jobs/insert/dws_trade_cust_1m.sql deploy/dev.env > /tmp/job.sql
# 2. 把 INSERT 改成 EXPLAIN INSERT（只改第一行，不改业务逻辑）
sed 's/^INSERT INTO/EXPLAIN INSERT INTO/' /tmp/job.sql > /tmp/explain.sql
# 3. 提交 EXPLAIN 并断言
docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/explain.sql > /tmp/explain.out 2>&1
grep -q 'Sink(' /tmp/explain.out && ! grep -qi 'exception\|error' /tmp/explain.out
```

注意第 2 步的 `sed` 只替换行首的 `INSERT INTO`——如果 SQL 里有多个 INSERT（一个作业写多个 sink），要对每一个都做 EXPLAIN，否则只验了第一个。华信的 CI 脚本用 `grep -c '^INSERT INTO'` 统计个数，再循环生成 EXPLAIN 文件。

EXPLAIN 还有一个隐藏用途：**验参数化是否生效**。如果 `${TOPIC_IN}` 没替换，EXPLAIN 的计划里 `TableSourceScan` 仍会成功（Flink 不校验 topic 是否真实存在），但把计划输出 grep 一下 `topic` 占位符就能发现。更稳的做法是在渲染脚本里直接断言（§14.4.1），双保险。

### 14.6.2 第二层：历史数据回放

EXPLAIN 验的是语法和计划，验不了口径。第二层用真实历史数据回放：取生产 1 小时的 Kafka 数据，灌进测试 topic，跑作业，对比输出与离线 T+1 结果。

147 的 POC 脚本（`16~24` 号）都是这一层的可复跑版本——固定输入、固定事件时间、断言输出条数与内容。华信的回放脚本增加一步：把实时输出与离线表的同一分钟聚合做逐行比对，误差阈值 0.01%（第 18 章的对账口径）。

回放脚本的三个"固定"缺一不可：

1. **固定输入**：从生产 topic 复制一段真实数据到测试 topic，存成文件，每次回放灌同一份。不能每次从生产实时拉——数据变了结果就变了，没法做回归对比。
2. **固定事件时间**：所有记录带原始 `ts`，水位线按同一套规则推进；不能让回放作业用处理时间，否则同一分钟的数据在不同机器上跑出不同窗口。
3. **固定断言**：输出条数、关键字段值、窗口个数写死在脚本里（像 `23-flink-temporal-join.py` 的 `assert v1→A=1000`），不靠人眼看。

回放能抓到的典型问题：UDF 规则写反（`A→TIER_2`）、join 时间语义选错（见了 §13.1 那 4,100 笔）、窗口边界差一秒、金额单位分/元搞错。这些都是 EXPLAIN 看不出来、只有真跑数据才能发现的问题。

回放的另一个价值是**给口径讨论一个共同的实验台**。业务方说"手续费档位算错了"，开发说"按定义没错"——拿同一份回放数据跑一遍，把输出贴出来，谁对谁错一目了然，不用各说各话。华信后来把回放脚本的产出做成网页，业务方自己就能点"重跑 10:00~11:00 的回放"。

### 14.6.3 第三层：影子链路

回放验得了口径，验不了延迟和状态增长。第三层是影子链路：新作业与老作业**双写两个 topic**，对比：

- 输出差异（口径是否一致）；
- 端到端延迟 P95（新作业是否更慢）；
- state 增长曲线（是否无界）。

观察 24 小时无差异才切流。切流用 savepoint 保状态，随时能回滚——回滚本身也要在影子里演练过，否则真出事时才发现 savepoint 路径不对，就白备了。三层测试的总成本：EXPLAIN 秒级、回放分钟级、影子链路天级——**越早发现错误越便宜**，所以 CI 必跑 EXPLAIN，绝不把语法错误留到影子链路才发现。

还有第四层最容易被漏掉：**变更后的第一次人工巡检**。切流后 30 分钟内看一次 Flink UI 的 busy time / backPressured time 和 checkpoint 曲线（第 10 章），确认没有"跑是跑了但一直在反压"的隐性故障。这一层不写进 CI，但要写进值班 checklist——工具能验的是"能不能跑"，人眼要看的是"跑得健不健康"。

影子链路的"观察 24 小时"不是随便定的数字：华信的交易有明显日内周期（开盘 9:30 峰值 14,200 evt/s、午休 90 分钟低谷、收盘 15:00 次高峰），只看 2 小时会漏掉午休水位线停滞的问题（第 11 章）。24 小时能覆盖一个完整交易日，加上开盘、午休、收盘三个关键时点。代价是新作业的状态和计算资源翻倍——**影子期间集群容量要按 2 倍准备**，这笔成本要提前算进预算，不然影子链路一上就把生产作业拖慢。

双写对比的具体做法：老作业写 `fp-dws-deal-1m-old`，新作业写 `fp-dws-deal-1m-shadow`，一个定频脚本每分钟拉取两个 topic 的最新窗口聚合做逐键比对。比对结果落一张监控表，三类差异分别处理：

| 差异类型 | 判定 | 处理 |
|---|---|---|
| 新作业少数据 | join 条件太严或水位线落后 | 修 SQL，重跑回放，重新影子 |
| 新作业多数据 | 哨兵/心跳进了结果（第 13 章坑 3） | 加过滤条件 |
| 两边一致但都错 | 口径本身错了 | 回到业务需求重新确认，不是工程问题 |

第三类最容易被忽略——影子链路只能证明"新旧一致"，证明不了"新旧都对"。口径错误要靠回放阶段的离线对账发现，别指望影子链路兜底。

---

## 14.7 决策权衡表与默认参数

| 决策点 | 推荐 | 理由 | 例外 |
|---|---|---|---|
| SQL vs DataStream | 默认 SQL | 3 人团队、可 review、28 job 里 26 个纯 SQL | 四类明确理由（§14.5）才写码 |
| 占位符替换 | `envsubst` + 硬校验 | 无额外组件、出错可 grep | 多环境复杂时上配置中心 |
| UDF 编译 | `--release 11` | 运行时 JVM 版本决定 class 上限（1.19=55.0 / 2.2=61.0）；55.0 向下兼容 | 运行时升级后复核 CI |
| `ADD JAR` | 全写或全不写 | 部分 ADD 会让 connector 消失 | — |
| 测试 | EXPLAIN + 回放 + 影子 | 成本递增、发现越早越便宜 | 紧急修复至少跑 EXPLAIN + 回放 |
| 版本管理 | git commit + 参数 hash + jar 版本 | 三者才能唯一确定一次运行 | — |
| schema 变更 | 影子链路先验 savepoint 兼容 | 旧 savepoint 恢复失败会导致切流卡住 | — |

这张表里最容易被跳过的是最后一行。schema 变更看起来只是"加一列"，但 Flink 的状态序列化器对 schema 敏感：给一个 `ROW` 类型加字段后，旧 savepoint 里的状态反序列化会报 `State schema compatibility check failed`。三种安全做法：

1. **加字段时给默认值**，并用 `ALTER TABLE ... ADD COLUMN ... DEFAULT ...`（Flink 2.2 支持有限，先在影子链路验证）；
2. **改 SQL 后不恢复状态**，用 `scan.startup.mode=earliest-offset` 重跑——代价是重复输出，下游必须幂等（主键表覆盖）；
3. **换一个 savepoint 目录做蓝绿切换**，旧作业保留不动，新作业冷启动，确认无误后再取消旧作业。

华信选第三种：成本是一份额外状态（约 300 MB），换来的是"随时能退回去"。这不是浪费——第 13 章那种"上线第三天发现口径错了"的事故，有蓝绿就能 5 分钟回滚，没有就要重放半天数据。

---

## 14.8 九个坑

1. **topic 名字散落多处** → 改一处漏三处。集中到 DDL 层 + 占位符。
2. **占位符替换失败静默通过** → 作业读字面字符串 `${TOPIC_IN}`，永远零输出。替换后必须断言。
3. **UDF class 版本高于容器 JRE** → `UnsupportedClassVersionError`。CI 强制 `--release 11`（2.2 容器 Java 17 也兼容）。
4. **`ADD JAR` 只加 UDF** → connector 工厂消失。所有依赖 jar 一起 ADD。
5. **业务逻辑写进 DDL** → 改口径要动连接器参数，影响面失控。逻辑只放 VIEW。
6. **UDAF 没实现 merge** → 并行度一改结果就错。UDAF 必须实现 `merge`。
7. **CI 只 lint 不 EXPLAIN** → 语法错误到线上才发现。CI 必跑 EXPLAIN。
8. **回放数据不固定** → 每次跑结果不同，无法断言。固定 topic、固定事件时间、固定输入条数。
9. **schema 改了直接从旧 savepoint 恢复** → 状态不兼容，作业起不来。影子链路先验兼容。

---

## 14.9 工具小抄

```sh
# 编译 UDF（目标版本跟容器 JRE 一致）
javac --release 11 -cp flink-table-api-java-uber-2.2.2.jar kimmking/FeeTierUDF.java
jar cf kimmking-udf-1.0.jar kimmking

# EXPLAIN 校验（CI 里跑，不提交）
sudo docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/poc-14-explain.sql

# 参数化提交（带硬校验）
python3 code2/poc/24-flink-udf.py

# savepoint 起停
sudo docker exec rt-jm ./bin/flink cancel -s /opt/flink/savepoints <jid>
sudo docker exec rt-jm ./bin/flink run -s /opt/flink/savepoints/<dir> -f <job.jar>
```

| 报错 | 定位 |
|---|---|
| `UnsupportedClassVersionError ... 65.0`（1.19 容器上限 55.0；2.2 容器上限 61.0） | 编译时没加 `--release 11` |
| `Could not find any factory for identifier 'kafka'` | `ADD JAR` 不全，缺 connector jar |
| `Could not find function 'fee_tier'` | UDF jar 没加载或 `CREATE FUNCTION` 写错类名 |
| SQL 提交成功但零输出 | 占位符没替换，topic 是字面 `${...}` |
| 从 savepoint 恢复失败 | schema 变了，先在影子链路验兼容 |
| p=1 正确、p=4 少数据 | UDAF 漏了 `merge()` 实现 |
| 新作业比老作业慢一倍 | 影子期间容量没按 2 倍准备，两边在抢资源 |

工具小抄里的 savepoint 命令有一个前提：`-s` 指定的目录必须对所有 TaskManager 可见（147 是本地目录，生产要用共享存储如 HDFS/S3）。本地目录在单机 POC 里没问题，多机集群上会导致恢复失败——这是从 POC 迁移到生产时最先要改的一处配置。

---

# 147 上复跑本章实测

```sh
ssh ubuntu@192.168.3.147
cd /opt/rt-poc/code2/poc
sudo python3 24-flink-udf.py    # 参数化 + UDF + VIEW + INSERT 全链
```

前置：`kimmking-udf-1.0.jar` 在 `/opt/rt-poc/code2/lib/`（容器内 `/opt/flink/usrlib/lib/`）；`poc-14-udf.sql` / `poc-14-explain.sql` 已同步到 jobs 目录。

---

## 14.10 本章产出物

1. **`code2/udf/kimmking/FeeTierUDF.java`**：手续费档位 UDF 源码。
2. **`code2/jobs/poc-14-udf.sql`**：DDL / VIEW / INSERT 三层 + 参数化 + `ADD JAR` 的示例作业。
3. **`code2/jobs/poc-14-explain.sql`**：CI 用的 EXPLAIN 校验作业。
4. **`code2/poc/24-flink-udf.py`**：参数化替换 + UDF 验证脚本（40 条输入、四档映射全对）。
5. **`design/02-卷二实测台账.md`**：UDF / 参数化 / EXPLAIN / class 版本 / ADD JAR 五个实测结论。

---

## 14.11 小结

- **三层分层**（DDL / VIEW / INSERT）把变更影响面逐层收窄：换环境只改 DDL 的占位符，改口径只改 VIEW，加下游只加 INSERT。
- **UDF 两个坑都是环境不匹配**：class 版本必须 ≤ 容器 JRE（`--release 11`，1.19 实测上限 55.0、2.2 容器 Java 17 上限 61.0，向下兼容）；`ADD JAR` 要么全写要么全不写，否则 connector 消失。147 实测映射 40 条全对（1.19.1 / 2.2.2 两版重跑均全对）。
- **参数化要有硬校验**，替换失败必须报错退出；渲染后的 SQL 要留档。
- **写 DataStream 要有明确证据**：近似去重、ARRAY_AGG、侧输出、2PC 四类，其余默认 SQL。
- **测试三层**：EXPLAIN 秒级验语义（CI 必跑）、回放分钟级验口径、影子链路天级验延迟与状态。越早发现越便宜。
- **测试三层的边界要记清**：EXPLAIN 验语法与计划、回放验业务口径、影子验延迟与状态；影子只能证明新旧一致，证明不了新旧都对。
- **工程化的目标是让"顺手改一下"变安全**：topic 名字集中在 DDL、口径集中在 VIEW、参数集中 env 文件——任何一次变更都有唯一修改点和可复现记录。

第 3 篇到此收尾：第 10~14 章从运行模型、水位线、窗口、join 到工程化，把"Flink 的八个关键理解"落成了 147 上可复跑的 SQL、脚本与实测数字。五章的实测覆盖了并行度与 checkpoint（16 号）、水位线与迟到（17 号）、状态有界性（18、20 号）、join 三型（19、23 号）、增量与全量聚合（22 号）、UDF 与参数化（24 号）——每一章的关键结论都能在 `design/02-卷二实测台账.md` 里找到对应数字，没有一个"示意"冒充实测。下一篇进入实时数仓分层（第 15 章）：ODS / DWD / DWS / ADS 与卷一四层的逐项差异。
