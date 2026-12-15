# 第 5 章　CDC 工具实战：Flink CDC / SeaTunnel / Debezium

> 本章要解决的问题：**三个工具都能把 binlog 变成事件流，选错的代价不在功能，而在两年后的运维账单。**
> 读完本章，你应该能回答：三者各自的定位与边界在哪；Flink CDC 3.7 的 pipeline 与 SQL 两种写法怎么选；一个"3 张表 → Kafka"的最小链路，有哪五个配置项是必须显式写、不写就出错。

---

## 5.1 三家公司，三种选择，三种结局

2023 到 2025 年，我见过三个规模相近的券商实时项目，分别选了三个工具。

**A 券商：Debezium + Kafka Connect。** 选它的理由很正当——生态最广、文档最全、公司里已经有一套 Kafka。上线顺利，18 个月后的问题出在 Connect 集群：42 个 connector 跑在 6 个 worker 上，一次 rebalance 让 40 个 connector 同时重启，位点回退，重复消费了 20 分钟的数据。运维临时写了个脚本停掉一半 connector 才恢复。**Debezium 本身没问题，问题在"Connect 是另一个分布式系统，而团队只招了会 Kafka 的人"。**

**B 券商：SeaTunnel。** 选它的理由也很正当——批流一体，一套配置同时跑历史和实时，插件多（支持 100+ 数据源）。上线也顺利。问题是 CDC 的**增量阶段延迟**：SeaTunnel 的 CDC source 在低流量时延迟比 Flink CDC 高一个数量级，需要专门调 `checkpoint.interval` 与 `poll.interval`。他们花了两周才把延迟压到 1 秒内，而这两周里业务方一直在问"为什么大屏要等 8 秒"。

**C 券商：Flink CDC。** 华信走的就是这条。选它的理由比较实际——**实时链路的下游本来就是 Flink**，CDC 只作为 source 接进来，不引入第六个组件。三年下来的主要麻烦是版本迭代快（3.x 之后 pipeline 与 SQL 两套 API），以及当整库同步的表多起来之后，一个 YAML 文件变成了 800 行。

三种结局没有"谁对谁错"，但有一个共同的规律：**决定成败的不是工具的数据抽取能力，是"这个工具在你的组织里，由谁运维"。**

---

## 5.2 三者定位：先看边界，再看功能

| 维度 | Flink CDC | SeaTunnel | Debezium |
|---|---|---|---|
| **定位** | 流计算框架的 source + 独立的整库同步 pipeline | 批流一体的数据集成平台 | 纯变更流捕获（CDC 引擎） |
| **部署形态** | Flink 集群（JM + TM） | SeaTunnel 引擎（Zeta）或提交到 Flink/Spark | Kafka Connect 集群，或嵌入式（Debezium Engine） |
| **核心优势** | 与 Flink 生态无缝；增量快照无需锁表 | 一个配置跑批和流；插件覆盖最广 | 生态最成熟；输出格式（`debezium-json`）是事实标准 |
| **全量 + 增量** | `scan.incremental.snapshot`，无锁、可断点 | 支持，但需配 checkpoint | 快照 + 增量（`initial`/`schema_only` 等模式） |
| **Schema 变更** | 3.x 支持 schema evolution | 支持，靠元数据获取策略 | 部分支持，多数场景要下游容忍 |
| **延迟（POC 实测/经验）** | 增量 2~64 ms（第 3 章实测） | 低流量下 0.5~8 s，需调参 | 增量 10~100 ms（取决于 Connect 任务数） |
| **运维对象** | Flink 集群 + Checkpoint 存储 | SeaTunnel 引擎 + 元数据库 | Connect 集群 + Schema Registry（可选） |
| **适合谁** | 已有 Flink 的团队；下游就是流计算 | 同时有大量批任务要迁的团队 | 只需要"把变更扔进 Kafka"，不做计算 |

一句话总结三者的分工：

- **Flink CDC 是"计算框架自带的采集能力"**，它的价值在"采集完就能算"；
- **SeaTunnel 是"数据集成平台"**，它的价值在"批和流用同一套配置"；
- **Debezium 是"CDC 引擎"**，它的价值在"标准化"，它不管你怎么算。

![图 5-1 三个工具的定位与边界](fig:rt-cdc-tools)
### 5.2.1 为什么华信选 Flink CDC

三条理由，没有一条是"它最好"：

1. **下游就是 Flink。** 实时链路的计算层已经定了 Flink（第 2 章架构），CDC 作为 source 接进来，不新增组件；用 Debezium 就要多维护一套 Connect 集群。
2. **增量快照不锁表。** 8 亿行的 `trade.deal` 初始化，不能停交易；Flink CDC 3.7 的 `scan.incremental.snapshot` 是唯一不需要 `FLUSH TABLES WITH READ LOCK` 的方案（第 4 章详述）。
3. **SQL 能覆盖 80% 的场景。** 28 个实时作业里 21 个是纯 SQL，CDC source 在 SQL 里就是一张表，学习成本为零。

**何时会推翻这个选择**：如果哪天需要接 30 种异构数据源（Oracle、DB2、SQL Server、MongoDB、达梦），SeaTunnel 的插件覆盖优势会盖过"与 Flink 无缝"这一点。券商的老系统里，这个场景很常见。

### 5.2.2 三个工具的一天

功能表看不出差别，把三个团队的一天写出来就清楚了。同样一件事：**有个作业延迟变高了，要查。**

**Flink CDC 的一天**：

```sh
flink list                                   # 找到作业
flink list -r | grep RUNNING
curl .../metrics?get=...currentFetchEventTimeLag  # 先看源端延迟
```

如果 `fetch_lag` 大 → 源端/大事务/网络；如果 `emit_lag` 大 → 算子/sink 反压。**两三个命令能定位到"哪一段"**，因为 Flink 的指标体系是统一的，source、算子、sink 都在同一个 Web UI 里。

**SeaTunnel 的一天**：

```sh
sh bin/seatunnel.sh --config job.conf -m local   # 本地复现
sh bin/seatunnel.sh -l                            # 看作业列表
```

要判断"延迟高"是 source 的 `poll.interval`、还是 checkpoint 拖的、还是 sink 慢，得分别看 SeaTunnel 的日志和它的 checkpoint 记录。**中间少一个统一的指标视图**，定位靠经验。

**Debezium 的一天**：

```sh
curl localhost:8083/connectors                          # 有哪些 connector
curl localhost:8083/connectors/cdc-trade-deal/status    # 状态
curl localhost:8083/connectors/cdc-trade-deal/tasks/0/status
```

前面几层（connector 状态）看起来清楚，但**"延迟"这件事 Connect 不直接给你**。你得去比"当前 binlog 位点"与"connector 提交的 offset"，或者看 Kafka 的 consumer lag——而 consumer lag 里混着下游消费慢的因素。一次典型的排查路径是：Kafka lag → 是不是 Connect 慢 → 是不是 source 慢 → 是不是 MySQL 大事务，**四层跳转**。

这就是"运维成本"的实质：**不是装起来多难，是出事时能不能三步内定位。** 华信选 Flink CDC，一半原因在这里。

---

## 5.3 Flink CDC 3.7：pipeline 与 SQL 两套写法

3.x 之后 Flink CDC 有两种使用方式，很多人分不清该用哪个。

| 写法 | 形态 | 适合 | 不适合 |
|---|---|---|---|
| **pipeline（YAML）** | 独立的整库同步工具，`flink-cdc.sh pipeline.yaml` | 整库/多表同步到 Kafka/StarRocks/Paimon，不做复杂计算 | 需要 join、聚合、多流合并 |
| **SQL（Flink SQL）** | CDC 作为 source，写 SQL | 需要计算、清洗、路由 | 纯同步（要写一堆 DDL 太啰嗦） |

判断标准很简单：**同步过程中要不要"算"？** 不算 → pipeline；要算 → SQL。两者也可以混用：pipeline 把表同步到 Kafka，Flink SQL 再消费 Kafka 做计算。

### 5.3.1 pipeline YAML 逐行讲

下面这份配置是华信 `trade` 库 3 张表同步到 Kafka 的生产版本，按行解释关键项：

```yaml
source:
  type: mysql
  name: MySQL Source
  hostname: 10.20.3.147          # 只读从库，不连主库
  port: 3306
  username: cdc_user
  password: ${CDC_PWD}           # 从环境变量读，不写明文
  tables: trade\.(deal|account|position)   # 正则，只接 3 张
  server-id: 5401-5404           # 段长 ≥ 并行度（第 3 章 §3.4.5）
  server-time-zone: Asia/Shanghai          # 不写就按 UTC
  scan.incremental.snapshot.chunk.size: 8096
  scan.snapshot.fetch.size: 1024
  connect.timeout: 30s
  connect.max-retries: 3
  connection.pool.size: 5
  heartbeat.interval: 10s
  debezium.snapshot.locking.mode: none     # 无锁快照，不给源库加锁

sink:
  type: kafka
  name: Kafka Sink
  properties.bootstrap.servers: kafka-1:9092,kafka-2:9092,kafka-3:9092
  properties.enable.idempotence: true
  properties.acks: all
  properties.compression.type: lz4
  value.format: debezium-json             # 跨系统通用，保留 op 与 before/after

route:
  - source-table: trade.deal
    sink-table: rt-trade-deal
  - source-table: trade.account
    sink-table: rt-trade-account
  - source-table: trade.position
    sink-table: rt-trade-position

pipeline:
  name: cdc-trade-to-kafka
  parallelism: 4              # 与 server-id 段长（4）一致
  local-time-zone: Asia/Shanghai
```

六个**必须显式写、不写就出错**的项：

| 项 | 不写的后果 |
|---|---|
| `server-id` | 与已有从库冲突，或两个作业互踢（第 3 章 §3.4.5） |
| `server-time-zone` | 时间差 8 小时（第 6 章坑 5） |
| `scan.incremental.snapshot.chunk.size` | 默认值在大表上会让快照分片过少，并行度用不满 |
| `debezium.snapshot.locking.mode` | 默认可能加全局锁，交易时段执行会锁库 |
| `value.format: debezium-json` | 默认 `json` 会丢 `op`，下游删不掉数据（第 6 章坑 1） |
| `properties.acks: all` | 默认 `1`，broker 挂掉会丢消息 |

pipeline 模式的代价：**它把"同步"变成了一个独立的部署单元**。3 张表一个 YAML 还好，46 张表时你会有"一个大 YAML"或"十几个小 YAML"的选择——前者改一行要回归全部，后者要管十几个进程。

### 5.3.3 schema 变更在 pipeline 里的三个开关

3.x 的 pipeline 把 schema 演进做成显式开关，很多团队不知道它们存在，于是默认行为成了事故来源：

```yaml
pipeline:
  schema.change.behavior: evolve      # 默认值；可选 evolve / try_evolve / lenient / ignore / exception
```

| 取值 | 行为 | 适合 |
|---|---|---|
| `evolve` | 自动把新列加到下游 | 加列场景（最常见） |
| `try_evolve` | 尝试演进，失败就跳过该事件 | 半自动，下游能力不确定时 |
| `lenient` | 新列忽略，不报错 | 下游完全不想改（但会静默少列） |
| `ignore` | 所有变更忽略（表结构按初始的） | 只在结构绝对稳定时用 |
| `exception` | 任何变更都抛异常 | 最严，适合金融核心表 |

一个具体建议：**核心交易表用 `exception`，周边表用 `evolve`**。理由和"破坏性 DDL 要停机"一致——核心表的列变了，下游一定有人算错，宁可不跑。

### 5.3.2 SQL 写法：POC 里实跑的那条

第 3 章的延迟数据、本章的表结构，都来自这条 SQL（`code2/jobs/cdc-deal-to-kafka.sql`，在 147 上跑通）：

```sql
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '2';
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'cdc-trade-deal-to-kafka';

ADD JAR '/opt/flink/usrlib/lib/flink-sql-connector-mysql-cdc-3.7.0-2.2.jar';
ADD JAR '/opt/flink/usrlib/lib/flink-sql-connector-kafka-5.1.0-2.2.jar';
-- CDC source 内部走 JDBC 连库，uber jar 里不含驱动，必须单独加载
ADD JAR '/opt/flink/usrlib/lib/mysql-connector-j-8.4.0.jar';

CREATE TABLE src_deal ( ... PRIMARY KEY (deal_id) NOT ENFORCED )
WITH (
  'connector'   = 'mysql-cdc',
  'hostname'    = 'mysql',
  'username'    = 'cdc_user',
  'password'    = 'cdc_pwd_2026',
  'database-name' = 'trade',
  'table-name'  = 'deal',
  'server-id'   = '5401-5404',
  'scan.incremental.snapshot.enabled' = 'true',
  'scan.incremental.snapshot.chunk.size' = '8096',
  'scan.snapshot.fetch.size' = '1024',
  'scan.startup.mode' = 'initial',
  'heartbeat.interval' = '10s',
  'debezium.snapshot.locking.mode' = 'none'
);
```

四个在 POC 里真实踩到的坑，全都会在第一次部署时出现：

| 现象（报错原文） | 原因 | 解法 |
|---|---|---|
| `ClassNotFoundException: com.mysql.cj.jdbc.Driver` | `flink-sql-connector-mysql-cdc` 是 uber jar，但不含 JDBC 驱动 | `ADD JAR mysql-connector-j-8.4.0.jar` |
| `The Kafka table ... with 'json' format doesn't support defining PRIMARY KEY constraint` | Kafka 表不能声明主键（无法保证"一主键一条"） | 去掉 sink 的 `PRIMARY KEY` |
| `Table sink ... doesn't support consuming update and delete changes` | CDC 产出 changelog（+I/-U/+U），Kafka append 格式只收 +I | 用 `debezium-json`，或 `upsert-kafka` |
| `Failed to create directory for shared state: file:/opt/flink/ckp/...` | Checkpoint 目录权限（卷挂载属 root，容器内是 flink 用户） | `chown -R 9999:9999` 卷目录 |

第一条最容易浪费半天：报错在作业提交几十秒后才出现，日志在 TaskManager 里，容易被当成"网络问题"。

### 5.3.3 一个必须知道的输出格式细节

POC 里用 `debezium-json` 输出后，Kafka 里的消息长这样：

```json
{"before":null,
 "after":{"deal_id":900000002389,"price":33.89,"amount":3.0501E+5,"fee":91.5,
          "trade_time":"2026-12-15 10:09:49.389","status":2},
 "op":"c"}
```

两个要命的细节：

**① `DECIMAL` 变成了科学计数法**：`amount`（`DECIMAL(18,2)`）输出成 `3.0501E+5`。下游按 double 解析会丢精度（金额差几分钱，对账就平不了）。解法是在 sink 端显式定义 `DECIMAL(18,2)` 并在下游按 decimal 解析；用 `json` 格式（而非 `debezium-json`）时这个问题不存在，但会丢 `op`。

**② `proc_time` 与 `trade_time` 差 8 小时**：容器默认 UTC，`proc_time` 是 UTC，`trade_time` 是源库里的 `DATETIME` 字面量。这个差值在 POC 里是 8 小时整，正是第 6 章坑 5 的现场。

这两条都不报错，都靠"看一条消息"发现。**上线前强制看一眼 Kafka 里的第一条消息**，应该写进 checklist。

---

## 5.4 SeaTunnel：与卷一第 9 章的衔接

卷一第 9 章用 SeaTunnel 做过 MySQL 到 Hive 的批量同步（`book/part2/09-*`）。同一个工具能不能顺便把 CDC 也做了？能，而且很自然：

```hocon
env {
  parallelism = 4
  job.mode = "STREAMING"
  checkpoint.interval = 10000     # 10 秒；CDC 延迟的下限由它决定
}

source {
  MySQL-CDC {
    base-url = "jdbc:mysql://10.20.3.147:3306/trade"
    username = "cdc_user"
    password = "${CDC_PWD}"
    table-names = ["trade.deal", "trade.account", "trade.position"]
    startup.mode = "initial"
    server-id = "5501-5504"
    server-time-zone = "Asia/Shanghai"
  }
}

sink {
  Kafka {
    bootstrap.servers = "kafka-1:9092"
    topic = "rt-trade-deal"
    format = "canal_json"          # 或 debezium_json
  }
}
```

SeaTunnel 的优势在"一套配置、两种模式"：把 `job.mode` 从 `STREAMING` 改成 `BATCH`，同一个 source 就变成了全量同步。这对"先跑一次全量、再切成流"的场景很省事。

代价是**延迟的下限由 `checkpoint.interval` 决定**。10 秒的 checkpoint 意味着最坏情况下数据在 source 里等 10 秒。Flink CDC 的增量阶段不等 checkpoint（它持续读、持续发），这是两者在"低延迟"上的本质差异。

一个可操作的判据：

| 你的 SLO | 选择 |
|---|---|
| 秒级（1~3 s） | 两者都行；SeaTunnel 要把 `checkpoint.interval` 调到 2 s 以内，代价是 checkpoint 变多 |
| 亚秒级（< 1 s） | Flink CDC（或 Debezium），SeaTunnel 的引擎模型不适合 |
| 分钟级（T+1 分钟） | SeaTunnel 更省事（批流一套配置） |

---

## 5.5 Debezium + Kafka Connect：生态最广，运维最重

Debezium 是 CDC 领域的"事实标准"，`debezium-json` 这个格式名就是它定义的（Flink 的 `debezium-json` 与它兼容）。

它的架构决定了运维成本：

```
MySQL binlog → Debezium connector（跑在 Kafka Connect worker 里）
             → Kafka topic（debezium 格式）
             → 下游（Flink / StarRocks / 另一个 Connect sink）
```

三个组件、两套分布式系统（Kafka + Connect）。好处是"CDC 与消费完全解耦"——下游挂了不影响采集；坏处是"多一套要运维的集群"，且 Connect 的 rebalance 是个独立的故障源（5.1 节 A 券商的 20 分钟重复消费就是这么来的）。

**什么时候值得上 Debezium**：

| 场景 | 建议 |
|---|---|
| 只需要"变更进 Kafka"，下游有多个异构消费方（Flink、ES、ClickHouse、数据订阅 API） | Debezium（解耦最好） |
| 已有 Kafka Connect 集群在跑别的 connector | Debezium（复用） |
| 下游就是 Flink，且表不多（< 50 张） | Flink CDC（少一层） |
| 需要接 Oracle（LogMiner/XStream） | Debezium（Flink CDC 的 Oracle 支持较新） |

**Connect 的三个运维要点**（A 券商的血泪）：

1. **worker 数量与 connector 数要匹配**：一个 worker 挂了，其上的 connector 全部 rebalance，期间位点可能回退。规则：connector 数 / worker 数 ≤ 6。
2. **`offset.storage.topic` 的副本数 ≥ 3**：位点存在 Kafka topic 里，这个 topic 丢了等于位点全丢。
3. **单条消息超过 `max.request.size` 时不要直接调大**：先查是不是 BLOB 表（第 6 章坑 6）。

一个最小的 connector 配置（`POST /connectors` 的 body）：

```json
{
  "name": "cdc-trade-deal",
  "config": {
    "connector.class": "io.debezium.connector.mysql.MySqlConnector",
    "database.hostname": "10.20.3.147",
    "database.port": "3306",
    "database.user": "cdc_user",
    "database.password": "${CDC_PWD}",
    "database.server.id": "6401",
    "topic.prefix": "rt",
    "database.include.list": "trade",
    "table.include.list": "trade.deal,trade.account,trade.position",
    "schema.history.internal.kafka.bootstrap.servers": "kafka-1:9092",
    "schema.history.internal.kafka.topic": "schema-changes.trade",
    "snapshot.mode": "initial",
    "decimal.handling.mode": "string",
    "time.precision.mode": "connect",
    "transforms": "unwrap",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.drop.tombstones": "false",
    "transforms.unwrap.delete.handling.mode": "rewrite"
  }
}
```

三个必须注意的配置项，每一个都对应一个坑：

| 配置 | 默认 | 为什么要改 |
|---|---|---|
| `decimal.handling.mode` | `precise`（base64） | 默认用 `org.apache.kafka.connect.data.Decimal` 编码成 base64，下游看不懂；改 `string` 直接用十进制字符串 |
| `schema.history.internal.kafka.topic` | 必填 | DDL 历史存在这个 topic 里，**它是位点的一部分**；重建它等于丢失表结构演进历史 |
| `transforms.unwrap.type` | 不配 | 不配就是 `before/after/op` 的原始格式（Flink 能读）；配了 `ExtractNewRecordState` 就变成"扁平化 + 可带删除标记"，下游更省事，但 `before` 丢了 |

**最后一行是个关键取舍**：`ExtractNewRecordState` 把 `{"before":...,"after":...,"op":...}` 拍平成只有 `after` 的字段。好处是下游不用解套娃；坏处是**你永远失去了 before 镜像**——第 6 章坑 4（主键更新）就再也检测不出来了。

所以如果下游需要"变更前后对比"（对账、审计、主键变更检测），**不要用 unwrap**。这也是我在 POC 里选 `debezium-json` 而不是 `json` 的原因：保留 before/after 是能不能自证正确的前提。

---

## 5.6 完整案例：trade 三张表 → Kafka

POC 里跑通的最小链路（`code2/`），端到端用时不到 10 分钟：

```sh
cd code2
docker compose up -d mysql kafka jobmanager taskmanager

# 1. 建表 + 造数（200 万行）
docker exec -i rt-mysql mysql -uroot -proot123 < sql/01-schema.sql
docker exec -i rt-mysql mysql -uroot -proot123 < sql/03-cdc-user.sql
BATCHES=1 sh loadgen/gen-deal.sh

# 2. 提交 CDC 作业（MySQL -> Kafka）
docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/cdc-deal-to-kafka.sql

# 3. 验证：Kafka 里应该有 200 万条 op=c 的消息
docker exec -i rt-kafka kafka-run-class.sh kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 --topic rt-trade-deal
```

实测输出（第 3 章、本章的数据都来自这里）：

| 项 | 结果 |
|---|---|
| 快照 200 万行 | 全部写入 Kafka，`op=c` |
| 分区分布 | `0:102224 / 1:97776 / 2~5:0` ← 只有 2 个分区有数据 |
| 增量延迟（低流量） | `fetch_lag` 2~62 ms，`emit_lag` 16~64 ms |
| 消息体积 | 单条约 300 字节（15 列，含 before=null） |

**分区只用了 2 个**这件事值得单说：`sink.partitioner='fixed'` 让每个 sink 并行实例固定写一个分区，并行度 2 就只用 2 个分区。生产上如果 topic 有 6 个分区、作业并行度 2，**4 个分区永远空着**，下游按分区并行消费时也只用得上 2 个。正确做法是 `sink.partitioner='default'`（按 key 哈希）或把并行度调到与分区数一致。

这一条在 POC 里无害（数据量小），在生产上是"为什么 Kafka 消费上不去"的常见原因。

### 5.6.1 再往下游：Kafka → StarRocks

端到端到 StarRocks 只需要再加一张表。这是标准写法（`code2/jobs/kafka-to-starrocks.sql`）：

```sql
-- 从 Kafka 读 debezium-json，直接 upsert 进 StarRocks
CREATE TABLE kafka_deal (
  deal_id     BIGINT,
  account_id  BIGINT,
  symbol      STRING,
  price       DECIMAL(12,3),
  qty         INT,
  amount      DECIMAL(18,2),
  trade_time  TIMESTAMP(3),
  status      INT,
  PRIMARY KEY (deal_id) NOT ENFORCED   -- 必须声明，否则接不了 I/U/D
) WITH (
  'connector' = 'kafka',
  'topic' = 'rt-trade-deal',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-sr-deal',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'debezium-json',
  'debezium-json.schema-include' = 'false'
);

CREATE TABLE sr_deal (
  deal_id     BIGINT,
  account_id  BIGINT,
  symbol      STRING,
  price       DECIMAL(12,3),
  qty         INT,
  amount      DECIMAL(18,2),
  trade_time  TIMESTAMP(3),
  status      INT,
  PRIMARY KEY (deal_id) NOT ENFORCED
) WITH (
  'connector' = 'starrocks',
  'jdbc-url' = 'jdbc:mysql://starrocks-fe:9030',   -- 查询端口（DDL/元数据）
  'load-url' = 'starrocks-fe:8030',                -- HTTP 端口（数据导入入口）
  'database-name' = 'rt',
  'table-name' = 'ods_deal',
  'username' = 'root',
  'password' = '',
  -- 攒批：90 MB 或 3 秒，谁先到谁触发（延迟与吞吐的折中）
  'sink.buffer-flush.max-bytes' = '90000000',
  'sink.buffer-flush.interval-ms' = '3000',
  'sink.max-retries' = '3',
  -- DELETE 事件由 connector 转成主键表的删除，主键表无需额外开关
  'sink.properties.format' = 'json',
  'sink.properties.strip_outer_array' = 'true'
);

INSERT INTO sr_deal SELECT * FROM kafka_deal;
```

四个参数决定这条链的健康度：

| 参数 | 作用 | 调错了会怎样 |
|---|---|---|
| `sink.buffer-flush.max-bytes` + `sink.buffer-flush.interval-ms` | Stream Load 的触发条件 | 太小 → 小文件多、StarRocks compaction 压力大；太大 → 延迟高 |
| 主键表 + changelog 格式 | 是否处理 `op=d` | 非 changelog 格式 → 删除变插入（第 6 章坑 1） |
| `properties.group.id` | 消费组 | 多个作业共用一个 group → 互相抢分区 |
| `format=debezium-json` + 声明 PK | 让 Kafka 源成为 changelog | 用 `json` → 拿不到 `op`，UPDATE 当插入 |

**本篇 POC 只验证到 CDC → Kafka**，没有直接跑 CDC → StarRocks，所以上表是配置层建议，不是实测结论。StarRocks 本身不是跑不起来：公共加速站的 Docker 镜像确实拉取失败，但 147 上改用二进制包部署 StarRocks 4.2.0 已成功，并跑通 Flink → StarRocks 的 Stream Load、主键 upsert 与 checkpoint（见第 5 篇与实测台账）。CDC → StarRocks 的完整链路实测留给第 5 篇（第 15~18 章）。必须说清楚：**配置示例和实测数据是两种可信度，书里不能混。**

### 5.6.2 46 张表怎么组织

POC 是 3 张表，生产是 46 张。这个跨度的组织方式决定后面两年好不好维护。华信的做法是**按业务域切成 4 个 pipeline，而不是一个大 YAML**：

| pipeline | 表 | 并行度 | 特点 |
|---|---|---|---|
| `cdc-trade-core` | deal/order/account/position 等 12 张 | 4 | 高频变更，优先级最高 |
| `cdc-trade-fund` | 资金流水、出入金、银证转账 14 张 | 2 | 金额敏感，字段多 |
| `cdc-trade-cust` | 客户资料、适当性、账户关系 8 张 | 2 | 变更少，但下游多 |
| `cdc-trade-aux` | 参数、字典、权限等 12 张 | 1 | 小表，低频 |

四条划分原则：

1. **按变更频率分**，不按业务重要性分。高频的独立成组，避免一个慢表拖累一组；
2. **金额相关的表单独一组**，便于对这类表开更严的校验（数量级、符号、精度）；
3. **参数/字典表单独一组**，它们的变更会触发全量重算，要能独立暂停；
4. **每组的 server-id 段、并行度、topic 前缀都独立**，一个组出问题不影响另一组。

代价是 4 个部署单元、4 份监控。收益是任何一次故障都能被隔离在一个业务域内。**一个 46 张表的大 YAML，改一行就要回归 46 张表——这个成本在第三个月就会让人想重写。**

### 5.6.3 端到端延迟的三段拆解

链路一长，"延迟高"就成了一个无法定位的描述。把 MySQL → Kafka → StarRocks 拆成三段各测一次，才知道该动哪里：

| 段 | 从 → 到 | 观测手段 | POC/经验值 |
|---|---|---|---|
| ① CDC 采集 | binlog 落盘 → Flink source 产出 | `currentFetchEventTimeLag` | **2~62 ms**（POC 实测） |
| ② Kafka 传输与消费 | source 写出 → 下游 source 读到 | Kafka `timestamp` 与消费者 `now` 之差 | 5~30 ms（同机房） |
| ③ StarRocks 导入 | 下游 sink 收到 → 表可查 | 查询 `MAX(load_time)` 与当前时间之差 | 1~3 s（Stream Load 攒批 3 s）**← 通常是最大项** |

结论很反直觉：**在"Kafka 中转"的链路里，1~3 秒的延迟几乎全部来自下游的攒批，而不是 CDC。** 第 2 章 2.3 秒预算里，写入段占了 1.4 秒，正是这个原因。

所以"把 CDC 调快"对端到端延迟的贡献很小——`fetch_lag` 从 62 ms 压到 5 ms，只省了 57 ms。真正要动的是 `sink.buffer-flush.interval-ms`：从 3,000 降到 1,000，端到端直接省 2 秒，代价是 Stream Load 次数乘 3、小文件变多。

这个取舍要写进 SLO 表：**"2.3 秒"的承诺，是靠"1 秒攒批 + 3 个并发导入"换来的，不是靠"更快的 CDC"。**

---

## 5.7 决策表

| 决策点 | 选项 | 推荐 | 理由 | 何时推翻 |
|---|---|---|---|---|
| 主工具 | Flink CDC / SeaTunnel / Debezium | **已有 Flink 就用 Flink CDC** | 少一个组件，少一套运维 | 要接 30+ 异构源 → SeaTunnel；下游多且解耦 → Debezium |
| Flink CDC 写法 | pipeline / SQL | **纯同步用 pipeline，要计算用 SQL** | pipeline 免写 DDL；SQL 能算 | 表数 > 30 时 pipeline 的 YAML 难维护，拆成多个 |
| 输出格式 | `json` / `debezium-json` / `upsert-kafka` | **`debezium-json`** | 保留 op 与 before/after，跨系统通用 | 下游确定只做 upsert → `upsert-kafka`（体积更小） |
| 分区器 | `fixed` / `default` | **`default`（按 key 哈希）** | 分区均匀，同一 key 保序 | 明确要"每实例固定分区"做顺序消费时用 fixed |
| 并行度 | 1 / 4 / 与分区数一致 | **与目标 topic 分区数一致** | 否则分区空转 | 源库压力有上限时，先降并行度牺牲吞吐 |
| Schema 变更 | 自动 / 白名单 / 拒绝 | **加列自动，破坏性停机** | 见第 3 章 §3.6 | 有完善契约测试时可全自动 |

---

## 5.8 工具特有的坑

第 6 章的十二个坑是"CDC 通用"的，这里补五个"工具特有"的：

| # | 坑 | 现象 | 解法 |
|---|---|---|---|
| T1 | JDBC 驱动缺失 | `ClassNotFoundException: com.mysql.cj.jdbc.Driver` | 单独 `ADD JAR` 驱动 |
| T2 | Kafka 表声明主键 | `'json' format doesn't support defining PRIMARY KEY` | Kafka sink 不声明主键 |
| T3 | changelog 写 append topic | `doesn't support consuming update and delete changes` | 用 `debezium-json` 或 `upsert-kafka` |
| T4 | Checkpoint 目录权限 | `Failed to create directory for shared state` | 卷目录 `chown 9999:9999`（镜像用户是 flink） |
| T5 | `sink.partitioner='fixed'` | 只有部分分区有数据 | 改 `default`，或并行度 = 分区数 |

五条的共同点：**都会在第一次部署时出现，都会在日志里留下明确报错，但都不在文档的"快速开始"里。**

---

## 5.9 工具小抄

```sh
# Flink CDC pipeline 模式（需要 flink-cdc 发行包）
./bin/flink-cdc.sh pipeline.yaml

# Flink SQL 模式：提交一个 CDC 作业
docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/cdc-deal-to-kafka.sql

# 看作业列表 / 状态
docker exec -i rt-jm flink list

# 看源端延迟（最关键的指标）
curl -s "http://localhost:8081/jobs/$JID/vertices/$VID/metrics?get=0.Source__src_deal[1].currentFetchEventTimeLag"

# 看 Kafka 各分区 offset（判断是否只有部分分区在用）
docker exec -i rt-kafka kafka-run-class.sh kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 --topic rt-trade-deal

# 看一条消息的原始格式（上线前必做）
docker exec -i rt-kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic rt-trade-deal --max-messages 1 --from-beginning
```

---

## 5.10 本章产出物

| 产出 | 用途 | 落地位置 |
|---|---|---|
| 三工具对比与选型结论（含推翻条件） | 立项/评审 | 附录 C-5 |
| `pipeline.yaml` 模板（六项必填） | 部署 | `code2/cdc/pipeline-trade.yaml` |
| CDC 账号权限最小集脚本 | 接入 | `code2/sql/03-cdc-user.sql` |
| 端到端验证脚本（offset / 延迟 / 首条消息） | 上线验收 | `code2/poc/04-lag.py` |
| 五个工具特有坑的排查表 | 值班 | 本章 §5.8 |

---

## 5.11 小结

1. **三者定位不同：Flink CDC 是"能算的采集"，SeaTunnel 是"批流一体的集成"，Debezium 是"标准化的 CDC 引擎"。** 选错的代价两年后才显现。
2. **Flink CDC 3.7 的 pipeline 与 SQL 二选一，判据是"要不要算"。** 纯同步用 pipeline，要计算用 SQL；两者可以混用。
3. **六项配置不写就出错：server-id / server-time-zone / chunk.size / locking.mode / debezium-json / acks=all。** 这六项应该进模板，不靠记忆。
4. **上线前必须看一条 Kafka 消息。** `DECIMAL` 变科学计数法、时间差 8 小时，这两个问题都不会报错，只看日志永远发现不了。
5. **并行度要和分区数对齐。** POC 里 6 分区只用了 2 个，生产中就是"消费上不去"。

第 1 篇到这里真的结束了。四章讲完了"binlog 怎么变成事件"：原理、全量与增量的接口、工具怎么选怎么配、十四个真实故障。

第 2 篇进入消息层：**Kafka 不是"装一个就行"。** 第 7 章从 32 个 topic 怎么切出来开始，讲分区数按什么算、key 选错为什么会让你在半年后重新设计一遍。
