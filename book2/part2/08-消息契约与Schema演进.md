# 第 8 章　消息契约与 Schema 演进

> 本章要解决的问题：**Kafka 里一条成交消息，用 JSON、Avro 还是 Protobuf？字段能不能改？改了谁会被打断？** 这不是格式偏好问题——同一个字段的单位从"元"变成"分"，下游不报错、数据全错，大屏上的两融余额瞬间放大 100 倍。
> 读完本章，你应该能回答：三种格式在 147 上各占多少字节、压缩后还剩多少；Schema Registry 的三种兼容级别各放行什么；DDL 变更的三条路怎么选；死信队列怎么设计才有人用。

---

## 8.1 一个字段单位的事故：86 亿变 8,600 亿

2025 年 3 月，华信证券盘中大屏上线第二周。09:58，总裁办秘书在群里发了一张截图：**两融余额 8,603.7 亿元**。前一天收盘余额是 86.04 亿元。数据既没有归零也没有乱码，只是恰好大了 100 倍，而且**金额精确到分**（86,037,152.33 元 → 86.037 亿，出现在屏幕上是 8,603.7 亿）。

排查用了两个小时。

**上游先说话**：DBA 为了省空间，把 `margin.contract.amt` 从 `DECIMAL(18,2)`（元，两位小数）改成了 `BIGINT`（分，整数）。字段名没变、注释没变、DDL 变更工单上写的是"类型放宽，向后兼容"。工单批了。

**CDC 链路一句话没报错**：binlog 里 `amt` 从 `1234.56` 变成 `123456`，debezium-json 照序列化，Flink 下游按 `amt` 读成 `BIGINT`，类型转换从"隐式允许"变成"隐式允许"——没有任何异常。

**消费者把数字乘了回去**：DWS 的 SQL 里写着 `SUM(amt) / 10000 AS bal_wan`（因为原来是元，除以 10000 得万元）。分没有被除以 100，于是 8,603.7 亿。

事故评审的结论一页纸：

| 环节 | 是不是"错"了 | 问题 |
|---|---|---|
| 源库改类型 | 合规 | 工单只审了"兼容性"，没人审"语义" |
| CDC 输出 | 没错 | JSON 是弱类型，数字就是数字 |
| Flink 读入 | 没错 | 隐式转换合法 |
| DWS 聚合 | **错了** | 依赖"amt 单位是元"这个没人写下来的假设 |
| 测试 | 通过 | 测试数据在同一个环境，同一个上游，全是"分"，**看不出错** |

根因不在哪一行代码，而在**契约里缺了一列：单位**。契约只说了字段叫 `amt`、类型是数字，没说它是元还是分。一个字段的语义没有写下来，就等于**每个消费者各自猜**。

这一章讲的"消息契约与 Schema 演进"，就是让"字段语义"变成一个不可悄悄改变的东西。

---

## 8.2 三种格式：先量体积，再谈选型

### 8.2.1 同一条事件的四种字节数（147 实测）

拿 `rt-deal-snap4` 的第一条真实事件——14 个字段的成交，debezium-json 信封——在 147 上用 `poc/09-kafka-encodings.py` 实测（Avro / Protobuf 的二进制编码按官方规则手写，Confluent 头 +5 字节）：

| 编码 | 字节/条 | 相对 debezium-json | 折算日增（1.08 亿条） | 说明 |
|---|---|---|---|---|
| debezium-json（`before/after/op`） | **314** | 1.00× | 33.9 GB | Flink SQL 默认输出 |
| 裸业务 JSON（只留 `after`） | 281 | 0.89× | 30.3 GB | 去掉信封两个字段 |
| Avro（二进制，无 schema 头） | **114**（+5 = 119） | 0.36× | 12.3 GB | schema 存注册中心 |
| Protobuf（二进制，无 schema 头） | 128（+5 = 133） | 0.41× | 13.8 GB | 类型内联在 tag |

三个观察：

**一，debezium-json 的信封是 33 字节**（`"before":null` + `"op":"c"`），占 11%。`before=null` 的 INSERT 也要占这个位置，这是设计使然——不用给它优化。

**二，二进制确实小很多**：Avro 是 JSON 的 **36.3%**（小了 59%）。原因是 JSON 里每个字段的名字 `"account_id"`、每个大数字的十进制字符都要重复出现；Avro 只写数值本身（`900000057637` 用 zigzag varint 占 6 字节，而 JSON 里是 12 个 ASCII 字符加引号）。

**三，Protobuf 比 Avro 大 14 字节**，因为 Protobuf 每个字段都要带一个 tag 字节（字段号 + 类型，1~2 B），Avro 的顺序由 schema 定义、不需要 tag。14 个字段恰好差 14 字节——这不是巧合。

### 8.2.2 但压缩会把体积差抹平一半

只比单条字节是不公平的：Kafka 在 batch 级别压缩，压缩比和消息内容的"重复度"强相关。147 实测（`poc/13-kafka-compression.sh`，10,000 行多样化载荷，每条约 315 B，100 万条写入，单分区，`batch.size=16384, linger.ms=20`）：

| 压缩 | 磁盘/条（含索引） | 相对无压缩 |
|---|---|---|
| 无 | **346.1 B** | 1× |
| lz4 | 96.7 B | 3.58× |
| snappy | 100.4 B | 3.45× |
| zstd | **64.6 B** | 5.36× |

存量主题 `rt-deal-snap4`（2,000 万条、无压缩写入）实测磁盘占用 **333.9 B/条**（6,678,403,263 B ÷ 2,000 万），与 314 B 消息体相比多出的 ~20 B 是日志段头、索引与批次开销。

开 zstd 之后，314 B 的 JSON 消息在磁盘上约 60 B 级。**对 71 GB/日 的总量，JSON 的"臃肿"在压缩后只值几 GB 的差别**，而这几十 GB 的节省，抵不上你为了引入 Avro 而新增的团队成本（下一节）。所以：

> **选型的第一原则：如果 Kafka 已经开了压缩、且单条消息 < 1 KB，体积不能作为选格式的主要理由。** 该比的是"字段能不能安全地改"。

（注意：上表的压缩比是"JSON 事件"的实测；Avro 因为去掉了重复的键名，压缩收益会**低于** JSON——即压缩后两者差距会缩小，而不是反转。这一点我们没在 147 上单独测 Avro 压缩，属于合理推论，正文不当作实测数据用。）

### 8.2.3 不只看体积：四个维度的对比

| 维度 | JSON（debezium-json / json） | Avro | Protobuf |
|---|---|---|---|
| 体积（单条） | 314 B（实测） | 114 B（实测） | 128 B（实测） |
| 可读性 | **最高**：`kafka-console-consumer` 直接看懂 | 低：需要 schema 才能解码 | 低：需要 .proto |
| 结构约束 | 弱：字段名、类型都能悄悄改（§8.1 就是这样） | **强**：schema 缺字段、错类型都在**注册时**拒绝 | 强：编译器校验字段号与类型 |
| 演进机制 | 靠人 | **Schema Registry 兼容性策略（BACKWARD/FORWARD/FULL）** | 字段号规则（改号=破坏）+ Registry |
| 引入成本 | 0：Flink SQL 内置 `json`/`debezium-json` | 需要 Registry + 序列化器 + schema 文件 | 需要 Registry + `.proto` + CI 生成代码 |
| Flink SQL 支持 | 内置 | `avro-confluent`（需加 JAR + Registry） | `protobuf`（需 JAR + 手写描述符或 .proto） |
| 排障成本 | 低：直接看消息 | 高：先找 schema 再解码 | 高 |

**华信的选择是分层的**：

| 层 | 格式 | 理由 |
|---|---|---|
| ODS | **debezium-json** | 排障与对账优先：值班半夜看一条 binlog 事件，必须能直接读；CDC 原生输出 |
| DWD（核心 10 个 topic） | **Avro + Schema Registry** | 下游多（风控、对账、客户视图、DWS）、字段多（14~30 列）、DDL 变化频繁，必须有强约束 |
| DWS / ADS | json | 下游少、结构稳定、写出去就查，排障可读性更重要 |

这个选择不是"技术先进"，是"这个层最看重什么"。ODS 是"原样"，改字段语义的风险最小（原样转发）；DWD 才是**状态归一**的地方，字段语义错了会在聚合里被放大。

### 8.2.4 同一个 JSON，Flink 里 `json` 和 `debezium-json` 不是一回事

选型还要落到 Flink SQL 的 `WITH` 参数上。两个名字只差前缀，语义差很多：

| format | 认不认 changelog | 消息里要有什么 | 用在哪 |
|---|---|---|---|
| `json` | **不认**，只有 append | 一条 JSON 对象 | 只看聚合结果、日志类的 topic |
| `debezium-json` | 认：`+I / -U / +U / -D` | `before / after / op` | CDC 输出、要做 upsert 的 ODS |
| `canal-json` / `maxwell-json` | 认 | Canal / Maxwell 自己的信封 | 若 CDC 用的是这两个工具 |
| `avro-confluent` | 认（按 Avro schema 映射） | 5 字节 registry 头 + Avro 二进制 | DWD 的 Avro topic |
| `protobuf` | 认 | 5 字节头（或自定义） | Protobuf topic |

第 5 章的 POC 里遇到过一条真实报错：把 Kafka sink 写成 `'format'='json'`，随后用 upsert 语义的作业去读，报 `doesn't support consuming update and delete changes`。意思就是**用 `json` 读不了 changelog**——没有 `op` 字段，Flink 不知道这条是插入还是更新。后来改成 `'format'='debezium-json'` 才跑通。

对选型的一句话建议：**只要下游要做"覆盖/更新"（DWD、DWS 的 upsert），消息就必须带 changelog 语义，format 只能是 `debezium-json` / `avro-confluent` / `protobuf` 之一**；纯 append 的大屏汇总才可以用 `json`。

（`avro-confluent` 还需要额外的一个 JAR——`flink-sql-connector-kafka` 不带 Avro 序列化器，要在 Flink 的 `lib` 里放 `flink-avro-confluent-registry` 与 `flink-json` 等。这是"引入 Avro 的团队成本"里最容易漏算的一格；147 上因为镜像里已有 Kafka connector 的 JSON 支持，Avro 的 SQL 作业没有实跑，属"配置建议"。）

---

## 8.3 Schema Registry：把"兼容性"变成一次 API 调用

### 8.3.1 它在链路上干什么

Schema Registry 是独立服务（147 上用 `confluentinc/cp-schema-registry:8.1.0`，`code2/poc/10-kafka-schema-registry.py` 连它），背后的存储是 Kafka 的一个内部 topic（`_schemas`）。它的工作只有三件：

1. **注册**：生产者第一次发某种消息时，把 schema 交给 Registry 换一个 `schema_id`。之后每条消息头部带 5 个字节：1 字节 magic（0x00）+ 4 字节 schema_id（大端）。
2. **取回**：消费者拿到消息，读 5 字节头 → 查 `schema_id` 对应的 schema → 解码。这就是为什么 Avro/Protobuf 要 +5 字节。
3. **校验兼容性**：新的 schema 注册时，按配置的兼容级别（BACKWARD / FORWARD / FULL）与旧版本比对；不兼容直接拒绝（HTTP 409），生产者拿不到 id，发不出去。

最后一条是全部价值所在：**兼容性检查发生在"发消息之前"，而不是"消费出错之后"。** 如果 §8.1 的 `amt` 改类型走了 Registry，`DECIMAL → BIGINT` 或单位变更在注册阶段就会被拒，事故不会发生。

147 上的部署与验证（三条命令）：

```sh
docker run -d --name rt-schema-registry --network code2_default -p 8085:8085 \
  -e SCHEMA_REGISTRY_HOST_NAME=schema-registry \
  -e SCHEMA_REGISTRY_LISTENERS=http://0.0.0.0:8085 \
  -e SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS=rt-kafka:9092 \
  confluentinc/cp-schema-registry:8.1.0

curl -s http://localhost:8085/subjects          # 已注册的主体
curl -s http://localhost:8085/config            # 默认兼容级别
```

实测输出：`[]` 与 `{"compatibilityLevel":"BACKWARD"}`——空集群，默认级别 BACKWARD。

### 8.3.2 三种兼容级别，各自放行什么

先把定义说清楚（很多人把方向记反）：

- **BACKWARD**（向后兼容）：**新 schema 能读旧数据**。所以"消费者先升级，用上新 schema，再去读还没升级的生产者写的旧数据"是安全的。名字里的"backward"指的是"能读回退的数据"。
- **FORWARD**（向前兼容）：**旧 schema 能读新数据**。所以"生产者先升级，写新 schema 的数据，老消费者还能读"是安全的。
- **FULL**：双向都兼容。两个方向都过。

**选级别 = 选发布顺序**，这一句是全部：

| 级别 | 谁先升级 | 允许的字段变更 | 典型场景 |
|---|---|---|---|
| BACKWARD（默认） | 消费者 | 加带默认值字段、删字段、int→long | 下游多（风控、对账、大屏），先升所有消费者再升生产者 |
| FORWARD | 生产者 | 加无默认值字段（旧读者忽略它） | 只有自己在写、但读者升级慢 |
| FULL | 任意/同步 | **只允许加字段 + 带默认值** | 同一团队写读的内部 topic、强契约 |
| NONE | — | 不检查（等于没有 Registry） | 不要用 |

### 8.3.3 7 种演动手法 × 3 种级别的实测矩阵

147 上对同一个 Deal schema（10 字段）做 7 种改动，在 Registry 里逐个调用兼容性检查 API（`POST /compatibility/subjects/<subject>/versions/latest`，不写注册表），结果：

| 演动手法 | BACKWARD | FORWARD | FULL |
|---|---|---|---|
| 加字段 + 默认值 | ✅ | ✅ | ✅ |
| 加字段 无默认值 | ✗ | ✅ | ✗ |
| 删字段 | ✅ | ✗ | ✗ |
| int 改 long（放宽） | ✅ | ✗ | ✗ |
| string 改 long（换类型） | ✗ | ✗ | ✗ |
| 字段改名（无 alias） | ✗ | ✗ | ✗ |
| 字段改名 + alias | ✅ | ✗ | ✗ |

![图 8-1 7 种 schema 演进 × 3 种兼容级别：Registry 会替你挡住哪一种](fig:rt-schema-compat)

**这张表里最有用的三行**：

- **"加字段 + 默认值"是三列唯一的全绿**。这意味着：如果一个契约希望"随便改"，也至少要守"加字段必带默认值"。FULL 级别下这就是唯一合法的变更。
- **"删字段"在 BACKWARD 下是允许的**。很多人以为删字段一定不兼容——不是：新消费者读旧数据时，多出来的那个字段被跳过即可。但 FORWARD 下不行（旧消费者读新数据时缺字段）。
- **"字段改名"不换名字不行，加 alias 在 BACKWARD 下过**。Avro 的 `aliases` 是重命名的官方逃生口；没有 alias，改名等价于"删一个字段 + 加一个无默认值字段"→ 三列全红。

再看 §8.1 的事故：`DECIMAL(18,2) → BIGINT` 属于哪一种？类型换但不改字段名，在 Avro 里是 "string → long" 那一行——**三种级别全部 ✗**。如果那条 DDL 走了 Registry，它根本注册不进去，链路会在发布前拦下，而不是在盘中把 86 亿挂上屏幕。

### 8.3.4 subject 怎么命名，key 也要注册

Confluent 的默认模式是 `<topic>-value` / `<topic>-key`。所以 `dwd.trade.deal_di` 的契约主体是：

```
dwd.trade.deal_di-value   # 消息体（after 的字段）
dwd.trade.deal_di-key     # 消息 key（account_id）
```

key 也要注册的两种情况：key 的结构化（复合主键）需要序列化；key 的字段类型变化同样会打破分区。华信的 DWD 层 key 是单个 `account_id`（LONG），用一个 schema 定义好。这样 producer 写消息时 key 用 Avro 序列化、Partition 时用原始值哈希，避开了"序列化后字节变了分区就变了"的坑——**注册 key schema 时不要用 schema bytes 做 partition 哈希**，用原始值。

### 8.3.5 Registry 自身的运维

Registry 看起来是个轻服务，但它是链路的"户口本"：挂了不影响已有写入（生产者会缓存 schema_id，消费者缓存解码器），但**新 schema 无法注册，发布会被卡**；删错 schema 会让所有依赖它的消费者解不开。

| 项 | 做法 |
|---|---|
| 高可用 | 起 2 个 Registry 实例，共享同一个 Kafka 集群的 `_schemas` topic，前端挂负载均衡 |
| 备份 | `_schemas` 是 Kafka topic（compact），跟着 Kafka 一起备份；定期导出所有 `/subjects` 的 schema 到 git |
| 权限 | 生产环境 Registry 只读打开（`SCHEMA_REGISTRY_SCHEMA_COMPATIBILITY_LEVEL` 锁死），改 schema 走工单 |
| 监控 | `/subjects` 的数量变化（新增/删除要告警）、Registry 的 5xx、注册失败数 |
| 升级 | 先升 Registry 再升客户端；Avro/Protobuf 的兼容性规则随版本有细微差异，锁版本 |

### 8.3.6 不上 Registry 的三种替代做法

147 之外，很多团队并不想为几十个 topic 引一个 Registry（多一个进程、多一个要备的东西）。三种轻量替代，以及它们经常能省的：

| 做法 | 怎么防"悄悄改" | 能挡住什么 | 挡不住什么 |
|---|---|---|---|
| schema 文件进 git + CI 校验 | PR 里跑 `avro-tools` 兼容性检查（或 `buf breaking` 对 Protobuf） | 走 PR 的变更 | 绕过 CI 直接改生产 schema；手工改消息 |
| JSON Schema（draft-07）校验 | 生产/消费两端各自校验 JSON Schema；不兼容的新 schema 先改校验层 | 结构错、必填缺失 | 没有 schema_id；旧数据怎么解不看版本 |
| 契约文档 + 契约测试 | 契约 md 评审 + 对样例消息做断言 | 语义（单位/枚举） | 字段悄悄增删 |
| **不防** | — | — | 一切 |

华信在引入 Registry 之前先用的是"契约 md + PR 评审"，这只解决了 §8.1 的单位问题（因为单位在文档里了），解决不了"类型悄悄变"；后来 DWD 上 Avro + Registry 就是补这一半。**不上 Registry 可以，但要承认替代物只覆盖了一部分风险**，并且要有"谁在 PR 里看契约"这个明确的审批人。

---

## 8.4 字段语义契约：把"单位"写进文档并上锁

### 8.4.1 一个 topic 的契约长什么样

Schema 管住了"类型"，但管不了"单位"。§8.1 的 `amt` 从 `DECIMAL(18,2)` 变 `BIGINT` 是类型变了（Registry 会拦），但**如果上游只改单位不改类型**（比如 `amt` 一直是 `BIGINT`，从"元"改成"分"），Registry 是拦不住的——因为 schema 一模一样。

所以华信在 Schema 之外再加一页"语义契约"，版本跟着 topic 走：

| 字段 | 类型 | 单位/语义 | 空值 | 枚举/取值 | 变更规则 |
|---|---|---|---|---|---|
| `deal_id` | LONG | 成交流水号，全局唯一 | 不可空 | — | 不可改 |
| `account_id` | LONG | 客户号（资金账号），主键维度 | 不可空 | — | 不可改 |
| `symbol` | STRING | 标的代码，6 位，带市场后缀 | 不可空 | — | 不可改 |
| `price` | DECIMAL(18,4) | **元**，4 位小数 | 不可空 | — | 改精度需评审 |
| `qty` | INT | 股数（正股，100 整数倍） | 不可空 | — | 不可改 |
| `amount` | DECIMAL(18,2) | **元**，成交金额 = price × qty | 不可空 | — | 改单位必须改名 |
| `fee` | DECIMAL(18,2) | **元**，佣金+规费 | 不可空 | — | 改单位必须改名 |
| `trade_time` | STRING | 成交时间，`yyyy-MM-dd HH:mm:ss.SSS`，**交易所本地时区（CST）** | 不可空 | — | 不可改 |
| `settle_date` | STRING | 结算日期 `yyyy-MM-dd` | 不可空 | — | 不可改 |
| `status` | INT | 状态码：0 正常 1 撤单 2 废单 3 待确认 4 已确认 | 不可空 | 见左 | 加值需公告 |
| `proc_time` | STRING | 处理时间，同上格式 | 不可空 | — | 不可改 |
| `currency` | STRING | 币种 ISO 4217，默认 CNY | 可空 | CNY/HKD/USD | 新增字段 |

这页文档不是仪式。它有三条硬规则：

**规则一：改单位必须换字段名。** `amt` 从元改成分，就新加字段 `amt_cent`，旧字段保留一个版本期（写旧值或写默认值），下游分批迁移。**"同名换单位"是最危险的一类变更，比改类型危险——因为它在 schema 上完全看不出来。**

**规则二：金额一律用 DECIMAL，不用 DOUBLE。** §8.2 实测里那 14 个字段中的 `amount`、`fee` 都是浮点（源表 `DECIMAL` 被 JSON 序列化成了 `3.22E+4`）；Flink 里要用 `DECIMAL` 接住，绝不能让下游用 `double` 累加——第 18 章对账差 0.01 元的噪声，多半来自这里。

**规则三：时间要有明确的语义和时区。** `trade_time` 是"交易所本地时间字符串"，`proc_time` 是"处理时间"，两者都可能与 UTC 不同。如果同时存在 `TIMESTAMP` 和 `DATETIME`（第 6 章坑 5 的时区坑），契约里必须写清哪一列是什么时区、是不是毫秒精度。华信的做法是契约里时间**一律带时区说明**，Flink 里用 `TIMESTAMP_LTZ` 或明确注明"按 CST 解释"。

### 8.4.2 契约放在哪，谁改

| 项 | 做法 | 为什么 |
|---|---|---|
| 存放 | git 仓 `contracts/<层>.<域>.<对象>.md`，与作业代码同仓 | 评审、变更历史、回滚都能做 |
| 版本 | `contract_version: 3`，与 schema_id 并列写进文档 | schema_id 是技术版本，contract_version 是业务版本 |
| 谁改 | 变更 owner 提 PR，下游 owner 批 | §8.1 的事故里，下游根本不知道上游改了 |
| 登记 | 变更 PR 必须在"影响面"写清 topic / 作业 / 大屏 | 对应第 23 章血缘影响分析 |
| 发布 | 先发消费者的兼容版本、再发生产者（BACKWARD） | 与 Registry 的发布顺序一致 |

### 8.4.3 契约和血缘是一张图的两面

改了 `dwd.trade.deal_di` 的契约，谁会被打？这个问题在第 23 章用血缘回答（字段级血缘：字段 → topic → 表 → 大屏）。这里先把链路侧的三个编号对齐：

```
contract_version: 3
     ↕  （同一 git commit，同一次评审）
schema_id: 42   ← Registry 里注册的那个版本
     ↕
topic: dwd.trade.deal_di
     ↕
下游：Flink 作业 rt_dws_cust_1m / rt_dwd_deal_di / StarRocks 表 rt_dwd_deal_di / 大屏"盘中经营"
```

三个编号里，**只有 `contract_version` 是人能读、能评审的**；`schema_id` 是 Registry 自动分配的整数，一删一建就变，不能写进文档当作约定的依据。华信的规矩是：契约 PR 必须同时写明"本次变更的契约版本号、是否触发 schema 新版本、影响的下游清单"，CI 里用一张 `contracts/INDEX.md` 对照：哪个 topic 的哪个字段到了哪个版本。这张表也是 §8.1 之后的事故复盘能回答"为什么下游不知道上游改了"的依据。

第 23 章会讲怎么自动算出"影响 3 个 topic、7 个作业、4 张表、2 块大屏"——那是血缘系统的活；但在血缘系统上线之前，**一张人工维护的契约索引 + 变更 PR 评审** 就能挡住 80% 的「上游改了没人知」。不要因为"没有血缘系统"就不做契约评审。

### 8.4.4 契约评审的六条检查

每次契约 PR 过评审时，按这六条问一遍，够用：

1. **单位**：每个数值字段的单位、精度、量纲写了吗？（元/分、股/手、元/万元）
2. **空值**：可空还是不可空？空值代表 0、未知、还是不适用？下游的 `COALESCE` 会不会把"未知"算成 0？
3. **时间**：字段是事件时间还是处理时间？时区？格式（字符串 / epoch ms / TIMESTAMP）？
4. **枚举**：码值表在哪？新增码值时下游是忽略还是拒绝？
5. **主键/键**：哪列是唯一键（去重和幂等靠它）？消息 key 是哪列？变不变？
6. **兼容性**：本次改动的 schema 级别是 BACKWARD / FORWARD / FULL，谁先发布？影响哪些下游？

六条里有任何一条答不上来，就在 PR 上改成"待定"——事故往往不是答错，而是没人问。

---

## 8.5 DDL 变更的三条路

第 6 章坑 10 讲过：`ALTER TABLE` 在 binlog 里是 `Query` 事件，没有行数据；Flink CDC 拿到 DDL 后要更新表结构缓存。真正要决策的是：**DDL 来了，下游怎么办？** 三条路，按侵入性从小到大。

### 8.5.1 路 A：自动加列（schema evolution）

适用：**加列**，且新列可空或有默认值；新列不影响下游的状态计算（下游可以忽略它）。

做法：Flink CDC 打开 schema evolution（`pipeline` 模式默认从 DDL 推导，SQL 模式需 `'scan.newly-added-table.enabled'` 等配置）；Kafka 的 `debezium-json` 消息多出新字段；下游 Flink SQL 的 `WITH` 里声明新列（或保留旧结构，忽略未知字段）。

风险三条：列顺序变了、删列、改类型——这三种都不是"自动加列"能处理的，必须上报到路 B/C。`ALTER TABLE ... ADD COLUMN` 在大多数 MySQL 版本里是 **表尾追加**，但只要你曾在中间插过列（`AFTER`），CDC 看到的列序与下游声明就不一致——**用列名而非位置解析**（Avro 正是按名解析）。

### 8.5.2 路 B：旁路（dead-letter / side output）

适用：**不兼容变更**——删列、改类型、新增必填无默认字段、枚举值新增且下游会拒绝——但主链路不能停。

做法：Flink SDS 的输出里，把"用新 schema 解析失败"的消息不抛错，而是写到**死信 topic**（§8.6）；用旧 schema 能解析的继续走主链路。人在旁边看 DLQ 的量：量小 → 数据可容忍丢失或手工重放；量大 → 说明变更影响面大，必须停下评估。

第 22 章把这里叫"脏数据旁路"：**规则不能拖垮主链路**。同一原则：**schema 不兼容不能拖垮主链路**。

### 8.5.3 路 C：停机重放

适用：**大改**——主键变更、拆分表、单位变更（§8.1 这种）、删多列。

做法：

1. 停作业（或停该 topic 的消费），记下当前位点；
2. 改契约、改 Registry 的 schema（或新建 subject）、改下游 DDL；
3. 从 ODS（Kafka 保留 3 天）或 Paimon 归档重放，重建下游表；
4. 对账通过后再切流量。

窗口取决于保留期：**3 天内的可以重放，超过 3 天的必须从 Paimon 归档拿**（第 19 章）。这也是"ODS 只留 3 天"仍然安全的底气——不是"不需要重放"，而是"重放有归档兜底"。

### 8.5.4 三条路的判据

| DDL 变更 | 走哪条路 | 主链路 | 能否自动 |
|---|---|---|---|
| 加列（可空/有默认值） | A | 不停 | 能 |
| 加列（非空无默认） | B→C | 不停（旧值填默认）或停 | 不能 |
| 删列（下游不读） | A（下游忽略） | 不停 | 能 |
| 删列（下游在读） | C | 停 | 不能 |
| 改类型（放宽，int→long） | A（需确认下游类型兼容） | 不停 | 部分 |
| 改类型（换类型/改精度） | C | 停 | 不能 |
| **改单位（同名）** | **C** | **停** | **不能，且在契约里禁止** |
| 加枚举值 | A（下游忽略未知）/ C（下游拒绝未知） | 看下游 | 看情况 |
| 改主键 | C | 停 | 不能 |
| 拆分/合并表 | C | 停 | 不能 |

### 8.5.5 一次真实加列：渠道字段 120 个表，全程不停机

2025 年二季度，华信为了做开户漏斗，要给 `trade`、`account`、`crm` 三个库的 120 张表统一加 `channel VARCHAR(8) NOT NULL DEFAULT 'APP'`。这是"路 A（自动加列）"的典型场景，但 120 张表、46 张接进了实时链路，操作细节值得记一下：

**第 1 步：源库 DDL 走变更窗口**（周五收盘后）。`ALTER TABLE ... ADD COLUMN channel VARCHAR(8) NOT NULL DEFAULT 'APP'` 在 MySQL 8.0 是 INSTANT DDL（元数据改一下，秒级），binlog 里是 `Query` 事件。

**第 2 步：CDC 侧确认**。Flink CDC 收到 DDL，更新内存里的表结构；之后的行镜像 `after` 里自动带 `channel`（因为 `binlog_row_image=FULL` 拿的是整行）。**`ods.*` 的 topic 不用改分区、不用重建**。

**第 3 步：下游按层选择**：
- `ods.*`：JSON 消息里多了一个字段，下游 Flink SQL 的 DDL 里**先不声明**，JSON 按名字解析、忽略多出来的字段 —— 零改动，0 风险；
- `dwd.*`：Avro 的 schema 要注册新版本（加字段 + 默认值 `"APP"`，实测矩阵里这种是三列全绿），注册通过后 DWD 作业重启一次（Flink SQL 加列要重启作业才生效）；
- StarRocks 的明细表：`ALTER TABLE rt_dwd_deal_di ADD COLUMN channel VARCHAR(8) DEFAULT 'APP'`，2.1 的轻量 schema change，后台完成。

**第 4 步：验证**。查 3 件事：ODS 最新消息里有没有 `channel`；DWD 新写入的行 `channel` 是不是 `APP`（旧数据因为 Avro 默认值也补上了）；Historic 回溯字段是否一致。

注意两个"以为能自动，其实不能"的地方：

1. **`NOT NULL` 无默认值的加列不能走 A**——它给旧数据填不上值，Avro 加字段无默认值在 BACKWARD/FULL 下被拒（实测矩阵第二行）。
2. **Flink SQL 作业加列必须重启**（或至少重启 SQL 解析）。CDC 端自动拿到了新列，但跑着的 Flink SQL 作业的 DDL 是启动时解析的；不重启就"下游看不到新列"——这不是 bug，是 SQL 作业的部署语义。

120 张表实际执行下来：周六 6 小时，停的是"重启作业"那 3 分钟，不是整条链路。

---

## 8.6 死信队列：让"读不懂的消息"有地方去

### 8.6.1 什么时候用

消费端遇到三类"读不懂"：

1. **解析失败**：schema 不匹配、JSON 语法错、编码错；
2. **语义拒绝**：金额为负、数量为 0、状态码不在枚举里、时间在未来；
3. **维度缺失**：维表查不到（第 13 章 lookup join 的穿透）。

这三类都不应该让作业重启或停摆，也不应该静默丢弃。正确动作：**把无法处理的消息连同"为什么"一起写到死信 topic**。

### 8.6.2 死信信封的字段

死信 topic 命名：`dlq.<层>.<域>.<对象>`，例如 `dlq.dwd.trade.deal`。消息体是一个信封：

```json
{
  "dlq_ts": 1797268088123,
  "source_topic": "dwd.trade.deal_di",
  "source_partition": 2,
  "source_offset": 900012345,
  "source_ts": 1797268088000,
  "error_type": "SCHEMA_MISMATCH",
  "error_msg": "Column amt type changed: DECIMAL(18,2) -> BIGINT",
  "retry_count": 0,
  "first_fail_ts": 1797268088123,
  "raw_key": "10000637",
  "raw_value": "{\"before\":null,\"after\":{...}}",
  "schema_id": 42
}
```

三个必须有的字段：

- **`source_topic / source_partition / source_offset`**：没有它们就没法重放（不知道消息原来属于哪个分区，顺序会乱）；
- **`raw_value`**：原文（base64 或原样），没有它修复后无法重放；
- **`error_type / error_msg`**：排障第一眼要看的东西，别只给一条异常堆栈。

### 8.6.3 重放：不是"再发一次"那么简单

重放的流程是：修复 schema/代码 → 从 DLQ 消费 → 把 `raw_value` 按 `source_topic` 和 `source_partition` **写回**原 topic（或只重跑该分区）→ 记录 DLQ 的 offset 以避免重复重放。

注意两件事：

1. **重放会打破顺序**。原消息的三条变更可能已部分成功，重放一条会变成"迟到事件"。消费端必须能按 `deal_id` 幂等合并（第 16 章），而且 DWD 的"状态版本"能处理"旧事件晚到"。
2. **重放不要冲掉实时流**。把 10 万条 DLQ 消息直接灌回 `dwd.trade.deal_di`，下游的 DWS 作业会把这 10 万条重算一遍——如果作业是有状态的窗口，窗口结果会翻倍。正确做法是**在 DWD 之前重放，或在 DWS 用"按业务键幂等覆盖"的表**（第 17 章）。

### 8.6.4 三个反模式

| 反模式 | 后果 | 正确做法 |
|---|---|---|
| 把错误消息打到本地日志（log4j），不写 DLQ | 没人看、无重放、重启就没了 | 写 DLQ topic，带 offset 与原值 |
| DLQ 没有 owner、没有告警 | 积压 300 万条无人知道，事后才发现 | DLQ 有 retention **7~14 天**，lag > 0 就告警（第 24 章） |
| DLQ 只写 `error_msg`，不带原值 | 能看不能重放，等于没存 | 原 key/value 必须保留 |

DLQ 的保留期通常比主 topic 长（14 天），因为它是"待处理工单"：人被叫起来时可能已经第三天了。DLQ 的监控要纳入值班看板。

### 8.6.5 DLQ 要留多少空间

DLQ 很容易被忽略成"一个模式"，忘了它也要磁盘。给它算一笔：

| 假设 | 取值 | 说明 |
|---|---|---|
| 峰值事件率 | 14,200 条/秒 | 方案 §2.3 |
| 坏消息比例 | 0.1% | 正常运维目标应更低；0.1% 是"出了小事故"的量级 |
| 坏消息速率 | 14 条/秒 | 14,200 × 0.1% |
| 日积压 | 120 万条 | 14 × 86,400 |
| 单条（含原始 value 与信封） | ~1 KB | 信封 + 原文 base64 |
| 日增 | 1.2 GB | 120 万 × 1 KB |
| 14 天 × 3 副本 | **约 50 GB** | 1.2 × 14 × 3 |

50 GB 相对 Kafka 总盘（第 9 章约 1 TB）不大，但它是"随时可能被灌满"的：如果上游一次错的 DDL 让 100% 的消息进 DLQ，14,200 条/秒 × 1 KB = 14 MB/秒，**12 小时就写满 600 GB**。所以 DLQ 必须有独立的配额与保护：

- DLQ 的保留期设 14 天，但**设 `retention.bytes` 上限**（如 200 GB），先到先删；
- DLQ 本身也要有"突然放量"告警：lag 或写入速率超过基线 10 倍就告警，而不是等它满；
- 最极端的情况（错误 DDL），**运维修的是"停那个作业/回滚 DDL"**，不是给 DLQ 扩容。

这一点和第 24 章"故障复盘"里的"Kafka 磁盘打满"是同一类问题：**缓冲区的容量是有限的，能扛住的只是"少量坏数据"，不是"整个链路错"**。坏消息比例一旦到 10%，就该当成事故而不是"多买两块盘"。

---

## 8.7 决策表

| 决策点 | 方案 A | 方案 B | 推荐 | 理由 | 何时推翻 |
|---|---|---|---|---|---|
| 消息格式 | 全链路 JSON | **ODS JSON、DWD Avro、ADS JSON 分层** | B | 排障可读性与强约束各取所需（§8.2.3） | 团队 < 5 人且只有 1 个下游 → 全 JSON |
| Schema 注册 | 不做，靠文档 | **Registry + BACKWARD** | B | 兼容性在发送前拦（§8.3.1） | 只有自己写自己读 → 可先省略，但契约文档仍要 |
| 兼容级别 | FORWARD | **BACKWARD（默认）** | B | 消费者多、先升消费者最顺（§8.3.2） | 同一团队同步发版 → FULL |
| 字段改名 | 直接改名 | **加 alias** | B | 改名在 BACKWARD 下只有 alias 能过（§8.3.3） | Protobuf 用字段号不变 + 新名 |
| 单位变更 | 同名换单位 | **新字段 + 旧字段保留一版** | B | 同名换单位 schema 看不出来（§8.4.1） | 无 |
| DDL 变更 | 一律停作业 | **A/B/C 按变更类型分发** | B | 加列可自动化；大改才停（§8.5.4） | 变更窗口允许且不想开发 → 全走 C |
| 脏数据 | 作业抛异常重启 | **旁路 DLQ** | B | 一条坏消息不能拖垮主链路（§8.6.4） | 数据要求"一个都不能丢"时，停作业人工处理 |

---

## 8.8 五个坑

| # | 坑 | 现象 | 根因 | 提前发现 |
|---|---|---|---|---|
| 1 | 同名换单位（§8.1） | 数值精确地放大 100 倍，无异常 | 契约缺单位列；schema 看不出 | 契约模板里"单位"必填；改动 PR 评审 |
| 2 | 用 `DOUBLE` 存金额 | 对账差 0.01~几元，时有时无 | 浮点精度 | 契约里金额必须 DECIMAL；Flink DDL 不用 DOUBLE |
| 3 | 列按"位置"解析 | 上游在中间插了一列，下游字段全错位 | JSON 按名解析才安全；下游 DDL 按位置 | 用 `by-name` 解析；列顺序变更纳入 A/B 判据 |
| 4 | Registry 的 schema 被随手 `DELETE` | 重启后的消费者解不开历史消息 | 删除是软删除但 `?permanent=true` 是真删；无备份 | 定期导出 schema 到 git；删除需双人确认 |
| 5 | DLQ 的 `raw_value` 没留 | 想重放时只能看着 `error_msg` | 信封字段设计不全（§8.6.2） | DLQ 信封模板评审；演练一次重放 |

坑 4 值得多一句：Confluent Registry 的 `DELETE /subjects/<subject>` 是**软删除**（新请求看不到），`?permanent=true` 才是真删。删掉之后， Kafka 里已有的数据还带着旧的 `schema_id`，**任何新启动的消费者读到了这个 id 就去问 Registry，Registry 答不上来 → 消费端报错**。所以 registry 的删除操作要当"删库"对待。

---

## 8.9 工具小抄

```sh
# 注册一个 schema（v1），subject = <topic>-value
curl -s -X POST http://localhost:8085/subjects/dwd.trade.deal_di-value/versions \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"schema":"{\"type\":\"record\",\"name\":\"Deal\",\"fields\":[...]}"

# 查兼容性（不注册）
curl -s -X POST http://localhost:8085/compatibility/subjects/dwd.trade.deal_di-value/versions/latest \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"schema":"..."}'
# -> {"is_compatible":true}

# 改/查兼容级别
curl -s -X PUT http://localhost:8085/config/dwd.trade.deal_di-value \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"compatibility":"FULL"}'
curl -s http://localhost:8085/config

# 看某个 subject 的版本
curl -s http://localhost:8085/subjects/dwd.trade.deal_di-value/versions

# 不注册时直接用 console 看消息（JSON 就是优势）
docker exec rt-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic dwd.trade.deal_di --max-messages 3
```

```sql
-- Flink SQL：用 Avro + Registry
CREATE TABLE dwd_deal (
  deal_id BIGINT,
  account_id BIGINT,
  amount DECIMAL(18, 2),
  ...
) WITH (
  'connector' = 'kafka',
  'topic' = 'dwd.trade.deal_di',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'avro-confluent',
  'avro-confluent.url' = 'http://schema-registry:8085'
);
```

---

## 8.10 本章产出物

| 产出 | 用途 | 位置 |
|---|---|---|
| 事件格式对比表 + 编码实测脚本 | 选型评审 | 本章 §8.2 + `code2/poc/09-kafka-encodings.py` |
| 兼容性矩阵（7×3） | 发布顺序与兼容级别选择 | 本章 §8.3.3 + `poc/10-kafka-schema-registry.py` |
| 字段语义契约模板 | 每个 topic 一页 | 本章 §8.4.1 |
| DDL 变更三条路判据表 | DDL 评审 | 本章 §8.5.4 |
| 死信信封模板 | 旁路设计 | 本章 §8.6.2 |

---

## 8.11 小结

1. **schema 管的是"结构"，契约管的是"语义"。** §8.1 的 100 倍事故里，schema 完全正确，错的是"单位"没有写下来。金额用 DECIMAL、改单位必须换字段名、时间必须带时区，是三条底线。
2. **压缩之后，JSON / Avro / Protobuf 的体积差不是选型主因。** 实测 314 / 114 / 128 字节，但 zstd 把 JSON 压到 64.6 B/条（实测）；该比的是"字段能不能安全改"。
3. **Registry 的价值是"注册时拦"而不是"消费时报错"。** BACKWARD / FORWARD / FULL 三个级别对应三种发布顺序；7 种演动手法的实测矩阵里，只有"加字段带默认值"三列全绿。
4. **DDL 变更按三条路分发：自动加列 / 旁路 DLQ / 停机重放。** 加列可自动化，换类型/换单位/改主键必须停；"同名换单位"在契约里直接禁止。
5. **DLQ 是"待处理工单"，不是垃圾桶。** 信封必须有原 topic/partition/offset 与原值，有 owner、有 7~14 天保留、有 lag 告警，并且演练过重放。

下一章：主题、契约都定了，链路跑起来之后会坏在哪里？消息层最常见的事故是"积压"——但积压只是一个结果，原因可能是生产太快、消费太慢、或一个分区被热点打满。第 9 章用 147 实测的三种曲线、一次扩分区演练，讲清积压诊断、保留与磁盘、跨区复制，以及滚动升级。
