# 附录 B　流式术语表（220 条）

> 按主题分 11 组，每条给中文、英文/缩写、一句话解释。带 → 的指向本书对应章节。
> 排序不是字母序：先按"你会遇到的顺序"分组，组内按讲解顺序。
> 与卷一附录 B（200 条）互补：卷一偏离线术语（分层/调度/维度建模），本附录偏流式术语；**两边重合的术语（如 checkpoint、lag）以卷二解释为准**。

---

## B.1 实时架构与理念（1~20）

| # | 中文 | 英文 / 缩写 | 一句话 |
|---|---|---|---|
| 1 | 实时数仓 | Real-time Data Warehouse | 秒级/分钟级更新的分析数据体系，与离线数仓并存互补 → 第 1 章 |
| 2 | Lambda 架构 | Lambda Architecture | 批层 + 速层 + 服务层，批层兜终值 → 第 2 章 |
| 3 | Kappa 架构 | Kappa Architecture | 只有一条流，批是流的特例 → 第 2 章 |
| 4 | 流批一体 | Unified Batch & Streaming | 一份存储、一套 SQL 读批读流 → 第 18 章 |
| 5 | Lambda 变体 | Lambda Variant | 本书选法：实时链路 + 离线终值覆盖，不是纯 Kappa → 第 2 章 |
| 6 | 修正层 | Correction Layer | T+1 离线结果覆盖实时结果的那一层 → 第 18 章 |
| 7 | 终值 | Final Value | 清算后不可变的口径，实时数永远向它对齐 → 第 18 章 |
| 8 | 实时化三问 | — | 决策周期短于出数周期？错一次代价多大？源本身实时吗？ → 第 1 章 |
| 9 | 峰谷比 | Peak-to-Average Ratio | 峰值事件率 ÷ 均值，华信 8:1（交易时段）/ 11.4:1（全天） → 第 1 章 |
| 10 | SLO | Service Level Objective | 服务等级目标，华信四级：秒/分/时/T+1 → 第 2 章 |
| 11 | 错误预算 | Error Budget | 1 − SLO 达成率，S2 = 43.2 分钟/月 → 第 24 章 |
| 12 | 五段账 | Five-Segment Ledger | 源表→主题→作业→表→应用，每段答三问 → 第 15 章 |
| 13 | 能力地图 | Capability Map | 实时五层 L0~L4 + 横切，不是组件清单 → 第 2 章 |
| 14 | 数据不出域 | Data Locality | 行情与生产数据不出生产网，云托管被堵死 → 第 1 章 |
| 15 | 实时化成熟度 | Maturity Level | L1 单链路 / L2 多链路 / L3 平台 → 第 30 章 |
| 16 | 反模式 | Anti-pattern | 想错了（vs 坑是做错了），8 个 → 第 30 章 |
| 17 | 早期信号 | Early Signal | 失败的前兆，6 个，都是治理缺位 → 第 30 章 |
| 18 | 静默错误 | Silent Error | 作业 RUNNING 但数错了，实时特有 → 第 22 章 |
| 19 | 影子链路 | Shadow Pipeline | 与正式链路并跑、只读不供数的验证链路 → 第 25 章 |
| 20 | 灰度切流 | Canary Cutover | 先切一部分流量到实时，再全量 → 第 25 章 |

## B.2 变更捕获 CDC（21~40）

| # | 中文 | 英文 / 缩写 | 一句话 |
|---|---|---|---|
| 21 | 变更数据捕获 | Change Data Capture, CDC | 把库的增删改变成事件流 → 第 3 章 |
| 22 | binlog | Binary Log | MySQL 的变更日志，ROW 格式带前后镜像 → 第 3 章 |
| 23 | ROW 格式 | binlog_row_format=ROW | 逐行记录，CDC 必需 → 第 3 章 |
| 24 | 变更前镜像 | before image | update 事件的旧值，无主键表拿不到 → 第 6 章 |
| 25 | 位点 | Offset / Position | binlog 文件或 GTID 位置，断点续传依据 → 第 3 章 |
| 26 | GTID | Global Transaction ID | 全局事务 ID，位点失效的兜底 → 第 3 章 |
| 27 | gtid_purged | — | 已清除的 GTID 集合，被清会导致位点失效 → 第 3 章 |
| 28 | 心跳表 | Heartbeat Table | 空库定时写一行，防止位点不前进 → 第 3 章 |
| 29 | 无锁快照 | Lock-free Snapshot | 低水位 + 一致性快照 + 位点对齐 → 第 4 章 |
| 30 | incremental snapshot | — | Flink CDC 3.7 的全量分片并行快照 → 第 4 章 |
| 31 | 全量增量切换 | Snapshot-to-Incremental | 快照完成后无缝接 binlog，不丢不重 → 第 4 章 |
| 32 | 双写校验 | Double-write Check | 切换期新旧两路比对 → 第 4 章 |
| 33 | 大事务 | Big Transaction | 一次 10 万行 update，切分与超时问题 → 第 3 章 |
| 34 | DDL 事件 | DDL Event | binlog 里的表结构变更，柜台每周四升级 → 第 8 章 |
| 35 | 从库读取 | Replica Read | CDC 只读从库，生产库不加压 → 第 4 章 |
| 36 | 物理删除 | Physical Delete | 清算日终 delete 800 万行，洪峰问题 → 第 6 章 |
| 37 | 审计字段刷写 | Audit Column Flush | `ON UPDATE` 字段每笔都刷，23% 伪事件 → 第 6 章 |
| 38 | 无主键表 | No-PK Table | 靠联合唯一索引，CDC 去重困难 → 第 6 章 |
| 39 | 整库同步 | Database Sync | Flink CDC pipeline 的 46 张表过滤 → 第 5 章 |
| 40 | schema 变更策略 | Schema Evolution Strategy | pipeline 的 include/downstream 行为 → 第 5 章 |

## B.3 消息层 Kafka（41~60）

| # | 中文 | 英文 / 缩写 | 一句话 |
|---|---|---|---|
| 41 | 主题 | Topic | 事件的分类通道，32 个 → 第 7 章 |
| 42 | 分区 | Partition | topic 内的有序单元，顺序性的边界 → 第 7 章 |
| 43 | 分区键 | Partition Key | 决定消息落哪个分区（客户/订单/无键） → 第 7 章 |
| 44 | 顺序性 | Ordering | 同分区有序、跨分区无序 → 第 7 章 |
| 45 | 副本 | Replica | 分区的多副本，leader/follower → 第 7 章 |
| 46 | ISR | In-Sync Replicas | 同步副本集合，acks=all 的判据 → 第 7 章 |
| 47 | acks | — | 0/1/all，三选一的丢数与吞吐权衡 → 第 7 章 |
| 48 | min.insync.replicas | — | 最小同步副本数，与 acks 配套 → 第 7 章 |
| 49 | KRaft | Kafka Raft Mode | 去 ZooKeeper 的元数据管理，4.4 默认 → 第 7 章 |
| 50 | 消费组 | Consumer Group | 一组消费者分摊分区 → 第 7 章 |
| 51 | 消费滞后 | Consumer Lag | LOG-END − CURRENT-OFFSET，积压指标 → 第 9 章 |
| 52 | 积压三段法 | Lag Triage | 生产>消费？消费>写入？分区倾斜？ → 第 9 章 |
| 53 | 分区倾斜 | Partition Skew | 单分区流量远大于其他，加并行度无用 → 第 9 章 |
| 54 | 保留策略 | Retention Policy | 按时间或大小删，71 GB/日 × 3 天 × 3 副本 → 第 9 章 |
| 55 | 活跃段 | Active Segment | 未关闭的 segment，尾巴吃磁盘 → 第 9 章 |
| 56 | 跨区复制 | MirrorMaker / Cluster Linking | 生产区 → 互联网区，延迟 300 ms → 第 9 章 |
| 57 | 扩分区 | Partition Increase | 扩了 key 会乱序（49.2% 换分区） → 第 9 章 |
| 58 | tombstone | — | key 非空 value 为空的删除标记 → 第 7 章 |
| 59 | 死信队列 | Dead Letter Queue, DLQ | 坏消息旁路 topic，信封六字段 → 第 8 章 |
| 60 | 生产幂等 | Producer Idempotence | broker 端去重生产重试 → 第 27 章 |

## B.4 消息契约与 Schema（61~75）

| # | 中文 | 英文 / 缩写 | 一句话 |
|---|---|---|---|
| 61 | Schema Registry | — | schema 注册与兼容性检查的中心 → 第 8 章 |
| 62 | 兼容性策略 | Compatibility | BACKWARD/FORWARD/FULL 三选 → 第 8 章 |
| 63 | schema_id | — | 消息头里的 schema 版本号 → 第 8 章 |
| 64 | BACKWARD 兼容 | — | 新 schema 能读旧消息（删列/加默认值） → 第 8 章 |
| 65 | 单位契约 | Unit Contract | `amt_unit=分` 进契约，防同名换单位 → 第 8 章 |
| 66 | 字段语义版本 | Semantic Versioning | 字段变了就是新版本，不是改注释 → 第 8 章 |
| 67 | dead-letter 旁路 | DLQ Bypass | 解不开的消息进 DLQ 不阻塞主链路 → 第 8 章 |
| 68 | 信封 | Envelope | DLQ 消息的六字段包装 → 第 8 章 |
| 69 | 重放 | Replay | DLQ 消息回灌，三坑（顺序/冲掉/记账） → 第 22 章 |
| 70 | Avro | — | 二进制 schema 格式，演进能力强 → 第 8 章 |
| 71 | Protobuf | — | schema + 代码生成，多语言高吞吐 → 第 8 章 |
| 72 | by-name 解析 | — | JSON 按字段名解析，防列错位 → 第 8 章 |
| 73 | 白名单脱敏 | Whitelist Masking | 跨区只放明确字段，防新字段漏出 → 第 9 章 |
| 74 | 契约评审 | Contract Review | 改字段先过评审（第 23 章变更单） → 第 23 章 |
| 75 | 软删除 | Soft Delete | Registry 的 DELETE 默认软删，?permanent 才是真删 → 第 8 章 |

## B.5 Flink 运行模型与状态（76~95）

| # | 中文 | 英文 / 缩写 | 一句话 |
|---|---|---|---|
| 76 | JobManager | JM | 作业调度与协调者 → 第 10 章 |
| 77 | TaskManager | TM | 干活的 worker，跑 subtask → 第 10 章 |
| 78 | slot | — | 资源隔离单元，并行度 ≤ slot 总数 → 第 10 章 |
| 79 | 并行度 | Parallelism | 算子的并发实例数，min(并行度, 分区数) → 第 10 章 |
| 80 | 算子链 | Operator Chain | 相邻算子合并执行，链首链尾指标为 0 → 第 10 章 |
| 81 | 状态 | State | keyed / operator / broadcast 三种 → 第 10 章 |
| 82 | keyed state | — | 按 key 隔离的状态，最常用 → 第 10 章 |
| 83 | RocksDB 后端 | — | 大状态落盘后端，墓碑 + compaction → 第 10 章 |
| 84 | checkpoint | — | 状态一致性快照，恢复依据 → 第 10 章 |
| 85 | savepoint | — | 手动触发的全量快照，升级用 → 第 10 章 |
| 86 | 两阶段提交 | Two-Phase Commit, 2PC | Flink → StarRocks 至少一次变精确一次 → 第 10 章 |
| 87 | 反压 | Backpressure | 下游慢顶到上游，inPoolUsage 识别 → 第 10 章 |
| 88 | 状态 TTL | State TTL | `table.exec.state.ttl = 2 h`，防膨胀 → 第 16 章 |
| 89 | 状态膨胀 | State Bloat | 无 TTL 的 keyed state 涨到 9 GB → 第 24 章 |
| 90 | 状态后端切换 | Backend Switch | HashMap ↔ RocksDB 要 savepoint → 第 10 章 |
| 91 | 累积 busy time | accumulated-busy-time | 算子链进度看这个 → 第 10 章 |
| 92 | checkpoint 对齐 | Checkpoint Alignment | barrier 对齐，大事务拖慢 → 第 10 章 |
| 93 | 恢复 | Recovery | 重启后从 checkpoint 恢复，lag 追平 → 第 24 章 |
| 94 | slot 共享组 | Slot Sharing Group | 同组算子共享 slot → 第 10 章 |
| 95 | 作业台账 | Job Ledger | 28 个作业的登记处 → 第 23 章 |

## B.6 时间、水位线与窗口（96~115）

| # | 中文 | 英文 / 缩写 | 一句话 |
|---|---|---|---|
| 96 | 事件时间 | Event Time | 事件发生的时间，业务语义 → 第 11 章 |
| 97 | 处理时间 | Processing Time | 算子处理的时间，墙钟 → 第 11 章 |
| 98 | 摄入时间 | Ingestion Time | 进 Flink 的时间，折中 → 第 11 章 |
| 99 | 水位线 | Watermark | 事件时间的推进标记，`ts - 5s` → 第 11 章 |
| 100 | 水位线策略 | Watermark Strategy | bounded / punctuated，5 秒怎么来的 → 第 11 章 |
| 101 | 迟到数据 | Late Data | 窗口尾 ≤ 到达时水位线即迟到 → 第 11 章 |
| 102 | allowedLateness | — | 迟到容忍期，撑大窗口状态 → 第 11 章 |
| 103 | side output | 侧输出 | 迟到数据旁路，不撑主状态 → 第 11 章 |
| 104 | 交易日历感知 | Calendar-aware Watermark | 午休 90 分钟水位线不跳变 → 第 11 章 |
| 105 | 时钟不同源 | Clock Skew | 行情与交易时钟偏差 200~800 ms → 第 13 章 |
| 106 | 滚动窗口 | Tumbling Window | 固定长度不重叠 → 第 12 章 |
| 107 | 滑动窗口 | Sliding Window | 固定长度可重叠 → 第 12 章 |
| 108 | 会话窗口 | Session Window | gap 切分，埋点 30 分钟 → 第 27 章 |
| 109 | 累积窗口 | Cumulative Window | 从起点累积，迟到修正 → 第 12 章 |
| 110 | 增量聚合 | Incremental Aggregation | reduce/aggregate，状态小 100 倍 → 第 12 章 |
| 111 | 全量聚合 | Process Function | 攒全量再算，状态大 → 第 12 章 |
| 112 | 去重三法 | Dedup | state+TTL / Bitmap / HLL → 第 12 章 |
| 113 | Bitmap 精确去重 | — |  roaring bitmap，精确但占内存 → 第 12 章 |
| 114 | HLL 近似去重 | HyperLogLog | 近似 UV，误差 < 2% → 第 12 章 |
| 115 | TopN | — | 窗口内排序 vs 状态 + 定时输出 → 第 12 章 |

## B.7 流式 Join 与维表（116~130）

| # | 中文 | 英文 / 缩写 | 一句话 |
|---|---|---|---|
| 116 | regular join | — | 双流 join，状态无界增长 → 第 13 章 |
| 117 | interval join | — | 限定时间范围的 join，成交 join 行情 → 第 13 章 |
| 118 | temporal join | — | 维表版本时间 join → 第 13 章 |
| 119 | lookup join | — | JDBC/Redis 查维表，60s 缓存 → 第 13 章 |
| 120 | 广播维表 | Broadcast State | 小维表全量广播，无缓存延迟 → 第 13 章 |
| 121 | 缓存穿透 | Cache Penetration | 维表未命中打穿到库，要保护 → 第 13 章 |
| 122 | 批量查询 | Batch Lookup | lookup 攒批查，降 QPS → 第 13 章 |
| 123 | 维表缓存 TTL | Cache TTL | 60s 缓存的旧值问题（债 #8） → 第 13 章 |
| 124 | 错配容差 | Mismatch Tolerance | 1 个 tick 内视为正常 → 第 25 章 |
| 125 | 现价表 | Current Price Table | 行情聚合成表再 join，省 90% 成本 → 第 25 章 |
| 126 | join 成本账 | Join Cost | 64,000 次 join/周期 vs 3 slot → 第 25 章 |
| 127 | 双流比对 | Dual-Stream Compare | 两条链路互为镜子（18 条规则） → 第 22 章 |
| 128 | CEP | Complex Event Processing | 模式匹配，6 条规则 → 第 26 章 |
| 129 | pattern timeout | — | CEP 必须配超时，否则慢动作 OOM → 第 26 章 |
| 130 | 关联账户 | Related Accounts | 异常交易规则之一（6 条） → 第 26 章 |

## B.8 分层与口径（131~150）

| # | 中文 | 英文 / 缩写 | 一句话 |
|---|---|---|---|
| 131 | Kafka 即 ODS | Kafka as ODS | 实时不落贴源表 → 第 15 章 |
| 132 | ODS/DWD/DWS/ADS | — | 实时四层，与卷一同名不同物 → 第 15 章 |
| 133 | 命名规范 | Naming Convention | `rt_` 前缀 + 粒度后缀 `_1m`/`_di` → 第 15 章 |
| 134 | 粒度后缀 | Grain Suffix | `_1m` / `_5m` / `_di` / `_df` → 第 15 章 |
| 135 | TTL 三档 | TTL Tiers | 7 天 / 30 天 / 长期 → 第 15 章 |
| 136 | 状态归一 | State Normalization | 0~4 与 A/B/C 统一状态机 → 第 16 章 |
| 137 | 码值映射 | Code Mapping | 委托状态、市场码的统一映射 → 第 16 章 |
| 138 | 双时间列 | Dual Time Columns | 事件时间 + 处理时间都留 → 第 16 章 |
| 139 | 写时合并 | Merge-on-Write | 主键模型 upsert 的实现方式：写入时合并旧版本，读不合并 → 第 16 章 |
| 140 | upsert 语义 | Upsert Semantics | 主键存在则更新 → 第 16 章 |
| 141 | 多粒度汇总 | Multi-grain Aggregation | 1m/5m/1d 三级 → 第 17 章 |
| 142 | 粒度对账 | Grain Reconciliation | 1m 之和 = 5m，5m 之和 = 1d，误差 ≤ 0.01% → 第 17 章 |
| 143 | 流批对账 | Stream-Batch Reconciliation | 三口径：金额/笔数/键集合 → 第 18 章 |
| 144 | 口径差 3.7% | 3.7% Gap | 迟到 2.1% + 撤单回补 1.4% + 清算调整 0.2% → 第 18 章 |
| 145 | 差异归因 | Gap Attribution | 对账的产出是差异的归因 → 第 22 章 |
| 146 | 覆盖时间点 | Correction Timestamp | 修正层何时覆盖实时结果 → 第 18 章 |
| 147 | 下游通知 | Downstream Notification | 覆盖后通知下游重取 → 第 18 章 |
| 148 | 实时数报送 | Real-time Reporting | 反模式：报送用实时数，一律打回 → 第 30 章 |
| 149 | 指标字典 | Metric Dictionary | 每个指标的口径定义，进血缘 → 第 23 章 |
| 150 | 恒等式 | Identity | 金额恒等式、笔数恒等式（对账用） → 第 22 章 |

## B.9 存储与查询服务（151~170）

| # | 中文 | 英文 / 缩写 | 一句话 |
|---|---|---|---|
| 151 | 主键模型 | Primary Key Model | StarRocks 的 upsert 表模型 → 第 19 章 |
| 152 | 写放大 | Write Amplification | 主键模型 +18%（窄表 12%） → 第 19 章 |
| 153 | compaction | — | 小文件合并，score > 100 告警 → 第 19 章 |
| 154 | cumulative compaction | — | 累积合并参数，调优入口 → 第 19 章 |
| 155 | 攒批 | Batching | Flink StarRocks Connector 攒批写 → 第 19 章 |
| 156 | 两阶段提交写入 | 2PC Write | connector 的 commit 机制 → 第 19 章 |
| 157 | ReplacingMergeTree | — | ClickHouse 最终一致，不适合随时要准 → 第 19 章 |
| 158 | 资源组 | Resource Group | 大屏 32% / 分析 48% / 导出 20% → 第 20 章 |
| 159 | 点查网关 | Point-query Gateway | QPS/RT/缓存/熔断/降级 → 第 20 章 |
| 160 | 结果缓存 | Result Cache | 大屏结果缓存，防打爆 → 第 20 章 |
| 161 | WebSocket 推送 | — | 大屏 1 s 推送 vs 轮询 → 第 20 章 |
| 162 | 多屏复用 | Multi-screen Reuse | 同一接口服务多屏 → 第 20 章 |
| 163 | 熔断 | Circuit Breaker | 网关熔断打开走降级 → 第 20 章 |
| 164 | 数据截至标注 | As-of Timestamp | 「数据截至」三态标注 → 第 24 章 |
| 165 | 降级三档 | Degradation Tiers | 实时挂 / 网关挂 / 全挂 → 第 24 章 |
| 166 | 回切条件 | Switch-back Conditions | checkpoint×2 + lag < 1 万 + 失败率 < 0.1% → 第 24 章 |
| 167 | 存算分离 | Compute-Storage Separation | StarRocks compute group 夜间缩容 → 第 29 章 |
| 168 | 流批混布 | Co-location | Flink 夜间跑离线补数 → 第 29 章 |
| 169 | 闲置账 | Idle Cost Account | 20 小时利用率 < 10% 的解释 → 第 29 章 |
| 170 | 写入 QPS | Write QPS | 日 2,800 万行 → 峰值 9,400（治理后 7,200） → 第 19 章 |

## B.10 质量、血缘与监控（171~195）

| # | 中文 | 英文 / 缩写 | 一句话 |
|---|---|---|---|
| 171 | 单流断言 | Single-stream Assertion | 42 条，内联 11 旁路 31 → 第 22 章 |
| 172 | 内联执行 | Inline Execution | 规则进主作业，吞吐 −8% → 第 22 章 |
| 173 | 旁路执行 | Bypass Execution | 规则独立作业，吞吐 −2% → 第 22 章 |
| 174 | 拦截类规则 | Blocking Rule | 内联（判据：拦截内联、统计旁路） → 第 22 章 |
| 175 | 统计类规则 | Statistical Rule | 旁路 → 第 22 章 |
| 176 | 规则 ID | Rule ID | `R-AS-/R-CC-/R-RC-` 三段编码 → 第 22 章 |
| 177 | 流批对账规则 | Recon Rule | 20 条，三口径 → 第 22 章 |
| 178 | 四段血缘 | Four-segment Lineage | 作业→主题→表→指标 → 第 23 章 |
| 179 | 五种边 | Five Edge Types | 读/写/落表/消费/修正 → 第 23 章 |
| 180 | 字段级血缘 | Field-level Lineage | 只解析直传列与重命名列，覆盖 80% → 第 23 章 |
| 181 | 影响分析 | Impact Analysis | `deal.amt` 改单位：3 topic / 7 作业 / 4 表 / 2 大屏 → 第 23 章 |
| 182 | 变更单 | Change Order | 四规矩：单位进契约/依赖序/改名不换单位/30 天窗口 → 第 23 章 |
| 183 | Calcite 解析 | — | Flink SQL 解析树，变更触发解析 → 第 23 章 |
| 184 | 四层监控 | Four-layer Monitoring | 资源/作业/数据/业务 → 第 24 章 |
| 185 | 12 个告警 | A1~A12 | checkpoint/lag/反压/输出为 0… → 第 24 章 |
| 186 | 阈值三来源 | Threshold Sources | 恢复时间倒推/承诺倒推/实测抖动 → 第 24 章 |
| 187 | 告警疲劳 | Alert Fatigue | 8 个是噪声（早期信号 #3） → 第 30 章 |
| 188 | 三级值班 | Three-tier On-call | L1 轮值 / L2 固定 / L3 外部 → 第 24 章 |
| 189 | 故障复盘 | Postmortem | 三个：磁盘打满/状态膨胀/compaction → 第 24 章 |
| 190 | 公共根因 | Common Root Cause | 磁盘水位是 #1 与 #3 的同源根因 → 第 24 章 |
| 191 | 磁盘水位 | Disk Watermark | > 70% 告警（A3），不许 suppress > 24 h → 第 24 章 |
| 192 | 状态大小监控 | State Size Monitoring | 日监控，> 2× 基线告警 → 第 30 章 |
| 193 | compaction score | — | > 100 告警（第 13 个，不占名额） → 第 24 章 |
| 194 | 演练 | Drill | 降级预案每季度演练 → 第 24 章 |
| 195 | 告警消息 | Alert Message | 要带可行动信息（哪个作业/哪张表） → 第 24 章 |

## B.11 应用、埋点与落地（196~220）

| # | 中文 | 英文 / 缩写 | 一句话 |
|---|---|---|---|
| 196 | 混合数据源 | Mixed Source | 快照打底 + 增量叠加 + 行情浮动 → 第 25 章 |
| 197 | 快照打底 | Snapshot Base | T+1 快照不重算 → 第 25 章 |
| 198 | 增量幂等 | Idempotent Increment | `cust_id + deal_id` 幂等 → 第 25 章 |
| 199 | 实时资产 | Real-time Asset | 快照 + 买卖 − 费用 + 行情浮动 → 第 25 章 |
| 200 | 12 步上线法 | 12-step Launch | 需求收敛→…→验收，最易跳三步 → 第 25 章 |
| 201 | 维保比例 | Margin Ratio | 担保物市值 ÷ 负债，140% 阈值 → 第 26 章 |
| 202 | 提前预判 | Early Warning | 斜率 < −0.5%/min 且距 140% 不到 3 点 → 第 26 章 |
| 203 | 状态预警 | State Alert | 维保预警（阈值型） → 第 26 章 |
| 204 | 模式预警 | Pattern Alert | 异常交易 30 条（CEP 6 条） → 第 26 章 |
| 205 | 误报治理 | False-positive Tuning | 62% → 18% 四动作 → 第 26 章 |
| 206 | 告警去重 | Alert Dedup | `cust_id + rule_id` 30 分钟 → 第 26 章 |
| 207 | 送达闭环 | Delivery Loop | 三通道 + 四状态 → 第 26 章 |
| 208 | 反馈闭环 | Feedback Loop | `dq.risk.feedback` 每周磨 → 第 26 章 |
| 209 | 埋点四件事 | Tracking Four Things | 去重→会话→漏斗→留存，顺序不能乱 → 第 27 章 |
| 210 | 会话切分 | Sessionization | gap 30 分钟 + 交易日历（午休不算空闲） → 第 27 章 |
| 211 | 漏斗 | Funnel | 开户 6 步 100→78→65→52→41→33 → 第 27 章 |
| 212 | 留存 | Retention | 实时管"今天谁来了"，离线管"明天还来不来" → 第 27 章 |
| 213 | 标签时效分级 | Tag Tiering | 秒级 Redis / 分级 / 时级画像库 → 第 27 章 |
| 214 | Redis 是缓存 | Redis as Cache | Redis 是缓存、StarRocks 是账本 → 第 27 章 |
| 215 | 触达闭环 | Reach Loop | 圈选→发送→触达→点击→转化 → 第 27 章 |
| 216 | 频控 | Frequency Cap | 同活动 24h 一次 / 全天 ≤ 3 / 免打扰 → 第 27 章 |
| 217 | 埋点质量监控 | Tracking Quality | 漏埋 > 5% / 重复 > 10% / 缺失 > 1% → 第 27 章 |
| 218 | 技术债台账 | Tech-debt Ledger | 10 条债：利息、偿还、状态 → 第 28 章 |
| 219 | 利息计算 | Interest Calculation | 排查/误报/口径解释工时 × 216 元/h → 第 28 章 |
| 220 | 四个认知转变 | Four Mindset Shifts | 跑批→跑流、无状态→状态资产、结果对→过程对、改表→改契约 → 第 28 章 |