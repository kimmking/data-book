# 附录 G　参考资源：官方文档、书籍、论文与社区

> 与卷一附录 G 的分工：卷一 G 偏离线侧（建模、治理、证券合规文件），本附录偏**实时侧**（流处理、CDC、消息层、流式存储）。两卷共用的合规文件见卷一 G.4，不重复列。
> 版本基线对齐第 30 章 §4 选型：**Flink 2.2.2 / Kafka 4.4.0 / StarRocks 4.2.0 / Flink CDC 3.7.0 / Paimon 2.0 / Schema Registry 7.6 / MySQL 8.4**。文档比任何书都新，链接以官方发布为准。

---

## G.1 官方文档（先查文档，再翻书）

| 工具 | 地址 | 常看哪页 | 对应章节 |
|---|---|---|---|
| **Apache Flink 2.2** | `flink.apache.org` | State & Checkpointing、Watermarks、RocksDB 调优、SQL Connectors、`table.exec.state.ttl` | 第 9~16 章 |
| **Apache Kafka 4.4** | `kafka.apache.org` | KRaft 运维、topic 配置（`retention`/`min.insync.replicas`）、Consumer Group 协议、MirrorMaker 2 | 第 8、13~15 章 |
| **StarRocks 4.2** | `www.starrocks.io` | 主键模型、Compaction、Routine Load、资源组（Resource Group）、物化视图 | 第 17~19 章 |
| **Flink CDC 3.7** | `github.com/apache/flink-cdc` | Pipeline YAML、**Incremental Snapshot**、Schema Evolution、`scan.startup.mode` | 第 5~7 章 |
| **Apache Paimon 2.0** | `paimon.apache.org` | Primary Key 表、Merge Engine、Compaction 策略、Changelog 生产 | 第 6、19 章 |
| **Confluent Schema Registry 7.6** | `docs.confluent.io/schema-registry` | Avro/Protobuf/JSON Schema、**兼容性模式**（backward/forward/full）、Schema Linking | 第 9 章 |
| **MySQL 8.4** | `dev.mysql.com/doc/refman/8.4` | binlog 格式（ROW）、GTID、`binlog_expire_logs_seconds`、主从延迟 | 第 5、13 章 |
| **Debezium** | `debezium.io/documentation` | MySQL connector 参数、`snapshot.mode`、信号表（signal） | 第 7 章 |
| **Prometheus + Grafana** | `prometheus.io` / `grafana.com/docs` | PromQL、告警规则、录制规则 | 第 20~22 章 |

> 三条使用规矩：**① 报错先搜官方文档 + GitHub Issues**（命中率高于搜索引擎）；**② 升级前查 release note 的已知 bug 列表**（Flink/Kafka/StarRocks 都有"正确性 bug"先例）；**③ 连接器参数以目标版本文档为准**——同一参数在 Flink 1.x 与 2.x 的默认值可能不同。

---

## G.2 书籍（按"什么时候读"排序）

| 书 | 作者 | 读什么 | 什么时候读 |
|---|---|---|---|
| **《流式系统》**<br>Streaming Systems | Tyler Akidau 等 | 第 1~4 章（事件时间、窗口、水位线、punctation） | **卷二第一本**：第 10~11 章的理论底色；只读前四章就够 |
| **《数据密集型应用系统设计》**<br>Designing Data-Intensive Applications | Martin Kleppmann | 第 10~11 章（批处理、流处理）、第 5 章（复制）、第 7 章（分区） | 第 8、13、15 章的技术底色；卷一/卷二都该读 |
| **《深入理解 Flink：流批一体化计算引擎》** 或 Flink 官方 "Flux" 系列 | 社区中文书 / Flink 博客 | 状态后端、Checkpoint 机制、Watermark 生成 | 第 9 章状态管理前 |
| 《Kafka：The Definitive Guide（第 2 版）》 | Gwen Shapira 等 | 第 4~6 章（消息语义、事务、复制） | 第 13~15 章消息层；**注意是 0.11~2.x 时代，KRaft 部分看官方文档** |
| 《Streaming 102/103》系列（O'Reilly 文章） | O'Reilly | 架构理念与反模式（Lambda vs Kappa） | 第 2 章选型讨论时读，**半小时** |

> 提醒：实时领域书比离线少，**官方文档 + 论文 + 社区博客的占比更高**。书用来建立框架（时间语义、exactly-once），文档用来查参数。

## G.3 经典论文（理念溯源，选读）

| 论文 | 年份 | 一句话贡献 | 对应章节 |
|---|---|---|---|
| **The Dataflow Model**（Akidau 等） | 2015 | 事件时间/窗口/水位线的统一框架；"什么时间发生"与"什么时候知道"分开 | 第 10~11 章 |
| **MillWheel**（Google） | 2013 | 工业级流处理系统：watermark + late data 处理的工程实现 | 第 11 章 |
| **Kappa Architecture**（Jay Kreps） | 2014 | 一个日志 + 一个流引擎替代批流两套；日志即事实源 | 第 2、14 章 |
| **The Log**（Jay Kreps） | 2013 | 分布式系统的 commit log 抽象；CDC 的"变更即日志"源头 | 第 5~6 章 |
| **Flink: Stream Processing at Scale** / Flink Checkpoint 论文（Chandy-Lamport 变体） | 2015~ | 轻量级异步快照（barrier 对齐） | 第 9、16 章 |
| **Two-phase Commit / 2PC**（经典） | 1970s | 事务提交协议；Kafka 事务、CDC exactly-once 的底座 | 第 13、16 章 |

> 读法：**Kappa 与 The Log 各半小时**，读完再看第 2 章会有"原来如此"的感觉；Dataflow Model 认真读（水位线一章反复看）；其余按需查。

## G.4 社区与持续学习

| 渠道 | 内容 | 建议 |
|---|---|---|
| **Flink Forward**（flink-forward.org） | 大会演讲与议程视频 | 看"生产案例"场次，不看 demo 场次 |
| **Kafka Summit** | Kafka 社区大会 | 第 13~15 章踩坑时的案例库 |
| **StarRocks / Paimon 中文社区群与邮件列表** | 版本坑、参数调优、compaction 问题 | 报错直接搜群记录；StarRocks 群响应快 |
| **Apache 项目 GitHub Issues / JIRA** | 已知 bug 与 workaround | **上线前必查**：目标版本有没有数据正确性 bug |
| **Confluent Blog / Redpanda Blog** | Kafka 生态深度文章 | 看原理篇（日志压缩、事务），不看产品软文 |
| **各券商/银行实时数仓技术博客**（InfoQ、DataFun） | 国内实践案例 | 看架构演进与踩坑；**注意对方规模前提**（几十台 vs 华信 3 台） |
| **Flink CDC 用户群 / GitHub Discussions** | Schema Evolution、增量快照问题 | 第 7 章踩坑时查 |

## G.5 怎么读（给不同角色的最短路径）

| 角色 | 读什么 | 大概时间 |
|---|---|---|
| 架构师（准备立项） | 本书第 1~2、29、30 章 + Kappa/The Log + 卷一 G.4 合规文件 | 1 周 |
| 流开发（有离线经验） | 《流式系统》第 1~4 章 + 本书第 5~16 章 + Flink 文档状态页 | 3 周 |
| 运维（Kafka/StarRocks） | Kafka 文档 KRaft 页 + StarRocks Compaction/资源组页 + 本书第 13~19 章 | 2 周 |
| 数据产品/风控 | 本书第 24~27 章 + Kappa 文章（半小时） | 3 天 |
| 技术负责人（预算与验收） | 本书第 29、30 章 + DDIA 第 11 章 + 卷一 G.4 | 3 天 |

## G.6 一句提醒

实时领域的资料比离线多，但**噪音也大**——"实时"二字出现在标题里不等于值得读。本书的判据和卷一一样：**资源能回答"怎么做"，回答不了"你的约束下该不该做"**。14,200 evt/s 的峰值、8:1 的峰谷比、3 个人、两融预警打头阵——这组约束是华信的，不是任何论文的。

学判据，别抄结论。