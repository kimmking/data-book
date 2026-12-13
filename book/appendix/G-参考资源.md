# 附录 G　参考书目与社区资源

> 只列真正翻过的、对本书有直接影响的。每本标了"读哪部分、什么时候读"，避免从第一页读到放弃。
> 版本与链接以官方发布为准；纸质书的中文版信息可能随印次变化。

---

## G.1 建模与数仓（先读这三本）

| 书 | 作者 | 读什么 | 什么时候读 |
|---|---|---|---|
| **《数据仓库工具箱（第 3 版）》**<br>The Data Warehouse Toolkit, 3rd ed. | Ralph Kimball, Margy Ross | 第 1~3 章（四步法、三种事实表）、第 9 章（拉链与 SCD） | 写第 12、14 章前必读，**只读这两部分就够用** |
| 《数据仓库生命周期工具箱（第 2 版）》<br>The Data Warehouse Lifecycle Toolkit | Kimball 等 | 项目规划与需求收集部分（对应本书第 3 章） | 项目立项前 |
| 《构建数据仓库（第 4 版）》<br>Building the Data Warehouse | Bill Inmon | 第 1~2 章（CIF 与企业级视角） | 想搞清楚"为什么要有 ODS"时读，**不必照着建** |

> Kimball 与 Inmon 的争论在今天已经不太重要——本书取 Kimball 的建模方法 + Inmon 的分层思想，这也是业界的实际做法。

## G.2 工程与系统

| 书 | 作者 | 读什么 | 什么时候读 |
|---|---|---|---|
| **《数据密集型应用系统设计》**<br>Designing Data-Intensive Applications | Martin Kleppmann | 第 3 章（存储引擎）、第 5~7 章（复制、分区、事务）、第 10~11 章（批处理、流处理） | 第 5、8、15 章的技术底色；卷二的必读 |
| 《数据工程基础》<br>Fundamentals of Data Engineering | Joe Reis, Matt Housley | 第 2~4 章（数据工程生命周期、架构选择） | 第 2、4 章选型时的对照 |
| 《流式系统》<br>Streaming Systems | Tyler Akidau 等 | 第 1~4 章（时间、窗口、水位线） | 卷二之前读，别提前 |
| 《高性能 MySQL（第 4 版）》 | Silvia Botros 等 | 第 5~6 章（索引、查询优化）、第 8 章（复制） | 第 6、8 章读源库时 |
| 《Use The Index, Luke!》<br>（use-the-index-luke.com） | Markus Winand | SQL 索引与执行计划，免费在线 | 写慢 SQL 优化前（第 17 章） |

## G.3 治理与质量

| 书 | 作者 | 读什么 | 什么时候读 |
|---|---|---|---|
| **《DAMA 数据管理知识体系指南（第 2 版）》**<br>DAMA-DMBOK 2nd ed. | DAMA International | 第 6 章（数据存储）、第 12 章（元数据）、第 13 章（数据质量） | 第 21、22 章；**当地图查，不要通读** |
| 《数据质量评估》<br>Data Quality Assessment | Arkady Maydanchik | 第 2~4 章（质量维度、规则设计） | 第 21 章设计规则库时 |
| 《大数据之路：阿里巴巴大数据实践》 | 阿里巴巴数据技术及产品部 | 第 2~5 章（分层、维度、规范）、第 8 章（数据质量） | 第 11~16 章的国内对照；**注意其规模前提（上万台），别照搬** |
| 《数据治理：如何用好数据资产》类著作 | — | 组织与职责部分 | 第 28 章 |

## G.4 证券业务与合规

| 文件 | 发布方 | 用在哪 |
|---|---|---|
| 《证券基金经营机构信息技术管理办法》（证监会令第 152 号，2018） | 中国证监会 | 第 23 章：数据治理、留痕、外包要求 |
| 《证券期货业数据分类分级指引》JR/T 0158—2018 | 中国人民银行/证监会体系行业标准 | 第 23 章：L1~L4 分级的行业依据 |
| 《金融数据安全 数据安全分级指南》JR/T 0197—2020 | 金融行业标准 | 第 23 章：分级方法 |
| 《个人金融信息保护技术规范》JR/T 0171—2020 | 金融行业标准 | 第 23 章：C3 类信息的脱敏与留存 |
| 《个人信息保护法》《数据安全法》《网络安全法》 | 全国人大 | 第 23 章：合法性基础、最小必要 |
| 沪深交易所交易规则/结算规则 | 交易所 | 第 7 章：T+1、结算周期、交易日历 |

> **提醒**：合规条款会修订，具体以官方最新发布为准；本书讲的是"工程上怎么落"，不是法律意见。

## G.5 官方文档（比任何书都新）

| 工具 | 地址 | 常看哪页 |
|---|---|---|
| StarRocks | `docs.starrocks.io` | 表设计（主键/排序键/分桶）、物化视图、`INSERT OVERWRITE` |
| Apache Doris | `doris.apache.org` | 数据模型、Colocate Join、Broker Load |
| Apache SeaTunnel | `seatunnel.apache.org` | 连接器参数、`partition_column`/`fetch_size`、Zeta 引擎 |
| DolphinScheduler | `dolphinscheduler.apache.org` | 依赖周期语义、补数、参数传递 |
| Apache Superset | `superset.apache.org` | 数据集、行级安全（RLS）、缓存 |
| Apache Iceberg / Paimon / Hudi | `iceberg.apache.org` / `paimon.apache.org` / `hudi.apache.org` | 表格式、快照与 compaction（卷二） |
| dbt | `docs.getdbt.com` | 模型依赖、测试、增量物化 |
| Great Expectations | `greatexpectations.io` | 期望表达式写法 |
| DataHub | `datahubproject.io` | 血缘模型与采集 |
| ClickHouse | `clickhouse.com/docs` | 表引擎、物化视图（对比用） |
| Apache Flink | `flink.apache.org` | 状态、水位线、Checkpoint（卷二） |
| Prometheus / Grafana | `prometheus.io` / `grafana.com/docs` | PromQL、告警规则 |

## G.6 社区与持续学习

| 渠道 | 内容 | 建议 |
|---|---|---|
| Kimball Group（`kimballgroup.com`） | 建模设计提示（Design Tips）专栏 | 每次建模卡住时翻，比看书快 |
| GitHub `awesome-data-engineering` 类清单 | 工具与博客聚合 | 选型时扫一遍，别当权威 |
| DataFun / InfoQ / 各厂技术博客 | 国内实践案例 | 看架构演进与踩坑，不看"最佳实践"标题 |
| Apache 项目邮件列表与 Slack | 真实问题与 committer 回复 | 遇到诡异 bug 时搜邮件列表，命中率高于搜索引擎 |
| Doris / StarRocks 中文社区群 | 版本坑、参数调优 | 报错信息直接搜群记录 |
| 各工具 GitHub Issues | 已知 bug 与规避方案 | **上线前必查**：目标版本有没有已知数据正确性 bug |

## G.7 怎么读（给不同角色的最短路径）

| 角色 | 读什么 | 大概时间 |
|---|---|---|
| 数据架构师 | Kimball 四步法 + DDIA 第 3/5/6 章 + DAMA 第 12 章 | 3 周 |
| 数据开发（3 年经验） | 本书第 11~17 章 + Use The Index, Luke + 官方文档表设计页 | 2 周 |
| 数据产品/分析 | 本书第 3、7、24 章 + Kimball 第 1 章 | 1 周 |
| 技术负责人 | 本书第 29、30 章 + 《大数据之路》第 2~5 章 + DAMA 第 1~2 章 | 1 周 |
| 准备做实时 | 本书第 30 章 §30.6 + 《流式系统》第 1~4 章 + DDIA 第 11 章 | 3 周 |

## G.8 一句提醒

书和文档能给你方法和判据，**给不了你的业务约束**。本书里所有关键决策（为什么不上 Spark、为什么用全量重算、为什么 3.5 小时窗口）都不是"最佳实践"，而是在"12 套库、4.2 TB、3 个人、3.5 小时"这组约束下的最优解。

换一组约束，答案会变。学判据，别抄结论。
