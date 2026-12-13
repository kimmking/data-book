# 附录 B　术语表（200 条）

> 按主题分组，每条给中文、英文/缩写、一句话解释。带 → 的指向本书对应章节。
> 排序不是字母序：先按"你会遇到的顺序"分组，组内按讲解顺序。

---

## B.1 架构与分层（1~24）

| # | 中文 | 英文 / 缩写 | 一句话 |
|---|---|---|---|
| 1 | 数据仓库 | Data Warehouse, DW | 面向分析、集成、相对稳定的数据集合，与业务库分开 → 第 2 章 |
| 2 | 数据平台 | Data Platform | 数仓 + 接入 + 调度 + 质量 + 服务的一整套工程体系 |
| 3 | 数据中台 | Data Middle Platform | 强调"复用能力"的组织与技术组合，本书不按中台讲 |
| 4 | 数据湖 | Data Lake | 原样存各种格式文件的存储层，schema-on-read |
| 5 | 湖仓一体 | Lakehouse | 用开放表格式在湖上提供表语义与事务 |
| 6 | 贴源层 | ODS, Operational Data Store | 与源库结构基本一致、保留原貌的落地层 → 第 13 章 |
| 7 | 公共维度层 | DIM | 全公司共用的一致性维度 → 第 12 章 |
| 8 | 明细数据层 | DWD, Data Warehouse Detail | 清洗、规范化后的原子事实 → 第 14 章 |
| 9 | 汇总数据层 | DWS, Data Warehouse Summary | 按主题+粒度轻度聚合 → 第 15 章 |
| 10 | 应用数据层 | ADS, Application Data Service | 直接服务报表/接口的指标结果 → 第 16 章 |
| 11 | 分层 | Layering | 按"保真度递减、可用性递增"切分数据 |
| 12 | 负面清单 | Anti-pattern list | 明确"这一层不许做什么"，比规范更有效 → 第 11 章 |
| 13 | 主题域 | Subject Area | 按业务对象划分的数据集合（客户/账户/交易…） |
| 14 | 数据域 | Data Domain | 主题域再细分，如交易域下的委托、成交 |
| 15 | 总线矩阵 | Bus Matrix | 业务过程 × 维度的一致性对照表 → 第 12 章 |
| 16 | 一致性维度 | Conformed Dimension | 多个事实表共用、定义与取值统一的维度 |
| 17 | 星座模型 | Fact Constellation | 多个事实表共享维度形成的整体 |
| 18 | 集市 | Data Mart | 面向单一部门/主题的子集，通常从数仓派生 |
| 19 | 宽表 | Wide Table | 大量维度属性预先拼进一张表，用冗余换查询速度 |
| 20 | 大宽表反模式 | One-Big-Table | 所有分析都靠一张表，更新与口径治理会失控 |
| 21 | 单一事实来源 | SSOT, Single Source of Truth | 一个指标只有一个权威定义与一份落地 |
| 22 | 反规范化 | Denormalization | 有意冗余以降低 join 成本 |
| 23 | 数据血缘 | Data Lineage | 表/字段/任务之间的上下游关系 → 第 22 章 |
| 24 | 数据资产 | Data Asset | 被登记、有 owner、有 SLA 的数据对象 |

## B.2 维度建模（25~54）

| # | 中文 | 英文 / 缩写 | 一句话 |
|---|---|---|---|
| 25 | 维度建模 | Dimensional Modeling | Kimball 提出，面向查询的建模方法 → 第 12 章 |
| 26 | 四步法 | Four-Step Method | 业务过程 → 粒度 → 维度 → 事实 |
| 27 | 业务过程 | Business Process | 可度量的事件，如"客户下单""资金变动" |
| 28 | 粒度 | Grain | 一行代表什么，是建模最关键的一句话 |
| 29 | 事实表 | Fact Table | 存度量与外键，行数随业务增长而增长 |
| 30 | 维度表 | Dimension Table | 存描述性属性，行数相对稳定 |
| 31 | 事务事实表 | Transaction Fact | 一行一个事件，最细粒度 |
| 32 | 周期快照事实表 | Periodic Snapshot | 一行一个周期（如每日资产） |
| 33 | 累积快照事实表 | Accumulating Snapshot | 一行一个流程实例，里程碑逐步回填 |
| 34 | 无事实事实表 | Factless Fact | 只记录"发生了"（如活动参与） |
| 35 | 度量 | Measure | 可被聚合的数值 |
| 36 | 可加性 | Additivity | 可加 / 半可加 / 不可加 → 第 15 章 |
| 37 | 不可加指标 | Non-additive Measure | 比率、去重计数、余额，不能直接 SUM |
| 38 | 代理键 | Surrogate Key | 与业务无关的整数主键，本书用 CRC32 生成 |
| 39 | 自然键 | Natural / Business Key | 业务系统的原始标识（客户号、委托号） |
| 40 | 退化维度 | Degenerate Dimension | 留在事实表里的业务单号，不单独建维 |
| 41 | 角色扮演维度 | Role-Playing Dimension | 同一维表被多次引用（如买入方/卖出方） |
| 42 | 杂项维度 | Junk Dimension | 把一堆小标志位合成一张维表 |
| 43 | 支架维度 | Outrigger Dimension | 维度引用另一个维度（雪花的一环） |
| 44 | 雪花模型 | Snowflake Schema | 维度再规范化，减少冗余但 join 更多 |
| 45 | 缓慢变化维 | SCD, Slowly Changing Dimension | 维度属性随时间变化如何保留历史 |
| 46 | SCD1 | Type 1 | 直接覆盖，不留历史 |
| 47 | SCD2 | Type 2 | 增行 + 生效/失效时间，保留全部历史 |
| 48 | SCD3 | Type 3 | 加"上一版"字段，只留一层 |
| 49 | 拉链表 | Zipper Table | SCD2 的实现形式，含 start_date/end_date/is_current |
| 50 | 全量重算 | Full Rebuild | 每次从源重算整表，简单且幂等 → 第 12 章 |
| 51 | 维度退化 | Dimension Degeneration | 维度属性被冗余进事实表以省 join |
| 52 | 粒度声明 | Grain Statement | "一行 = 一个客户在一个交易日的一张合约" |
| 53 | 一致性维度表 | dim_trade_cal | 交易日历维度，T-1 的唯一来源 → 第 12 章 |
| 54 | 累计快照里程碑 | Milestone | 累积快照里各环节时间戳（委托→成交→清算） |

## B.3 接入与同步（55~80）

| # | 中文 | 英文 / 缩写 | 一句话 |
|---|---|---|---|
| 55 | ETL | Extract-Transform-Load | 抽-转-载，转换在加载前做 |
| 56 | ELT | Extract-Load-Transform | 先落地再转换，MPP 时代的主流 → 第 8 章 |
| 57 | 全量同步 | Full Load | 一次抽全表，简单但占窗口 |
| 58 | 增量同步 | Incremental Load | 只抽变化部分，靠水位控制 |
| 59 | CDC | Change Data Capture | 从日志（binlog）捕获变更 → 卷二 |
| 60 | 水位 | Watermark / Checkpoint | 上次同步到的位置，增量同步的锚点 |
| 61 | 位点表 | Checkpoint Table | 存水位、批次、状态的元数据表 |
| 62 | 断点续传 | Resume from Checkpoint | 失败后从上次位点重跑，不必从头 |
| 63 | 幂等 | Idempotency | 同一批次跑多次结果一致 → 第 8 章 |
| 64 | 分区覆盖 | Partition Overwrite | `INSERT OVERWRITE PARTITION`，首选的幂等写法 |
| 65 | Upsert | Update + Insert | 按主键存在则更新、否则插入 |
| 66 | Merge | MERGE INTO | 标准 SQL 的 upsert 语法，成本较高 |
| 67 | 假幂等 | Fake Idempotency | 先删后插，中间失败会丢数据 |
| 68 | 抽数窗口 | Extraction Window | 允许同步运行的时间段（本书 04:30~08:00） |
| 69 | 到达检测 | Arrival Check | 判断源表当天数据是否已就绪 → 第 10 章 |
| 70 | 空跑 | Empty Run | 上游没数据导致的"成功但无数据"，最危险 |
| 71 | 延迟到达 | Late Arriving Data | 昨天/更早的数据今天才到 |
| 72 | 补数 | Backfill / Rerun | 对历史分区重跑，必须整链路 → 第 18 章 |
| 73 | 回刷 | Reprocess | 口径变更后重算历史，需版本号配合 |
| 74 | 数据倾斜 | Data Skew | 某些 key 数据量远超其他，导致长尾 |
| 75 | 分片 | Sharding / Partitioning | 把大表按列切成并行处理单元 |
| 76 | 批次 | Batch | 一次同步/调度的执行单元 |
| 77 | 双写 | Dual Write | 同时写两套系统，一致性难保证 |
| 78 | 双轨运行 | Dual Run | 新旧流程并行一段时间再切换 → 第 29 章 |
| 79 | 单边账 | One-sided Record | 只在一侧存在的记录，普通 JOIN 查不出 |
| 80 | 三方对账 | Three-way Reconciliation | 源系统 / 平台 / 下游三方数据核对 → 第 21 章 |

## B.4 存储与计算（81~105）

| # | 中文 | 英文 / 缩写 | 一句话 |
|---|---|---|---|
| 81 | MPP | Massively Parallel Processing | 多节点并行计算，shared-nothing |
| 82 | 列式存储 | Columnar Storage | 按列存，聚合快、压缩率高 |
| 83 | 向量化执行 | Vectorized Execution | 按批（而非按行）计算，CPU 利用率高 |
| 84 | CBO | Cost-Based Optimizer | 基于统计信息选择执行计划 |
| 85 | 前缀索引 | Prefix Index | StarRocks 短键索引，前缀列顺序影响命中 |
| 86 | 排序键 | Sort Key | 决定数据物理顺序，按高频过滤列排 |
| 87 | 分桶 | Bucket / Distribution | 按 hash 分散到各节点，决定并行度 |
| 88 | 分区 | Partition | 按时间/范围切分，运维与裁剪的基本单位 |
| 89 | 分区裁剪 | Partition Pruning | 查询只扫命中分区，最常见的性能救命点 |
| 90 | 副本 | Replica | 数据冗余份数，默认 3 份 |
| 91 | 主键模型 | Primary Key Model | StarRocks 里支持 upsert 的表模型 |
| 92 | 明细模型 | Duplicate Key Model | 允许重复行，最接近"原样落地" |
| 93 | 聚合模型 | Aggregate Key Model | 写入即预聚合，查询快但不灵活 |
| 94 | 物化视图 | Materialized View | 预计算结果的持久化，可透明加速 |
| 95 | 异步物化视图 | Async MV | 后台刷新，适合大宽表与跨表聚合 → 第 15 章 |
| 96 | Rollup | Rollup Table | 同一份数据的不同聚合粒度索引 |
| 97 | Bitmap | Bitmap Index / BITMAP_UNION | 精确去重的利器，`BITMAP_UNION_COUNT` → 第 15 章 |
| 98 | HyperLogLog | HLL | 近似去重，误差约 0.8%，省空间 |
| 99 | 压缩算法 | ZSTD / LZ4 / Snappy | ZSTD 压缩比高、LZ4 解压快 → 第 20 章 |
| 100 | 冷热分层 | Hot/Cold Tiering | 近期数据高性能介质、历史数据低成本介质 |
| 101 | 小文件问题 | Small File Problem | 高频写入产生海量小文件，拖慢查询 |
| 102 | Compaction | Compaction | 合并小文件/合并更新，湖仓与主键模型的必做运维 |
| 103 | 事务 | Transaction / ACID | 一批写入的原子性，湖仓的关键能力 |
| 104 | 时间旅行 | Time Travel | 查询表在某个历史时刻的快照 |
| 105 | 存算分离 | Storage-Compute Separation | 存储与计算独立扩缩容 |

## B.5 调度与开发（106~130）

| # | 中文 | 英文 / 缩写 | 一句话 |
|---|---|---|---|
| 106 | DAG | Directed Acyclic Graph | 有向无环图，任务依赖的表达方式 → 第 18 章 |
| 107 | 调度周期 | Schedule Cycle | 天/小时/月，决定 bizdate 语义 |
| 108 | 业务日期 | bizdate | 数据所属的业务日，不是运行日 |
| 109 | 依赖周期 | Dependency Cycle | 依赖上游"哪一天"的实例，最容易配错 |
| 110 | 基线 | Baseline | 承诺的最晚完成时间，超时告警 |
| 111 | 关键路径 | Critical Path | 决定整体完成时间的最长链路 |
| 112 | 上游依赖 | Upstream Dependency | 任务开始的前置条件 |
| 113 | 自依赖 | Self Dependency | 依赖自己前一天实例，防并发 |
| 114 | 串行补数 | Serial Backfill | 补数按日期顺序逐个跑，避免覆盖 |
| 115 | 并行度 | Concurrency / Parallelism | 同时运行的任务数 |
| 116 | 失败重试 | Retry | 自动重跑，必须区分可重试与不可重试 |
| 117 | 死信 | Dead Letter | 无法处理的消息/批次，需人工介入 → 第 10 章 |
| 118 | SQL 模板 | SQL Template | 六段式参数化脚本 → 第 17 章 |
| 119 | 分段式 SQL | Six-Section SQL | 参数 / 清理 / 装载 / 加工 / 校验 / 收尾 |
| 120 | 参数化 | Parameterization | bizdate、bizmonth、run_id 等统一注入 |
| 121 | 运行标识 | run_id | 一次执行的唯一 ID，定位问题的最小抓手 |
| 122 | 计算版本 | cal_version | 指标口径版本，保证结果可解释 → 第 16 章 |
| 123 | 窗口函数 | Window Function | `ROW_NUMBER() OVER()` 等，去重与排序主力 |
| 124 | 慢 SQL | Slow Query | 超阈值的查询，需登记与治理 → 第 17 章 |
| 125 | 执行计划 | Execution Plan | `EXPLAIN` 输出，优化的第一步 |
| 126 | 数据开发流程 | Dev Workflow | 需求→设计→开发→评审→测试→上线→观察 → 第 19 章 |
| 127 | 代码评审 | Code Review | SQL 也必须有评审，20 项清单 → 第 19 章 |
| 128 | 数据契约 | Data Contract | 上下游对 schema/SLA 的显式约定 |
| 129 | Schema 演进 | Schema Evolution | 源表加字段/改类型时如何不炸 |
| 130 | 幂等重跑 | Idempotent Rerun | 重跑任意次结果不变，调度系统的底线要求 |

## B.6 质量与治理（131~155）

| # | 中文 | 英文 / 缩写 | 一句话 |
|---|---|---|---|
| 131 | 数据质量 | Data Quality | 数据"满足使用要求"的程度 → 第 21 章 |
| 132 | 六维质量 | Six Dimensions | 完整性/准确性/一致性/及时性/唯一性/有效性 |
| 133 | 完整性 | Completeness | 该有的数据有没有（行数、非空率） |
| 134 | 准确性 | Accuracy | 数值对不对（与源系统/业务规则比对） |
| 135 | 一致性 | Consistency | 跨表、跨层、跨系统是否自洽 |
| 136 | 及时性 | Timeliness | 是否在 SLA 内产出 |
| 137 | 唯一性 | Uniqueness | 主键是否重复 |
| 138 | 有效性 | Validity | 取值是否在合法域内（枚举、区间、正则） |
| 139 | 质量规则 | Quality Rule | 一段"返回 0 行即通过"的 SQL |
| 140 | L1/L2/L3 规则 | Rule Levels | 表级 / 跨表 / 业务口径级 → 第 21 章 |
| 141 | 强弱规则 | Hard/Soft Rule | 阻断上线 vs 仅告警 |
| 142 | 质量分 | Quality Score | 规则的通过率加权，用于横向比较 |
| 143 | 差异分类 | Diff Classification | 平台多/平台少/金额不符/重复 |
| 144 | 闭环 | Closed Loop | 发现问题→定位→修复→回归→加规则 |
| 145 | 数据治理 | Data Governance | 让数据"可用、可信、可控"的组织与机制 |
| 146 | 元数据 | Metadata | 描述数据的数据（表结构、owner、SLA） |
| 147 | 技术元数据 | Technical Metadata | 库表字段、分区、存储、任务 |
| 148 | 业务元数据 | Business Metadata | 指标口径、业务含义、责任人 |
| 149 | 管理元数据 | Operational Metadata | 运行日志、耗时、行数、质量结果 |
| 150 | 指标字典 | Metric Dictionary | 指标的唯一定义来源 → 第 22 章 |
| 151 | 原子指标 | Atomic Metric | 不可再拆的度量（成交金额） |
| 152 | 派生指标 | Derived Metric | 原子指标 + 修饰词/时间（近 20 日日均资产） |
| 153 | 复合指标 | Composite Metric | 多个指标运算（佣金率 = 佣金/成交额） |
| 154 | 指标口径 | Metric Definition | 分子分母、过滤条件、时间窗口的完整描述 |
| 155 | 影响分析 | Impact Analysis | 改一张表会波及哪些下游 → 第 22 章 |

## B.7 安全与合规（156~172）

| # | 中文 | 英文 / 缩写 | 一句话 |
|---|---|---|---|
| 156 | 数据分级 | Data Classification | L1~L4 四级，按敏感度 → 第 23 章 |
| 157 | 个人信息 | PII, Personal Identifiable Information | 能识别到自然人的信息 |
| 158 | 脱敏 | Masking | 变形使数据不可识别但可用 |
| 159 | 静态脱敏 | Static Masking | 落库前/落库时变形，物理不可逆 |
| 160 | 动态脱敏 | Dynamic Masking | 查询时按角色变形，原表不变 |
| 161 | 假名化 | Pseudonymization | 用确定性映射替换标识（HMAC），可关联 |
| 162 | 匿名化 | Anonymization | 不可逆、不可重识别 |
| 163 | 行级权限 | Row-Level Security, RLS | 只看到自己辖内的行 |
| 164 | 列级权限 | Column-Level Security | 敏感列对某些角色不可见 |
| 165 | RBAC | Role-Based Access Control | 按角色授权 |
| 166 | ABAC | Attribute-Based Access Control | 按属性（部门/地域/时间）授权 |
| 167 | 最小权限 | Least Privilege | 只给完成工作必需的权限 |
| 168 | 审计日志 | Audit Log | 谁在何时查了什么，五要素不可删改 |
| 169 | 数据出境 | Cross-border Transfer | 数据离开境内，券商基本禁止 |
| 170 | 适当性管理 | Suitability Management | 产品风险等级与客户风险等级匹配 |
| 171 | 从业人员监控 | Employee Trading Surveillance | 员工及亲属账户交易监控 |
| 172 | 留痕 | Traceability | 操作与数据可追溯，通常要求 5 年以上 |

## B.8 应用与出口（173~188）

| # | 中文 | 英文 / 缩写 | 一句话 |
|---|---|---|---|
| 173 | 报表 | Report | 固定格式、固定口径的定期产出 |
| 174 | 自助分析 | Self-Service BI | 业务自己拖拽取数，不排队 → 第 24 章 |
| 175 | 语义层 | Semantic Layer | 把表结构翻译成业务可懂的指标与维度 |
| 176 | 指标平台 | Metric Platform | 指标定义、计算、服务的一体化 |
| 177 | 数据大屏 | Dashboard / Big Screen | 面向围观场景的可视化，稳定性优先 → 第 25 章 |
| 178 | 微批 | Micro-batch | 分钟级的小批次，实时的低成本替代 |
| 179 | 数据服务 | Data Service / API | 把数据以接口形式提供 |
| 180 | 查询网关 | Query Gateway | 鉴权/限流/缓存/审计的统一出口 → 第 26 章 |
| 181 | 限流 | Rate Limiting | 控制 QPS/并发/扫描行数 |
| 182 | 熔断 | Circuit Breaking | 异常时快速失败，保护后端 |
| 183 | 游标分片 | Cursor Pagination | 用"上一页最后一个 key"翻页，替代 OFFSET |
| 184 | 深分页 | Deep Pagination | 大 OFFSET，性能杀手 |
| 185 | 导出 | Export | 大数据量落地文件（10 万行是同步/异步分界） |
| 186 | 回流 | Feedback Loop | 平台结果推回业务系统 → 第 27 章 |
| 187 | 幂等键 | Idempotency Key | 回流时防重复的唯一标识 |
| 188 | 采纳率 | Adoption Rate | 回流结果被业务实际使用的比例 |

## B.9 证券业务（189~200）

| # | 中文 | 英文 / 缩写 | 一句话 |
|---|---|---|---|
| 189 | 委托 | Order / Entrust | 客户下单记录，状态多且变化频繁 |
| 190 | 成交 | Trade / Execution | 委托被撮合成功的记录 |
| 191 | 清算 | Clearing | 日终计算资金与持仓的应收应付 |
| 192 | 交收 | Settlement | 资金与证券的实际划付（T+1） |
| 193 | 两融 | Margin Trading | 融资融券，含维保比例与平仓线 |
| 194 | 维持担保比例 | Maintenance Margin Ratio | (现金+证券市值)/(融资+融券负债) |
| 195 | 平仓线 | Liquidation Line | 维保比例低于阈值触发强平 |
| 196 | AUM | Assets Under Management | 客户资产规模，四口径分级 → 第 7 章 |
| 197 | 佣金率 | Commission Rate | 佣金 / 成交额，通常用 bp 表示 |
| 198 | 净佣金 | Net Commission | 扣除代收规费后的佣金收入 |
| 199 | 交易日历 | Trade Calendar | 交易日/节假日的权威表，T-1 的唯一来源 |
| 200 | 监管报送 | Regulatory Reporting | 向监管机构定期报送的固定格式数据 |

---

**用法建议**：术语表不是背的，是吵架时用来对齐的。评审会上出现分歧，先翻到对应条目确认"我们说的是不是同一件事"——第 22 章的指标别名表就是这个思路的工程化。
