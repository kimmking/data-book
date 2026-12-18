# 数据平台建设实战（卷一）：从多源 MySQL 到离线数据仓库

**作者 kimmking　｜　卷一 20261214-v1　｜　卷二 20261215-v2**

两卷一套：卷一讲「多源 MySQL → 离线数仓 → 数据应用」，卷二讲「Binlog → 实时数仓」。案例是虚构中型券商「华信证券」：12 套 MySQL 业务库，4.2 TB，日增 15 GB。

| 卷 | 主题 | 正文 | 规模 | 状态 |
|---|---|---|---|---|
| 卷一 · 离线 Batch | 从多源 MySQL 到离线数据仓库 | `book/` | 30 章 + 7 附录 / 96,632 计字 / 22 图 / 338 表 | ✅ 2026-12-14 |
| 卷二 · 实时 Streaming | 从 Binlog 到实时数据仓库 | `book2/` | 30 章 + 7 附录 / 183,770 计字 / 42 图 / 508 表 | ✅ 2026-12-15 |

**卷二已收口**：30 章 + 附录 A~G 全部完成，`dist/vol2/` 产物齐全，合订本 394 页。同一套构建脚本支持两卷；存储引擎有 Doris（`master`）与 StarRocks（`starrocks` 分支）两个同构变体，双发布。
- 卷一：<https://kimmking.cn/data-book/>
- 卷二 Doris 版（`master`）：<https://kimmking.cn/data-book/vol2-doris/>
- 卷二 StarRocks 版（`starrocks` 分支）：<https://kimmking.cn/data-book/vol2-sr/>

## 设计方案

| 卷 | 文件 | 状态 |
|---|---|---|
| 卷一 · 离线 Batch | `design/00-设计方案.md`（[html](design/设计方案.html) / [pdf](design/设计方案.pdf)） | ✅ v1.0 |
| 卷二 · 实时 Streaming | `design/01-卷二-实时数仓设计方案.md`（[html](design/卷二-实时数仓设计方案.html) / [pdf](design/卷二-实时数仓设计方案.pdf)） | ✅ v1.0 已完成（30 章 + 7 附录 / 18.38 万计字 / 394 页合订本） |

![封面](assets/print/cover.png)

## 海报

![海报](assets/print/poster.png)

> 封面：`assets/svg/cover.svg`（源自，A4 210×297mm）
> 海报：`assets/svg/poster.svg`（源自，400×600mm 比例）
> 打印件：`assets/print/{cover,poster}.{html,png,pdf}`（卷二对应 `assets/svg2/`、`assets/print2/`）

## 进度

| 阶段 | 内容 | 状态 |
|---|---|---|
| 设计方案 | 卷一结构 + 券商案例 + 选型 + 交付规范 | ✅ v1.0 |
| M1 | 第 0 篇：第 1~2 章 | ✅ |
| M2 | 第 1 篇：第 3~5 章 | ✅ |
| M3 | 第 2 篇：第 6~10 章 | ✅ |
| M4 | 第 3 篇：第 11~16 章（技术核心） | ✅ |
| M5 | 第 4~5 篇：第 17~23 章 | ✅ |
| M6 | 第 6~7 篇：第 24~30 章 | ✅ |
| M7 | 附录 A~G | ✅ |
| M8 | 三件套全量对账 | ✅ 2026-12-14 首轮 |
| 卷二 M0 | 实时数仓设计方案（9 篇 30 章，四项默认值已确认） | ✅ 2026-12-15 |
| 卷二 M1 | 构建链双卷（`--vol 2`）+ `code2/` 骨架 + 封面海报 | ✅ 2026-12-15 |
| 卷二 M2 | 第 0 篇：第 1~2 章（14,943 计字 / 4 图） | ✅ 2026-12-15 |
| 卷二 M3 | 第 1 篇：第 3~6 章（变更捕获，24,687 计字 / 6 图） | ✅ 2026-12-15 |
| 卷二 M4 | 第 2 篇：第 7~9 章（消息层 Kafka，24,159 计字 / 5 图） | ✅ 2026-12-15 |
| 卷二 M5 | 第 3 篇：第 10~14 章（流计算，39,814 计字 / 11 图） | ✅ 2026-12-15 |
| 卷二 M6 | 第 4~5 篇：第 15~21 章（实时分层、存储与服务） | ✅ 2026-12-15 |
| 卷二 M7 | 第 6~7 篇：第 22~27 章（质量治理、实时应用） | ✅ 2026-12-15 |
| 卷二 M8 | 第 8 篇：第 28~30 章 + 附录 A~G | ✅ 2026-12-15 |
| 卷二 收口 | 叙事扩写（30 章全部 ≥4,000 计字）、合订本 394 页、双分支发布、Doris vs StarRocks 同口径对照 | ✅ 2026-12-16 |

卷一正文：30 章 + 7 附录 ✅　卷二正文：30 章 + 7 附录 ✅（卷二明细见下文「卷二」一节）

**卷一实测体量**（口径见括号）：

| 项 | 实测 | 口径 |
|---|---|---|
| 全书计字 | 96,632 | 汉字 + 英文词，不含代码块与空白（正文 30 章 8.02 万 + 附录 1.64 万） |
| 全书非空白字符 | 28.7 万 | 含表格符号与代码（正文 23.2 万） |
| 代码/配置 | 357 段 / 12.1 万字符 | 三反引号内全部字符（正文 335 段 / 10.8 万字符） |
| 内联 SVG | 21 张（22 处引用） | `assets/svg/` 共 24 个文件，另含 cover / poster / part-structure |
| 表格 | 338 个 | Markdown 表格分隔行计数 |
| 章 / 附录 | 30 / 7 | — |

> 设计方案的目标是 48.7 万字，首版实际正文 8.02 万计字（含附录 9.66 万），**密度约为目标的 1/6**。差距与两条处理路径（扩写 / 改口径）见 `design/00-设计方案.md` 文末"首版对账"。

## 目录（卷一）

| 篇 | 章 | 标题 |
|---|---|---|
| 第 0 篇 认识问题 | 1 | 一个券商的数据困境 |
| | 2 | 数据平台的能力地图与总体架构 |
| 第 1 篇 需求与选型 | 3 | 需求盘点 |
| | 4 | 技术选型方法论与工具全景 |
| | 5 | 部署与工程基线 |
| 第 2 篇 数据接入 | 6 | 源系统盘点 |
| | 7 | 业务模型梳理与数据对齐 |
| | 8 | 同步方案设计 |
| | 9 | 同步工具实战：SeaTunnel |
| | 10 | 接入层的稳定性与质量 |
| 第 3 篇 数仓建模 | 11 | 分层架构与开发规范 |
| | 12 | 维度建模基础与缓慢变化维 |
| | 13 | ODS 层设计 |
| | 14 | DWD 层设计 |
| | 15 | DWS 层设计 |
| | 16 | ADS 层与应用建模 |
| 第 4 篇 开发与调度 | 17 | SQL 工程化 |
| | 18 | 调度系统设计 |
| | 19 | 数据开发流程与协作 |
| | 20 | 平台运维与成本 |
| 第 5 篇 质量与治理 | 21 | 数据质量体系 |
| | 22 | 元数据血缘与指标治理 |
| | 23 | 安全权限与合规 |
| 第 6 篇 数据应用 | 24 | 报表与自助分析 |
| | 25 | 数据大屏 |
| | 26 | 数据导出与数据服务 |
| | 27 | 数据推送与回流 |
| 第 7 篇 落地 | 28 | 团队与组织 |
| | 29 | 实施路线图 |
| | 30 | 常见坑与反模式 |

## 附录（卷一）

| 编号 | 内容 |
|---|---|
| A | 工具全景速查表：8 环节 × 42 工具 |
| B | 术语表 200 条 |
| C | 规范模板合集（命名 / 建表 / 任务 / 指标） |
| D | 盘点表模板合集（源系统 / 表 / 字段 / 需求矩阵） |
| E | 数据质量规则库 100 条 |
| F | 检查清单合集（需求 / 设计 / 开发 / 上线 / 巡检 / 故障 / 验收） |
| G | 参考书目与社区资源 |

## 仓库结构

```
design/          设计方案（md 源 + html + pdf）+ 02-卷二实测台账.md
book/part0..7/   卷一正文，一章一 md
book2/part0..8/  卷二正文（9 篇 30 章）+ book2/appendix/（A~G）
assets/svg/      卷一图源（含 cover / poster）      assets/svg2/    卷二图源
assets/print/    卷一封面海报打印件                 assets/print2/  卷二封面海报
code2/           卷二可运行环境（docker-compose / cdc / jobs / sql / rules / loadgen / poc）
tools/           md2html.py、build.sh、topdf.py、book_pdf.py、site.py、print2.py、deploy.sh、volumes.py
dist/            卷一 html/pdf + 合订本；dist/vol2/ 卷二 html/pdf + 合订本
```

## 自检（卷一，2026-12-14 首轮）

| 项 | 结果 |
|---|---|
| 章节齐备 | 30 章 + 7 附录，`book/` 37 个 md 与 `dist/` 38 对 html/pdf 一一对应 ✅ |
| 图引用 | 22 处 `(fig:…)`，无缺图；21 张唯一 SVG（`arch-overview` 复用 2 次） ✅ |
| 代码围栏 | 37 个文件全为偶数，无未闭合 ✅ |
| 内部链接 | md 内相对链接 0 断链 ✅ |
| 表格 | 338 个；列数不齐 1 处（附录 E #83，正则竖线被当列分隔）→ 已修 ✅ |
| 渲染缺陷 | 附录 F 缩进围栏失效、第 11/19/F 有序列表断点重排、第 2 章占位图题 → 已修（详见 `design/00-设计方案.md`「二次对账」） ✅ |
| 合订本 | 294 页 / 68 MB，37/37 章页码定位准确，书签正常 ✅ |
| 口径 | 计字/图/段/表全部改为 `tools/site.py` 现场复算值 ✅ |

## 构建（卷一）

```sh
sh tools/build.sh               # 全部：book/**.md -> dist/*.html + dist/*.pdf
sh tools/build.sh 12            # 只构建文件名含 12 的章
python3 tools/book_pdf.py       # 合订本 dist/数据平台建设实战-卷一.pdf
sh tools/preview-svg.sh cover 1000 1415   # 单张 SVG 渲染 PNG 核对
```

依赖：python3、Chrome（导出 PDF 用）。图一律内联进 html，不引外链、不依赖 JS。

## 技术基线（卷一）

StarRocks / Doris + SeaTunnel + DolphinScheduler + Superset，全部开源自建、私有化部署。
单机 docker-compose 即可跑通。

## 约定

- 表名前缀：`ods_` / `dim_` / `dwd_` / `dws_` / `ads_`
- 分区字段：`_ds`（`yyyyMMdd`）
- 金额：元，`decimal(20,4)`；比率存小数，展示用 %；佣金率用 bp
- 「T-1」= 上一个交易日，走 `dim_trade_cal`，不是自然日

## 在线站点

- 卷一目录页 <https://kimmking.cn/data-book/>（封面 + 海报 + 30 章 + 7 附录，逐章 HTML/PDF）
- 卷一合订本 PDF：`dist/数据平台建设实战-卷一.pdf`，294 页 / 68 MB，A4 连续页码、目录带真实页码、PDF 书签按篇/章展开
- 卷二目录页 <https://kimmking.cn/data-book/vol2-doris/>（Doris 版）· <https://kimmking.cn/data-book/vol2-sr/>（StarRocks 版）
- 卷二合订本 PDF：`dist/vol2/数据平台建设实战-卷二.pdf`，394 页 / 84 MB，37/37 章页码定位
- 部署：`sh tools/deploy.sh build`（卷一）/ `sh tools/deploy.sh --vol 2 build`（卷二 Doris）/ `sh tools/deploy.sh --vol 2 sr`（卷二 StarRocks）；流程 = 构建 → 生成站点首页 → rsync 到 `kkex:/root/public/data-book/` → 校验
- 首页入口：`kimmking.cn` 作品区「数据平台建设实战 卷一 / 卷二」

---

## 卷二：从 Binlog 到实时数据仓库（已完成，2026-12-15 收口）

**技术栈**：Flink CDC 3.7.0 · Kafka 4.4.0 · Flink 2.2.2 · **Doris 4.2.0** · Paimon（`master` 分支）；`starrocks` 分支为 StarRocks 4.2.0 变体，正文与图同构替换。
全书统一数字：14,200 evt/s 峰值、日 71 GB、峰谷比 8:1、端到端 P95 1,975 ms（承诺 2.3 s）、流批口径差 3.7%、增量 TCO 83.1 万/年、ROI 2.31:1。

### 实测体量（`tools/site.py --vol 2` 现场复算）

| 篇 | 章 | 计字 | 图 | 代码段 | 表 |
|---|---|---|---|---|---|
| 第 0 篇 认识实时 | 1~2 | 14,943 | 4 | 14 | 29 |
| 第 1 篇 变更捕获 | 3~6 | 24,687 | 6 | 53 | 71 |
| 第 2 篇 消息层 | 7~9 | 24,159 | 5 | 22 | 57 |
| 第 3 篇 流计算 | 10~14 | 39,814 | 11 | 73 | 75 |
| 第 4 篇 实时数仓分层 | 15~18 | 18,578 | 4 | 24 | 36 |
| 第 5 篇 存储与服务 | 19~21 | 12,060 | 3 | 5 | 50 |
| 第 6 篇 质量与治理 | 22~24 | 12,822 | 4 | 5 | 42 |
| 第 7 篇 实时应用 | 25~27 | 12,093 | 3 | 9 | 45 |
| 第 8 篇 落地 | 28~30 | 12,019 | 2 | 2 | 49 |
| **正文合计** | **30** | **171,175** | **42** | **207** | **454** |
| 附录 A~G | 7 | 12,595 | 0 | 9 | 54 |
| **全书** | **37** | **183,770** | **42** | **216** | **508** |

- 九篇目标合计 228,000 计字，实测 171,175（75%）；**30 章全部 ≥ 4,000 计字**
- 图 42 张全部手写内联 SVG（`assets/svg2/` 45 个文件，含 cover / poster），逐张渲染核对无文字溢出/重叠
- 分篇对账按 `part\d` 目录分组（文件名前缀 ≠ part 编号）；对账明细见 `design/01-卷二-实时数仓设计方案.md` §11~§13

### 目录（卷二）

| 篇 | 章 | 标题 |
|---|---|---|
| 第 0 篇 认识实时 | 1 | 从 T+1 到秒级 |
| | 2 | 实时能力地图与架构选型 |
| 第 1 篇 变更捕获 | 3 | CDC 原理：从 binlog 到事件流 |
| | 4 | 全量与增量无缝切换 |
| | 5 | CDC 工具实战 |
| | 6 | 变更捕获的十二个坑 |
| 第 2 篇 消息层 | 7 | 主题与分区设计 |
| | 8 | 消息契约与 Schema 演进 |
| | 9 | 消息层稳定性：积压、保留与跨区 |
| 第 3 篇 流计算 | 10 | Flink 运行模型与状态 |
| | 11 | 事件时间、水位线与迟到数据 |
| | 12 | 窗口、聚合与去重 |
| | 13 | 流式 Join 与维表关联 |
| | 14 | Flink SQL 工程化 |
| 第 4 篇 实时数仓分层 | 15 | 实时分层架构与规范 |
| | 16 | 实时 DWD：明细与状态归一 |
| | 17 | 实时 DWS：多粒度汇总 |
| | 18 | 流批一体与口径对齐 |
| 第 5 篇 存储与服务 | 19 | 实时存储选型与写入 |
| | 20 | 查询服务与大屏支撑 |
| | 21 | 端到端时延与容量 |
| 第 6 篇 质量与治理 | 22 | 实时数据质量 |
| | 23 | 实时元数据与血缘 |
| | 24 | 实时监控告警与故障复盘 |
| 第 7 篇 实时应用 | 25 | 盘中大屏与实时客户视图 |
| | 26 | 实时风控与预警 |
| | 27 | 实时标签埋点与营销 |
| 第 8 篇 落地 | 28 | 团队技能与实时技术债 |
| | 29 | 路线图容量与成本 |
| | 30 | 坑与反模式 |

附录 A~G：工具全景速查表（46 工具）/ 流式术语 220 条 / 实时规范模板 / 五段账盘点模板 / 质量规则库 80 条 / 检查清单 6 份 / 参考资源。

### 自检（卷二）

| 项 | 结果 |
|---|---|
| 章节齐备 | 30 章 + 7 附录，`book2/` 37 个 md ↔ `dist/vol2/` 37 对 html/pdf（另 `index.html` + `设计方案.html`） ✅ |
| 图引用 | 42 处 `(fig:…)` 全部命中 `assets/svg2/`，无缺图 ✅ |
| 代码围栏 | 37 个文件全为偶数，无未闭合 ✅ |
| 合订本 | `dist/vol2/数据平台建设实战-卷二.pdf` 394 页 / 84 MB，37/37 章页码定位准确 ✅ |
| 口径 | 计字 183,770 / 42 图 / 216 段 / 508 表 = `tools/site.py --vol 2` 现场复算 ✅ |

### 构建

```sh
sh tools/build.sh --vol 2            # book2/**.md -> dist/vol2/*.html + *.pdf（+ 设计方案）
sh tools/build.sh --vol 2 03         # 只构建卷二文件名含 03 的章
python3 tools/site.py --vol 2        # dist/vol2/index.html（字数/图/表现场复算）
python3 tools/book_pdf.py --vol 2    # 合订本 dist/vol2/数据平台建设实战-卷二.pdf
python3 tools/print2.py 2            # 卷二封面海报 -> assets/print2/{html,png,pdf}
sh tools/deploy.sh --vol 2 build     # 构建 + 首页 + rsync 到 kimmking.cn/data-book/vol2-doris
sh tools/deploy.sh --vol 2 sr        # StarRocks 版发布到 kimmking.cn/data-book/vol2-sr
```

两卷共用一套构建脚本，配置集中在 `tools/volumes.py`（目录、标题、版本、篇结构、文案）。**不要复制脚本**——两份构建逻辑必然漂移。

| 卷 | 源码 | 图 | 产物 | 站点 |
|---|---|---|---|---|
| 卷一 | `book/` | `assets/svg/` | `dist/` | `/data-book/` |
| 卷二 | `book2/` | `assets/svg2/` | `dist/vol2/` | `/data-book/vol2-doris/` · `/data-book/vol2-sr/` |

### Doris ↔ StarRocks 同口径对照（147 单机，2026-12-15）

| 项目 | Doris 4.2.0-rc06 | StarRocks 4.2.0-b7e1090 |
|---|---|---|
| 100 万行单批 Stream Load | 619 ms（1.62 M 行/s） | 267 ms（3.74 M 行/s） |
| 主键点查 P95（n=200） | 64.5 ms | 61.5 ms |
| 全表 `GROUP BY` | 75.0 ms | 92.4 ms |
| Flink 2.2.2 写入可见延迟 P50（含 produce 0.94 s） | 1.91 s | 1.10 s |
| Flink connector | Doris 官方 26.4.1（覆盖 1.15~2.3） | master `flink-connector-starrocks-2.x` 自编（1.2.18-SNAPSHOT，2.0~2.3，未发 release） |

两引擎端口相同不能同时起；切换、HostBlacklist、`priority_networks` 等坑见 `design/02-卷二实测台账.md` 末节「同口径对照」。选型结论：技术链路已打通，但 StarRocks 需自扛未发版 connector，书稿主栈维持 Doris。

### POC（147 单机，`code2/`）

```sh
sh code2/poc/01-binlog-image.sh        # 三档行镜像的事务字节数（500 / 348 / 500）
sh code2/poc/02-big-txn.sh             # 大事务尺寸与耗时
sh code2/poc/05-pitfalls.sh            # 十二坑里可复现的九个
sh code2/poc/06-snapshot.sh 4          # 2,000 万行全量快照（403 s / 4.96 万行每秒）
sh code2/poc/08-kafka-partition.sh     # 分区数与 acks 对吞吐/延迟的影响（单副本 + KRaft 元数据）
sh code2/poc/09-kafka-encodings.py     # 同一事件在 JSON / Avro / Protobuf 下的字节数
sh code2/poc/10-kafka-schema-registry.py  # 7 种 schema 演进 × 3 种兼容级别
sh code2/poc/11-kafka-stability.sh     # 积压（lag）与分区倾斜的真实形态
sh code2/poc/12-kafka-rehash.py        # 扩分区 4→8 的 key 重映射（实测 49.2%）
sh code2/poc/13-kafka-compression.sh   # 主题磁盘占用与 lz4/snappy/zstd 压缩比
sh code2/poc/14-kafka-replication.sh   # 双副本 acks=all、停 broker2 触发 NotEnoughReplicas
sh code2/poc/15-lag-triage.py grp-lag  # 积压三段法（max/avg 分型）
sh code2/poc/16-flink-parallel.py      # 并行度 / 吞吐 / checkpoint 大小
sh code2/poc/17-flink-watermark.py     # 水位线与迟到数据
sh code2/poc/18-flink-state.py         # 状态有界 vs 无界、窗口去重
sh code2/poc/19-flink-join.py          # regular join 状态无界、interval join
sh code2/poc/20-flink-window-state.py  # 窗口状态随 key 数有界
sh code2/poc/21-flink-idle-window.py   # 事件时间停住时窗口不关
sh code2/poc/22-flink-agg-state.py     # 增量聚合 vs 全量聚合的状态差
sh code2/poc/23-flink-temporal-join.py # temporal join 维表版本
sh code2/poc/24-flink-udf.py           # UDF 编译与 SQL 工程化（EXPLAIN）
sh code2/poc/25-flink-doris42.py       # Flink 2.2 → Doris 4.2 端到端（主键 upsert + checkpoint）
```

实测台账：`design/02-卷二实测台账.md`（正文所有实测数字的唯一来源）。

---

## 许可

本项目（书稿正文、附录、设计方案、手写 SVG 图、`code2/` 示例代码与 `tools/` 脚本）采用 **GNU General Public License v3.0（GPL-3.0）** 发布，许可全文见 [`LICENSE`](LICENSE)。

Copyright (C) 2026 kimmking
