# 数据平台建设实战（卷一）：从多源 MySQL 到离线数据仓库

**作者 kimmking　｜　版本 20261214-v1**

一本讲「多源 MySQL → 离线数据仓库 → 数据应用」的施工手册型电子书。
案例：虚构中型券商「华信证券」，12 套 MySQL 业务库，4.2 TB，日增 15 GB。

**卷二**（进行中）：实时数据平台 —— 从 Binlog 到实时数据仓库。正文在 `book2/`，构建链已支持双卷。Doris 版与 StarRocks 版（`starrocks` 分支）同构双发布。
- 正文：StarRocks 版 https://kimmking.cn/data-book/vol2-sr/ ｜ Doris 版 https://kimmking.cn/data-book/vol2-doris/ ｜ 本地 `dist/vol2/index.html`
- 设计方案：[`design/01-卷二-实时数仓设计方案.md`](design/01-卷二-实时数仓设计方案.md)

## 设计方案

| 卷 | 文件 | 状态 |
|---|---|---|
| 卷一 · 离线 Batch | `design/00-设计方案.md`（[html](design/设计方案.html) / [pdf](design/设计方案.pdf)） | ✅ v1.0 |
| 卷二 · 实时 Streaming | `design/01-卷二-实时数仓设计方案.md`（[html](design/卷二-实时数仓设计方案.html) / [pdf](design/卷二-实时数仓设计方案.pdf)） | 🟢 v0.2 已确认，正文进行中 |

![封面](assets/print/cover.png)

## 海报

![海报](assets/print/poster.png)

> 封面：`assets/svg/cover.svg`（源自，A4 210×297mm）
> 海报：`assets/svg/poster.svg`（源自，400×600mm 比例）
> 打印件：`assets/print/{cover,poster}.{html,png,pdf}`

## 进度

| 阶段 | 内容 | 状态 |
|---|---|---|
| 设计方案 | 结构 + 券商案例 + 选型 + 交付规范 | ✅ v1.0 |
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
| 卷二 M2 | 第 0 篇：第 1~2 章（14,858 计字 / 4 图） | ✅ 2026-12-15 |
| 卷二 M3 | 第 1 篇：第 3~6 章（变更捕获，24,641 计字 / 6 图） | ✅ 2026-12-15 |
| 卷二 M4 | 第 2 篇：第 7~9 章（消息层 Kafka，24,159 计字 / 5 图） | ✅ 2026-12-15 |

正文：8 篇 30 章 ✅　附录：A~G ✅

**实测体量**（2026-12-14 首版，口径见括号）：

| 项 | 实测 | 口径 |
|---|---|---|
| 全书计字 | 9.66 万 | 汉字 + 英文词，不含代码块与空白（正文 30 章 8.02 万 + 附录 1.64 万） |
| 全书非空白字符 | 28.7 万 | 含表格符号与代码（正文 23.2 万） |
| 代码/配置 | 357 段 / 12.1 万字符 | 三反引号内全部字符（正文 335 段 / 10.8 万字符） |
| 内联 SVG | 21 张（22 处引用） | `assets/svg/` 共 24 个文件，另含 cover / poster / part-structure |
| 表格 | 338 个 | Markdown 表格分隔行计数 |
| 章 / 附录 | 30 / 7 | — |

> 设计方案的目标是 48.7 万字，首版实际正文 8.02 万计字（含附录 9.66 万），**密度约为目标的 1/6**。差距与两条处理路径（扩写 / 改口径）见 `design/00-设计方案.md` 文末"首版对账"。

## 目录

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

## 附录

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
design/          设计方案（md 源 + html + pdf）
book/part0..7/   正文，一章一 md
assets/svg/      全部手写内联 SVG 图源（含 cover / poster）
assets/print/    封面与海报的打印件（html / png / pdf）
tools/           md2html.py（md→单页 html）、build.sh（一键构建）、preview-svg.sh
dist/            html / pdf 交付产物
```

## 自检（2026-12-14 首轮）

| 项 | 结果 |
|---|---|
| 章节齐备 | 30 章 + 7 附录，`book/` 37 个 md 与 `dist/` 38 对 html/pdf 一一对应 ✅ |
| 图引用 | 22 处 `(fig:…)`，无缺图；21 张唯一 SVG（`arch-overview` 复用 2 次） ✅ |
| 代码围栏 | 37 个文件全为偶数，无未闭合 ✅ |
| 内部链接 | md 内相对链接 0 断链 ✅ |
| 表格 | 338 个；列数不齐 1 处（附录 E #83，正则竖线被当列分隔）→ 已修 ✅ |
| 渲染缺陷 | 附录 F 缩进围栏失效、第 11/19/F 有序列表断点重排、第 2 章占位图题 → 已修（详见 `design/00-设计方案.md`「二次对账」） ✅ |
| 合订本 | 294 页 / 65 MiB，37/37 章页码定位准确，书签正常 ✅ |
| 口径 | 计字/图/段/表全部改为 `tools/site.py` 现场复算值 ✅ |

## 构建

```sh
sh tools/build.sh               # 全部：book/**.md -> dist/*.html + dist/*.pdf
sh tools/build.sh 12            # 只构建文件名含 12 的章
sh tools/preview-svg.sh cover 1000 1415   # 单张 SVG 渲染 PNG 核对
```

依赖：python3、Chrome（导出 PDF 用）。图一律内联进 html，不引外链、不依赖 JS。

## 技术基线

StarRocks / Doris + SeaTunnel + DolphinScheduler + Superset，全部开源自建、私有化部署。
单机 docker-compose 即可跑通。

## 约定

- 表名前缀：`ods_` / `dim_` / `dwd_` / `dws_` / `ads_`
- 分区字段：`_ds`（`yyyyMMdd`）
- 金额：元，`decimal(20,4)`；比率存小数，展示用 %；佣金率用 bp
- 「T-1」= 上一个交易日，走 `dim_trade_cal`，不是自然日

## 在线站点

- 目录页 <https://kimmking.cn/data-book/>（封面 + 海报 + 30 章 + 7 附录，逐章 HTML/PDF）
- **全书合订本 PDF**：`dist/数据平台建设实战-卷一.pdf`，294 页 / 68 MB，A4 连续页码、目录带真实页码、PDF 书签按篇/章展开，封面海报满幅收录。生成：`python3 tools/book_pdf.py`
- 部署：`sh tools/deploy.sh build`（构建 → 生成站点首页 → rsync 到 `kkex:/root/public/data-book/` → 校验）
- 首页入口：`kimmking.cn` 作品区「数据平台建设实战 卷一」


---

## 卷二：构建与口径（2026-12-15 起）

```sh
sh tools/build.sh --vol 2          # book2/**.md -> dist/vol2/*.html + *.pdf
sh tools/build.sh --vol 2 03       # 只构建卷二文件名含 03 的章
python3 tools/site.py --vol 2      # dist/vol2/index.html（字数/图/表现场复算）
python3 tools/print2.py 2          # 卷二封面海报 -> assets/print2/{html,png,pdf}
sh tools/deploy.sh --vol 2 build   # 构建 + 首页 + rsync 到 kimmking.cn/data-book/vol2-doris
sh tools/deploy.sh --vol 2 sr      # StarRocks 版发布到 kimmking.cn/data-book/vol2-sr
```

两卷共用一套构建脚本，配置集中在 `tools/volumes.py`（目录、标题、版本、篇结构、文案）。
**不要复制脚本**——两份构建逻辑必然漂移。

| 卷 | 源码 | 图 | 产物 | 站点 |
|---|---|---|---|---|
| 卷一 | `book/` | `assets/svg/` | `dist/` | `/data-book/` |
| 卷二 | `book2/` | `assets/svg2/` | `dist/vol2/` | `/data-book/vol2-doris/` · `/data-book/vol2-sr/` |

卷二实测（第 0~2 篇，2026-12-15）：9 章 / 63,658 计字 / 15 图 / 89 段代码 / 157 表。对账见设计方案 §11、§12、§13。

POC（147 单机，`code2/`）：MySQL 8.0.36 → Flink CDC 3.2.1 → Kafka 3.6 跑通；消息层实测用 Kafka 3.6.2 KRaft（含双 broker 副本演练、Schema Registry 7.6.0）。

```sh
sh code2/poc/01-binlog-image.sh   # 三档行镜像的事务字节数（500 / 348 / 500）
sh code2/poc/02-big-txn.sh        # 大事务尺寸与耗时
sh code2/poc/05-pitfalls.sh       # 十二坑里可复现的九个
sh code2/poc/06-snapshot.sh 4     # 2,000 万行全量快照（403 s / 4.96 万行每秒）
sh code2/poc/08-kafka-partition.sh    # 分区数与 acks 对吞吐/延迟的影响（单副本 + KRaft 元数据）
sh code2/poc/09-kafka-encodings.py    # 同一事件在 JSON / Avro / Protobuf 下的字节数
sh code2/poc/10-kafka-schema-registry.py  # 7 种 schema 演进 × 3 种兼容级别（需先起 Schema Registry）
sh code2/poc/11-kafka-stability.sh    # 积压（lag）与分区倾斜的真实形态
sh code2/poc/12-kafka-rehash.py       # 扩分区 4→8 的 key 重映射（实测 49.2%）
sh code2/poc/13-kafka-compression.sh  # 主题磁盘占用与 lz4/snappy/zstd 压缩比
sh code2/poc/14-kafka-replication.sh  # 双副本 acks=all、停 broker2 触发 NotEnoughReplicas
sh code2/poc/15-lag-triage.py grp-lag  # 积压三段法的可执行版（max/avg 分型）
```

实测台账：`design/02-卷二实测台账.md`。
