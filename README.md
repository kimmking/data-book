# 数据平台建设实战（卷一）：从多源 MySQL 到离线数据仓库

一本讲「多源 MySQL → 离线数据仓库 → 数据应用」的施工手册型电子书。
案例：虚构中型券商「华信证券」，12 套 MySQL 业务库，4.2 TB，日增 15 GB。

**卷二**（后续）：实时数据平台 —— Flink / CDC / 消息队列 / 实时数仓 / 流批一体。

## 进度

| 阶段 | 内容 | 状态 |
|---|---|---|
| 设计方案 | 结构 + 券商案例 + 选型 + 交付规范 | ✅ v1.0 |
| M1 | 第 0 篇：第 1、2 章 | 第 1 章 ✅ / 第 2 章 ⬜ |
| M2 | 第 1 篇：第 3~5 章 | ⬜ |
| M3 | 第 2 篇：第 6~10 章 | ⬜ |
| M4 | 第 3 篇：第 11~16 章（技术核心） | ⬜ |
| M5 | 第 4~5 篇：第 17~23 章 | ⬜ |
| M6 | 第 6~7 篇：第 24~30 章 + 附录 | ⬜ |
| M7 | 三件套全量对账 | ⬜ |

正文目标：8 篇 30 章 + 7 附录，48.7 万字。

## 目录

```
design/          设计方案（md 源 + html + pdf）
book/part0..7/   正文，一章一 md
assets/svg/      全部手写内联 SVG 图源
tools/           md2html.py（md→单页 html）、build.sh（一键构建）
dist/            html / pdf 交付产物
```

## 构建

```sh
sh tools/build.sh        # 全部
sh tools/build.sh 01     # 只构建第 1 章
```

依赖：python3、Chrome（导出 PDF 用）。图一律内联进 html，不引外链、不依赖 JS。

## 技术基线

StarRocks / Doris + SeaTunnel + DolphinScheduler + Superset，全部开源自建、私有化部署。

## 约定

- 表名前缀：`ods_` / `dim_` / `dwd_` / `dws_` / `ads_`
- 分区字段：`_ds`（`yyyyMMdd`）
- 金额：元，`decimal(20,4)`；比率存小数，展示用 %；佣金率用 bp
- 「T-1」= 上一个交易日，走 `dim_trade_cal`，不是自然日
