# data-book 项目长期笔记

《数据平台建设实战》两卷：卷一（离线 Batch，30 章已完成）、卷二（实时 Streaming，30 章 + 附录 A~G 已完成，2026-12-15 收口）。
券商案例、开源自建栈；卷二主栈 Flink CDC + Kafka + Flink + StarRocks + Paimon。

## 结构约定

- 卷一：`book/part0~part7/*.md`：30 章，文件名 `NN-标题.md`；`book/appendix/*.md`：附录 A~G
- 卷二：`book2/part0~part8/*.md`：30 章（9 篇）；`book2/appendix/`；图 `assets/svg2/`；产物 `dist/vol2/`；代码 `code2/`
- **两卷共用一套构建脚本**，配置在 `tools/volumes.py`，用 `--vol 2` 切换；不复制脚本
- `design/00-设计方案.md`：总纲 + 文末「首版对账」
- `assets/svg/*.svg`：手写内联 SVG（`(fig:name)` 引用）；`assets/svg/{cover,poster}.svg` 为封面与海报
- `assets/print/`：封面海报的 HTML 包装 + 2480 宽 PNG + PDF
- `dist/`：构建产物（37 html + 37 pdf + index.html），**已入库**（用户 2026-12-15 明确决定维持入库，别再提议移出或转 LFS）
- `dist/.bookpdf/`：`book_pdf.py` 两遍打印中间件（pass1/pass2 各 18MB），**已 gitignore，绝不入库**

## 体积基线（2026-12-15 实测）

- 源码+素材 8.4MB（book 620K / design 5.2M / assets 2.5M / tools 68K）；`dist/` 161MB；`.git` 84MB
- 整书 PDF 68.41MB / 294 页 / 238KB 每页；历史有 4 份副本共 268MB 原始
- 68MB 根因：Chrome 把 PingFang SC / STSongti-SC-Bold / Menlo-Bold 退化成 **Type 3**（719 个 `/CharProcs`），汉字变矢量路径内联进页面流。换字体（-4%）、pypdf 去重（-5%）均无效，**别重复试**；本机 brew 被 sandbox_apply 拒绝，装不了 gs/qpdf

## 构建与发布

```sh
sh tools/build.sh          # 卷一 全部 md → html → pdf
sh tools/build.sh 14       # 卷一 只构建文件名含 14 的章
sh tools/build.sh --vol 2  # 卷二 → dist/vol2/
python3 tools/site.py [--vol 2]   # 生成首页（字数/图/表现场复算）
python3 tools/print2.py 2  # 卷二封面海报 → assets/print2/{html,png,pdf}
sh tools/deploy.sh [--vol 2] build  # 构建 + 首页 + rsync 并校验
sh tools/preview-svg.sh <name> 916 440   # 单张 SVG 渲染 PNG，核对文字溢出
```

## 线上

- https://kimmking.cn/data-book/ （卷一目录页）
- https://kimmking.cn/data-book/vol2/ （卷二目录页，进行中）
- 服务器路径 `/root/public/data-book/`，nginx `location /data-book/`（root /root/public, no-cache）
- 个人首页 `kimmking.cn` 作品区有入口卡（/root/public/home/index.html）

## 口径（必须一致）

- 计字 = 汉字数 + 英文词数，剔除代码块与空白；正文 9.66 万计字
- 图 = 正文 `(fig:…)` 引用数（22 张）；代码段 = 三反引号对数（356 段）
- 工具数 42（第 3、4 章、附录 A、设计方案四处一致）
- 版本号：卷一 `20261214-v1`、卷二 `20261215-v2`，作者 `kimmking`；封面海报都带
- 卷二第 0 篇实测：2 章 / 14,858 计字 / 4 图 / 14 段 / 29 表（目标 1.6 万，93%）
- 卷二第 1 篇实测：4 章 / 24,641 计字 / 6 图 / 53 段 / 100 表（目标 3.6 万，68%）
- 卷二第 2 篇实测：3 章 / 24,159 计字 / 5 图 / 22 段 / 57 表（目标 2.4 万，101%）
- 卷二第 3 篇实测：5 章 / 39,151 计字 / 11 图 / 73 段 / 74 表（目标 5 万，78%）
- 卷二第 4~8 篇实测（扩写后）：16 章 / 67,572 计字 / 17 图 / 45 段 / 222 表（目标 12.6 万，53%）；30 章全部 ≥ 4,000 计字
- 卷二累计：30 章 / 171,175 计字 / 42 图 / 207 段 / 454 表；+附录 12,595 字 = 全书 183,770 计字 / 42 图 / 216 段 / 508 表
- 图数口径：site.py 数 `(fig:…)` 引用；第 30 章有引用但无 `![]` 包裹，`![]` 口径会多 1 张——以 site.py 为准
- 分篇对账脚本按 `part\d` 目录分组（文件名前缀 ≠ part 编号，`n//3` 分组会错）
- 卷二关键数字（全书统一，不许第二值）：14,200 evt/s 峰值、日 71 GB、峰谷比 8:1、
  1,842 张表只接 46 张、32 topic / 28 job / 41 表、端到端实测 P95 1,975 ms 承诺 2.3 s（P99 4.1 s）、
  增量 TCO 83.1 万/年、ROI 2.31:1

## 教训

- 整幅 SVG 渲染要自建 HTML 包装（preview-svg.sh 的 900px div 会裁掉 1240 宽画布）
- 封面海报截图：`--window-size=794,版面高+120` + `--force-device-scale-factor=3.1246` 截高图后 PIL crop 回 2480 宽；直接按 794×1123 截会少 40px（见 tools/print2.py）
- SVG 文字溢出/重叠只能靠渲染后看图发现，写完就截
- macOS 自带 rsync 2.6.9 不支持 `--info=stats2`，用 `--stats`
- **147 POC 环境**：无 docker → apt 装 docker.io；Hub 走 daemon.json 镜像（daocloud / 1panel）；MySQL 必须调 `innodb_buffer_pool_size=8G`（默认 128M 会让 200 万行插入要 15 分钟）
- 实测台账固定在 `design/02-卷二实测台账.md`，正文数字必须与它一致
- **147 Kafka POC**：Kafka 3.6.2 KRaft（`rt-kafka`）；加第二 broker 用同 `ClusterId` + `node.id=2` docker run（`poc/14` 自动读取 cluster id）；Schema Registry 7.6.0 镜像可拉（3.6 GB，`--network code2_default`，bootstrap `rt-kafka:9092`）
- 压缩比测试必须用多样化负载（10,000 行不同事件）；同一条消息重复 100 万次会压出 10 倍+ 假数字
- Kafka 单副本下 acks 0/1/all 测不出差异（2.24~2.36M 条/秒）；acks 代价只在双副本（all 44.3 万 vs 1 99.2 万）
- 图片语法：`![图 X-Y ...](fig:name)` 必须**独占一行**，用表格包裹不会被内联
- **147 Flink POC**：SQL Client `ADD JAR` 会重建 classloader，只要写了 ADD JAR 就必须把所有 connector jar 一并显式 ADD，否则 `Could not find any factory for identifier 'kafka'`；UDF 编译必须 `javac --release 11`（容器 JRE 11，宿主机 javac 21 出 class 65 会 UnsupportedClassVersionError）
- **147 upsert-kafka source**：消息 key 必须非空，灌数用 `parse.key=true` + `key.separator=|`（不能用 JSON 自带冒号 `:`）；只灌 value 会被当 tombstone 静默丢弃，作业 RUNNING、sink 零输出、state 恒定
- Flink 窗口/join 状态清理：RocksDB 墓碑 + compaction 让单次 checkpoint 读数会跳，不可一次断言"清了/没清"；容量按峰值。regular join 无清理机制，哨兵推水位线也不降
- Flink SQL 流模式：`APPROX_COUNT_DISTINCT` 报 does not support yet for streaming；`ARRAY_AGG` 语法失败；`COLLECT` 可用（去重 multiset）；`upsert-kafka` sink 接 changelog 必须声明 PRIMARY KEY
- 水位线迟到判据是「窗口尾 ≤ 到达时水位线」，不是「回拨量 > D」；事件时间停住时墙钟再走窗口也不关，要补记录推进水位线（第 11 章实测）
- **扩写压线手法**：每章补 `###` 小节，形式限推演/反例/边界案例/完整账，材料指回正文章节与台账不引新数字；每补 1 章即 commit；扩写期间别 Read 全文（上下文杀手），用 Grep 定位锚点
- 第 20 章压线花了 5 轮 Edit（2,736 → 4,008）：每轮补 200~400 字的小节，Edit 增量要略大于缺口再复算，避免 34 字这种长尾
- **合订本定位靠部首折叠表**（`tools/book_pdf.py`）：Chrome/PingFang 的 ToUnicode 把「口」字形拆成两套编码（U+2F1C 错标 + U+2F1D 正标），全文 754 处口径/窗口解出 U+2F1C、明文 U+53E3 为 0。`_RADICAL_MAP[0x2f1c]` 必须映射"口"；`norm()` 必须**先 fold 再 NFKC**（`NFKC(fold_radicals(s))`）——反了会被 NFKC 先把 U+2F1C 折成"又"导致失效。①② 也会被解成 "12"
