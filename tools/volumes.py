#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""两卷书的公共配置：一份定义，build.sh / site.py / book_pdf.py 共用。

设计原则：不复制构建脚本，只切换「配置 + 目录」。
  卷一：book/      + assets/svg/    -> dist/
  卷二：book2/     + assets/svg2/   -> dist/vol2/

用法：
    from volumes import get
    v = get(2)      # 2 或 "2"；缺省 1
"""

import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

VOLUMES = {
    1: dict(
        num=1,
        book="book",
        svg="assets/svg",
        print_dir="assets/print",
        dist="dist",
        site_path="",  # 站点根（kimmking.cn/data-book/）
        title="数据平台建设实战",
        subtitle="从多源 MySQL 到离线数据仓库",
        volume="卷一 · 离线 Batch",
        version="20261214-v1",
        author="kimmking",
        pdf_name="数据平台建设实战-卷一.pdf",
        tagline="一家券商（华信证券）的真实建设路径，从 12 个 MySQL 源库做到每日 08:00 出数",
        appendix_desc="工具速查 / 术语 200 条 / 规范模板 / 盘点模板 / 质量规则 100 条 / 检查清单 / 参考资源",
        parts=[
            ("part0", "第 0 篇", "认识问题", "先看清困境的形状，再谈技术选型"),
            ("part1", "第 1 篇", "需求与选型", "把需求收敛成分层与 SLA，把选型变成可复算的权重"),
            ("part2", "第 2 篇", "数据接入", "盘点、对齐、同步、守门：接入层决定后面 80% 的口径"),
            ("part3", "第 3 篇", "数仓建模", "分层负面清单、维度建模、ODS/DWD/DWS/ADS 逐层落地"),
            ("part4", "第 4 篇", "开发与调度", "SQL 工程化、五层 DAG、七道门与运维成本"),
            ("part5", "第 5 篇", "质量与治理", "六维质量、血缘影响分析、四级安全与审计"),
            ("part6", "第 6 篇", "数据应用", "报表、大屏、导出服务、推送回流"),
            ("part7", "第 7 篇", "落地", "团队、路线图、20 个坑与 8 个反模式"),
        ],
        how_to_read=(
            "第 0~2 篇按「看清问题 → 盘需求 → 接数据」顺序读，可照着做；"
            "第 3 篇是全书重心（分层与四层建模），建议边读边建表；"
            "第 4~6 篇按岗位跳读（开发看调度、治理看质量、应用看报表）；第 7 篇在开工前读一遍路线图。"
        ),
    ),
    2: dict(
        num=2,
        book="book2",
        svg="assets/svg2",
        print_dir="assets/print2",
        dist="dist/vol2",
        site_path="vol2",
        title="数据平台建设实战",
        subtitle="从 Binlog 到实时数据仓库",
        stack="Flink CDC 3.7.0 · Kafka 4.4.0 · Flink 2.2.2 · <b>StarRocks 4.2.0</b> · Paimon",
        volume="卷二 · 实时 Streaming",
        version="20261215-v2",
        author="kimmking",
        pdf_name="数据平台建设实战-卷二.pdf",
        tagline="同一个华信证券，从 12 套库的 binlog 出发，做到盘中 10 秒看到全公司成交额、60 秒预警维保比例",
        appendix_desc="实时工具 46 / 流式术语 220 条 / 实时规范模板 / 五段账盘点 / 质量规则 80 条 / 六份清单 / 参考资源",
        parts=[
            ("part0", "第 0 篇", "认识实时", "先判断该不该做，再决定用什么做"),
            ("part1", "第 1 篇", "变更捕获", "把 binlog 变成可信事件：全量、增量与十二个坑"),
            ("part2", "第 2 篇", "消息层", "主题与分区、契约与演进、积压与跨区"),
            ("part3", "第 3 篇", "流计算", "Flink 的八个关键理解：状态、时间、窗口、Join、SQL 工程化"),
            ("part4", "第 4 篇", "实时数仓分层", "同名不同物：ODS/DWD/DWS/ADS 与流批口径对齐"),
            ("part5", "第 5 篇", "存储与服务", "让秒级数据查得动：写入、查询、端到端时延与容量"),
            ("part6", "第 6 篇", "质量与治理", "流上的可信：质量规则、四段血缘、监控与故障复盘"),
            ("part7", "第 7 篇", "实时应用", "三个能上线的东西：大屏、风控、埋点标签"),
            ("part8", "第 8 篇", "落地", "团队与债、路线图与成本、坑与反模式"),
        ],
        how_to_read=(
            "第 0 篇两章决定项目生死，务必先读；第 1~2 篇是接入与消息层，可照着配置跑；"
            "第 3 篇是技术核心（状态、时间、窗口、Join），边读边改 `code2/` 里的作业；"
            "第 4 篇第 18 章（流批对账）是全书最重要的一章，读两遍；第 5~6 篇按岗位跳读；"
            "第 8 篇开工前先看 12 周路线图与 20 个坑。"
        ),
    ),
}


def get(num=1):
    """取卷配置。num 可为 1/2/"1"/"2"/None，非法值回落卷一。"""
    try:
        n = int(num)
    except (TypeError, ValueError):
        n = 1
    return dict(VOLUMES.get(n, VOLUMES[1]))


def paths(v):
    """把配置里的相对路径展开成绝对路径。"""
    return dict(
        book=os.path.join(ROOT, v["book"]),
        svg=os.path.join(ROOT, v["svg"]),
        print_dir=os.path.join(ROOT, v["print_dir"]),
        dist=os.path.join(ROOT, v["dist"]),
    )


def parse_vol(argv):
    """从命令行里取 --vol N，返回 (vol, 去掉该参数后的 argv)。"""
    argv = list(argv)
    vol = 1
    if "--vol" in argv:
        i = argv.index("--vol")
        vol = argv[i + 1] if i + 1 < len(argv) else 1
        del argv[i:i + 2]
    return vol, argv
