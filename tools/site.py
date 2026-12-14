#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""生成站点首页 dist/index.html（部署后即 kimmking.cn/data-book/ 的 index.html）。

数字全部现场复算：
  计字 = 汉字数 + 英文词数，剔除代码块与空白（与设计方案「首版对账」同口径）
  图数 = 正文里 (fig:xxx) 引用数
  表数 = Markdown 表格分隔行数
章号与排序取自文件名前缀（01~30），篇归属按目录 part0~part7。

用法: python3 tools/site.py
"""

import glob
import html
import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BOOK = os.path.join(ROOT, "book")
DIST = os.path.join(ROOT, "dist")
ASSETS = os.path.join(ROOT, "assets")

AUTHOR = "kimmking"
VERSION = "20261214-v1"
TITLE = "数据平台建设实战"
SUBTITLE = "从多源 MySQL 到离线数据仓库"
VOLUME = "卷一 · 离线 Batch"

PARTS = [
    ("part0", "第 0 篇", "认识问题", "先看清困境的形状，再谈技术选型"),
    ("part1", "第 1 篇", "需求与选型", "把需求收敛成分层与 SLA，把选型变成可复算的权重"),
    ("part2", "第 2 篇", "数据接入", "盘点、对齐、同步、守门：接入层决定后面 80% 的口径"),
    ("part3", "第 3 篇", "数仓建模", "分层负面清单、维度建模、ODS/DWD/DWS/ADS 逐层落地"),
    ("part4", "第 4 篇", "开发与调度", "SQL 工程化、五层 DAG、七道门与运维成本"),
    ("part5", "第 5 篇", "质量与治理", "六维质量、血缘影响分析、四级安全与审计"),
    ("part6", "第 6 篇", "数据应用", "报表、大屏、导出服务、推送回流"),
    ("part7", "第 7 篇", "落地", "团队、路线图、20 个坑与 8 个反模式"),
]

CSS = """
:root{
  --paper:#faf9f5; --paper-2:#f2efe7; --ink:#1c1f23; --ink-2:#40474f;
  --muted:#6d7480; --line:#e2ddd1; --line-2:#d2ccbd; --accent:#0f6b62;
  --accent-soft:#e4f0ee; --warn:#8a5a12; --warn-soft:#fbf1e0;
}
@media (prefers-color-scheme: dark){
  :root{
    --paper:#16181b; --paper-2:#1e2124; --ink:#e6e6e4; --ink-2:#c5c8cc;
    --muted:#8e949c; --line:#2c3034; --line-2:#3a3f45; --accent:#5ec9b8;
    --accent-soft:#17322e; --warn:#e0b070; --warn-soft:#2e2519;
  }
}
*{box-sizing:border-box}
body{margin:0;background:var(--paper);color:var(--ink);
  font:16px/1.75 -apple-system,BlinkMacSystemFont,"PingFang SC","Noto Sans CJK SC","Microsoft YaHei",sans-serif}
a{color:var(--accent);text-decoration:none}
a:hover{text-decoration:underline}
.wrap{max-width:1040px;margin:0 auto;padding:0 24px 80px}

header.hero{display:flex;gap:40px;align-items:flex-start;padding:56px 0 40px;border-bottom:1px solid var(--line)}
.cover{flex:0 0 236px;filter:drop-shadow(0 12px 24px rgba(20,30,28,.16))}
.cover svg{display:block;width:100%;height:auto;border-radius:2px}
.hero-txt{flex:1;min-width:0;padding-top:6px}
.kicker{font-size:12.5px;letter-spacing:.22em;color:var(--accent);margin:0 0 14px}
h1{font-size:38px;line-height:1.25;margin:0 0 10px;letter-spacing:.02em}
.sub{font-size:18px;color:var(--ink-2);margin:0 0 6px}
.vol{display:inline-block;margin-top:4px;font-size:13px;color:var(--warn);
  background:var(--warn-soft);border:1px solid #e6d3b0;border-radius:20px;padding:2px 12px}
.byline{color:var(--muted);font-size:13.5px;margin:18px 0 0}
.byline b{color:var(--ink-2);font-weight:600}

.chips{display:flex;flex-wrap:wrap;gap:8px;margin:22px 0 0;padding:0;list-style:none}
.chips li{font-size:12.5px;color:var(--ink-2);background:var(--paper-2);
  border:1px solid var(--line);border-radius:6px;padding:4px 10px}
.chips li b{color:var(--accent);font-variant-numeric:tabular-nums}

.acts{display:flex;flex-wrap:wrap;gap:10px;margin:26px 0 0}
.acts a{display:inline-block;padding:9px 18px;border-radius:8px;font-size:14px;
  border:1px solid var(--accent);color:var(--accent);background:transparent}
.acts a.k{background:var(--accent);border-color:var(--accent);color:#fff}
.acts a:hover{text-decoration:none;opacity:.88}

.note{margin:26px 0 0;padding:14px 16px;background:var(--paper-2);border-left:3px solid var(--line-2);
  border-radius:0 6px 6px 0;color:var(--ink-2);font-size:14px}
.note b{color:var(--ink)}

h2{font-size:20px;margin:56px 0 6px;padding-bottom:10px;border-bottom:2px solid var(--ink)}
h2 em{font-style:normal;font-size:12px;letter-spacing:.18em;color:var(--muted);margin-left:10px}
.pdesc{color:var(--muted);font-size:13.5px;margin:0 0 14px}
.pblock{margin-top:34px}
.phead{display:flex;align-items:baseline;gap:12px;margin:0 0 8px}
.phead b{font-size:15px}
.phead span{font-size:12.5px;color:var(--muted)}

table{width:100%;border-collapse:collapse;font-size:14.5px}
td{padding:8px 10px;border-bottom:1px solid var(--line);vertical-align:baseline}
tr:hover td{background:var(--paper-2)}
td.n{width:52px;color:var(--muted);font-variant-numeric:tabular-nums;font-size:13px}
td.w{width:96px;text-align:right;color:var(--muted);font-variant-numeric:tabular-nums;font-size:12.5px}
td.l{width:130px;text-align:right;white-space:nowrap;font-size:12.5px}
td.l a{margin-left:10px}
td.l a.pdf{color:var(--muted)}

.poster-wrap{display:flex;gap:36px;align-items:flex-start;margin-top:18px}
.poster{flex:0 0 320px;filter:drop-shadow(0 10px 22px rgba(20,30,28,.16))}
.poster svg{display:block;width:100%;height:auto;border-radius:2px}
.poster-side{flex:1;min-width:0}
.poster-side p{color:var(--ink-2);font-size:14.5px}

footer{margin-top:64px;padding-top:22px;border-top:1px solid var(--line);
  color:var(--muted);font-size:12.5px;line-height:1.9}
footer code{background:var(--paper-2);padding:1px 5px;border-radius:4px;font-size:12px}

@media (max-width:760px){
  header.hero{flex-direction:column;gap:26px}
  .cover{flex:none;width:180px}
  h1{font-size:28px}
  .poster-wrap{flex-direction:column}
  .poster{flex:none;width:260px}
  td.l{width:96px}
}
"""


def words_of(path):
    s = open(path, encoding="utf-8").read()
    body = re.sub(r"```.*?```", "", s, flags=re.S)
    cjk = len(re.findall(r"[\u4e00-\u9fff]", body))
    lat = len(re.findall(r"[A-Za-z]+", body))
    return cjk + lat


def figs_of(path):
    return len(re.findall(r"\(fig:[a-z0-9\-]+\)", open(path, encoding="utf-8").read()))


def tables_of(path):
    s = open(path, encoding="utf-8").read()
    return len(re.findall(r"^\|[\s\-:|]+\|$", s, re.M))


def code_of(path):
    s = open(path, encoding="utf-8").read()
    return len(re.findall(r"^\s{0,6}```", s, re.M)) // 2


def chapters():
    rows = []
    for f in glob.glob(os.path.join(BOOK, "part*", "*.md")):
        base = os.path.basename(f)[:-3]
        num = base.split("-")[0]
        title = base.split("-", 1)[1] if "-" in base else base
        rows.append(dict(part=os.path.basename(os.path.dirname(f)), num=num,
                         title=title, base=base, words=words_of(f),
                         figs=figs_of(f), tables=tables_of(f), code=code_of(f), path=f))
    rows.sort(key=lambda r: r["num"])
    return rows


def appendices():
    rows = []
    for f in sorted(glob.glob(os.path.join(BOOK, "appendix", "*.md"))):
        base = os.path.basename(f)[:-3]
        letter, title = base.split("-", 1)
        rows.append(dict(letter=letter, title=title, base=base, words=words_of(f),
                         tables=tables_of(f), code=code_of(f)))
    return rows


def inline_svg(name, rel):
    p = os.path.join(ASSETS, "svg", name + ".svg")
    if not os.path.exists(p):
        return f'<div style="color:var(--muted);font-size:13px">缺 {name}.svg</div>'
    s = open(p, encoding="utf-8").read()
    s = re.sub(r'\s+width="\d+"\s+height="\d+"', ' width="100%"', s, count=1)
    s = re.sub(r"^<\?xml[^>]*\?>\s*", "", s)
    return s


def full_pdf():
    """全书合订本：返回 (文件名, 页数, MB)，缺文件时返回占位文本。"""
    name = "数据平台建设实战-卷一.pdf"
    path = os.path.join(DIST, name)
    if not os.path.exists(path):
        return None
    try:
        from pypdf import PdfReader
        pages = len(PdfReader(path).pages)
    except Exception:
        pages = None
    return name, pages, os.path.getsize(path) / 1048576


def main():
    chs = chapters()
    aps = appendices()
    tw = sum(c["words"] for c in chs)
    aw = sum(a["words"] for a in aps)
    tfig = sum(c["figs"] for c in chs)
    tcode = sum(c["code"] for c in chs) + sum(a["code"] for a in aps)
    ttab = sum(c["tables"] for c in chs) + sum(a["tables"] for a in aps)

    by_part = {}
    for c in chs:
        by_part.setdefault(c["part"], []).append(c)

    blocks = []
    for key, label, name, desc in PARTS:
        rows = by_part.get(key, [])
        if not rows:
            continue
        trs = []
        for c in rows:
            trs.append(
                '<tr><td class="n">%s</td><td><a href="%s.html">%s</a></td>'
                '<td class="w">%s</td>'
                '<td class="l"><a href="%s.html">阅读</a>'
                '<a class="pdf" href="%s.pdf">PDF</a></td></tr>'
                % (c["num"], c["base"], html.escape(c["title"]),
                   "{:,}".format(c["words"]), c["base"], c["base"]))
        blocks.append(
            '<div class="pblock"><div class="phead"><b>%s %s</b><span>%d 章</span></div>'
            '<p class="pdesc">%s</p><table>%s</table></div>'
            % (label, name, len(rows), desc, "".join(trs)))

    ap_rows = []
    for a in aps:
        ap_rows.append(
            '<tr><td class="n">%s</td><td><a href="%s.html">%s</a></td>'
            '<td class="w">%s</td>'
            '<td class="l"><a href="%s.html">阅读</a>'
            '<a class="pdf" href="%s.pdf">PDF</a></td></tr>'
            % (a["letter"], a["base"], html.escape(a["title"]),
               "{:,}".format(a["words"]), a["base"], a["base"]))
    appendices_html = (
        '<div class="pblock"><div class="phead"><b>附录 A~G</b><span>%d 篇</span></div>'
        '<p class="pdesc">工具速查 / 术语 200 条 / 规范模板 / 盘点模板 / 质量规则 100 条 / 检查清单 / 参考资源</p>'
        '<table>%s</table></div>' % (len(aps), "".join(ap_rows))
    )

    first = chs[0]["base"]
    fp = full_pdf()
    if fp:
        full_name, full_pages, full_mb = fp
        full_href = ('<a href="%s">全书 PDF（%s 页 / %.0f MB）</a>'
                     % (full_name, full_pages or "?", full_mb))
        full_note = ('<p class="note"><b>全书合订本 PDF</b>：%d 页，A4 连续页码，'
                     '目录带真实页码，PDF 书签按篇/章展开；封面与海报满幅收录。'
                     '适合打印装订或离线通读。</p>' % (full_pages or 0))
    else:
        full_href, full_note = "", ""
    cover = inline_svg("cover", "")
    poster = inline_svg("poster", "")

    page = f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{TITLE} · {VOLUME}</title>
<meta name="description" content="{TITLE}（{VOLUME}）：{SUBTITLE}。{len(chs)} 章 + {len(aps)} 附录，作者 {AUTHOR}，版本 {VERSION}。">
<style>{CSS}</style>
</head>
<body>
<div class="wrap">

<header class="hero">
  <div class="cover">{cover}</div>
  <div class="hero-txt">
    <p class="kicker">DATA PLATFORM IN PRACTICE</p>
    <h1>{TITLE}</h1>
    <p class="sub">{SUBTITLE}</p>
    <span class="vol">{VOLUME} · 版本 {VERSION}</span>
    <p class="byline">作者 <b>{AUTHOR}</b>　·　一家券商（华信证券）的真实建设路径，从 12 个 MySQL 源库做到每日 08:00 出数</p>
    <ul class="chips">
      <li><b>{len(chs)}</b> 章</li>
      <li><b>{len(aps)}</b> 附录</li>
      <li><b>{tw/10000:.2f}</b> 万计字</li>
      <li><b>{tfig}</b> 张手写 SVG</li>
      <li><b>{tcode}</b> 段代码/配置</li>
      <li><b>{ttab}</b> 张表</li>
    </ul>
    <div class="acts">
      <a class="k" href="{first}.html">开始阅读第 1 章</a>
      <a href="{first}.pdf">下载第 1 章 PDF</a>
      {full_href}
      <a href="#chapters">章节目录</a>
      <a href="#poster">海报与封面</a>
    </div>
    <p class="note"><b>怎么读</b>：第 0~2 篇按「看清问题 → 盘需求 → 接数据」顺序读，可照着做；第 3 篇是全书重心（分层与四层建模），建议边读边建表；
    第 4~6 篇按岗位跳读（开发看调度、治理看质量、应用看报表）；第 7 篇在开工前读一遍路线图。</p>
    {full_note}
  </div>
</header>

<h2 id="chapters">章节目录<em>CONTENTS</em></h2>
<p class="pdesc">每章都有 HTML 单页（左侧目录可跳转）与 A4 PDF（可打印，代码块不折行）。字数按「汉字 + 英文词」现场统计，不含代码块与空白。</p>
{"".join(blocks)}
{appendices_html}

<h2 id="poster">封面与海报<em>COVER &amp; POSTER</em></h2>
<div class="poster-wrap">
  <div class="poster">{poster}</div>
  <div class="poster-side">
    <p>封面 A4（210×297mm）、海报 210×315mm（2:3），均为手写内联 SVG，不引外链图片、不依赖 JS，可直接打印或投屏。</p>
    <p>署名 <b>{AUTHOR}</b>，版本 <b>{VERSION}</b>；书脊、卷一/卷二 分册标识、八篇结构图都在图上。</p>
    <div class="acts" style="margin-top:4px">
      <a href="print/poster.png">海报 PNG（2480 宽）</a>
      <a href="print/poster.pdf">海报 PDF</a>
      <a href="print/cover.png">封面 PNG</a>
      <a href="print/cover.pdf">封面 PDF</a>
    </div>
  </div>
</div>

<footer>
  {TITLE}（{VOLUME}）· 作者 {AUTHOR} · 版本 {VERSION}<br>
  本页由 <code>tools/site.py</code> 从 <code>book/**.md</code> 生成，字数与图表数现场复算；HTML 由 <code>tools/md2html.py</code> 渲染，PDF 经 Chrome headless 打印。<br>
  口径：计字 = 汉字数 + 英文词数，剔除代码块与空白；图 = 正文 <code>(fig:…)</code> 引用；表 = Markdown 表格。<br>
  源码 <a href="https://github.com/kimmking/data-book">github.com/kimmking/data-book</a>　·　<a href="https://kimmking.cn">kimmking.cn</a>
</footer>

</div>
</body>
</html>
"""
    os.makedirs(DIST, exist_ok=True)
    out = os.path.join(DIST, "index.html")
    open(out, "w", encoding="utf-8").write(page)
    print("已生成 dist/index.html：%d 章 / %d 附录 / %s 计字 / %d 图 / %d 段代码 / %d 表"
          % (len(chs), len(aps), format(tw + aw, ","), tfig, tcode, ttab))


if __name__ == "__main__":
    main()
