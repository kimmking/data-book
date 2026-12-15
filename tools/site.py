#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""生成站点首页 dist/index.html（部署后即 kimmking.cn/data-book/ 的 index.html）。

数字全部现场复算：
  计字 = 汉字数 + 英文词数，剔除代码块与空白（与设计方案「首版对账」同口径）
  图数 = 正文里 (fig:xxx) 引用数
  表数 = Markdown 表格分隔行数
章号与排序取自文件名前缀（01~30），篇归属按目录 part0~part7。

用法:
    python3 tools/site.py            # 卷一 -> dist/index.html
    python3 tools/site.py --vol 2    # 卷二 -> dist/vol2/index.html
"""

import glob
import html
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import volumes

ROOT = volumes.ROOT
_vol, _ = volumes.parse_vol(sys.argv)
V = volumes.get(_vol)
P = volumes.paths(V)
BOOK = P["book"]
DIST = P["dist"]
ASSETS = os.path.join(ROOT, "assets")

AUTHOR = V["author"]
VERSION = V["version"]
TITLE = V["title"]
SUBTITLE = V["subtitle"]
VOLUME = V["volume"]
PARTS = V["parts"]
TAGLINE = V["tagline"]
# 整体技术栈（仅卷二配置里有）：<b> 包主存储引擎突出显示；_PLAIN 给 meta description
STACK = V.get("stack", "")
STACK_PLAIN = STACK.replace("<b>", "").replace("</b>", "")
STACK_META = ("技术栈 %s。" % STACK_PLAIN) if STACK else ""
STACK_SUB = ('\n  <p class="substack">%s</p>' % STACK) if STACK else ""
STACK_BR = ('<br>技术栈　<span class="substack">%s</span>，关键数字出自 147 服务器 POC 实测'
            % STACK) if STACK else ""
APPENDIX_DESC = V["appendix_desc"]
HOW_TO_READ = V["how_to_read"]
PDF_NAME = V["pdf_name"]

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
.substack{font-family:"SF Mono",Menlo,Consolas,monospace;font-size:12.5px;letter-spacing:.02em;color:var(--muted)}
.substack b{color:var(--accent);font-weight:700}
p.substack{margin:2px 0 6px}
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
    p = os.path.join(P["svg"], name + ".svg")
    if not os.path.exists(p):
        return f'<div style="color:var(--muted);font-size:13px">缺 {name}.svg</div>'
    s = open(p, encoding="utf-8").read()
    s = re.sub(r'\s+width="\d+"\s+height="\d+"', ' width="100%"', s, count=1)
    s = re.sub(r"^<\?xml[^>]*\?>\s*", "", s)
    return s


def full_pdf():
    """全书合订本：返回 (文件名, 页数, MB)，缺文件时返回占位文本。"""
    name = PDF_NAME
    path = os.path.join(DIST, name)
    if not os.path.exists(path):
        return None
    try:
        from pypdf import PdfReader
        pages = len(PdfReader(path).pages)
    except Exception:
        pages = None
    return name, pages, os.path.getsize(path) / 1048576


def other_vol_stats():
    """另一卷的现场复算统计（供两卷互链）：返回 dict 或 None。

    卷一首页挂「卷二进行中」入口卡，卷二首页挂「卷一」入口卡；
    数字与各自 site.py 输出同口径（汉字 + 英文词，剔除代码与空白）。
    """
    ov = volumes.get(2 if V["num"] == 1 else 1)
    op = volumes.paths(ov)
    if not os.path.isdir(op["book"]):
        return None
    chs = []
    for f in glob.glob(os.path.join(op["book"], "part*", "*.md")):
        chs.append(words_of(f))
    aps = [words_of(f) for f in glob.glob(os.path.join(op["book"], "appendix", "*.md"))]
    nch = len(glob.glob(os.path.join(op["book"], "part*", "*.md")))
    return dict(num=ov["num"], volume=ov["volume"], version=ov["version"],
                chs=nch, aps=len(aps), words=sum(chs) + sum(aps))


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
        '<p class="pdesc">%s</p>'
        '<table>%s</table></div>' % (len(aps), APPENDIX_DESC, "".join(ap_rows))
    ) if aps else ""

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

    ov = other_vol_stats()
    if ov:
        # 卷一 index 里指向 vol2/（服务器上 301 到 vol2-doris/，本地 dist/vol2 直链）；
        # 卷二 index 里指向 ../（即站点根 = 卷一）。原来是空串，卷二的互链卡会链回自己。
        ov_href = "vol2/" if ov["num"] == 2 else "../"
        ov_label = ("卷二（实时 Streaming）· 进行中" if ov["num"] == 2
                    else "卷一（离线 Batch）· 已完成")
        cross_link = (
            '\n<div class="acts" style="margin-top:6px">'
            '<a class="k" href="{h}">{label}</a>'
            '<span style="color:var(--muted);font-size:13px;align-self:center">'
            '{nch} 章{aps} · {words} 万计字 · 版本 {ver}</span></div>'
        ).format(h=ov_href, label=ov_label, nch=ov["chs"],
                 aps=("" if not ov["aps"] else " + %d 附录" % ov["aps"]),
                 words="%.2f" % (ov["words"] / 10000), ver=ov["version"])
    else:
        cross_link = ""

    page = f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{TITLE} · {VOLUME}</title>
<meta name="description" content="{TITLE}（{VOLUME}）：{SUBTITLE}。{STACK_META}{len(chs)} 章 + {len(aps)} 附录，作者 {AUTHOR}，版本 {VERSION}。">
<style>{CSS}</style>
</head>
<body>
<div class="wrap">

<header class="hero">
  <div class="cover">{cover}</div>
  <div class="hero-txt">
    <p class="kicker">DATA PLATFORM IN PRACTICE</p>
    <h1>{TITLE}</h1>
    <p class="sub">{SUBTITLE}</p>{STACK_SUB}
    <span class="vol">{VOLUME} · 版本 {VERSION}</span>
    <p class="byline">作者 <b>{AUTHOR}</b>　·　{TAGLINE}{STACK_BR}</p>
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
    {cross_link}
    <p class="note"><b>怎么读</b>：{HOW_TO_READ}</p>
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
    <p>署名 <b>{AUTHOR}</b>，版本 <b>{VERSION}</b>；书脊、卷一 / 卷二 分册标识、篇结构图都在图上。</p>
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
  本页由 <code>tools/site.py --vol {V['num']}</code> 从 <code>{V['book']}/**.md</code> 生成，字数与图表数现场复算；HTML 由 <code>tools/md2html.py</code> 渲染，PDF 经 Chrome headless 打印。<br>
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
    print("已生成 %s：%d 章 / %d 附录 / %s 计字 / %d 图 / %d 段代码 / %d 表"
          % (os.path.relpath(out, ROOT), len(chs), len(aps), format(tw + aw, ","),
             tfig, tcode, ttab))


if __name__ == "__main__":
    main()
