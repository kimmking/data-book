#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""生成全书合订本 PDF（A4，连续页码，目录带真实页码，PDF 书签按篇/章分页）。

两遍打印：
  第 1 遍 —— 目录页码占位，Chrome 打印到临时 PDF
  第 2 遍 —— 用 pypdf 从临时 PDF 抽取每章起始页，回填目录，再打印
最后用 reportlab 叠页脚（书名 + 版本 + 页码）并用 pypdf 写书签与元数据。

用法:
    python3 tools/book_pdf.py                 卷一 -> dist/数据平台建设实战-卷一.pdf
    python3 tools/book_pdf.py --vol 2         卷二 -> dist/vol2/数据平台建设实战-卷二.pdf
    python3 tools/book_pdf.py /path/out.pdf   指定输出
"""

import glob
import io
import os
import re
import subprocess
import sys
import unicodedata

from pypdf import PdfReader, PdfWriter
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.cidfonts import UnicodeCIDFont
from reportlab.pdfgen import canvas

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tools"))
import md2html  # noqa: E402  复用已验证的 Markdown → HTML 转换
import topdf  # noqa: E402    Chrome 打印封装（等 PDF 落盘完再收进程）
import volumes  # noqa: E402 双卷配置

CHROME = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
_vol, _argv = volumes.parse_vol(sys.argv)
_V = volumes.get(_vol)
_P = volumes.paths(_V)
BOOKDIR = _P["book"]
SVGDIR = _P["svg"]
PRINTDIR = _P["print_dir"]
OUT = (_argv[1] if len(_argv) > 1
       else os.path.join(_P["dist"], _V["pdf_name"]))
WORK = os.path.join(_P["dist"], ".bookpdf")
TITLE = _V["title"]
VOLUME = _V["volume"]
AUTHOR = _V["author"]
VERSION = _V["version"]
_brief = "9 篇 30 章 + 7 附录" if _V["num"] == 2 else "8 篇 30 章 + 7 附录"
SUBTITLE = _V["subtitle"]

PARTS = [(k, "%s　%s" % (lbl, name), desc) for k, lbl, name, desc in _V["parts"]]

CSS = r"""
@page { size: A4; margin: 18mm 16mm 19mm }
@page:first { margin: 0 }
* { box-sizing:border-box; print-color-adjust:exact; -webkit-print-color-adjust:exact }
html,body { margin:0; padding:0 }
body { font:10.3pt/1.68 "Songti SC","STSong","Noto Serif CJK SC","PingFang SC",serif; color:#1c1f23 }
a { color:inherit; text-decoration:none }

/* 封面：整幅 A4，无页边距 */
.cover-page { width:210mm; height:297mm; margin:0; padding:0; overflow:hidden;
  page-break-after:always; break-after:page }
.cover-page svg { display:block; width:210mm !important; height:297mm !important }

/* 书名页 */
.title-page { page-break-after:always; break-after:page; padding-top:38mm; text-align:center }
.title-page .tp-kicker { font:9pt/1.8 "PingFang SC",sans-serif; letter-spacing:.42em; color:#0f6b62 }
.title-page h1 { font-size:30pt; letter-spacing:.06em; margin:22mm 0 6mm; line-height:1.3; border:0; padding:0 }
.title-page .tp-vol { font-size:16pt; color:#8a5a12; letter-spacing:.12em }
.title-page .tp-sub { font-size:13pt; color:#40474f; margin-top:14mm }
.title-page .tp-rule { width:48mm; height:2px; margin:12mm auto; background:#0f6b62 }
.title-page .tp-meta { font:10pt/2 "PingFang SC",sans-serif; color:#40474f }
.title-page .tp-meta b { color:#1c1f23 }
.title-page .tp-note { margin-top:26mm; font:9pt/1.9 "PingFang SC",sans-serif; color:#6d7480;
  border-top:1px solid #d2ccbd; padding-top:5mm; text-align:left }

/* 目录 */
.toc { page-break-after:always; break-after:page }
.toc h1 { font-size:21pt; border-bottom:2px solid #1c1f23; padding-bottom:3mm; margin:0 0 7mm }
.toc .part { font:700 10.5pt/1.8 "PingFang SC",sans-serif; color:#0f6b62; margin:5mm 0 1.5mm }
.toc .part small { display:block; font-weight:400; color:#6d7480; font-size:8.4pt }
.toc .ent { display:flex; align-items:baseline; gap:2mm; font:9.6pt/1.72 "PingFang SC",sans-serif;
  color:#40474f; margin:0 }
.toc .ent .t { flex:0 0 auto }
.toc .ent .dots { flex:1 1 auto; border-bottom:1px dotted #c9c2b4; transform:translateY(-1mm) }
.toc .ent .pg { flex:0 0 12mm; text-align:right; font-variant-numeric:tabular-nums; color:#6d7480 }
.toc .ent.app { margin-top:1mm }
.toc .foot { margin-top:9mm; border-top:1px solid #e2ddd1; padding-top:3mm;
  font:8.4pt/1.8 "PingFang SC",sans-serif; color:#6d7480 }

/* 正文 */
article { page-break-before:always; break-before:page }
article:first-of-type { page-break-before:auto; break-before:auto }
h1 { font-size:20pt; line-height:1.4; margin:0 0 8mm; padding:0 0 4mm;
  border-bottom:2px solid #0f6b62; page-break-after:avoid; break-after:avoid }
h2 { font-size:13.5pt; margin:8mm 0 3mm; padding-left:3mm; border-left:3px solid #0f6b62;
  page-break-after:avoid; break-after:avoid }
h3 { font-size:11.5pt; margin:6mm 0 2mm; page-break-after:avoid; break-after:avoid }
h4 { font-size:10.6pt; margin:4mm 0 2mm; page-break-after:avoid; break-after:avoid }
p { margin:0 0 3mm; orphans:2; widows:2 }
strong { color:#0f4f49 }
h1 .num, h2 .num { color:#0f6b62; margin-right:2mm }

.tbl { width:100%; margin:3mm 0 5mm; overflow:visible }
table { width:100%; border-collapse:collapse; font-size:8.9pt; line-height:1.5 }
thead { display:table-header-group }
tr, figure, blockquote { page-break-inside:avoid; break-inside:avoid }
th { background:#eef4f2; color:#173f3a; font-weight:700; text-align:left;
  border:1px solid #cfdbd7; padding:1.6mm 2mm }
td { border:1px solid #dcd7cb; padding:1.5mm 2mm; vertical-align:top }
td.ta-r, th.ta-r { text-align:right; font-variant-numeric:tabular-nums }
td.ta-c, th.ta-c { text-align:center }
tbody tr:nth-child(even) td { background:#faf9f5 }

pre { background:#f5f3ee; border:1px solid #ddd7ca; border-left:3px solid #c08a3e;
  border-radius:2px; padding:2.6mm 3mm; margin:3mm 0 5mm;
  page-break-inside:auto; break-inside:auto;
  font:7.9pt/1.5 "SFMono-Regular","Menlo","Consolas",monospace;
  white-space:pre-wrap; word-break:break-all; overflow-wrap:anywhere }
code { font-family:"SFMono-Regular","Menlo","Consolas",monospace; font-size:.92em;
  background:#f2efe7; padding:0 .5mm; border-radius:2px }
pre code { background:none; padding:0; font-size:1em }
blockquote { margin:3mm 0; padding:2mm 4mm; background:#fbf1e0;
  border-left:3px solid #c08a3e; color:#5c4520; font-size:9.4pt }
ul,ol { margin:0 0 3mm; padding-left:6mm }
li { margin:0 0 1mm; orphans:2; widows:2 }

figure.figbox { margin:5mm 0 6mm; padding:3mm 3mm 2mm; border:1px solid #e2ddd1;
  background:#fdfcf9; page-break-inside:avoid; break-inside:avoid }
figure svg { display:block; width:100% !important; height:auto !important; max-width:100% }
figcaption { margin-top:2mm; text-align:center; font:8.4pt/1.6 "PingFang SC",sans-serif; color:#6d7480 }
.meta { color:#8a5a12; font-size:9pt }

/* 海报页 */
.poster-page { page-break-before:always; break-before:page; text-align:center; padding-top:6mm }
.poster-page svg { width:168mm !important; height:auto !important; max-height:252mm;
  margin:0 auto; display:block }
.poster-page .cap { margin-top:4mm; font:9pt/1.8 "PingFang SC",sans-serif; color:#6d7480 }
"""


# 康熙部首英文名 → 对应汉字（Chrome 打印时的字形替换，NFKC 不折）
# Chrome 打印时把部分汉字渲染成康熙部首字形（U+2F00 区 / CJK 部首补充区），
# 且 NFKC 不折这些码位。表来自 pass1.pdf 全量扫描（80 个码位，覆盖卷二实际出现的全部部首）。
_RADICAL_MAP = {
    0x2f00: "一", 0x2f06: "二", 0x2f08: "人", 0x2f09: "儿", 0x2f0a: "入",
    0x2f0b: "八", 0x2f0f: "几", 0x2f11: "刀", 0x2f12: "力", 0x2f17: "十",
    0x2f1a: "厂", 0x2f1c: "口", 0x2f1d: "口", 0x2f1f: "土", 0x2f24: "大",
    0x2f26: "子", 0x2f28: "寸", 0x2f29: "小", 0x2f2f: "工", 0x2f30: "己",
    0x2f32: "干", 0x2f34: "广", 0x2f3c: "心", 0x2f3f: "手", 0x2f40: "支",
    0x2f42: "文", 0x2f43: "斗", 0x2f45: "方", 0x2f46: "无", 0x2f47: "日",
    0x2f49: "月", 0x2f4b: "欠", 0x2f4c: "止", 0x2f50: "比", 0x2f53: "气",
    0x2f54: "水", 0x2f55: "火", 0x2f5a: "片", 0x2f5e: "玄", 0x2f62: "甘",
    0x2f63: "生", 0x2f64: "用", 0x2f69: "白", 0x2f6c: "目", 0x2f6d: "矛",
    0x2f70: "示", 0x2f74: "立", 0x2f79: "网", 0x2f7c: "老", 0x2f7d: "而",
    0x2f81: "肉", 0x2f83: "自", 0x2f84: "至", 0x2f88: "舟", 0x2f8a: "色",
    0x2f8e: "血", 0x2f93: "角", 0x2f94: "言", 0x2f95: "谷", 0x2f9b: "走",
    0x2f9c: "足", 0x2f9d: "身", 0x2fa5: "里", 0x2fa6: "金", 0x2fae: "非",
    0x2fb3: "音", 0x2fb8: "首", 0x2fbc: "高", 0x2fc7: "麻", 0x2fca: "黑",
    0x2ec4: "西", 0x2ec5: "见", 0x2ecb: "车", 0x2ed3: "长", 0x2ed4: "门",
    0x2edc: "飞", 0x2edb: "风", 0x2eec: "齐", 0x2eda: "页", 0x2e9f: "母",
}


def fold_radicals(s):
    out = []
    for ch in s:
        cp = ord(ch)
        if 0x2E80 <= cp <= 0x2FDF:
            ch = _RADICAL_MAP.get(cp, ch)
        out.append(ch)
    return "".join(out)


def norm(s):
    # Chrome 用康熙部首字形（U+2F00 区）承载部分汉字：一→⼀、口→⼜ 等，
    # 先折部首、再 NFKC 折兼容字符、再去标点空白，才能与 md 原文匹配。
    s = unicodedata.normalize("NFKC", fold_radicals(s))
    return re.sub(r"[\s\"“”「」'’·•:：]+", "", s)


def entries():
    out = []
    for key, pname, pdesc in PARTS:
        files = sorted(glob.glob(os.path.join(BOOKDIR, key, "*.md")))
        chs = []
        for f in files:
            txt = open(f, encoding="utf-8").read()
            h1 = re.search(r"^#\s+(.+)$", txt, re.M).group(1).strip()
            body, _ = md2html.convert(txt, SVGDIR)
            chs.append((h1, "".join(body), norm(h1)[:22]))
        out.append(dict(key=key, pname=pname, pdesc=pdesc, chs=chs))
    for f in sorted(glob.glob(os.path.join(BOOKDIR, "appendix", "*.md"))):
        pass
    apps = []
    for f in sorted(glob.glob(os.path.join(BOOKDIR, "appendix", "*.md"))):
        txt = open(f, encoding="utf-8").read()
        h1 = re.search(r"^#\s+(.+)$", txt, re.M).group(1).strip()
        body, _ = md2html.convert(txt, SVGDIR)
        apps.append((h1, "".join(body), norm(h1)[:22]))
    return out, apps


def inline_svg(name):
    s = open(os.path.join(SVGDIR, name + ".svg"), encoding="utf-8").read()
    return re.sub(r'width="\d+" height="\d+"', 'width="100%"', s, count=1)


def stats_of():
    """书名页口径数字现场复算（与 tools/site.py 同口径）。"""
    words = figs = code = 0
    for f in glob.glob(os.path.join(BOOKDIR, "part*", "*.md")):
        t = open(f, encoding="utf-8").read()
        body = re.sub(r"```.*?```", "", t, flags=re.S)
        words += len(re.findall(r"[\u4e00-\u9fff]", body)) + len(re.findall(r"[A-Za-z]+", body))
        figs += len(re.findall(r"\(fig:[a-z0-9\-]+\)", t))
        code += len(re.findall(r"^\s{0,6}```", t, re.M)) // 2
    for f in glob.glob(os.path.join(BOOKDIR, "appendix", "*.md")):
        t = open(f, encoding="utf-8").read()
        body = re.sub(r"```.*?```", "", t, flags=re.S)
        words += len(re.findall(r"[\u4e00-\u9fff]", body)) + len(re.findall(r"[A-Za-z]+", body))
        code += len(re.findall(r"^\s{0,6}```", t, re.M)) // 2
    return words, figs, code


def build_html(parts, apps, pagemap):
    toc = []
    for p in parts:
        toc.append('<div class="part">%s<small>%s</small></div>' %
                   (p["pname"], p["pdesc"]))
        for h1, _, key in p["chs"]:
            pg = pagemap.get(key, "·")
            toc.append('<div class="ent"><span class="t">%s</span><span class="dots"></span>'
                       '<span class="pg">%s</span></div>' % (h1, pg))
    toc.append('<div class="part">附　录<small>工具、术语、规范、模板、规则、清单、参考</small></div>')
    for h1, _, key in apps:
        pg = pagemap.get(key, "·")
        toc.append('<div class="ent app"><span class="t">%s</span><span class="dots"></span>'
                   '<span class="pg">%s</span></div>' % (h1, pg))

    arts = []
    for p in parts:
        for h1, body, key in p["chs"]:
            arts.append('<article class="part-%s" data-key="%s">%s</article>' %
                        (p["key"], key, body))
    for h1, body, key in apps:
        arts.append('<article class="appendix" data-key="%s">%s</article>' % (key, body))

    n_ch = sum(len(p["chs"]) for p in parts)
    return """<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<title>%s %s · 全书合订本</title><style>%s</style></head><body>
<section class="cover-page">%s</section>
<section class="title-page">
  <div class="tp-kicker">DATA PLATFORM IN PRACTICE</div>
  <h1>%s</h1>
  <div class="tp-vol">%s</div>
  <div class="tp-sub">%s</div>
  <div class="tp-rule"></div>
  <div class="tp-meta">作者 <b>%s</b>　·　版本 <b>%s</b><br>
  2026 年 12 月　·　全书合订本（%d 章 + %d 附录）</div>
  <div class="tp-note">口径：计字 = 汉字数 + 英文词数（剔除代码块与空白），全书 %s 万计字；
  插图 %d 张（全部手写内联 SVG）；代码 / 配置 %d 段。<br>
  本书案例机构（华信证券）及全部人物、数据均为教学化虚构，不对应任何真实主体。
  书中命令行与配置在真实环境执行前，须先经本机评审与授权。</div>
</section>
<section class="toc"><h1>目　录</h1>%s
  <div class="foot">页码为 PDF 物理页码（封面为第 1 页）；每章另起一页。
  本 PDF 由 <code>tools/book_pdf.py</code> 生成，目录页码从首遍打印结果回填。</div>
</section>
%s
<section class="poster-page">%s<div class="cap">配套海报 · %s　·　%s（210×315mm，可单独打印）</div></section>
</body></html>
""" % (TITLE, VOLUME, CSS, inline_svg("cover"), TITLE, VOLUME, SUBTITLE, AUTHOR, VERSION,
       n_ch, len(apps), stats_of()[0] / 10000.0, stats_of()[1], stats_of()[2],
       "".join(toc), "".join(arts), inline_svg("poster"), AUTHOR, VERSION)


def print_pdf(html_path, pdf_path):
    if not topdf.print_pdf(pdf_path, html_path):
        raise RuntimeError("Chrome 未生成 PDF: " + pdf_path)


def page_texts(pdf):
    rd = PdfReader(pdf)
    return [p.extract_text() or "" for p in rd.pages]


def locate(parts, apps, pages):
    keys = [(h, k) for p in parts for h, _, k in p["chs"]] + \
           [(h, k) for h, _, k in apps]
    normpages = [norm(t)[:200] for t in pages]
    # 目录页特征：一页里出现 3 个以上章标题 → 从它之后开始找正文
    head = []
    for _, key in keys:
        head.append(key)
    # 目录页里会同时出现大量章标题：先把前 12 页中命中 >=3 个标题的页
    # 全部认定为目录，正文从最后一页目录之后开始，避免把目录页当成正文页。
    toc_pages = []
    for i, t in enumerate(normpages[:12]):
        hits = sum(1 for k in head if k and k in t)
        if hits >= 3:
            toc_pages.append(i)
    cursor = max(toc_pages) + 1 if toc_pages else 0
    mapping = {}
    miss = []
    for h, key in keys:
        found = None
        for i in range(cursor, len(normpages)):
            if key and key in normpages[i]:
                found = i + 1
                break
        if found:
            mapping[key] = found
            cursor = found - 1
        else:
            miss.append(h)
    return mapping, miss


def stamp(pdf_in, pdf_out, mapping, parts, apps):
    pdfmetrics.registerFont(UnicodeCIDFont("STSong-Light"))
    wr = PdfWriter(clone_from=pdf_in)
    # Chrome 的 @page:first 会保留下边距，HTML 封面底部留一条白边；
    # 用 assets/print/cover.pdf（独立全幅 A4）替换第 1 页，保证满幅印刷。
    cp = os.path.join(PRINTDIR, "cover.pdf")
    if os.path.exists(cp) and len(PdfReader(cp).pages) == 1:
        wr.remove_page(0)
        wr.insert_page(PdfReader(cp).pages[0], 0)
    total = len(wr.pages)
    for i, page in enumerate(wr.pages):
        if i > 0:  # 封面不叠页码
            w = float(page.mediabox.width)
            h = float(page.mediabox.height)
            buf = io.BytesIO()
            c = canvas.Canvas(buf, pagesize=(w, h))
            c.setFont("STSong-Light", 8)
            c.setFillColorRGB(0.36, 0.39, 0.42)
            c.drawString(40, 26, "%s · %s · %s" % (TITLE, VOLUME, VERSION))
            c.setFont("Helvetica", 9)
            c.drawRightString(w - 40, 26, str(i + 1))
            c.setStrokeColorRGB(0.85, 0.83, 0.78)
            c.line(40, 36, w - 40, 36)
            c.save()
            buf.seek(0)
            page.merge_page(PdfReader(buf).pages[0])

    writer_page = lambda n: n - 1  # noqa: E731  物理页码 → 0 基索引
    for p in parts:
        pg = mapping.get(p["chs"][0][2]) if p["chs"] else None
        parent = wr.add_outline_item(title=p["pname"], page_number=writer_page(pg or 1))
        for h1, _, key in p["chs"]:
            wr.add_outline_item(title=h1, page_number=writer_page(mapping.get(key, 1)), parent=parent)
    pg = mapping.get(apps[0][2]) if apps else None
    parent = wr.add_outline_item(title="附　录", page_number=writer_page(pg or 1))
    for h1, _, key in apps:
        wr.add_outline_item(title=h1, page_number=writer_page(mapping.get(key, 1)), parent=parent)

    wr.add_metadata({"/Title": "%s（%s）全书合订本" % (TITLE, VOLUME),
                     "/Author": AUTHOR,
                     "/Subject": "版本 %s；%s；计字口径：汉字+英文词，剔代码块" % (VERSION, _brief),
                     "/Creator": "tools/book_pdf.py"})
    with open(pdf_out, "wb") as fh:
        wr.write(fh)
    return total


def main():
    os.makedirs(WORK, exist_ok=True)
    os.makedirs(os.path.dirname(os.path.abspath(OUT)), exist_ok=True)
    parts, apps = entries()
    print("章节：%d 章 + %d 附录" % (sum(len(p["chs"]) for p in parts), len(apps)))

    h1p = os.path.join(WORK, "pass1.html")
    p1 = os.path.join(WORK, "pass1.pdf")
    open(h1p, "w", encoding="utf-8").write(build_html(parts, apps, {}))
    print("第 1 遍打印…")
    print_pdf(h1p, p1)
    pages = page_texts(p1)
    print("  临时 PDF：%d 页" % len(pages))
    mapping, miss = locate(parts, apps, pages)
    print("  定位：%d/%d 章，未定位：%s" % (len(mapping),
          sum(len(p["chs"]) for p in parts) + len(apps), miss or "无"))

    h2p = os.path.join(WORK, "pass2.html")
    p2 = os.path.join(WORK, "pass2.pdf")
    open(h2p, "w", encoding="utf-8").write(build_html(parts, apps, mapping))
    print("第 2 遍打印（回填目录页码）…")
    print_pdf(h2p, p2)
    pages2 = page_texts(p2)
    mapping2, miss2 = locate(parts, apps, pages2)
    print("  校验：%d/%d 章，页码变化：%s" % (
        len(mapping2), len(mapping),
        [k for k in mapping if mapping.get(k) != mapping2.get(k)] or "无"))
    if miss2:
        print("  ! 第 2 遍未定位：", miss2)
    if any(mapping.get(k) != mapping2.get(k) for k in mapping):
        print("  ! 页码漂移，建议人工核对目录")

    print("叠页码 / 写书签 / 元数据…")
    total = stamp(p2, OUT, mapping2, parts, apps)
    print("完成：%s（%d 页，%.1f MB）" %
          (os.path.relpath(OUT, ROOT), total, os.path.getsize(OUT) / 1048576))


if __name__ == "__main__":
    main()
