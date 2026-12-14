#!/usr/bin/env python3
"""极简 Markdown → 单页 HTML（书稿专用）

用法:
    python3 tools/md2html.py <input.md> <output.html> [--title "..."] [--assets dir]

约定:
  - 首个 `# ` 作为 h1，其余 `##`/`###` 进侧边目录
  - 图片语法 `![说明](fig:name)` 会内联 assets/name.svg，说明文字成为 figcaption
    （图一律内联，满足「不引外链、不依赖 JS」的交付要求）
  - 表格、代码块、引用块、有序/无序列表、行内 code 与粗体
"""
import html
import os
import re
import sys

CSS = """
:root{
  --paper:#faf9f5; --paper-2:#f2efe7; --ink:#1c1f23; --ink-2:#40474f;
  --muted:#6d7480; --line:#e2ddd1; --line-2:#d2ccbd; --accent:#0f6b62;
  --accent-soft:#e4f0ee; --warn:#8a5a12; --warn-soft:#fbf1e0; --code-bg:#f5f3ee;
}
@media (prefers-color-scheme: dark){
  :root{
    --paper:#16181b; --paper-2:#1e2124; --ink:#e6e6e4; --ink-2:#c5c8cc;
    --muted:#8e949c; --line:#2c3034; --line-2:#3a3f45; --accent:#5ec9b8;
    --accent-soft:#17322e; --warn:#e0b070; --warn-soft:#2e2519; --code-bg:#1b1e21;
  }
}
*{box-sizing:border-box}
html{scroll-behavior:smooth}
body{margin:0; background:var(--paper); color:var(--ink);
  font-family:-apple-system,BlinkMacSystemFont,"PingFang SC","Hiragino Sans GB","Microsoft YaHei",sans-serif;
  font-size:15.5px; line-height:1.78; -webkit-font-smoothing:antialiased;}
.wrap{display:flex; align-items:flex-start; max-width:1340px; margin:0 auto}
nav{position:sticky; top:0; flex:0 0 270px; height:100vh; overflow-y:auto;
  padding:28px 16px 60px 22px; border-right:1px solid var(--line); font-size:13px;}
nav .nav-title{font-weight:700; font-size:13px; letter-spacing:.04em; color:var(--accent); margin-bottom:10px}
nav a.nav-home{display:inline-block; margin-bottom:12px; padding:2px 8px; font-size:12px;
  border:1px solid var(--line-2); border-radius:20px; color:var(--muted)}
nav a.nav-home:hover{color:var(--accent); border-color:var(--accent); background:transparent}
nav a{display:block; color:var(--ink-2); text-decoration:none; padding:3px 8px; border-radius:5px; margin-bottom:1px}
nav a:hover{background:var(--paper-2); color:var(--ink)}
nav a.lv3{padding-left:20px; font-size:12.3px; color:var(--muted)}
main{flex:1 1 auto; min-width:0; padding:44px 56px 140px; max-width:980px}
h1{font-size:29px; line-height:1.32; margin:0 0 10px; letter-spacing:-.01em}
h2{font-size:21px; margin:54px 0 16px; padding-bottom:8px; border-bottom:1px solid var(--line); letter-spacing:-.005em}
h2 .num{color:var(--accent); font-variant-numeric:tabular-nums; margin-right:8px}
h3{font-size:16.5px; margin:32px 0 10px}
h4{font-size:15px; margin:22px 0 8px; color:var(--ink-2)}
p{margin:0 0 13px}
ul,ol{margin:0 0 14px; padding-left:24px}
li{margin-bottom:5px}
strong{font-weight:650}
code{background:var(--code-bg); padding:1px 5px; border-radius:4px; font-size:13px;
  font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
pre{background:var(--code-bg); border:1px solid var(--line); border-radius:8px;
  padding:14px 16px; overflow-x:auto; font-size:12.6px; line-height:1.7; margin:0 0 16px}
pre code{background:none; padding:0; font-size:inherit}
table{width:100%; border-collapse:collapse; margin:0 0 20px; font-size:13.4px}
th,td{text-align:left; padding:9px 11px; border-bottom:1px solid var(--line); vertical-align:top}
th:first-child,td:first-child{white-space:nowrap; width:1%}
th{background:var(--paper-2); font-weight:650; font-size:12.6px; color:var(--ink-2);
  border-bottom:1px solid var(--line-2); white-space:nowrap}
tbody tr:hover{background:rgba(15,107,98,.035)}
.tbl{overflow-x:auto; margin-bottom:20px}
.tbl table{margin-bottom:0}
.ta-r{text-align:right; font-variant-numeric:tabular-nums; width:1%; white-space:nowrap}
.ta-c{text-align:center}
.callout{border-left:3px solid var(--accent); background:var(--accent-soft);
  padding:13px 16px; border-radius:0 7px 7px 0; margin:0 0 20px; font-size:14px}
.callout p:last-child{margin-bottom:0}
figure{margin:22px 0 26px}
figure svg{width:100%; height:auto; display:block}
figcaption{font-size:12.4px; color:var(--muted); text-align:center; margin-top:10px}
.figbox{border:1px solid var(--line); border-radius:10px; padding:18px 14px 10px; background:#fffdf8}
@media (prefers-color-scheme: dark){ .figbox{background:#1b1e21} }
.meta{color:var(--muted); font-size:13.5px; margin-bottom:6px}
hr{border:none; border-top:1px solid var(--line); margin:44px 0}
@page{ size:A4; margin:17mm 15mm 18mm; }
@media (max-width:900px){ nav{display:none} main{padding:30px 20px 90px} h1{font-size:24px} }
@media print{
  nav{display:none} body{background:#fff; color:#111; font-size:10.3pt; line-height:1.65}
  main{padding:0; max-width:none} h1{font-size:19pt} h2{font-size:14pt; margin-top:22pt}
  h3{font-size:11.5pt} h2{page-break-after:avoid}
  table,figure,pre{page-break-inside:avoid} thead{display:table-header-group} tr{page-break-inside:avoid}
  a{color:inherit; text-decoration:none} table{font-size:8.8pt} th{font-size:8.4pt} pre{font-size:8.2pt}
}
"""


def esc(t):
    return html.escape(t, quote=False)


def inline(t):
    """行内：code / bold / 链接。先抽 code 避免被二次处理。"""
    codes = []

    def grab(m):
        codes.append(m.group(1))
        return f"\x00{len(codes)-1}\x00"

    t = re.sub(r"`([^`]+)`", grab, t)
    t = esc(t)
    t = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", t)
    t = re.sub(r"\[([^\]]+)\]\(([^)]+)\)", r'<a href="\2">\1</a>', t)
    t = re.sub(r"\x00(\d+)\x00", lambda m: f"<code>{esc(codes[int(m.group(1))])}</code>", t)
    return t


def slug(t):
    s = re.sub(r"[^\w\u4e00-\u9fff]+", "-", t).strip("-").lower()
    return s or "sec"


def split_row(line):
    """按 | 切分表格行；行内 code 里的 |（如正则 a|b）与转义 \\| 不切。"""
    line = line.strip()
    if line.startswith("|"):
        line = line[1:]
    if line.endswith("|") and not line.endswith("\\|"):
        line = line[:-1]
    cells, buf, in_code = [], [], False
    k = 0
    while k < len(line):
        ch = line[k]
        if ch == "`":
            in_code = not in_code
            buf.append(ch)
        elif ch == "\\" and k + 1 < len(line) and line[k + 1] == "|":
            buf.append("|")
            k += 1
        elif ch == "|" and not in_code:
            cells.append("".join(buf).strip())
            buf = []
        else:
            buf.append(ch)
        k += 1
    cells.append("".join(buf).strip())
    return cells


def convert(md, assets_dir):
    lines = md.split("\n")
    out = []
    nav = []
    i = 0
    n = len(lines)
    seen_h1 = False
    fig_no = 0

    while i < n:
        ln = lines[i]

        # 代码块（允许 0~6 空格缩进，支持写在列表项下面的围栏）
        if re.match(r"^\s{0,6}```", ln):
            lang = ln.strip()[3:].strip()
            findent = len(ln) - len(ln.lstrip())
            buf = []
            i += 1
            while i < n and not re.match(r"^\s{0,6}```\s*$", lines[i]):
                cur = lines[i]
                strip_n = min(len(cur) - len(cur.lstrip()), findent)
                buf.append(cur[strip_n:])
                i += 1
            i += 1
            body = esc("\n".join(buf))
            cls = f' class="language-{lang}"' if lang else ""
            out.append(f"<pre><code{cls}>{body}</code></pre>")
            continue

        # 图片 / 图
        m = re.match(r"^!\[(.*?)\]\(fig:([\w\-]+)\)\s*$", ln)
        if m:
            cap, name = m.group(1), m.group(2)
            path = os.path.join(assets_dir, name + ".svg")
            if os.path.exists(path):
                svg = open(path, encoding="utf-8").read().strip()
                out.append(f'<figure class="figbox">{svg}<figcaption>{inline(cap)}</figcaption></figure>')
            else:
                fig_no += 1
                out.append(f'<p class="meta">[缺图: {name}.svg]</p>')
            i += 1
            continue

        # 表格
        if ln.strip().startswith("|") and i + 1 < n and re.match(r"^\|[\s:|-]+\|$", lines[i + 1].strip()):
            header = split_row(ln)
            aligns = []
            for c in split_row(lines[i + 1]):
                if c.startswith(":") and c.endswith(":"):
                    aligns.append("ta-c")
                elif c.endswith(":"):
                    aligns.append("ta-r")
                else:
                    aligns.append("")
            i += 2
            rows = []
            while i < n and lines[i].strip().startswith("|"):
                rows.append(split_row(lines[i]))
                i += 1
            ncol = max([len(header)] + [len(r) for r in rows])
            numcol = []
            for k in range(ncol):
                vals = [r[k] for r in rows if k < len(r) and r[k].strip()]
                numcol.append(bool(vals) and all(re.match(r"^[\d,./\s%＋+\-]+$", v) for v in vals))
            for k in range(ncol):
                if numcol[k] and (k >= len(aligns) or not aligns[k]):
                    if k < len(aligns):
                        aligns[k] = "ta-r"
                    else:
                        aligns.append("ta-r")
            th = "".join(
                f'<th class="{aligns[k] if k < len(aligns) else ""}">{inline(c)}</th>'
                for k, c in enumerate(header))
            trs = []
            for r in rows:
                tds = "".join(
                    f'<td class="{aligns[k] if k < len(aligns) else ""}">{inline(c)}</td>'
                    for k, c in enumerate(r))
                trs.append(f"<tr>{tds}</tr>")
            out.append(f'<div class="tbl"><table><thead><tr>{th}</tr></thead><tbody>{"".join(trs)}</tbody></table></div>')
            continue

        # 标题
        m = re.match(r"^(#{1,4})\s+(.*)$", ln)
        if m:
            level = len(m.group(1))
            text = m.group(2).strip()
            if level == 1:
                h1text = text
                anchor = slug(text)
                if not seen_h1:
                    out.append(f'<h1 id="{anchor}">{inline(text)}</h1>')
                    seen_h1 = True
                else:
                    out.append(f'<h1 id="{anchor}">{inline(text)}</h1>')
            elif level == 2:
                anchor = slug(text)
                mm = re.match(r"^(\d+(?:\.\d+)*)\.?\s+(.*)$", text)
                if mm:
                    body = f'<span class="num">{mm.group(1)}</span>{inline(mm.group(2))}'
                    navtext = f"{mm.group(1)} · {mm.group(2)}"
                else:
                    body = inline(text)
                    navtext = text
                out.append(f'<h2 id="{anchor}">{body}</h2>')
                nav.append((2, anchor, navtext))
            elif level == 3:
                anchor = slug(text)
                out.append(f'<h3 id="{anchor}">{inline(text)}</h3>')
                nv = re.sub(r"[（(][^）)]*[）)]\s*$", "", text).strip()
                if len(nv) > 24:
                    nv = nv[:24] + "…"
                nav.append((3, anchor, nv))
            else:
                out.append(f"<h4>{inline(text)}</h4>")
            i += 1
            continue

        # 分隔线
        if ln.strip() == "---":
            out.append("<hr>")
            i += 1
            continue

        # 引用块
        if ln.startswith(">"):
            buf = []
            while i < n and lines[i].startswith(">"):
                buf.append(lines[i].lstrip("> ").rstrip())
                i += 1
            paras = [p for p in buf if p.strip()]
            inner = "".join(f"<p>{inline(p)}</p>" for p in paras)
            out.append(f'<div class="callout">{inner}</div>')
            continue

        # 列表（缩进 ≥2 的子项并入上一项，形成嵌套 ul；有序列表中断后续号）
        if re.match(r"^(\s*)([-*]|\d+\.)\s+", ln):
            ordered = bool(re.match(r"^\s*\d+\.\s+", ln))
            tag = "ol" if ordered else "ul"
            m0 = re.match(r"^\s*(\d+)\.\s+", ln)
            start = int(m0.group(1)) if (ordered and m0) else 1
            items = []
            while i < n and re.match(r"^(\s*)([-*]|\d+\.)\s+", lines[i]):
                mm2 = re.match(r"^(\s*)([-*]|\d+\.)\s+(.*)$", lines[i])
                items.append((len(mm2.group(1)), mm2.group(3).rstrip()))
                i += 1
            blocks, cur = [], None
            for ind, txt in items:
                if ind >= 2 and cur is not None:
                    cur[1].append(txt)
                else:
                    cur = [txt, []]
                    blocks.append(cur)
            parts = []
            for txt, subs in blocks:
                sub = ""
                if subs:
                    sub = "<ul>" + "".join(f"<li>{inline(s)}</li>" for s in subs) + "</ul>"
                parts.append(f"<li>{inline(txt)}{sub}</li>")
            startattr = f' start="{start}"' if (ordered and start != 1) else ""
            out.append(f"<{tag}{startattr}>" + "".join(parts) + f"</{tag}>")
            continue

        # 空行
        if not ln.strip():
            i += 1
            continue

        # 段落
        buf = []
        while i < n and lines[i].strip() and not re.match(r"^(#{1,4}\s|```|\||>|---\s*$|!\[.*?\]\(fig:)", lines[i].strip()) \
                and not re.match(r"^(\s*)([-*]|\d+\.)\s+", lines[i]):
            buf.append(lines[i].strip())
            i += 1
        if buf:
            out.append(f"<p>{inline(' '.join(buf))}</p>")
        else:
            out.append(f"<p>{inline(ln.strip())}</p>")
            i += 1

    return out, nav


def main():
    if len(sys.argv) < 3:
        print(__doc__)
        sys.exit(1)
    src, dst = sys.argv[1], sys.argv[2]
    title = "文档"
    if "--title" in sys.argv:
        title = sys.argv[sys.argv.index("--title") + 1]
    assets_dir = os.path.join(os.path.dirname(os.path.abspath(src)), "assets")
    if not os.path.isdir(assets_dir):
        assets_dir = os.path.dirname(os.path.abspath(src))
    if "--assets" in sys.argv:
        assets_dir = sys.argv[sys.argv.index("--assets") + 1]

    md = open(src, encoding="utf-8").read()
    body, nav = convert(md, assets_dir)

    navhtml = []
    for level, anchor, text in nav:
        cls = "lv3" if level == 3 else ""
        navhtml.append(f'<a class="{cls}" href="#{anchor}">{esc(text)}</a>')

    doc = f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{esc(title)}</title>
<style>{CSS}</style>
</head>
<body>
<div class="wrap">
<nav>
<div class="nav-title">{esc(title)}</div>
<a class="nav-home" href="index.html">← 全书目录</a>
{chr(10).join(navhtml)}
</nav>
<main>
{chr(10).join(body)}
</main>
</div>
</body>
</html>
"""
    os.makedirs(os.path.dirname(os.path.abspath(dst)), exist_ok=True)
    open(dst, "w", encoding="utf-8").write(doc)
    print(f"ok  {src} -> {dst}  ({len(doc)} bytes, nav={len(nav)})")


if __name__ == "__main__":
    main()
