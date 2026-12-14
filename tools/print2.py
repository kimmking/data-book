#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""把封面 / 海报 SVG 打成打印件：HTML 包装 + 2480 宽 PNG + 单页 PDF。

为什么不能直接截整页：
  封面按 210×297mm 固定版面渲染，Chrome 用 --window-size=794,1123 截图会
  因为滚动条/边距少截约 40px，底部被切。正确做法是多给 120px 高度、按
  3.1246 倍缩放截一张大图，再用 PIL 裁回版面像素尺寸。

用法:
    python3 tools/print2.py           卷一（assets/svg → assets/print）
    python3 tools/print2.py 2         卷二（assets/svg2 → assets/print2）
"""

import os
import re
import subprocess
import sys

from PIL import Image

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tools"))
import volumes  # noqa: E402
from topdf import print_pdf  # noqa: E402

CHROME = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
TARGET_W = 2480          # 目标 PNG 宽度（300dpi 下的 A4 宽）
DPI = 96.0

# 名称 -> (宽 mm, 高 mm)
SIZES = {"cover": (210.0, 297.0), "poster": (210.0, 315.0)}


def build(vol):
    V = volumes.get(vol)
    P = volumes.paths(V)
    svg_dir = P["svg"]
    out_dir = P["print_dir"]
    os.makedirs(out_dir, exist_ok=True)

    for name, (mm_w, mm_h) in SIZES.items():
        src = os.path.join(svg_dir, name + ".svg")
        if not os.path.exists(src):
            print("  跳过（缺文件）", src)
            continue
        svg = open(src, encoding="utf-8").read()
        svg = re.sub(r'\s+width="\d+"\s+height="\d+"', ' width="100%" height="100%"', svg, count=1)
        html = (
            '<!DOCTYPE html><html><head><meta charset="utf-8"><style>\n'
            '@page { size: %smm %smm; margin: 0 }\n'
            'html,body { margin:0; padding:0 }\n'
            'svg { display:block; width:%smm; height:%smm }\n'
            '</style></head><body>%s</body></html>'
            % (mm_w, mm_h, mm_w, mm_h, svg)
        )
        hp = os.path.join(out_dir, name + ".html")
        open(hp, "w", encoding="utf-8").write(html)

        px_w = round(mm_w / 25.4 * DPI)      # 794
        px_h = round(mm_h / 25.4 * DPI)      # 1123 / 1191
        scale = TARGET_W / px_w              # 3.1246
        png = os.path.join(out_dir, name + ".png")
        subprocess.run(
            [CHROME, "--headless=new", "--no-sandbox", "--disable-gpu",
             "--user-data-dir=/tmp/wbprint-%d" % os.getpid(),
             "--screenshot=" + png,
             "--window-size=%d,%d" % (px_w, px_h + 120),
             "--force-device-scale-factor=%.4f" % scale,
             "--hide-scrollbars", "file://" + hp],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        if os.path.exists(png):
            im = Image.open(png)
            im.crop((0, 0, TARGET_W, round(px_h * scale))).save(png)
            print("  png  %s  %dx%d" % (os.path.relpath(png, ROOT), TARGET_W, round(px_h * scale)))

        pdf = os.path.join(out_dir, name + ".pdf")
        ok = print_pdf(pdf, hp)
        if ok and os.path.exists(pdf):
            print("  pdf  %s  %.1f MB" % (os.path.relpath(pdf, ROOT),
                                          os.path.getsize(pdf) / 1048576))


if __name__ == "__main__":
    build(sys.argv[1] if len(sys.argv) > 1 else 1)
