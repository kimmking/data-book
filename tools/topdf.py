#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Chrome headless 打印 PDF 的稳妥封装。

为什么要这个脚本：macOS 上 `--print-to-pdf` 有时 PDF 已经写完、浏览器进程却
不退出（表现为整个构建挂住）。这里改为「等文件落盘完成再收尸」：
轮询输出文件，读到 PDF 结尾标记 %%EOF 即认为写毕，主动结束浏览器进程。

用法:
    python3 tools/topdf.py <out.pdf> <file:///abs/path.html>
    python3 tools/topdf.py <out.pdf> <html 路径>      # 自动补 file:// 前缀

作为模块:
    from topdf import print_pdf
    print_pdf("dist/x.pdf", "/abs/path/x.html")   # 成功返回 True
"""

import os
import shutil
import subprocess
import sys
import tempfile
import time

CHROME = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
EOF_MARK = b"%%EOF"
MAX_WAIT = 300.0       # 单次打印上限（秒）
SETTLE = 3.0           # 见到 %%EOF 后再给浏览器这么久自己退出


def _ends_with_eof(path):
    try:
        size = os.path.getsize(path)
        if size < 1024:
            return False
        with open(path, "rb") as f:
            f.seek(max(0, size - 2048))
            return EOF_MARK in f.read()
    except OSError:
        return False


def print_pdf(pdf_path, html_path, quiet=True, chrome=CHROME):
    if not os.path.exists(chrome):
        if not quiet:
            print("! 没找到 Chrome：", chrome)
        return False
    if not html_path.startswith("file://"):
        html_path = "file://" + os.path.abspath(html_path)
    pdf_path = os.path.abspath(pdf_path)
    os.makedirs(os.path.dirname(pdf_path), exist_ok=True)
    if os.path.exists(pdf_path):
        os.remove(pdf_path)

    profile = tempfile.mkdtemp(prefix="chpdf-")
    cmd = [chrome, "--headless=new", "--no-sandbox", "--disable-gpu",
           "--user-data-dir=" + profile, "--no-pdf-header-footer",
           "--print-to-pdf=" + pdf_path, html_path]
    t0 = time.time()
    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    ok = False
    try:
        while True:
            done = _ends_with_eof(pdf_path)
            if done:
                ok = True
                break
            if proc.poll() is not None:
                ok = _ends_with_eof(pdf_path)
                break
            if time.time() - t0 > MAX_WAIT:
                break
            time.sleep(0.3)
        # PDF 写完就主动收掉浏览器，别让它挂住构建
        deadline = time.time() + (SETTLE if ok else 0)
        while proc.poll() is None and time.time() < deadline:
            time.sleep(0.2)
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        shutil.rmtree(profile, ignore_errors=True)
    if not quiet:
        size = os.path.getsize(pdf_path) / 1024 if os.path.exists(pdf_path) else 0
        print(f"{'ok ' if ok else 'fail'} {pdf_path} {size:.0f} KB {time.time()-t0:.1f}s")
    return ok


def main():
    if len(sys.argv) < 3:
        print(__doc__)
        sys.exit(1)
    sys.exit(0 if print_pdf(sys.argv[1], sys.argv[2], quiet=False) else 2)


if __name__ == "__main__":
    main()
