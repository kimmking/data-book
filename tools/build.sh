#!/bin/sh
# 一键构建：book/**.md -> dist/*.html -> dist/*.pdf
# 用法:  sh tools/build.sh          构建全部
#        sh tools/build.sh 01       只构建文件名含 01 的章
set -e
cd "$(dirname "$0")/.."
CHROME="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
FILTER="${1:-}"
mkdir -p dist

build_one() {
  md="$1"
  base=$(basename "$md" .md)
  title=$(sed -n '1s/^# \{1,\}//p' "$md" | sed 's/[[:space:]]*$//')
  [ -z "$title" ] && title="$base"
  out="dist/$base.html"
  python3 tools/md2html.py "$md" "$out" --title "$title" --assets assets/svg
  if [ -x "$CHROME" ]; then
    "$CHROME" --headless=new --no-sandbox --disable-gpu \
      --user-data-dir="/tmp/wb-chrome-$$" --no-pdf-header-footer \
      --print-to-pdf="dist/$base.pdf" "file://$(pwd)/$out" >/dev/null 2>&1 || true
    [ -f "dist/$base.pdf" ] && echo "  pdf  dist/$base.pdf"
  fi
}

if [ -n "$FILTER" ]; then
  for f in $(find book -name "*$FILTER*.md" | sort); do build_one "$f"; done
else
  for f in $(find book -name "*.md" | sort); do build_one "$f"; done
  [ -f design/00-设计方案.md ] && \
    python3 tools/md2html.py design/00-设计方案.md design/设计方案.html \
      --title "设计方案 v1.0" --assets assets/svg
fi
echo "done."
