#!/bin/sh
# 一键构建：book/**.md -> dist/*.html -> dist/*.pdf
# 用法:  sh tools/build.sh                构建全部（卷一）
#        sh tools/build.sh 01             只构建文件名含 01 的章（卷一）
#        sh tools/build.sh --vol 2        构建卷二（book2/ -> dist/vol2/）
#        sh tools/build.sh --vol 2 01     只构建卷二文件名含 01 的章
set -e
cd "$(dirname "$0")/.."

VOL=1
if [ "$1" = "--vol" ]; then VOL="$2"; shift 2; fi
FILTER="${1:-}"

case "$VOL" in
  2) SRC=book2; SVG=assets/svg2; OUT=dist/vol2; DESIGN="design/01-卷二-实时数仓设计方案.md" ;;
  *) SRC=book;  SVG=assets/svg;  OUT=dist;      DESIGN="design/00-设计方案.md" ;;
esac

CHROME="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
mkdir -p "$OUT"

build_one() {
  md="$1"
  base=$(basename "$md" .md)
  title=$(sed -n '1s/^# \{1,\}//p' "$md" | sed 's/[[:space:]]*$//')
  [ -z "$title" ] && title="$base"
  out="$OUT/$base.html"
  python3 tools/md2html.py "$md" "$out" --title "$title" --assets "$SVG"
  if [ -x "$CHROME" ]; then
    python3 tools/topdf.py "$OUT/$base.pdf" "file://$(pwd)/$out" || echo "  ! pdf 失败 $OUT/$base.pdf"
    [ -f "$OUT/$base.pdf" ] && echo "  pdf  $OUT/$base.pdf"
  fi
}

if [ -n "$FILTER" ]; then
  for f in $(find "$SRC" -name "*$FILTER*.md" | sort); do build_one "$f"; done
else
  for f in $(find "$SRC" -name "*.md" | sort); do build_one "$f"; done
  if [ -f "$DESIGN" ]; then
    python3 tools/md2html.py "$DESIGN" "$OUT/设计方案.html" \
      --title "设计方案" --assets "$SVG"
  fi
fi
echo "done. vol=$VOL -> $OUT"
