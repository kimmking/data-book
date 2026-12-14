#!/bin/sh
# 单独渲染一张 SVG 到 PNG，用于核对文字是否溢出方框
# 用法: sh tools/preview-svg.sh <name> [宽度] [高度] [卷]
#   卷缺省自动识别：assets/svg2 里有同名文件就用卷二图，否则卷一
set -e
cd "$(dirname "$0")/.."
NAME="$1"
W="${2:-920}"
H="${3:-520}"
VOL="${4:-}"
if [ "$VOL" = "2" ]; then DIR=assets/svg2
elif [ "$VOL" = "1" ]; then DIR=assets/svg
elif [ -f "assets/svg2/$NAME.svg" ]; then DIR=assets/svg2
else DIR=assets/svg; fi
CHROME="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
python3 - "$NAME" "$DIR" <<'EOF'
import sys
n, d = sys.argv[1], sys.argv[2]
svg = open(f'{d}/{n}.svg', encoding='utf-8').read()
open(f'/tmp/svg-{n}.html', 'w', encoding='utf-8').write(
  '<!DOCTYPE html><html><body style="margin:0;background:#faf9f5">'
  f'<div style="width:900px;padding:4px">{svg}</div></body></html>')
EOF
"$CHROME" --headless=new --no-sandbox --disable-gpu --user-data-dir="/tmp/wbsvg-$$" \
  --screenshot="/tmp/svg-$NAME.png" --window-size="$W,$H" --hide-scrollbars \
  "file:///tmp/svg-$NAME.html" >/dev/null 2>&1 || true
ls -la "/tmp/svg-$NAME.png"
