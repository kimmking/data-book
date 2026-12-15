#!/bin/sh
# 发布到 kimmking.cn/data-book/（卷一）、/data-book/vol2-doris/（卷二 Doris 版）
# 或 /data-book/vol2-sr/（卷二 StarRocks 版）
#   1. 重建章节 HTML/PDF 与站点首页（可选，build 全量较慢）
#   2. rsync dist/ → kkex:/root/public/data-book/
#   3. 校验 HTTP
#
# 用法:
#   sh tools/deploy.sh                只同步卷一（假定 dist 已构建）
#   sh tools/deploy.sh build          先全量构建卷一再同步
#   sh tools/deploy.sh --vol 2 build  构建并发布卷二 Doris 版到 /data-book/vol2-doris/
#   sh tools/deploy.sh --vol 2        只同步卷二 Doris 版
#   sh tools/deploy.sh --vol 2 sr     发布卷二 StarRocks 版到 /data-book/vol2-sr/
#                                    （dist/vol2 已按 starrocks 分支构建；2026-12-16 起
#                                     旧 /data-book/vol2/ 由 nginx 301 到 vol2-doris/）
#
# 前置：~/.ssh/config 里 Host kkex 指向 kimmking.cn（root）；
#       nginx 已有 location /data-book/ → root /root/public（见 /etc/nginx/nginx.conf）
set -e
cd "$(dirname "$0")/.."

VOL=1
if [ "$1" = "--vol" ]; then VOL="$2"; shift 2; fi
SR=""
if [ "$1" = "sr" ]; then SR=1; shift; fi
case "$VOL" in
  2) SRC=dist/vol2; REMOTE=/root/public/data-book/vol2-doris; PRINT=assets/print2; SITE="https://kimmking.cn/data-book/vol2-doris" ;;
  *) SRC=dist;      REMOTE=/root/public/data-book;             PRINT=assets/print;  SITE="https://kimmking.cn/data-book" ;;
esac
if [ "$SR" = "1" ]; then
  REMOTE=/root/public/data-book/vol2-sr
  SITE="https://kimmking.cn/data-book/vol2-sr"
fi
SSH_HOST="kkex"

if [ "$1" = "build" ]; then
  echo "▍全量构建（卷 $VOL）"
  sh tools/build.sh --vol "$VOL"
fi

echo "▍生成站点首页"
python3 tools/site.py --vol "$VOL"

echo "▍同步 → ${SSH_HOST}:${REMOTE}"
ssh "$SSH_HOST" "mkdir -p ${REMOTE}/print"
rsync -az --stats "$SRC/" "${SSH_HOST}:${REMOTE}/" | tail -4
if [ -f "$PRINT/cover.png" ]; then
  rsync -az "$PRINT/cover.png" "$PRINT/cover.pdf" "$PRINT/poster.png" "$PRINT/poster.pdf" \
        "${SSH_HOST}:${REMOTE}/print/"
fi
ssh "$SSH_HOST" "chmod -R a+r ${REMOTE}"

echo "▍服务端校验"
ssh "$SSH_HOST" "for u in ${SITE#https://kimmking.cn}/ /data-book/; do
  printf '  %-30s %s\n' \"\$u\" \"\$(curl -sk -o /dev/null -w '%{http_code} %{size_download}B' --resolve kimmking.cn:443:127.0.0.1 https://kimmking.cn\$u)\"
done"

echo
echo "  ${SITE}/"
