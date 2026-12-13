#!/bin/sh
# 发布到 kimmking.cn/data-book/
#   1. 重建章节 HTML/PDF 与站点首页（可选，build 全量较慢）
#   2. rsync dist/ → kkex:/root/public/data-book/
#   3. 校验 HTTP
#
# 用法:
#   sh tools/deploy.sh           只同步（假定 dist 已构建）
#   sh tools/deploy.sh build     先全量构建再同步
#
# 前置：~/.ssh/config 里 Host kkex 指向 kimmking.cn（root）；
#       nginx 已有 location /data-book/ → root /root/public（见 /etc/nginx/nginx.conf）
set -e
cd "$(dirname "$0")/.."
SSH_HOST="kkex"
REMOTE="/root/public/data-book"
SITE="https://kimmking.cn/data-book"

if [ "$1" = "build" ]; then
  echo "▍全量构建"
  sh tools/build.sh
fi

echo "▍生成站点首页"
python3 tools/site.py

echo "▍同步 → ${SSH_HOST}:${REMOTE}"
ssh "$SSH_HOST" "mkdir -p ${REMOTE}/print"
rsync -az --stats dist/ "${SSH_HOST}:${REMOTE}/" | tail -4
rsync -az assets/print/cover.png assets/print/cover.pdf \
           assets/print/poster.png assets/print/poster.pdf "${SSH_HOST}:${REMOTE}/print/"
ssh "$SSH_HOST" "chmod -R a+r ${REMOTE}"

echo "▍服务端校验"
ssh "$SSH_HOST" "for u in /data-book/ /data-book/index.html /data-book/print/poster.png; do
  printf '  %-30s %s\n' \"\$u\" \"\$(curl -sk -o /dev/null -w '%{http_code} %{size_download}B' --resolve kimmking.cn:443:127.0.0.1 https://kimmking.cn\$u)\"
done"

echo
echo "  ${SITE}/"
