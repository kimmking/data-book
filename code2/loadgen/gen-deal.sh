#!/bin/sh
# 卷二 POC：造成交数据（分批，每批 200 万行）
#
# 分批的三个理由（都来自实测，见第 3 章 §3.5）：
#   1. 单事务 2,000 万行实测 443 秒未提交，undo 涨到 1,429 万行，kill 后还要回滚
#   2. 交叉 nums 的笛卡尔积在大批量时执行计划变差，单批控制在 200 万行以内最稳
#   3. 每批一个独立事务，能观察"批次耗时/速率"随数据量增长的衰减曲线
#
# 用法（147 上）：
#   sh code2/loadgen/gen-deal.sh          # 默认 10 批 = 2,000 万行
#   BATCHES=5 sh code2/loadgen/gen-deal.sh
set -e
DIR=$(dirname "$0")
BATCHES=${BATCHES:-10}
MYSQL="docker exec -i rt-mysql mysql -uroot -proot123"

$MYSQL < "$DIR/gen-deal-prep.sql" 2>/dev/null

i=0
while [ "$i" -lt "$BATCHES" ]; do
  LO=$((i * 10000))
  HI=$((LO + 10000))
  S=$(date +%s%3N)
  sed -e "s/__LO__/$LO/" -e "s/__HI__/$HI/" "$DIR/gen-deal-batch.sql" | $MYSQL trade 2>/dev/null
  E=$(date +%s%3N)
  MS=$((E - S))
  echo "批 $((i + 1))/$BATCHES  a.n $LO..$HI  200 万行  ${MS} ms  $((2000000000 / (MS + 1))) 行/秒"
  i=$((i + 1))
done

$MYSQL trade -e "ANALYZE TABLE deal" >/dev/null 2>&1
$MYSQL trade -N -B -e "SELECT COUNT(*) AS rows_total, ROUND(SUM(amount)/100000000,2) AS amount_yi, ROUND(SUM(LENGTH(symbol)+20)/1048576) AS approx_mb FROM deal" 2>/dev/null
