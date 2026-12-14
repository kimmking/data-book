#!/bin/sh
# 第 4 章：全量快照吞吐与源库压力实测
#
# 做法：换一个全新 topic（避开旧数据的 offset），提交并行度 N 的作业，
#       采样"Kafka offset 总和"作为快照进度（每行一条 op=c 消息）。
#
# 用法（147 上）：
#   sh code2/poc/06-snapshot.sh 4        # 并行度 4，默认 topic rt-deal-snap4
#   P=2 sh code2/poc/06-snapshot.sh 2
set -e
P=${1:-4}
TOPIC="rt-deal-snap${P}"
ROWS=20000000
DIR=/opt/rt-poc/code2

MYSQL() { docker exec -i rt-mysql mysql -uroot -proot123 -N -B -e "$1" 2>/dev/null; }

# 0. 停掉所有正在跑的作业，避免抢源库
for j in $(docker exec -i rt-jm flink list -r 2>/dev/null | awk '/ : /{print $3}'); do
  docker exec -i rt-jm flink cancel "$j" >/dev/null 2>&1 || true
done

# 1. 新 topic（先删后建，避免上次残留的 offset 干扰进度判断）
docker exec -i rt-kafka kafka-topics.sh --bootstrap-server localhost:9092 \
  --delete --topic "$TOPIC" 2>/dev/null || true
sleep 3
docker exec -i rt-kafka kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic "$TOPIC" --partitions "$P" --replication-factor 1 2>/dev/null || true

# 2. 生成该并行度的作业 SQL
sed -e "s/rt-trade-deal/$TOPIC/" \
    -e "s/SET 'parallelism.default' = '2'/SET 'parallelism.default' = '$P'/" \
    -e "s/cdc-trade-deal-to-kafka/snap-$TOPIC/" \
    "$DIR/jobs/cdc-deal-to-kafka.sql" > "/opt/rt-poc/$TOPIC.sql"
docker cp "/opt/rt-poc/$TOPIC.sql" rt-jm:/opt/flink/usrlib/ >/dev/null

# 3. 记录快照前的源库基线
echo "== 源库基线 =="
MYSQL "SELECT COUNT(*) AS rows_total FROM trade.deal"
echo "== 开始：并行度 $P，topic $TOPIC =="

# 4. 提交并采样
docker exec -i rt-jm ./bin/sql-client.sh -f "/opt/flink/usrlib/$TOPIC.sql" >/dev/null 2>&1 &
python3 "$DIR/poc/07-snapshot.py" 10 $ROWS "$TOPIC"
