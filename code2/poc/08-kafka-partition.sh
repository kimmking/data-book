#!/bin/sh
# 第 7 章：分区数与 acks 对 Kafka 吞吐/延迟的影响（147 单机实测）
# 环境：rt-kafka（Kafka 3.6 KRaft，单 broker 单副本）在 147 上
# 载荷：从 rt-deal-snap4 取一条真实 debezium-json 成交事件（314 B）
# 说明：单副本下 acks=all 只等 leader 落盘，与三副本语义不同，正文有标注
# 用法（147 上）：sh code2/poc/08-kafka-partition.sh
K=/opt/bitnami/kafka/bin
BS=localhost:9092
N=2000000

docker exec rt-kafka $K/kafka-console-consumer.sh --bootstrap-server $BS \
  --topic rt-deal-snap4 --max-messages 1 --from-beginning 2>/dev/null \
  | head -1 > /tmp/payload.json
echo "payload = $(wc -c < /tmp/payload.json) B"
docker cp /tmp/payload.json rt-kafka:/tmp/payload.json >/dev/null

for p in 1 4 8; do
  docker exec rt-kafka $K/kafka-topics.sh --bootstrap-server $BS --create \
    --if-not-exists --topic k-p$p --partitions $p --replication-factor 1 >/dev/null 2>&1
done

run() {  # $1=标签 $2=topic $3=producer-props  $4=records $5=throughput
  echo "=== $1 ==="
  docker exec rt-kafka $K/kafka-producer-perf-test.sh --topic $2 \
    --num-records ${4:-$N} --payload-file /tmp/payload.json \
    --throughput ${5:--1} --producer-props bootstrap.servers=$BS $3 2>&1 | tail -1
}

echo "--- 分区数（acks=all，饱和写入） ---"
run "1 分区" k-p1 "acks=all linger.ms=5 batch.size=16384"
run "4 分区" k-p4 "acks=all linger.ms=5 batch.size=16384"
run "8 分区" k-p8 "acks=all linger.ms=5 batch.size=16384"

echo "--- acks（8 分区，饱和写入） ---"
run "acks=all"        k-p8 "acks=all linger.ms=5 batch.size=16384"
run "acks=1"          k-p8 "acks=1 linger.ms=5 batch.size=16384"
run "acks=0"          k-p8 "acks=0 linger.ms=5 batch.size=16384"
run "acks=all+幂等"   k-p8 "acks=all enable.idempotence=true linger.ms=5 batch.size=16384"

echo "--- 生产速率 14,200 条/秒时的延迟（对得上峰值口径） ---"
run "8 分区 限速 14200" k-p8 "acks=all linger.ms=5 batch.size=16384" 100000 14200
run "1 分区 限速 14200" k-p1 "acks=all linger.ms=5 batch.size=16384" 100000 14200

echo "--- KRaft 元数据（无 ZooKeeper） ---"
docker exec rt-kafka $K/kafka-metadata-quorum.sh --bootstrap-server $BS describe --status 2>&1 \
  | grep -E "ClusterId|LeaderId|LeaderEpoch|HighWatermark|CurrentVoters"
docker exec rt-kafka $K/kafka-broker-api-versions.sh --bootstrap-server $BS 2>/dev/null | grep -c "(localhost:9092)" || true
