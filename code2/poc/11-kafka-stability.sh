#!/bin/sh
# 第 9 章：消费积压（lag）与分区倾斜的实测形态（147 单机）
# 环境：rt-kafka（Kafka 3.6 KRaft）在 147 上
# 用法（147 上）：sh code2/poc/11-kafka-stability.sh
K=/opt/bitnami/kafka/bin
BS=localhost:9092

echo "=========== 积压：停消费、写 30 万、消费 10 万，看 LAG ==========="
docker exec rt-kafka $K/kafka-topics.sh --bootstrap-server $BS --create \
  --if-not-exists --topic k-lag --partitions 4 --replication-factor 1 >/dev/null 2>&1
docker exec rt-kafka $K/kafka-producer-perf-test.sh --topic k-lag --num-records 300000 \
  --payload-file /tmp/payload.json --throughput -1 \
  --producer-props bootstrap.servers=$BS acks=1 2>&1 | tail -1
docker exec rt-kafka $K/kafka-console-consumer.sh --bootstrap-server $BS --topic k-lag \
  --group grp-lag --from-beginning --max-messages 100000 >/dev/null 2>&1
echo "--- 消费 10 万条后的 LAG（每分区） ---"
docker exec rt-kafka $K/kafka-consumer-groups.sh --bootstrap-server $BS --describe --group grp-lag 2>&1 \
  | grep -E "GROUP|k-lag" | awk '{print $2"\t"$3"\t"$4"\t"$5"\t"$6}'
echo "--- 再写 20 万条（生产还在继续、消费停了） ---"
docker exec rt-kafka $K/kafka-producer-perf-test.sh --topic k-lag --num-records 200000 \
  --payload-file /tmp/payload.json --throughput -1 \
  --producer-props bootstrap.servers=$BS acks=1 2>&1 | tail -1
docker exec rt-kafka $K/kafka-consumer-groups.sh --bootstrap-server $BS --describe --group grp-lag 2>&1 \
  | grep -E "k-lag" | awk '{print $2"\t"$3"\t"$4"\t"$5"\t"$6}'

echo ""
echo "=========== 倾斜：同一 key 1,000 条 vs 1,000 个不同 key 各 1 条 ==========="
docker exec rt-kafka $K/kafka-topics.sh --bootstrap-server $BS --create \
  --if-not-exists --topic k-skew --partitions 4 --replication-factor 1 >/dev/null 2>&1
python3 - <<'PY' > /tmp/skew_hot.txt
for i in range(1000):
    print("10000637:{\"seq\":%d}" % i)
PY
python3 - <<'PY' > /tmp/skew_uniform.txt
for i in range(1000):
    print("1000%04d:{\"seq\":%d}" % (i, i))
PY
docker exec -i rt-kafka $K/kafka-console-producer.sh --bootstrap-server $BS --topic k-skew \
  --property parse.key=true --property key.separator=: < /tmp/skew_hot.txt >/dev/null 2>&1
echo "--- 热点键（10000637 × 1,000 条）各分区 offset ---"
docker exec rt-kafka $K/kafka-get-offsets.sh --bootstrap-server $BS --topic k-skew 2>/dev/null
docker exec -i rt-kafka $K/kafka-console-producer.sh --bootstrap-server $BS --topic k-skew \
  --property parse.key=true --property key.separator=: < /tmp/skew_uniform.txt >/dev/null 2>&1
echo "--- 再写 1,000 个不同键（各 1 条）后的累计 offset ---"
docker exec rt-kafka $K/kafka-get-offsets.sh --bootstrap-server $BS --topic k-skew 2>/dev/null
echo "（分两批：纯热点键全部落在 1 个分区；不同键按 murmu2(key) % 分区数 均匀落）"
