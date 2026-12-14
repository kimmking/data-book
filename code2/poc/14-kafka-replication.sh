#!/bin/sh
# 第 7 章：双副本下 acks 与 min.insync.replicas 的真实代价（147 实测）
# 依赖：rt-kafka（broker 1，已在 compose 里）；本脚本临时起 rt-kafka2（broker 2）
# 注意：单机两个 broker 共用一台机器，延迟比跨机小；生产跨机三副本按经验值换算
# 用法（147 上）：sh code2/poc/14-kafka-replication.sh
K=/opt/bitnami/kafka/bin
BS=rt-kafka:9092

CID=$(docker exec rt-kafka $K/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 \
  describe --status 2>/dev/null | awk -F': *' '/ClusterId/{print $2}')
echo "cluster id = $CID"

# 起第二个 broker（与 rt-kafka 同集群，动态注册）
if [ "$(docker ps -a --format '{{.Names}}' | grep -x rt-kafka2)" != "rt-kafka2" ]; then
  docker run -d --name rt-kafka2 --network code2_default \
    -e KAFKA_CFG_NODE_ID=2 -e KAFKA_CFG_PROCESS_ROLES=broker \
    -e KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=1@rt-kafka:9093 \
    -e KAFKA_CFG_LISTENERS=PLAINTEXT://:9092 \
    -e KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://rt-kafka2:9092 \
    -e KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT \
    -e KAFKA_CFG_LOG_DIRS=/bitnami/kafka/data \
    -e KAFKA_KRAFT_CLUSTER_ID=$CID \
    bitnami/kafka:3.6 >/dev/null
fi
docker start rt-kafka2 >/dev/null 2>&1 || true
sleep 12
docker exec rt-kafka $K/kafka-topics.sh --bootstrap-server $BS --delete --topic k-r2 >/dev/null 2>&1
docker exec rt-kafka $K/kafka-topics.sh --bootstrap-server $BS --create --topic k-r2 \
  --partitions 2 --replication-factor 2 --config min.insync.replicas=2 >/dev/null 2>&1
sleep 3
docker exec rt-kafka $K/kafka-topics.sh --bootstrap-server $BS --describe --topic k-r2 2>/dev/null | grep Partition

P="bootstrap.servers=rt-kafka:9092,rt-kafka2:9092"
echo "=== 双副本 饱和写入 acks=all (min.insync.replicas=2) ==="
docker exec rt-kafka $K/kafka-producer-perf-test.sh --topic k-r2 --num-records 1000000 \
  --payload-file /tmp/payload.json --throughput -1 \
  --producer-props $P acks=all linger.ms=5 batch.size=16384 2>&1 | tail -1
echo "=== 双副本 饱和写入 acks=1 ==="
docker exec rt-kafka $K/kafka-producer-perf-test.sh --topic k-r2 --num-records 1000000 \
  --payload-file /tmp/payload.json --throughput -1 \
  --producer-props $P acks=1 linger.ms=5 batch.size=16384 2>&1 | tail -1
echo "=== 双副本 限速 14200/s acks=all ==="
docker exec rt-kafka $K/kafka-producer-perf-test.sh --topic k-r2 --num-records 100000 \
  --throughput 14200 --payload-file /tmp/payload.json \
  --producer-props $P acks=all linger.ms=5 batch.size=16384 2>&1 | tail -1

echo "=== 停掉 broker2：ISR 缩小，acks=all + msr=2 会怎样 ==="
docker stop rt-kafka2 >/dev/null 2>&1
sleep 6
docker exec rt-kafka $K/kafka-topics.sh --bootstrap-server $BS --describe --topic k-r2 2>/dev/null | grep Partition
timeout 40 docker exec rt-kafka $K/kafka-producer-perf-test.sh --topic k-r2 --num-records 10000 \
  --payload-file /tmp/payload.json --throughput -1 \
  --producer-props bootstrap.servers=rt-kafka:9092 acks=all retries=0 \
  request.timeout.ms=5000 delivery.timeout.ms=8000 max.block.ms=5000 2>&1 | tail -3
echo "=== 同状态 acks=1：能写（但有丢数据风险） ==="
timeout 40 docker exec rt-kafka $K/kafka-producer-perf-test.sh --topic k-r2 --num-records 10000 \
  --payload-file /tmp/payload.json --throughput -1 \
  --producer-props bootstrap.servers=rt-kafka:9092 acks=1 retries=0 \
  request.timeout.ms=5000 delivery.timeout.ms=8000 max.block.ms=5000 2>&1 | tail -1
echo "=== 把 min.insync.replicas 降到 1：acks=all 又能写 ==="
docker exec rt-kafka $K/kafka-configs.sh --bootstrap-server $BS --entity-type topics \
  --entity-name k-r2 --alter --add-config min.insync.replicas=1 2>&1 | tail -1
docker exec rt-kafka $K/kafka-producer-perf-test.sh --topic k-r2 --num-records 10000 \
  --payload-file /tmp/payload.json --throughput -1 \
  --producer-props bootstrap.servers=rt-kafka:9092 acks=all linger.ms=5 2>&1 | tail -1
echo "=== 恢复 broker2，等 ISR 回到 1,2，并改回 msr=2 ==="
docker start rt-kafka2 >/dev/null 2>&1
i=0; while [ $i -lt 12 ]; do sleep 5; out=$(docker exec rt-kafka $K/kafka-topics.sh --bootstrap-server $BS --describe --topic k-r2 2>/dev/null | grep Partition); echo "$out" | grep -q "Isr: 1,2" || echo "$out" | grep -q "Isr: 2,1"; if echo "$out" | grep -qE "Isr: (1,2|2,1)"; then break; fi; i=$((i+1)); done
echo "$out"
docker exec rt-kafka $K/kafka-configs.sh --bootstrap-server $BS --entity-type topics \
  --entity-name k-r2 --alter --add-config min.insync.replicas=2 2>&1 | tail -1
