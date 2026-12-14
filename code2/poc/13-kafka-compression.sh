#!/bin/sh
# 第 9 章（也供第 8 章体积讨论）：Kafka 主题磁盘占用与压缩比（147 单机）
# 载荷：10,000 条不同内容的 debezium-json 成交事件（约 314 B/条），循环写入
# 每个主题 100 万条；用 python 生成多样化负载，避免同一消息重复导致压缩比虚高
# 用法（147 上）：sh code2/poc/13-kafka-compression.sh
K=/opt/bitnami/kafka/bin
BS=localhost:9092
N=1000000

# 生成 10,000 条内容不同的成交事件（字段分布对齐 rt-deal-snap4 的真实样本）
python3 - <<'PY' > /tmp/payloads.jsonl
import json, random
random.seed(42)
symbols = ["601318", "600519", "000001", "300750", "688981", "000858", "600036", "002594"]
for i in range(10000):
    price = round(random.uniform(5, 200), 2)
    qty = random.randrange(1, 20) * 100
    ev = {"before": None, "after": {
        "deal_id": 900000057637 + i, "order_id": 800000057637 + i,
        "account_id": 10000000 + random.randrange(1, 200000),
        "symbol": random.choice(symbols), "market": "SH",
        "side": random.choice(["B", "S"]), "price": price, "qty": qty,
        "amount": round(price * qty, 2), "fee": round(price * qty * 0.0003, 2),
        "trade_time": "2026-12-15 09:%02d:%02d.%03d" % (i % 60, i % 60, i % 1000),
        "settle_date": "2026-12-15", "status": 0,
        "proc_time": "2026-12-14 18:%02d:%02d.%03d" % (i % 60, i % 60, i % 1000)},
        "op": "c"}
    print(json.dumps(ev, separators=(",", ":")))
PY
docker cp /tmp/payloads.jsonl rt-kafka:/tmp/payloads.jsonl >/dev/null
echo "payload 文件：$(wc -l < /tmp/payloads.jsonl) 行，平均 $(($(wc -c < /tmp/payloads.jsonl) / 10000)) B/行"

echo "--- 存量主题 rt-deal-snap4（2,000 万条，Flink CDC 写入、无压缩）---"
# 注意：单分区 du 结果 1.6e9，4 个相加 6.6e9 超过 32 位 int，awk 求和必须按浮点打印
docker exec rt-kafka sh -c 'du -sb /bitnami/kafka/data/rt-deal-snap4-* | awk "{s+=\$1} END {printf \"total_bytes=%.0f per_record=%.1f\n\", s, s/20000000}"'

for c in none lz4 snappy zstd; do
  T=k-c-$c
  docker exec rt-kafka $K/kafka-topics.sh --bootstrap-server $BS --delete --topic $T >/dev/null 2>&1
  sleep 2
  docker exec rt-kafka $K/kafka-topics.sh --bootstrap-server $BS --create --topic $T \
    --partitions 1 --replication-factor 1 >/dev/null 2>&1
  printf "%-6s " $c
  docker exec rt-kafka $K/kafka-producer-perf-test.sh --topic $T --num-records $N \
    --payload-file /tmp/payloads.jsonl --throughput -1 \
    --producer-props bootstrap.servers=$BS acks=1 compression.type=$c \
      linger.ms=20 batch.size=16384 2>&1 | tail -1 | sed 's/ records sent,//'
  docker exec rt-kafka sh -c "du -sb /bitnami/kafka/data/$T-0 | awk '{printf \"  disk_bytes=%s per_record=%.1f\n\", \$1, \$1/$N}'"
done

echo "--- 清理测试主题 ---"
for c in none lz4 snappy zstd; do
  docker exec rt-kafka $K/kafka-topics.sh --bootstrap-server $BS --delete --topic k-c-$c >/dev/null 2>&1
done
