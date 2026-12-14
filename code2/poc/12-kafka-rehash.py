#!/usr/bin/env python3
"""第 9 章：扩分区会让多少 key 换分区（147 实测）。

做法：建 4 分区 topic，写 400 个不同 key（每个 1 条）记下落点；
`--alter --partitions 8` 后写同样 400 个 key，再记落点；比对变化率。
用的就是 Kafka 默认分区器 murmur2(key) % 分区数。

用法（147 上）：python3 code2/poc/12-kafka-rehash.py
"""
import re
import subprocess

K = "/opt/bitnami/kafka/bin"
BS = "localhost:9092"
TOPIC = "k-rehash"
N = 400


def kafka(*args, stdin=None):
    cmd = ["docker", "exec", "-i", "rt-kafka", K + "/" + args[0]] + list(args[1:])
    r = subprocess.run(cmd, input=stdin, capture_output=True, text=True)
    return r.stdout


def produce(lines):
    return kafka("kafka-console-producer.sh", "--bootstrap-server", BS, "--topic", TOPIC,
                 "--property", "parse.key=true", "--property", "key.separator=:",
                 stdin="\n".join(lines) + "\n")


def consume(total):
    out = kafka("kafka-console-consumer.sh", "--bootstrap-server", BS, "--topic", TOPIC,
                "--from-beginning", "--max-messages", str(total),
                "--property", "print.key=true", "--property", "print.partition=true",
                "--property", "key.separator=|")
    m = {}
    for line in out.splitlines():
        hit = re.match(r"Partition:(\d+)\|([^|]*)\|(.*)", line.strip())
        if not hit:
            continue
        part, key, val = hit.groups()
        if val.endswith(":v1") or val == "v1" or val.startswith("v1"):
            m[(key, "v1")] = int(part)
        elif val.startswith("v2"):
            m[(key, "v2")] = int(part)
    return m


def main():
    kafka("kafka-topics.sh", "--bootstrap-server", BS, "--delete", "--topic", TOPIC)
    kafka("kafka-topics.sh", "--bootstrap-server", BS, "--create", "--topic", TOPIC,
          "--partitions", "4", "--replication-factor", "1")
    keys = ["acct-%04d" % i for i in range(N)]
    produce(["%s:v1" % k for k in keys])
    m1 = consume(N)
    kafka("kafka-topics.sh", "--bootstrap-server", BS, "--alter", "--topic", TOPIC,
          "--partitions", "8")
    produce(["%s:v2" % k for k in keys])
    m2 = consume(2 * N)

    changed = 0
    pairs = []
    for k in keys:
        a, b = m1.get((k, "v1")), m2.get((k, "v2"))
        if a is None or b is None:
            continue
        pairs.append((a, b))
        if a != b:
            changed += 1
    total = len(pairs)
    print("4 分区 → 8 分区，%d 个 key 中 %d 个换了分区（%.1f%%）" % (
        total, changed, 100.0 * changed / total if total else 0))
    print()
    print("| 扩分区前分区 | 样本数 | 扩分区后仍在原分区 | 换走 |")
    print("|---|---|---|---|")
    for p in range(4):
        same = sum(1 for a, b in pairs if a == p and a == b)
        moved = sum(1 for a, b in pairs if a == p and a != b)
        print("| %d | %d | %d | %d |" % (p, same + moved, same, moved))
    print()
    print("注意：只有「同一个 key 的旧消息和新消息」会因换分区落到不同分区；")
    print("旧消息本身没有移动。上下游若按 key 做状态（如 Flink keyBy），换分区后旧状态在旧分区。")
    print("对照理论：numPartitions 从 4 变 8，key 的分区号 = murmur2(key) % 8，")
    print("与 murmur2(key) %% 4 相同的概率约 50%%（实测保留原分区 %.1f%%）。" % (
        100.0 * (total - changed) / total))


if __name__ == "__main__":
    main()
