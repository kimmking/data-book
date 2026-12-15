#!/usr/bin/env python3
"""第 9 章：积压三段法的可执行版（147 实测）。

读 kafka-consumer-groups --describe 的 LAG，按分区分布分型：
  - max(LAG) / avg(LAG) > 2  → 形态 C 倾斜（热点分区）
  - 否则                      → 形态 A 均匀积压（若总量大）；需再看生产/消费速率判断是否在追
形态 B（lag≈0 但延迟涨）不在本脚本射程内：它要看 Flink/StarRocks 指标。

用法（147 上）：python3 code2/poc/15-lag-triage.py {group}
样例：python3 code2/poc/15-lag-triage.py grp-lag
"""
import re
import subprocess
import sys

K = "/opt/kafka/bin"
BS = "localhost:9092"


def describe(group):
    r = subprocess.run(
        ["docker", "exec", "rt-kafka", K + "/kafka-consumer-groups.sh",
         "--bootstrap-server", BS, "--describe", "--group", group],
        capture_output=True, text=True)
    rows = []
    for line in r.stdout.splitlines():
        p = re.split(r"\s+", line.strip())
        if len(p) >= 6 and p[0] not in ("GROUP", "TOPIC") and p[0] != "":
            try:
                rows.append(dict(topic=p[1], part=int(p[2]), current=int(p[3]),
                                 end=int(p[4]), lag=int(p[5])))
            except ValueError:
                continue
    return rows


def main():
    group = sys.argv[1] if len(sys.argv) > 1 else "grp-lag"
    rows = describe(group)
    if not rows:
        raise SystemExit("组 %s 没有分区的 offset 数据（先确认组名）" % group)
    lags = [r["lag"] for r in rows]
    total, mx = sum(lags), max(lags)
    avg = total / len(lags)
    ratio = mx / avg if avg else 0
    print("group=%s  分区数=%d  总LAG=%d  max=%d  avg=%.0f  max/avg=%.2f" % (
        group, len(rows), total, mx, avg, ratio))
    for r in sorted(rows, key=lambda x: -x["lag"]):
        print("  %-16s p%-2d current=%-9d end=%-9d lag=%-8d" % (
            r["topic"], r["part"], r["current"], r["end"], r["lag"]))
    print()
    if ratio > 2:
        print("分型：形态 C（倾斜）——单分区 LAG 是其他的 %.1f 倍。" % ratio)
        print("  → 不要加消费并行度（分区数固定，一个分区只给一个消费者）；")
        print("  → 查该分区对应的 key 是否热点（大客户 account_id / 单一 symbol）；")
        print("  → 治理方向：打散 key / 预分区 / 接受该分区容量并单独监控。")
    else:
        print("分型：形态 A（均匀积压）——每分区 LAG 接近（max/avg=%.2f ≤ 2）。" % ratio)
        print("  → 算斜率：生产速率 - 消费速率 = LAG 增速；")
        print("  → 若并行度 < 分区数，可加并行度；否则是消费能力/下游反压的问题（转形态 B）。")
    print()
    print("注：形态 B（LAG≈0 但端到端延迟涨）看 Flink 的 fetch/emit lag 与 StarRocks 写入指标，本脚本不覆盖。")


if __name__ == "__main__":
    main()
