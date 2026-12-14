#!/usr/bin/env python3
"""第 13 章：temporal join 按事件时间取维表版本（147 实测）。

维表 dim_cust 是一张 upsert-kafka 版本表：
  k=0..999：版本1（seg='A'，ts=T0）、版本2（seg='B'，ts=T0+20s）
成交流 deal：
  v=1 批（k=0..999，ts=T0+10s）→ 应匹配版本 1（A）
  v=2 批（k=0..999，ts=T0+30s）→ 应匹配版本 2（B）
哨兵把两端水位线推到 T0+60s，读 sink 统计每一批命中的 seg。

关键坑：upsert-kafka source 的 key.format=json 要求 Kafka 消息 key 非空；
之前只灌 value（key=null）被当 tombstone 丢弃，维表永远空、join 零输出。
本脚本用 produce_kv 灌带 key 的维表记录。

用法（147 上）：python3 code2/poc/23-flink-temporal-join.py
"""
import time

from flink_common import (cancel_all_running, cancel_job, ensure_topic, produce_lines,
                          produce_kv, read_json_topic, submit_sql, wait_slots, job_state,
                          end_offsets)

T0 = 1700000000000
N = 1000


def main():
    cancel_all_running()
    wait_slots(1)
    ensure_topic("fp-deal-t", 1)
    ensure_topic("fp-dim-t", 1)
    ensure_topic("fp-out-temp", 1)
    jid, txt = submit_sql("poc-13-join-temporal.sql")
    print("jid", jid, job_state(jid), flush=True)
    time.sleep(2)

    # 维表两个版本：key.format=json 的 key 必须是 {"k":...}，value 是完整行
    dim_v1 = [('{"k":%d}' % k, '{"k":%d,"seg":"A","ts":%d}' % (k, T0)) for k in range(N)]
    dim_v2 = [('{"k":%d}' % k, '{"k":%d,"seg":"B","ts":%d}' % (k, T0 + 20000)) for k in range(N)]
    produce_kv("fp-dim-t", dim_v1)
    time.sleep(1.0)
    produce_kv("fp-dim-t", dim_v2)
    time.sleep(3.0)
    print("after dim sink_offset", end_offsets("fp-out-temp"), flush=True)

    # 再灌两批成交（事件时间分别落在两个版本之间 / 之后）
    d1 = ['{"k":%d,"v":1,"ts":%d}' % (k, T0 + 10000) for k in range(N)]
    d2 = ['{"k":%d,"v":2,"ts":%d}' % (k, T0 + 30000) for k in range(N)]
    produce_lines("fp-deal-t", d1)
    time.sleep(1.5)
    produce_lines("fp-deal-t", d2)
    time.sleep(2.0)
    print("after deal sink_offset", end_offsets("fp-out-temp"), flush=True)

    # 哨兵推进两端水位线（deal 侧普通灌，dim 侧带 key）
    produce_lines("fp-deal-t", ['{"k":-1,"v":0,"ts":%d}' % (T0 + 60000)])
    produce_kv("fp-dim-t", [('{"k":-1}', '{"k":-1,"seg":"Z","ts":%d}' % (T0 + 60000))])
    for i in range(5):
        time.sleep(3)
        print("t+%ds state=%s sink_offset=%s" % ((i + 1) * 3, job_state(jid),
                                                 end_offsets("fp-out-temp")), flush=True)

    rows = read_json_topic("fp-out-temp", timeout_ms=6000)
    a1 = sum(1 for r in rows if r.get("v") == 1 and r.get("seg") == "A")
    b1 = sum(1 for r in rows if r.get("v") == 1 and r.get("seg") == "B")
    a2 = sum(1 for r in rows if r.get("v") == 2 and r.get("seg") == "A")
    b2 = sum(1 for r in rows if r.get("v") == 2 and r.get("seg") == "B")
    print("输出行数 %d（含哨兵 k=-1）：v=1→A %d / →B %d；v=2→A %d / →B %d" %
          (len(rows), a1, b1, a2, b2), flush=True)
    print("判定：v=1 命中旧版本 A、v=2 命中新版本 B？ %s" %
          ("是" if (a1 == N and b1 == 0 and a2 == 0 and b2 == N) else "否"), flush=True)
    if rows[:3]:
        print("样例:", rows[:3], flush=True)
    cancel_job(jid)
    wait_slots(1)


if __name__ == "__main__":
    main()
