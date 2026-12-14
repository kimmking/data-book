#!/usr/bin/env python3
"""第 11 章：事件时间停住时，窗口会不会自己关闭（147 实测）。

场景：午休 11:30~13:00 没有成交，事件时间不再前进。
做法：灌 28 条（ts 每秒 1 条，到 T0+27s；水位线 = max ts - 2s = T0+25s），
      应关 5 个 5 秒窗（窗尾 5~25s），窗尾 30s 的那个不关；
      静置 20 秒（墙钟在走、没有新记录），再读 sink；
      补 1 条事件时间 +1 小时的记录，看窗尾 30s 的窗是否补出。
读 sink 用轮询（at-least-once 的 Kafka sink 要等 checkpoint 才 flush，console-consumer 也偶尔超时）。
用法（147 上）：python3 code2/poc/21-flink-idle-window.py
"""
import time

from flink_common import (cancel_all_running, cancel_job, ensure_topic, produce_lines,
                          read_json_topic, submit_sql, wait_group_done, wait_slots)

T0 = 1700000000000
EXPECT = 5


def windows_in_sink(topic):
    last = {}
    for r in read_json_topic(topic, timeout_ms=5000):
        if "w_end" in r:
            last[r["w_end"]] = int(r["cnt"])
    return last


def poll_windows(topic, want, timeout=40):
    t0 = time.time()
    w = {}
    while time.time() - t0 < timeout:
        got = windows_in_sink(topic)
        if len(got) >= want:
            return got, time.time() - t0
        w = got
    return w, time.time() - t0


def main():
    cancel_all_running()
    wait_slots(1)
    ensure_topic("fp-idle", 1)
    ensure_topic("fp-out-idle", 1)
    grp = "fp-idle-%d" % int(time.time())
    jid, txt = submit_sql("poc-11-idle.sql", group=grp)

    lines = ['{"k":%d,"v":%d,"ts":%d}' % (i % 3, i % 100, T0 + i * 1000) for i in range(28)]
    produce_lines("fp-idle", lines)
    wait_group_done("fp-idle", grp, timeout=60, quiet=2.0)
    a, ta = poll_windows("fp-out-idle", EXPECT)
    print("灌 28 条后（%.0fs 后读到）：%d 个窗  %s" % (ta, len(a), sorted(a)), flush=True)

    time.sleep(20)  # 墙钟走 20 秒，事件时间不动
    b = windows_in_sink("fp-out-idle")
    print("静置 20 秒（无新记录）：      %d 个窗  %s" % (len(b), sorted(b)), flush=True)

    produce_lines("fp-idle", ['{"k":0,"v":1,"ts":%d}' % (T0 + 3600000)])
    c, tc = poll_windows("fp-out-idle", EXPECT + 1)
    print("补 1 条 ts+3600s（%.0fs 后读到）：%d 个窗  %s" % (tc, len(c), sorted(c)), flush=True)

    print("判定：静置前后 %s；补记录后 %s" % (
        "仍 %d 个窗（不随墙钟推进）" % len(b) if len(a) == len(b) else "变化 %d→%d" % (len(a), len(b)),
        "补出第 %d 个窗（窗尾 30s）" % len(c) if len(c) == len(b) + 1 else "无新增（%d）" % len(c)),
        flush=True)
    cancel_job(jid)
    wait_slots(1)


if __name__ == "__main__":
    main()
