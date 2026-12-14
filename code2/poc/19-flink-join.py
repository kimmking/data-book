#!/usr/bin/env python3
"""第 13 章：regular join 状态无界 vs interval join 状态可清理（147 实测）。

输入：fp-ja / fp-jb 各 50,000 条、同 key 一一对应（k=0..49999，key 全不同），
  A.ts = T0 + k*10ms，B.ts = A.ts + 500ms（落在 interval ±5s 内）。
两个作业：
  - poc-13-join-regular.sql：ON a.k = b.k（无时间约束）
  - poc-13-join-interval.sql：ON a.k=b.k AND b.ts 在 a.ts ±5s
各自读完后看 checkpoint state_size；再向两个 topic 各补 2 条哨兵
（ts 推进 100 秒/200 秒，key=-1 不匹配任何记录），再看一次：
interval join 状态应回落，regular join 不回落。
用法（147 上）：python3 code2/poc/19-flink-join.py
"""
import time

from flink_common import (cancel_all_running, cancel_job, ckp_history, end_offsets,
                          ensure_topic, group_lag, job_ckp, produce_lines,
                          read_json_topic, submit_sql, wait_slots)


T0 = 1700000000000
N = 50000


def wait_both(topic_a, topic_b, grp, timeout=180, quiet=2.5):
    t0 = time.time()
    last = time.time()
    while time.time() - t0 < timeout:
        la, _ = group_lag(topic_a, grp)
        lb, _ = group_lag(topic_b, grp)
        if la == 0 and lb == 0:
            if time.time() - last >= quiet:
                return time.time() - t0
        else:
            last = time.time()
        time.sleep(0.5)
    return -1


def main():
    cancel_all_running()
    wait_slots(1)
    lines_a = ['{"k":%d,"v":1,"ts":%d}' % (k, T0 + k * 10) for k in range(N)]
    lines_b = ['{"k":%d,"v":2,"ts":%d}' % (k, T0 + k * 10 + 500) for k in range(N)]
    t_end = T0 + N * 10
    sentinels = ['{"k":-1,"v":0,"ts":%d}' % (t_end + 100000),
                 '{"k":-1,"v":0,"ts":%d}' % (t_end + 200000)]

    for sql, sink, tag in [
        ("poc-13-join-regular.sql", "fp-out-join", "regular"),
        ("poc-13-join-interval.sql", "fp-out-join-int", "interval"),
    ]:
        wait_slots(1)
        ensure_topic("fp-ja", 1)
        ensure_topic("fp-jb", 1)
        ensure_topic(sink, 1)
        grp = "fp-join-%s-%d" % (tag, int(time.time()))
        jid, txt = submit_sql(sql, group=grp)
        produce_lines("fp-ja", lines_a)
        produce_lines("fp-jb", lines_b)
        el = wait_both("fp-ja", "fp-jb", grp, timeout=180, quiet=2.5)
        time.sleep(4)  # 等 checkpoint 落盘
        before = job_ckp(jid)
        hist_before = ckp_history(jid)
        # 补哨兵：推水位线过 interval 窗口
        produce_lines("fp-ja", sentinels)
        produce_lines("fp-jb", sentinels)
        time.sleep(6)
        hist_after = ckp_history(jid)
        rows = read_json_topic(sink, timeout_ms=4000)
        matched = sum(1 for r in rows if "k" in r)
        print("  %-8s 消费完 %.0fs  关窗前 state_max=%s hist=%s" %
              (tag, el, before.get("state_max"), [h[1] for h in hist_before]), flush=True)
        print("  %-8s 哨兵后 最近 state=%s  输出匹配行=%d" %
              (tag, [h[1] for h in hist_after], matched), flush=True)
        cancel_job(jid)
        wait_slots(1)
        time.sleep(1)


if __name__ == "__main__":
    main()
