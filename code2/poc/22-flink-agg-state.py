#!/usr/bin/env python3
"""第 12 章：增量聚合 vs 全量聚合的状态（147 实测）。

同一份输入（10 个 5 秒窗 × 1,000 个 key × 每 key 100 条 = 1,000,000 条），只换聚合写法：
  - 增量：COUNT(*) + SUM(v)            （poc-12-agg-inc.sql）
  - 全量：COLLECT(v) 把值全存进状态      （poc-12-agg-full.sql）
读 checkpoint 的 state（灌完 + 哨兵 + 静置后的稳态 / 峰值）。

用法（147 上）：python3 code2/poc/22-flink-agg-state.py
"""
import time

from flink_common import (cancel_all_running, cancel_job, ensure_topic, http,
                          produce_lines, submit_sql, wait_group_done, wait_slots)

T0 = 1700000060000
W, K, R = 10, 1000, 100  # 窗数、每窗 key 数、每 key 记录数


def gen():
    lines = []
    for w in range(W):
        for r in range(R):
            for k in range(K):
                ts = T0 + w * 5000 + r * 40 + (k % 40)
                lines.append('{"k":%d,"v":%d,"ts":%d}' % (w * K + k, k % 100, ts))
    return lines


def stats(jid):
    d = http("/jobs/%s/checkpoints" % jid)
    hist = d.get("history", [])
    s = d.get("summary", {}).get("state_size", {})
    return (hist[0]["state_size"] if hist else None), s.get("max"), s.get("min"), \
        d.get("counts", {}).get("completed")


def main():
    cancel_all_running()
    wait_slots(1)
    lines = gen()
    print("输入 %d 条（%d 窗 × %d key × %d 条/ key）" % (len(lines), W, K, R), flush=True)

    out = []
    for sql, sink, tag in [("poc-12-agg-inc.sql", "fp-aggtest-inc", "增量 COUNT/SUM"),
                           ("poc-12-agg-full.sql", "fp-aggtest-full", "全量 COLLECT")]:
        wait_slots(1)
        ensure_topic("fp-aggtest", 1)
        ensure_topic(sink, 1)
        grp = "fp-agg-%d" % int(time.time())
        jid, txt = submit_sql(sql, group=grp)
        for c in range(0, len(lines), 50000):
            produce_lines("fp-aggtest", lines[c:c + 50000])
            time.sleep(0.6)
        wait_group_done("fp-aggtest", grp, timeout=180, quiet=2.0)
        time.sleep(2)
        sents = ['{"k":%d,"v":0,"ts":%d}' % (900000 + j, T0 + W * 5000 + 5000000)
                 for j in range(5)]
        produce_lines("fp-aggtest", sents)
        time.sleep(8)
        steady, peak, low, done = stats(jid)
        print("%-16s 稳态=%s 峰值=%s 最小=%s 完成ckp=%s" % (tag, steady, peak, low, done), flush=True)
        out.append((tag, steady, peak))
        cancel_job(jid)
        wait_slots(1)
        time.sleep(1)

    print("\n== 汇总 ==")
    for tag, steady, peak in out:
        print("%-16s 稳态=%s 峰值=%s" % (tag, steady, peak))
    if out[0][2] and out[1][2]:
        print("全量 ÷ 增量（峰值）= %.1f 倍" % (out[1][2] / out[0][2]))


if __name__ == "__main__":
    main()
