#!/usr/bin/env python3
"""第 12 章：状态有界 vs 无界、精确去重 vs HLL 近似（147 实测）。

A. 同一份输入（200,000 条、key 全不同），分 10 批、批间停 2 秒灌入：
   - 无界 keyed 聚合 GROUP BY k（poc-12-state-unbound.sql）：状态只增不减
   - 5 秒滚动窗口聚合（poc-12-state-window.sql）：窗口关闭即释放
   对比 checkpoint history 的 state_size 轨迹
B. 50,000 个不同 key 落进同一个 5 秒窗口：
   - COUNT(DISTINCT k)（poc-12-distinct-exact.sql）
   - APPROX_COUNT_DISTINCT(k)（poc-12-distinct-approx.sql）
   对比窗口未关闭时的 state_size、输出 UV 与哨兵后状态回落
用法（147 上）：python3 code2/poc/18-flink-state.py
"""
import os
import sys
import time

from flink_common import (cancel_all_running, cancel_job, ckp_history, ensure_topic,
                          job_ckp, produce_lines, read_json_topic, submit_sql,
                          wait_group_done, wait_slots)

T0 = 1700000000000
NA = 200000
CHUNK = 20000
NB = 50000


def gen_a():
    return ['{"k":%d,"v":%d,"ts":%d}' % (i, i % 100, T0 + i * 10) for i in range(NA)]


def part_a():
    print("== A. 无界聚合 vs 窗口聚合 的状态轨迹 ==", flush=True)
    lines = gen_a()
    for sql, sink, tag in [
        ("poc-12-state-unbound.sql", "fp-out-state-unbound", "unbound"),
        ("poc-12-state-window.sql", "fp-out-state-window", "window"),
    ]:
        wait_slots(2)
        ensure_topic("fp-state", 2)
        ensure_topic(sink, 2)
        grp = "fp-state-%s-%d" % (tag, int(time.time()))
        jid, txt = submit_sql(sql, group=grp)
        for c in range(0, NA, CHUNK):
            produce_lines("fp-state", lines[c:c + CHUNK])
            time.sleep(2.0)
        el, total = wait_group_done("fp-state", grp, timeout=120, quiet=2.5)
        time.sleep(3)
        hist = ckp_history(jid)
        ckp = job_ckp(jid)
        print("  %-8s 消费完 %.0fs，checkpoint(最近至多10次) [id,state_size,dur,status]:" %
              (tag, el), flush=True)
        for h in hist:
            print("      ", h, flush=True)
        print("  %-8s summary: completed=%s state_max=%s state_avg=%s state_min=%s dur_max=%s" %
              (tag, ckp.get("completed"), ckp.get("state_max"), ckp.get("state_avg"),
               ckp.get("state_min"), ckp.get("dur_max")), flush=True)
        cancel_job(jid)
        wait_slots(2)
        time.sleep(1)


def part_b():
    print("\n== B. 精确 COUNT(DISTINCT) vs APPROX_COUNT_DISTINCT ==", flush=True)
    lines = ['{"k":%d,"v":1,"ts":%d}' % (i, T0 + (i % 100)) for i in range(NB)]
    sentinel = '{"k":-1,"v":0,"ts":%d}' % (T0 + 3600000)
    for sql, sink, tag in [
        ("poc-12-distinct-exact.sql", "fp-out-uv-exact", "exact"),
        ("poc-12-distinct-approx.sql", "fp-out-uv-approx", "approx"),
    ]:
        wait_slots(1)
        ensure_topic("fp-uv", 1)
        ensure_topic(sink, 1)
        grp = "fp-uv-%s-%d" % (tag, int(time.time()))
        jid, txt = submit_sql(sql, group=grp)
        produce_lines("fp-uv", lines)
        el, total = wait_group_done("fp-uv", grp, timeout=120, quiet=2.0)
        time.sleep(4)  # 窗口还没关：等 1~2 次 checkpoint 落盘
        hist_before = ckp_history(jid)
        before = job_ckp(jid)
        produce_lines("fp-uv", [sentinel])
        time.sleep(6)  # 水位线过窗尾 → 窗口输出、状态释放
        hist_after = ckp_history(jid)
        rows = read_json_topic(sink, timeout_ms=4000)
        uv = None
        for r in rows:
            if "uv" in r:
                uv = int(r["uv"])
        print("  %-6s 关窗前 state_max=%s (hist=%s)" %
              (tag, before.get("state_max"), [h[1] for h in hist_before]), flush=True)
        print("  %-6s 关窗后 最近几次 state=%s  uv=%s" %
              (tag, [h[1] for h in hist_after], uv), flush=True)
        cancel_job(jid)
        wait_slots(1)
        time.sleep(1)


def main():
    cancel_all_running()
    wait_slots(2)
    which = os.environ.get("POC18_PART", "ab")  # a=只跑无界/窗口状态, b=只跑去重
    if "a" in which:
        part_a()
    if "b" in which:
        part_b()


if __name__ == "__main__":
    main()
