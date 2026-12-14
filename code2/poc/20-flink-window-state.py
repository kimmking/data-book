#!/usr/bin/env python3
"""第 12 章：窗口聚合的状态到底有界没有（147 实测）。

固定每窗 1,000 个 key，只把"窗口数"从 10 加到 40 再到 160（总 key 数 1 万 → 4 万 → 16 万）：
  - 窗口聚合（poc-12-window-state.sql，5s 滚动窗口，1 分区 p=1）
  - 无界聚合（poc-12-state-unbound.sql，同样输入、同并行度）
读数取"灌完 + 哨兵推进水位线 + 静置"后的 checkpoint 稳态 state_size。

用法（147 上）：python3 code2/poc/20-flink-window-state.py
"""
import time

from flink_common import (cancel_all_running, cancel_job, ensure_topic, http,
                          job_ckp, produce_lines, submit_sql, wait_group_done, wait_slots)

T0 = 1700000030000
K = 1000
CHUNK = 20000


def gen(windows):
    lines = []
    for w in range(windows):
        base = T0 + w * 5000
        for j in range(K):
            lines.append('{"k":%d,"v":%d,"ts":%d}' % (w * K + j, j % 100, base + j * 4))
    return lines


def steady_state(jid):
    ck = http("/jobs/%s/checkpoints" % jid)
    ckp = job_ckp(jid)
    return ck["history"][0]["state_size"] if ck["history"] else None, ckp


def run(sql, topic, sink, windows, subs=None, sentinel_key=900000):
    lines = gen(windows)
    wait_slots(1)
    ensure_topic(topic, 1)
    ensure_topic(sink, 1)
    grp = "fp-ws-%s-%d" % (topic, int(time.time()))
    jid, txt = submit_sql(sql, subs=subs, group=grp)
    for c in range(0, len(lines), CHUNK):
        produce_lines(topic, lines[c:c + CHUNK])
        time.sleep(1.5)
    el, _ = wait_group_done(topic, grp, timeout=180, quiet=2.0)
    time.sleep(2)
    pre, _ = steady_state(jid)
    # 哨兵：事件时间前进 5,000 秒，把最后一个窗口也推关闭（1 分区，因此必达）
    sents = ['{"k":%d,"v":0,"ts":%d}' % (sentinel_key + j, T0 + windows * 5000 + 5000000)
             for j in range(5)]
    produce_lines(topic, sents)
    time.sleep(8)
    post, ckp = steady_state(jid)
    cancel_job(jid)
    wait_slots(1)
    time.sleep(1)
    return pre, post, ckp


def main():
    cancel_all_running()
    wait_slots(1)
    print("%-8s %-6s %-7s %-12s %-12s %-12s %-10s" %
          ("作业", "窗口数", "总key", "关窗稳态(B)", "峰值(B)", "最小(B)", "消费s"), flush=True)
    for windows in (10, 40, 160):
        pre, post, ckp = run("poc-12-window-state.sql", "fp-wtest", "fp-wtest-out", windows)
        print("%-8s %-6d %-7d %-12s %-12s %-12s" %
              ("窗口聚合", windows, windows * K, post, ckp.get("state_max"), ckp.get("state_min")),
              flush=True)

    subs = {"SET 'parallelism.default' = '2'": "SET 'parallelism.default' = '1'"}
    for windows in (10, 40, 160):
        pre, post, ckp = run("poc-12-state-unbound.sql", "fp-state", "fp-out-state-unbound",
                             windows, subs=subs)
        print("%-8s %-6d %-7d %-12s %-12s %-12s" %
              ("无界聚合", windows, windows * K, post, ckp.get("state_max"), ckp.get("state_min")),
              flush=True)


if __name__ == "__main__":
    main()
