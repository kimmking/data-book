#!/usr/bin/env python3
"""第 11 章：水位线延迟 D 对迟到数据的影响（147 实测）。

为什么不是"一次性把 5 万条灌进去"：Flink 的水位线按
`pipeline.auto-watermark-interval`（默认 200 ms）周期性发射，不是每条记录都发。
一次性灌数时源端在几十毫秒内把全部数据读完，水位线还没推进就已经全进了窗口，
测出来"一条不丢"是假象（第一版脚本就踩了这个坑）。所以这里按 5 秒事件时间一批
喂数，批间留 350 ms 让水位线发射出去。

输入流（单分区、严格按写入顺序）：
  - 100 批 × 500 条准时记录：事件时间 T0, T0+10ms, ...（每批 5 秒，共 500 秒 = 100 个 5 秒窗口）
  - 每批喂完后停 350 ms（水位线推进到 批内最大事件时间 - D），再注入 5 条迟到记录：
      事件时间 = 批内最大时间 - L，L 按批号循环 3s / 10s / 60s
      批号 j%3==0 → 3s（34 批 × 5 = 170 条）；j%3==1 → 10s（165 条）；j%3==2 → 60s（165 条）
      合计迟到 500 条
  - 末尾 1 条哨兵：事件时间 = T_max + 1 天，把水位线推过所有窗口
同一份数据、同一个 5 秒滚动窗口作业，只改 `WATERMARK ... INTERVAL 'D' SECOND`：
  D=0s / 5s / 30s，对比窗口输出计数之和 vs 应计入条数。
窗口聚合的迟到判据是「记录的窗口尾 <= 到达时的水位线」，不是「回拨了多少」：
  windowEnd(ts) = ((ts // 5000) + 1) * 5000,  水位线 = 批内最大时间 - D
  - 3s 回拨（ts = 批尾 - 3000）落在当前还没关的窗口里（windowEnd = 批尾 + 10ms），
    任何 D>=0 都不会丢 → 170 条全计入
  - 10s 回拨窗口尾 = 批尾 - 9990ms：D=0/5 丢，D=30 保留（还会多出 T0 之前 1 个窗）
  - 60s 回拨窗口尾 = 批尾 - 59990ms：D=0/5/30 全丢
理论：D=0s 丢 330（计入 50,170）；D=5s 丢 330（计入 50,170）；D=30s 丢 165（计入 50,335）
（第一版脚本误按「L > D 就丢」算，D=0 测得 330≠500，正是被这个判据纠正的）
用法（147 上）：python3 code2/poc/17-flink-watermark.py
"""
import os
import subprocess
import time

from flink_common import (BS, K, KC, cancel_all_running, cancel_job, end_offsets,
                          ensure_topic, read_json_topic, read_records_total, sql_group,
                          submit_sql, wait_source_drained, wait_slots)

T0 = 1700000000000
NORMAL = 50000
CHUNK = 500

LATE_BY_MOD = {0: 3000, 1: 10000, 2: 60000}


def build():
    """返回 batches: [(normal_lines, late_lines), ...]、late 计数、哨兵行。"""
    batches = []
    late = {3000: 0, 10000: 0, 60000: 0}
    n_chunks = NORMAL // CHUNK
    for j in range(n_chunks):
        base = T0 + j * 5000
        normal = ['{"k":%d,"v":1,"ts":%d}' % (i % CHUNK, base + i * 10) for i in range(CHUNK)]
        t_max = base + (CHUNK - 1) * 10
        L = LATE_BY_MOD[j % 3]
        lates = ['{"k":%d,"v":1,"ts":%d}' % (1000 + n, t_max - L) for n in range(5)]
        late[L] += len(lates)
        batches.append((normal, lates))
    t_all_max = T0 + n_chunks * 5000 - 10
    sentinel = '{"k":-1,"v":0,"ts":%d}' % (t_all_max + 86400000)
    metas = []
    for j in range(n_chunks):
        t_max = T0 + j * 5000 + (CHUNK - 1) * 10
        metas.append((t_max, LATE_BY_MOD[j % 3]))
    return batches, late, sentinel, metas


def expected_drop(metas, D):
    """窗口尾 <= 到达时水位线 才算丢；每条迟到记录 5 条。"""
    n = 0
    for t_max, L in metas:
        ts = t_max - L
        window_end = ((ts // 5000) + 1) * 5000
        if window_end <= t_max - D * 1000:
            n += 5
    return n


def feed(batches, sentinel, gap=0.35):
    """单个 console-producer 进程，批间 sleep 让水位线发射。"""
    cmd = ["docker", "exec", "-i", KC, K + "/kafka-console-producer.sh",
           "--bootstrap-server", BS, "--topic", "fp-wm",
           "--producer-property", "acks=1", "--producer-property", "linger.ms=5"]
    p = subprocess.Popen(cmd, stdin=subprocess.PIPE, text=True)
    for normal, lates in batches:
        p.stdin.write("\n".join(normal) + "\n")
        p.stdin.flush()
        time.sleep(gap)  # 水位线在批间推进
        p.stdin.write("\n".join(lates) + "\n")
        p.stdin.flush()
        time.sleep(0.12)
    p.stdin.write(sentinel + "\n")
    p.stdin.flush()
    p.stdin.close()
    p.wait(timeout=120)


def poll_windows(topic, expect_rows=1, timeout=90, quiet=4.0):
    """等 sink 出数据并稳定，返回 {w_end: (cnt, s)}。

    upsert-kafka sink 走两阶段提交：数据在 checkpoint 完成前对 read_committed 不可见，
    刚灌完立刻读会读到 0 行（本脚本前几版就卡在这）。
    做法：反复「读一轮 → 记录行数」，直到行数 >= expect_rows 且连续两次读数相同，
    或超时。阅读本身带 timeout_ms，不会阻塞。"""
    t0 = time.time()
    best = {}
    prev_n = -1
    same = 0
    attempt = 0
    while time.time() - t0 < timeout:
        attempt += 1
        rows = read_json_topic(topic, timeout_ms=4000)
        last = {}
        for r in rows:
            if "w_end" in r and "cnt" in r:
                last[r["w_end"]] = (int(r["cnt"]), int(r.get("s", 0)))
        if os.environ.get("POC17_DEBUG"):
            print("    [poll %d t=%.0fs] rows=%d windows=%d end_off=%s" %
                  (attempt, time.time() - t0, len(rows), len(last), end_offsets(topic)),
                  flush=True)
        if len(last) > len(best):
            best = last
        n = len(last)
        if n >= expect_rows and n == prev_n:
            same += 1
            if same >= 1:
                time.sleep(quiet)  # 再稳一拍，避免抓到写到一半
                rows = read_json_topic(topic, timeout_ms=4000)
                last2 = {}
                for r in rows:
                    if "w_end" in r and "cnt" in r:
                        last2[r["w_end"]] = (int(r["cnt"]), int(r.get("s", 0)))
                if len(last2) >= len(best):
                    return last2
        else:
            same = 0
        prev_n = n
        if n >= expect_rows and same == 0:
            same = 1  # 第一次达到期望行数，下一轮确认
        time.sleep(2.0)
    return best


def main():
    cancel_all_running()
    wait_slots(4)
    batches, late, sentinel, metas = build()
    normal_total = NORMAL + sum(late.values())
    print("正常+迟到记录 = %d（准时 %d + 迟到 %s），另加 1 条哨兵" %
          (normal_total, NORMAL, late), flush=True)

    results = []
    d_list = [int(x) for x in os.environ.get("POC17_D", "0,5,30").split(",")]
    for D in d_list:
        wait_slots(1)
        ensure_topic("fp-wm", 1)
        ensure_topic("fp-out-wm", 1)
        subs = {
            r"WATERMARK FOR ts_ltz AS ts_ltz - INTERVAL '5' SECOND":
                "WATERMARK FOR ts_ltz AS ts_ltz - INTERVAL '%d' SECOND" % D,
            r"'properties\.group\.id' = 'fp-wm'":
                "'properties.group.id' = 'fp-wm-d%d-%d'" % (D, int(time.time())),
            r"SET 'execution\.checkpointing\.interval' = '10s'":
                "SET 'execution.checkpointing.interval' = '2s'",
        }
        jid, txt = submit_sql("poc-11-window.sql", subs)
        t0 = time.time()
        feed(batches, sentinel)  # 先提作业、再边灌边消费，水位线才会在批间推进
        t_feed = time.time() - t0
        # Flink 2.2 不提交消费组 offset（只进 checkpoint），改看 source 读入数
        el, read_n = wait_source_drained("fp-wm", timeout=180, quiet=4.0)
        time.sleep(3)
        # poll_windows 直接返回 {w_end: (cnt, s)}
        last = poll_windows("fp-out-wm", expect_rows=1, timeout=90)
        counted = sum(v[0] for v in last.values())
        ssum = sum(v[1] for v in last.values())
        dropped = normal_total - counted
        exp = expected_drop(metas, D)
        r = dict(D=D, windows=len(last), counted=counted, dropped=dropped,
                 expected_drop=exp, s_sum=ssum, feed_s=round(t_feed, 1),
                 done_s=round(el, 0), read_n=read_n)
        results.append(r)
        print("  D=%2ds  窗口 %d 个  计入 %d 条  丢失 %d 条（理论 %d）  sum(v)=%d  灌入 %.0fs  读入 %d 条" %
              (D, len(last), counted, dropped, exp, ssum, t_feed, read_n), flush=True)
        cancel_job(jid)
        wait_slots(1)
        time.sleep(1)

    print("\n== 汇总 ==")
    for r in results:
        print(r)

    # 直接判正确性
    ok = all(r["dropped"] == r["expected_drop"] for r in results)
    print("判定:", "全部与理论一致" if ok else "有偏差，检查水位线时序")


if __name__ == "__main__":
    main()
