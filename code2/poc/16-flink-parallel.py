#!/usr/bin/env python3
"""第 10 章：Flink 并行度、吞吐与有状态算子代价（147 实测）。

做法：
  1. 建 4 分区 topic fp-in，写 N=5,000,000 条 JSON（100,000 个 key，ts 递增 10 ms）
  2. 无状态直通作业 p=1/2/4：采样 sink topic 的 offset 轨迹，取 10%→70% 的稳态斜率
  3. 有状态聚合作业（GROUP BY k 累计，无窗口）p=1/2/4：同法测吞吐；
     消费完后等 6 秒收 checkpoint，读 state_size / end_to_end_duration
用法（147 上）：python3 code2/poc/16-flink-parallel.py
"""
import time

from flink_common import (cancel_all_running, cancel_job, ensure_topic, job_ckp,
                          ckp_history, produce_lines, steady_rate, submit_sql,
                          wait_slots, watch_sink)

N = 5000000
KEYS = 100000
T0 = 1700000000000


def gen(n):
    for i in range(n):
        yield '{"k":%d,"v":%d,"ts":%d}' % (i % KEYS, i % 1000, T0 + i * 10)


def main():
    cancel_all_running()
    wait_slots(4)
    print("== 载入输入 ==", flush=True)
    ensure_topic("fp-in", 4)
    t = time.time()
    produce_lines("fp-in", gen(N))
    print("fp-in: %d 条 / %.1f s" % (N, time.time() - t), flush=True)

    rows = []
    for sql, name, sink in [
        ("poc-10-pipeline.sql", "poc-10-pipeline", "fp-out-pipe"),
        ("poc-10-agg.sql", "poc-10-agg", "fp-out-agg"),
    ]:
        for par in (1, 2, 4):
            wait_slots(par)
            ensure_topic(sink, par)
            subs = {r"SET 'parallelism\.default' = '2'": "SET 'parallelism.default' = '%d'" % par,
                    r"SET 'execution\.checkpointing\.interval' = '5s'":
                        "SET 'execution.checkpointing.interval' = '2s'"}
            jid, txt = submit_sql(sql, subs)
            samples = watch_sink(sink, timeout=400, quiet=3.0)
            rate, final = steady_rate(samples)
            span = samples[-1][0]
            if name == "poc-10-agg":
                time.sleep(6)  # 等消费完后的 2~3 次 checkpoint
            ckp = job_ckp(jid)
            r = dict(job=name, p=par, rate=rate, out=final, span=span, elapsed=samples[-1][0])
            r.update(ckp)
            rows.append(r)
            print("  %-16s p=%d  %9.0f 条/秒  out=%d  %.1fs  ckp=%s" %
                  (name, par, rate, final, span,
                   {k: ckp.get(k) for k in ("completed", "state_max", "state_avg", "dur_max")}),
                  flush=True)
            if name == "poc-10-agg":
                print("     ckp history:", ckp_history(jid), flush=True)
            print("     cancel:", cancel_job(jid), flush=True)
            wait_slots(4)
            time.sleep(1)

    print("\n== 汇总 ==")
    for r in rows:
        print(r)


if __name__ == "__main__":
    main()
