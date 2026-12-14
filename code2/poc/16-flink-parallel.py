#!/usr/bin/env python3
"""第 10 章 POC：并行度与吞吐（147 实测）。

旧版(1.19/Kafka3.6)：先灌满 fp-in 再提交作业，靠消费过程采样 offset 斜率。
新版(2.2/Kafka4.4)：Kafka 4.4 灌数极快(500万/3s)，改为"先提交作业、再分批灌数"，
  在灌数期间采样 sink offset 斜率，测的是端到端吞吐（含 Kafka 写入），更贴近真实。
用法：FLINK_VER=2.2 python3 16-flink-parallel.py
"""
import os
import time
from flink_common import (cancel_all_running, cancel_job, ensure_topic, end_offsets,
                          ckp_history, job_ckp, produce_lines, submit_sql,
                          wait_slots, steady_rate)

N = 5000000
KEYS = 100000
T0 = 1700000000000
FLINK_VER = os.environ.get("FLINK_VER", "1.19")
BATCH = 500000  # 每批 50 万，批间 0.3s，保证消费有过程可采样


def gen(n):
    for i in range(n):
        yield '{"k":%d,"v":%d,"ts":%d}' % (i % KEYS, i % 1000, T0 + i * 10)


def run_streaming(sql, par, sink):
    """先灌满 fp-in，再采样消费过程（测 Flink 消费能力，不含灌数）。"""
    samples = []
    t0 = time.time()
    last = end_offsets(sink)
    samples.append((0.0, last))
    quiet = 0
    while quiet < 4 and time.time() - t0 < 400:
        time.sleep(0.1)
        cur = end_offsets(sink)
        samples.append((time.time() - t0, cur))
        quiet = quiet + 1 if cur == last else 0
        last = cur
    return samples


def main():
    cancel_all_running()
    wait_slots(4)
    print("== 载入输入策略 ==", flush=True)
    print("  %s：%d 条 / %d key" % (FLINK_VER, N, KEYS), flush=True)

    run_id = str(int(time.time()))
    rows = []
    for sql, name, sink_base in [
        ("poc-10-pipeline.sql", "poc-10-pipeline", "fp-out-pipe"),
        ("poc-10-agg.sql", "poc-10-agg", "fp-out-agg"),
    ]:
        for par in (1, 2, 4):
            wait_slots(par)
            ensure_topic("fp-in", 4)
            sink = "%s-%s-p%d" % (sink_base, run_id, par)
            ensure_topic(sink, par)
            subs = {r"SET 'parallelism\.default' = '2'": "SET 'parallelism.default' = '%d'" % par,
                    r"SET 'execution\.checkpointing\.interval' = '5s'":
                        "SET 'execution.checkpointing.interval' = '2s'",
                    r"'properties\.group\.id'\s*=\s*'[^']+'":
                        "'properties.group.id' = 'g%s_%d_%d'" % (run_id, par, len(rows)),
                    sink_base: sink}
            # 灌满输入（每轮重建 fp-in，保证 500 万条）
            ensure_topic("fp-in", 4)
            t = time.time()
            produce_lines("fp-in", gen(N))
            print("     fp-in 灌满 %d 条 / %.1fs" % (N, time.time() - t), flush=True)
            jid, txt = submit_sql(sql, subs)
            time.sleep(0.5)
            samples = run_streaming(sql, par, sink)
            rate, final = steady_rate(samples)
            span = samples[-1][0]
            if name == "poc-10-agg":
                time.sleep(6)
            ckp = job_ckp(jid)
            r = dict(job=name, p=par, rate=round(rate), out=final,
                     span=round(span, 2), elapsed=round(span, 2), **ckp)
            rows.append(r)
            print("  %-16s p=%d  %9d 条/秒  out=%d  %.1fs  ckp=%s" %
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
