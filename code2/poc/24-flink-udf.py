#!/usr/bin/env python3
"""第 14 章：UDF + 参数化 + 视图分层（147 实测）。

流程：envsubst 替换占位符 → 提交作业 → 灌入 3 档 seg → 读 sink 验证 tier 映射。
用法（147 上）：python3 code2/poc/24-flink-udf.py
"""
import time
from flink_common import (cancel_all_running, cancel_job, ensure_topic, produce_lines,
                          read_json_topic, submit_sql, wait_slots, job_state)

K_IN, K_OUT = "fp-udf-in", "fp-udf-out"


def ensure_udf_jar():
    """UDF jar 必须挂进 JM/TM 的 /opt/flink/usrlib/lib（lib22 挂载）。
    旧 1.19 环境在 code2/lib/，2.2 容器只挂 lib22/——缺了就拷进去。"""
    import os
    import shutil
    dst = "/opt/rt-poc/code2/lib22/kimmking-udf-1.0.jar"
    if os.path.exists(dst):
        return dst
    src = "/opt/rt-poc/code2/lib/kimmking-udf-1.0.jar"
    if os.path.exists(src):
        shutil.copy(src, dst)
        return dst
    raise RuntimeError("kimmking-udf-1.0.jar not found in code2/lib/")


def main():
    cancel_all_running()
    wait_slots(1)
    ensure_topic(K_IN, 1)
    ensure_topic(K_OUT, 1)
    print("udf jar:", ensure_udf_jar(), flush=True)
    # UDF jar 拷进挂载目录后 JM/TM 立即可见（bind mount 不缓存目录列表）

    # 参数化：用 submit_sql 的 subs 替换 ${TOPIC_IN}/${TOPIC_OUT}/${KAFKA_BOOTSTRAP}
    subs = {
        r"\$\{TOPIC_IN\}": K_IN,
        r"\$\{TOPIC_OUT\}": K_OUT,
        r"\$\{KAFKA_BOOTSTRAP\}": "kafka:9092",
    }
    jid, txt = submit_sql("poc-14-udf.sql", subs=subs)
    assert "${TOPIC_IN}" not in txt and K_IN in txt
    print("参数化替换后 topic:", K_IN, "->", K_OUT, flush=True)
    print("jid", jid, job_state(jid), flush=True)
    lines = ['{"k":%d,"seg":"%s","ts":%d}' % (i, ["A", "B", "C", "X"][i % 4], 1700000000000 + i)
             for i in range(40)]
    produce_lines(K_IN, lines)
    time.sleep(5)
    rows = read_json_topic(K_OUT, timeout_ms=6000)
    got = {}
    for r in rows:
        got[r.get("seg")] = r.get("tier")
    print("输出 %d 行；seg→tier: %s" % (len(rows), got), flush=True)
    print("判定：%s" % ("正确" if got == {"A": "TIER_1", "B": "TIER_2", "C": "TIER_3", "X": "UNKNOWN"} else "错误"), flush=True)
    cancel_job(jid)
    wait_slots(1)


if __name__ == "__main__":
    main()
