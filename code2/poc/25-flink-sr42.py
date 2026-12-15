#!/usr/bin/env python3
"""第 19 章 POC：Flink 2.2.2 → StarRocks 4.2.0 主键表 upsert（147 实测）。

前置：StarRocks 4.2.0 二进制部署（FE 8030/9030 + BE 8040/9050，priority_networks=172.17.0.1/32），
      connector flink-connector-starrocks-1.2.18_flink-2.2-SNAPSHOT.jar（master 2.x 模块自编译）已放进 Flink usrlib/lib。
用法（147 上）：python3 code2/poc/25-flink-sr42.py
"""
import time
from flink_common import (cancel_all_running, ensure_topic, produce_lines,
                          submit_sql, job_state, http)

T0 = 1700000000000
MYSQL = ["docker", "exec", "rt-mysql", "mysql", "-h172.17.0.1", "-P9030", "-uroot", "-e"]


def sql(q):
    import subprocess
    return subprocess.run(MYSQL + [q], capture_output=True, text=True, timeout=30).stdout.strip()


def main():
    cancel_all_running()
    ensure_topic("fp-sr42-in", 1)
    sql("TRUNCATE TABLE rt_poc.t2")

    jid, txt = submit_sql("poc-25-flink-sr42.sql")
    print("job:", jid, flush=True)
    lines = ['{"trade_id":%d,"acct_id":%d,"amount":%.2f,"ts":%d}'
             % (i, 1000 + i, i * 1.5, T0 + i) for i in range(1, 21)]
    t = time.time()
    produce_lines("fp-sr42-in", lines)
    rows = 0
    for _ in range(12):
        time.sleep(5)
        rows = int(sql("SELECT COUNT(*) FROM rt_poc.t2").splitlines()[-1])
        if rows == len(lines):
            break
    print("写入 %d/%d 行，耗时 %.1fs，job=%s" % (rows, len(lines), time.time() - t, job_state(jid)), flush=True)

    print("初始值:", sql("SELECT trade_id,amount FROM rt_poc.t2 WHERE trade_id=1").splitlines()[-1], flush=True)
    for amt in [111.11, 222.22]:
        produce_lines("fp-sr42-in", ['{"trade_id":1,"acct_id":1001,"amount":%.2f,"ts":%d}' % (amt, T0)])
        time.sleep(4)
    final = sql("SELECT trade_id,acct_id,amount FROM rt_poc.t2 WHERE trade_id=1").splitlines()[-1]
    print("upsert 后:", final, flush=True)
    ckp = http("/jobs/%s/checkpoints" % jid)
    print("checkpoint:", ckp.get("counts"), flush=True)
    cancel_all_running()


if __name__ == "__main__":
    main()
