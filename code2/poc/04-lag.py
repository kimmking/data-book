#!/usr/bin/env python3
"""采样 Flink CDC 作业的延迟与吞吐。

用法：
    python3 code2/poc/04-lag.py [采样次数] [间隔秒]
在 147 上直接跑（访问 localhost:8081 的 Flink Web API）。

输出列：ts  fetch_lag_ms  emit_lag_ms  in_qps  out_qps  total_in
fetch_lag = 当前时间 - binlog 事件时间（源端滞后），是最接近"CDC 延迟"的指标
emit_lag  = 当前时间 - 事件被下游发出的时间（含算子处理）
"""
import json
import sys
import time
import urllib.request

API = "http://localhost:8081"


def get(path):
    with urllib.request.urlopen(API + path, timeout=10) as r:
        return json.load(r)


def running_job():
    for j in get("/jobs/overview")["jobs"]:
        if j["state"] == "RUNNING":
            return j["jid"]
    raise SystemExit("没有 RUNNING 作业")


def main():
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 12
    gap = float(sys.argv[2]) if len(sys.argv) > 2 else 3.0
    jid = running_job()
    detail = get("/jobs/%s" % jid)
    vid = detail["vertices"][0]["id"]
    names = [
        "0.Source__src_deal[1].currentFetchEventTimeLag",
        "0.Source__src_deal[1].currentEmitEventTimeLag",
        "0.Source__src_deal[1].numRecordsInPerSecond",
        "0.sink_deal[3]__Writer.numRecordsOutPerSecond",
        "0.Source__src_deal[1].numRecordsIn",
    ]
    q = "&".join("get=" + urllib.parse.quote(x, safe="") for x in names)
    print("time\tfetch_lag_ms\temit_lag_ms\tin_qps\tout_qps\ttotal_in")
    for _ in range(n):
        m = {x["id"]: x["value"] for x in get("/jobs/%s/vertices/%s/metrics?%s" % (jid, vid, q))}
        print("%s\t%s\t%s\t%.1f\t%.1f\t%s" % (
            time.strftime("%H:%M:%S"),
            m.get(names[0], "-"), m.get(names[1], "-"),
            float(m.get(names[2], 0)), float(m.get(names[3], 0)),
            m.get(names[4], "-")))
        sys.stdout.flush()
        time.sleep(gap)


if __name__ == "__main__":
    import urllib.parse
    main()
