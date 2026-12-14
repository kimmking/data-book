#!/usr/bin/env python3
"""快照进度采样：Kafka offset 总和 + Flink 指标 + 源库 QPS。

用法：python3 code2/poc/07-snapshot.py [间隔秒] [总行数]
输出一行 CSV：ts  kafka_offset  src_rows  fetch_lag_ms  in_qps  mysql_qps  elapsed_s
"""
import json
import subprocess
import sys
import time
import urllib.parse
import urllib.request

FLINK = "http://localhost:8081"
TOPIC = sys.argv[3] if len(sys.argv) > 3 else "rt-deal-snap"


def http(path):
    with urllib.request.urlopen(FLINK + path, timeout=10) as r:
        return json.load(r)


def sh(cmd):
    return subprocess.run(cmd, shell=True, capture_output=True, text=True).stdout.strip()


def job():
    for j in http("/jobs/overview")["jobs"]:
        if j["state"] == "RUNNING":
            return j["jid"]
    return None


def kafka_offset(topic):
    out = sh(
        "docker exec -i rt-kafka kafka-run-class.sh kafka.tools.GetOffsetShell "
        "--broker-list localhost:9092 --topic %s 2>/dev/null" % topic)
    total = 0
    for line in out.splitlines():
        parts = line.split(":")
        if len(parts) == 3:
            total += int(parts[2])
    return total


def mysql_questions():
    out = sh(
        "docker exec -i rt-mysql mysql -uroot -proot123 -N -B -e "
        "\"SHOW GLOBAL STATUS LIKE 'Questions'\" 2>/dev/null")
    for line in out.splitlines():
        f = line.split("\t")
        if len(f) == 2 and f[0] == "Questions":
            return int(f[1])
    return 0


def metrics(jid):
    d = http("/jobs/%s" % jid)
    vid = d["vertices"][0]["id"]
    names = [
        "0.Source__src_deal[1].currentFetchEventTimeLag",
        "0.Source__src_deal[1].numRecordsInPerSecond",
        "0.Source__src_deal[1].numRecordsIn",
    ]
    q = "&".join("get=" + urllib.parse.quote(x, safe="") for x in names)
    m = {x["id"]: x["value"] for x in http("/jobs/%s/vertices/%s/metrics?%s" % (jid, vid, q))}
    return m.get(names[0]), m.get(names[1], 0), m.get(names[2], 0)


def main():
    gap = float(sys.argv[1]) if len(sys.argv) > 1 else 5.0
    total_expect = int(sys.argv[2]) if len(sys.argv) > 2 else 20000000
    t0 = time.time()
    q_prev, t_prev = mysql_questions(), time.time()
    print("ts\tkafka_offset\tsrc_rows\tfetch_lag_ms\tin_qps\tmysql_qps\telapsed_s")
    while True:
        jid = job()
        lag = inq = rows = "-"
        if jid:
            lag, inq, rows = metrics(jid)
        off = kafka_offset(TOPIC)
        q_now, t_now = mysql_questions(), time.time()
        mqps = (q_now - q_prev) / max(t_now - t_prev, 0.001)
        q_prev, t_prev = q_now, t_now
        el = time.time() - t0
        print("%s\t%d\t%s\t%s\t%s\t%.1f\t%.0f" % (
            time.strftime("%H:%M:%S"), off, rows, lag, inq, mqps, el))
        sys.stdout.flush()
        if off >= total_expect:
            print("# DONE offset=%d elapsed=%.0fs" % (off, el))
            break
        if el > 1800:
            print("# TIMEOUT")
            break
        time.sleep(gap)


if __name__ == "__main__":
    main()
