#!/usr/bin/env python3
"""卷二第 3 篇 Flink POC 公共函数（在 147 上运行）。

前置（默认 FLINK_VER=2.2）：
  - Flink 2.2.2（rt-jm22 / rt-tm22，4 slots），Flink REST 在 localhost:8083
  - Kafka 4.4 KRaft（rt-kafka44），容器内工具在 /opt/kafka/bin
  - 设 FLINK_VER=1.19 可切回旧环境（rt-jm/rt-tm + rt-kafka:3.6，
    REST 8081，工具在 /opt/bitnami/kafka/bin）
  - host 的 /opt/rt-poc/code2/jobs22 挂进容器 /opt/flink/usrlib
  - 批量灌数用容器内 kafka-console-producer（stdin 管道），
    kafka-python 3.0.13 在批量 flush 时会超时，只拿它读 offset / committed
"""
import json
import os
import re
import subprocess
import time
import urllib.request

# 端点默认指向 2.2 环境；设 FLINK_VER=1.19 可切回旧的 1.19.1 + Kafka 3.6 环境
FLINK_VER = os.environ.get("FLINK_VER", "2.2")
FLINK = os.environ.get("FLINK_REST", "http://localhost:8083" if FLINK_VER == "2.2" else "http://localhost:8081")
KC = os.environ.get("KAFKA_CONTAINER", "rt-kafka44" if FLINK_VER == "2.2" else "rt-kafka")
K = os.environ.get("KAFKA_BIN", "/opt/kafka/bin" if FLINK_VER == "2.2" else "/opt/bitnami/kafka/bin")
BS = os.environ.get("KAFKA_BS", "kafka44:9092" if FLINK_VER == "2.2" else "localhost:9092")   # 容器内工具用
BS_HOST = os.environ.get("KAFKA_BS_HOST", "localhost:9093" if FLINK_VER == "2.2" else "localhost:9092")  # 宿主机 kafka-python 用
JM = os.environ.get("FLINK_JM", "rt-jm22" if FLINK_VER == "2.2" else "rt-jm")
HOST_JOBS = os.environ.get("HOST_JOBS", "/opt/rt-poc/code2/jobs22" if FLINK_VER == "2.2" else "/opt/rt-poc/code2/jobs")
RUN_SQL = "_poc_run.sql"  # 旧名；submit_sql 实际用唯一临时名，避免并发脚本互删竞态


def http(path, method="GET", timeout=20):
    req = urllib.request.Request(FLINK + path, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        body = r.read().decode()
        return json.loads(body) if body else {}


def kafka(*args, stdin=None, timeout=180):
    cmd = ["docker", "exec", "-i", KC, K + "/" + args[0]] + list(args[1:])
    r = subprocess.run(cmd, input=stdin, capture_output=True, text=True, timeout=timeout)
    return r.stdout + r.stderr


def ensure_topic(topic, partitions):
    for _ in range(30):
        kafka("kafka-topics.sh", "--bootstrap-server", BS, "--delete", "--topic", topic)
        out = kafka("kafka-topics.sh", "--bootstrap-server", BS, "--describe", "--topic", topic)
        if "Topic: " not in out:
            break
        time.sleep(1)
    for _ in range(15):
        out = kafka("kafka-topics.sh", "--bootstrap-server", BS, "--create", "--topic", topic,
                    "--partitions", str(partitions), "--replication-factor", "1")
        if "Created topic" in out or "already exists" in out:
            return
        time.sleep(1)
    raise RuntimeError("create topic failed: " + out)


def produce_lines(topic, lines, timeout=900):
    """把 lines 逐行灌入 topic（容器内 console-producer，stdin 管道）。"""
    if not isinstance(lines, str):
        lines = "\n".join(lines) + "\n"
    out = kafka("kafka-console-producer.sh", "--bootstrap-server", BS, "--topic", topic,
                "--producer-property", "acks=1",
                "--producer-property", "linger.ms=5",
                "--producer-property", "batch.size=65536",
                stdin=lines, timeout=timeout)
    err = [l for l in out.splitlines() if "ERROR" in l or "Exception" in l]
    if err:
        raise RuntimeError("produce error: " + err[0][:200])
    return lines.count("\n")


def produce_kv(topic, pairs, timeout=900):
    """把 (key_json, value_json) 二元组按 key:value 灌入 topic。

    upsert-kafka source 要求 key.format 解析 Kafka 消息 key：
    只写 value（key=null）会让 Flink 把记录当 tombstone 丢掉，维表永远为空。
    """
    if isinstance(pairs, str):
        lines = pairs
        n = lines.count("\n")
    else:
        lines = "\n".join("%s|%s" % (k, v) for k, v in pairs) + "\n"
        n = len(pairs)
    out = kafka("kafka-console-producer.sh", "--bootstrap-server", BS, "--topic", topic,
                "--property", "parse.key=true", "--property", "key.separator=|",
                "--producer-property", "acks=1",
                "--producer-property", "linger.ms=5",
                "--producer-property", "batch.size=65536",
                stdin=lines, timeout=timeout)
    err = [l for l in out.splitlines() if "ERROR" in l or "Exception" in l]
    if err:
        raise RuntimeError("produce error: " + err[0][:200])
    return n


# ---- Kafka offset 观测：每次新建 kafka-python Consumer（约 0.1s），
#      避免 topic 删建后缓存的分区元数据陈旧（曾只统计到 1 个分区） ----

def _with_consumer(fn, group=None):
    from kafka import KafkaConsumer
    kw = dict(bootstrap_servers=BS_HOST, enable_auto_commit=False)
    if group:
        kw["group_id"] = group
    c = KafkaConsumer(**kw)
    try:
        return fn(c)
    finally:
        try:
            c.close()
        except Exception:
            pass


def end_offsets(topic):
    """用容器内工具读末尾 offset（权威，避免 kafka-python 在多 broker 下拿到陈旧元数据）。
    Kafka 4.x 用 kafka-get-offsets.sh；3.6 用 kafka-run-class GetOffsetShell。
    返回所有分区 end offset 之和。"""
    if FLINK_VER == "2.2":
        # Kafka 4.x：GetOffsetShell 类已移除，用 kafka-get-offsets.sh，输出 topic:part:offset
        out = kafka("kafka-get-offsets.sh", "--bootstrap-server", "localhost:9092",
                    "--topic", topic, timeout=60)
    else:
        out = kafka("kafka-run-class.sh", "kafka.tools.GetOffsetShell",
                    "--bootstrap-server", "localhost:9092", "--topic", topic,
                    "--time", "-1", timeout=60)
    total = 0
    for line in out.splitlines():
        parts = line.strip().split(":")
        if len(parts) >= 3 and parts[-1].strip().isdigit():
            total += int(parts[-1])
    return total


def group_lag(topic, group):
    """返回 (未提交 lag 总量, topic 总消息数)；全提交完 lag=0。"""
    from kafka import TopicPartition

    def fn(c):
        ps = c.partitions_for_topic(topic)
        if not ps:
            return 0, 0
        tps = [TopicPartition(topic, p) for p in sorted(ps)]
        ends = c.end_offsets(tps)
        # 这个版本的 committed() 只接受单个 TopicPartition
        comm = {tp: c.committed(tp) for tp in tps}
        lag = 0
        total = 0
        for tp in tps:
            e = ends.get(tp) or 0
            v = comm.get(tp) or 0
            lag += max(0, e - v)
            total += e
        return lag, total
    return _with_consumer(fn, group)


def read_json_topic(topic, timeout_ms=6000, max_messages=10000000):
    out = kafka("kafka-console-consumer.sh", "--bootstrap-server", BS, "--topic", topic,
                "--from-beginning", "--timeout-ms", str(timeout_ms),
                "--max-messages", str(max_messages), timeout=300)
    rows = []
    for line in out.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            rows.append(json.loads(line))
        except ValueError:
            pass
    return rows


# ---- Flink REST ----

def slots_free():
    o = http("/overview")
    return o.get("slots-available", 0)


def wait_slots(n, timeout=90):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if slots_free() >= n:
            return
        time.sleep(1)
    raise RuntimeError("no free slots: need %d, free %d" % (n, slots_free()))


def find_job(name, states=("RUNNING", "INITIALIZING", "CREATED", "RECONCILING", "RESTARTING")):
    for j in http("/jobs/overview")["jobs"]:
        if j["name"] == name and j["state"] in states:
            return j["jid"]
    return None


def submit_sql(sql_name, subs=None, timeout=120, group=None):
    """把 jobs/<sql_name> 按 subs 改写后写入挂载目录执行，返回 (jid, sql_text)。
    group: 若给出，把 SQL 里的 properties.group.id 改成它（每次运行用唯一 group，
    避免旧 committed offset 干扰 lag 判断）。"""
    path = os.path.join(HOST_JOBS, sql_name)
    txt = open(path, encoding="utf-8").read()
    # 2.2 环境：SQL 文件里若残留旧 connector 名/bootstrap，自动改写为新环境值。
    # 注意左侧必须保留旧名，机械版本替换曾把这里改成了 no-op，务必保持旧→新方向。
    if FLINK_VER == "2.2":
        txt = txt.replace("flink-sql-connector-kafka-3.2.0-1.19.jar", "flink-sql-connector-kafka-5.1.0-2.2.jar")
        txt = txt.replace("flink-sql-connector-mysql-cdc-3.2.1.jar", "flink-sql-connector-mysql-cdc-3.7.0-2.2.jar")
        txt = txt.replace("flink-connector-starrocks-1.2.17_flink-1.19.jar",
                          "flink-connector-starrocks-1.2.18_flink-2.2-SNAPSHOT.jar")
        txt = txt.replace("kafka:9092", "kafka44:9092")
    for pat, rep in (subs or {}).items():
        if re.search(pat, txt) is None:
            raise RuntimeError("sub not matched: %s" % pat)
        txt = re.sub(pat, rep, txt)
    # subs 替换可能重新引入旧 bootstrap（如 ${KAFKA_BOOTSTRAP} 替成 kafka:9092），
    # 2.2 环境必须再改写一次，否则作业会连到旧的 rt-kafka（3.6）集群——
    # 24 号 UDF 实测踩过：sink 写进旧集群，新集群 offset 恒 0。
    if FLINK_VER == "2.2":
        txt = txt.replace("kafka:9092", "kafka44:9092")
    if group:
        txt, n = re.subn(r"'properties\.group\.id'\s*=\s*'[^']+'",
                         "'properties.group.id' = '%s'" % group, txt)
        if n == 0:
            raise RuntimeError("group.id not found in " + sql_name)
    name = re.search(r"SET 'pipeline\.name' = '([^']+)'", txt).group(1)
    # 唯一临时文件名：两个脚本并发提交时不再共用 _poc_run.sql，
    # 一方 finally 删除会让另一方的 SQL Client 报 FileNotFound（18b 补跑实测踩过）。
    run_sql = "%s-%d.sql" % (RUN_SQL[:-4], os.getpid())
    run_path = os.path.join(HOST_JOBS, run_sql)
    with open(run_path, "w", encoding="utf-8") as f:
        f.write(txt)
    try:
        r = subprocess.run(["docker", "exec", "-i", JM, "./bin/sql-client.sh",
                            "-f", "/opt/flink/usrlib/" + run_sql],
                           capture_output=True, text=True, timeout=timeout)
    finally:
        try:
            os.remove(run_path)
        except OSError:
            pass
    jid = find_job(name)
    if not jid:
        tail = (r.stdout + r.stderr)[-1500:]
        raise RuntimeError("submit failed (%s):\n%s" % (name, tail))
    return jid, txt


def sql_group(sql_text):
    m = re.search(r"'properties\.group\.id'\s*=\s*'([^']+)'", sql_text)
    return m.group(1) if m else None


def cancel_job(jid, timeout=60):
    try:
        http("/jobs/" + jid + "?mode=cancel", method="PATCH")
    except Exception:
        pass
    t0 = time.time()
    while time.time() - t0 < timeout:
        j = http("/jobs/" + jid)
        if j.get("state") in ("CANCELED", "FINISHED", "FAILED"):
            return j.get("state")
        time.sleep(0.5)
    return "TIMEOUT"


def cancel_all_running():
    for j in http("/jobs/overview")["jobs"]:
        if j["state"] not in ("CANCELED", "FINISHED", "FAILED"):
            cancel_job(j["jid"])


def watch_sink(topic, timeout=400, quiet=3.0, period=0.15):
    """采样 sink topic 的末尾 offset 轨迹，直到 offset 3 秒不动（消费完）或超时。
    返回 [(t_sec, end_offset), ...]"""
    t0 = time.time()
    last = end_offsets(topic)
    last_change = time.time()
    samples = [(0.0, last)]
    while time.time() - t0 < timeout:
        time.sleep(period)
        cur = end_offsets(topic)
        if cur != last:
            last = cur
            last_change = time.time()
        samples.append((time.time() - t0, cur))
        if cur > 0 and time.time() - last_change >= quiet:
            break
    return samples


def steady_rate(samples):
    """稳态速率：最终 offset 的 10% → 70% 区间的斜率（条/秒），避开启动与尾部。"""
    if not samples:
        return 0.0, 0
    final = samples[-1][1]
    if final <= 0:
        return 0.0, 0
    p1 = p2 = None
    for t, o in samples:
        if p1 is None and o >= 0.10 * final:
            p1 = (t, o)
        if o >= 0.70 * final:
            p2 = (t, o)
            break
    if not p1 or not p2 or p2[0] <= p1[0]:
        # 采样点不足（消费太快）时，退化为净消费时间口径：final / 首个达到 final 的时刻
        t_final = next((t for t, o in samples if o >= final and t > 0), samples[-1][0])
        return (final / t_final) if t_final > 0 else 0.0, final
    return (p2[1] - p1[1]) / (p2[0] - p1[0]), final


def wait_group_done(topic, group, timeout=400, quiet=3.0):
    """轮询消费组 committed offset：连续 quiet 秒 lag=0 视为消费完，返回 (耗时s, 总消息数)。"""
    t0 = time.time()
    while time.time() - t0 < timeout:
        lag, total = group_lag(topic, group)
        if total > 0 and lag == 0:
            time.sleep(quiet)
            lag2, total2 = group_lag(topic, group)
            if lag2 == 0 and total2 == total:
                return time.time() - t0, total
        time.sleep(0.5)
    return time.time() - t0, -1


def wait_source_drained(topic, timeout=400, quiet=4.0):
    """等输入被消费完：改用 Flink 作业的 source 读入数逼近 topic end offset。

    为什么不用 wait_group_done：Flink 2.2 的 Kafka source 在流作业里默认
    `properties.commit.offsets.on.checkpoint` 只把 offset 写进 checkpoint，
    不像 1.19 那样频繁提交到消费组，`committed()` 长期返回 None →
    lag 永远算不出来，脚本白等到 timeout（17/18/20 都踩过）。
    返回 (耗时s, 读入记录数)。
    """
    t0 = time.time()
    target = end_offsets(topic)
    if target <= 0:
        return 0.0, 0
    while time.time() - t0 < timeout:
        n = read_records_total()
        if n >= target:
            time.sleep(quiet)
            n2 = read_records_total()
            if n2 == n:
                return time.time() - t0, n
        time.sleep(1.0)
    return time.time() - t0, read_records_total()


def read_records_total(jid=None):
    """当前运行中作业的 source 累计读入记录数（多作业求和）。"""
    try:
        if jid:
            jobs = [{"jid": jid}]
        else:
            jobs = [j for j in http("/jobs/overview")["jobs"]
                    if j["state"] in ("RUNNING", "RESTARTING")]
    except Exception:
        return 0
    total = 0
    for j in jobs:
        try:
            d = http("/jobs/%s" % j["jid"])
        except Exception:
            continue
        for v in d.get("vertices", []):
            if "Source" not in v["name"]:
                continue
            total += int(v["metrics"].get("read-records") or 0)
    return total


def job_state(jid):
    return http("/jobs/" + jid).get("state")


def job_ckp(jid):
    """checkpoint 汇总（state_size / duration 的 min/max/avg/count）。"""
    try:
        d = http("/jobs/" + jid + "/checkpoints")
    except Exception:
        return {}
    c = d.get("counts", {})
    s = d.get("summary", {})
    out = dict(total=c.get("total", 0), completed=c.get("completed", 0), failed=c.get("failed", 0))
    if s:
        out["state_max"] = s.get("state_size", {}).get("max")
        out["state_avg"] = s.get("state_size", {}).get("avg")
        out["state_min"] = s.get("state_size", {}).get("min")
        out["dur_avg"] = s.get("end_to_end_duration", {}).get("avg")
        out["dur_max"] = s.get("end_to_end_duration", {}).get("max")
    return out


def ckp_history(jid):
    """逐次 checkpoint：[(id, state_size, duration_ms, status), ...]（最近若干次）。"""
    try:
        d = http("/jobs/" + jid + "/checkpoints")
    except Exception:
        return []
    return [(c.get("id"), c.get("state_size"), c.get("end_to_end_duration"), c.get("status"))
            for c in d.get("history", [])]
