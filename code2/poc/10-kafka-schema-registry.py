#!/usr/bin/env python3
"""第 8 章：Schema Registry 兼容性矩阵（147 实测）。

对 7 种 schema 演动手法，分别在 BACKWARD / FORWARD / FULL 三种兼容级别下
调用 Schema Registry 的兼容性检查 API，记录 is_compatible。

前置：147 上 Schema Registry 已在 8085 端口（见 code2/README.md「Schema Registry」一节）。
用法：python3 code2/poc/10-kafka-schema-registry.py
"""
import json
import urllib.error
import urllib.request

BASE = "http://localhost:8085"
V1 = {
    "type": "record", "name": "Deal", "namespace": "trade",
    "fields": [
        {"name": "deal_id", "type": "long"},
        {"name": "account_id", "type": "long"},
        {"name": "symbol", "type": "string"},
        {"name": "price", "type": "double"},
        {"name": "qty", "type": "int"},
        {"name": "amount", "type": "double"},
        {"name": "fee", "type": "double"},
        {"name": "trade_time", "type": "string"},
        {"name": "settle_date", "type": "string"},
        {"name": "status", "type": "int"},
    ],
}


def fields(*changes):
    """在 V1 字段基础上做改动：('add', f)/('drop', name)/('replace', name, f)"""
    out = [dict(f) for f in V1["fields"]]
    for c in changes:
        if c[0] == "add":
            out.append(c[1])
        elif c[0] == "drop":
            out = [f for f in out if f["name"] != c[1]]
        elif c[0] == "replace":
            out = [c[2] if f["name"] == c[1] else f for f in out]
    return dict(V1, fields=out)


CASES = [
    ("加字段 + 默认值",          fields(("add", {"name": "currency", "type": "string", "default": "CNY"}))),
    ("加字段 无默认值",          fields(("add", {"name": "currency", "type": "string"}))),
    ("删字段",                   fields(("drop", "status"))),
    ("int 改 long（放宽）",      fields(("replace", "qty", {"name": "qty", "type": "long"}))),
    ("string 改 long（换类型）", fields(("replace", "symbol", {"name": "symbol", "type": "long"}))),
    ("字段改名 无 alias",        fields(("replace", "fee", {"name": "commission", "type": "double"}))),
    ("字段改名 + alias",         fields(("replace", "fee", {"name": "commission", "type": "double", "aliases": ["fee"]}))),
]
LEVELS = ["BACKWARD", "FORWARD", "FULL"]


def req(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(BASE + path, data=data, method=method,
                               headers={"Content-Type": "application/vnd.schemaregistry.v1+json"})
    try:
        with urllib.request.urlopen(r, timeout=10) as resp:
            raw = resp.read().decode()
            return resp.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def main():
    st, _ = req("GET", "/subjects")
    print("已注册 subjects：%s（初始为空）" % _ if st == 200 else "registry 不可用")
    print()
    print("| 演动手法 | BACKWARD | FORWARD | FULL |")
    print("|---|---|---|---|")
    cache = {}
    for idx, (case_name, schema) in enumerate(CASES, start=1):
        row = []
        for lvl in LEVELS:
            subject = "mat-%02d-%s" % (idx, lvl.lower())
            # 每个单元格独立 subject：先注册 v1，再设级别、再检查新 schema
            req("DELETE", "/subjects/" + subject)
            req("POST", "/subjects/" + subject + "/versions",
                {"schema": json.dumps(V1)})
            req("PUT", "/config/" + subject, {"compatibility": lvl})
            code, body = req("POST", "/compatibility/subjects/%s/versions/latest" % subject,
                             {"schema": json.dumps(schema)})
            ok = bool(isinstance(body, dict) and body.get("is_compatible"))
            row.append("✅" if ok else "✗")
            cache[(case_name, lvl)] = (ok, code)
            req("DELETE", "/subjects/" + subject)
        print("| %s | %s |" % (case_name, " | ".join(row)))
    print()
    print("说明：BACKWARD=新 schema 能读旧数据（消费者先升级）；FORWARD=旧 schema 能读新数据（生产者先升级）；"
          "FULL=双向。检查走 POST /compatibility/subjects/<subject>/versions/latest，不写注册表。")
    print("实际返回码非 200 的组合：%s" % (
        [k for k, v in cache.items() if v[1] not in (200,)] or "无（其余均为 200，is_compatible 判定）"))


if __name__ == "__main__":
    main()
