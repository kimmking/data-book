#!/usr/bin/env python3
"""第 8 章：同一条成交事件在几种消息契约下的字节数（147 实测）。

不依赖任何第三方库：Avro / Protobuf 的二进制编码手写实现（zigzag varint /
length-delimited / fixed64），口径与官方实现一致。Confluent Schema Registry
的线格式是 `magic(1B) + schema_id(4B)`，另加 5 字节。

用法：python3 code2/poc/09-kafka-encodings.py
样本取自 147 POC 的 topic rt-deal-snap4 第一条消息（debezium-json，314 B）。
"""
import json
import struct

# 真实样本（rt-deal-snap4 第一条，Flink CDC debezium-json 输出）
EVENT = {
    "before": None,
    "after": {
        "deal_id": 900000057637,
        "order_id": 800000057637,
        "account_id": 10000637,
        "symbol": "601318",
        "market": "SH",
        "side": "B",
        "price": 12.88,
        "qty": 2500,
        "amount": 32200.0,
        "fee": 9.66,
        "trade_time": "2026-12-15 09:34:48.036",
        "settle_date": "2026-12-15",
        "status": 0,
        "proc_time": "2026-12-14 18:11:19.458",
    },
    "op": "c",
}

# (字段, 类型) —— 顺序即 Avro/Proto 的字段号
FIELDS = [
    ("deal_id", "long"),
    ("order_id", "long"),
    ("account_id", "long"),
    ("symbol", "string"),
    ("market", "string"),
    ("side", "string"),
    ("price", "double"),
    ("qty", "int"),
    ("amount", "double"),
    ("fee", "double"),
    ("trade_time", "string"),
    ("settle_date", "string"),
    ("status", "int"),
    ("proc_time", "string"),
]


def varint(n):
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def zigzag(n):
    return (n << 1) ^ (n >> 63)


def avro_long(n):
    return varint(zigzag(n))


def avro_binary(rec):
    out = b""
    for name, typ in FIELDS:
        v = rec[name]
        if typ in ("int", "long"):
            out += avro_long(int(v))
        elif typ == "double":
            out += struct.pack("<d", float(v))
        else:
            b = str(v).encode("utf-8")
            out += varint(len(b)) + b
    return out


def pb_key(field_no, wire_type):
    return varint((field_no << 3) | wire_type)


def pb_binary(rec):
    out = b""
    for i, (name, typ) in enumerate(FIELDS, start=1):
        v = rec[name]
        if typ in ("int", "long"):
            out += pb_key(i, 0) + varint(int(v))               # varint（非负）
        elif typ == "double":
            out += pb_key(i, 1) + struct.pack("<d", float(v))  # fixed64
        else:
            b = str(v).encode("utf-8")
            out += pb_key(i, 2) + varint(len(b)) + b           # length-delimited
    return out


def main():
    after = EVENT["after"]
    full_json = json.dumps(EVENT, separators=(",", ":"), ensure_ascii=False).encode()
    bare_json = json.dumps(after, separators=(",", ":"), ensure_ascii=False).encode()
    avro = avro_binary(after)
    proto = pb_binary(after)
    # 按日均 1.08 亿条（方案 §2.3 口径）把单条字节折算成日增
    DAY = 108_000_000

    rows = [
        ("debezium-json（before/after/op）", len(full_json), "Flink SQL 默认输出，取自 rt-deal-snap4 实测"),
        ("裸业务 JSON（仅 after）", len(bare_json), "去掉 before/op 两个信封字段"),
        ("Avro（二进制，无 schema 头）", len(avro), "schema 存注册中心；+5 B 头 → %d" % (len(avro) + 5)),
        ("Protobuf（二进制，无 schema 头）", len(proto), "字段类型内联在 tag；+5 B 头 → %d" % (len(proto) + 5)),
    ]
    print("| 编码 | 字节/条 | 相对 debezium-json | 折算日增（1.08 亿条） | 说明 |")
    print("|---|---|---|---|---|")
    base = len(full_json)
    for name, size, note in rows:
        print("| %s | %d | %.2f× | %.1f GB | %s |" % (
            name, size, size / base, size * DAY / 1e9, note))
    print()
    print("实测：debezium-json = %d B（consumer 取回 315 B 含换行 → 314 B）。"
          % len(full_json))
    print("Avro = %d B，Protobuf = %d B，相对 JSON 分别 %.1f%% / %.1f%%。" % (
        len(avro), len(proto), 100.0 * len(avro) / base, 100.0 * len(proto) / base))
    print("debezium-json 里 before/op 两个信封字段占 %d B（%.0f%%）；before=null 时也占位。" % (
        len(full_json) - len(bare_json), 100.0 * (len(full_json) - len(bare_json)) / base))
    print("Avro 比裸 JSON 小 %d B（%.0f%%）；Protobuf 比 Avro 大 %d B，因为每个字段多 1 个 tag 字节。"
          % (len(bare_json) - len(avro), 100.0 * (len(bare_json) - len(avro)) / len(bare_json),
             len(proto) - len(avro)))


if __name__ == "__main__":
    main()
