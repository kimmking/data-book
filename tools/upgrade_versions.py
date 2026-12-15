#!/usr/bin/env python3
"""全书版本升级脚本：2.1/1.19/3.6/3.2.1 → 4.2.0/2.2.2/4.4.0/3.7.0。
长串优先替换，避免 1.19 切坏 1.19.1。只处理明确的版本 token。"""
import os
import sys

# (old, new) 按长度降序，脚本自动排序
MAP = [
    ("flink-sql-connector-kafka-3.2.0-1.19.jar", "flink-sql-connector-kafka-5.1.0-2.2.jar"),
    ("flink-sql-connector-mysql-cdc-3.2.1.jar", "flink-sql-connector-mysql-cdc-3.7.0-2.2.jar"),
    ("3.2.0-1.19", "5.1.0-2.2"),
    ("flink:1.19.1-scala_2.12", "flink:2.2.2-scala_2.12"),
    ("flink:1.19.1", "flink:2.2.2"),
    # Doris 4.2 无官方 docker tag 可用，不能机械替换镜像名：
    # 旧 apache/doris:2.1.6-*-x86_64 已由人工改为「start-doris.sh 脚本 / 二进制部署」说明。
    ("bitnami/kafka:3.6", "apache/kafka:4.4.0"),
    ("confluentinc/cp-schema-registry:7.6.0", "confluentinc/cp-schema-registry:8.1.0"),
    ("Schema Registry 7.6.0", "Schema Registry 8.1.0"),
    ("7.6.0", "8.1.0"),
    ("Flink CDC 3.2.1", "Flink CDC 3.7.0"),
    ("Flink CDC 3.x", "Flink CDC 3.7"),
    ("MySQL 8.0.36", "MySQL 8.4"),
    ("mysql:8.0.36", "mysql:8.4"),
    ("Doris 2.1", "Doris 4.2.0"),
    ("Doris 2.0", "Doris 4.2.0"),
    ("2.1.6", "4.2.0"),
    ("2.1.x", "4.2.x"),
    ("Flink 1.19.1", "Flink 2.2.2"),
    ("Flink 1.19", "Flink 2.2"),
    ("1.19.1", "2.2.2"),
    ("1.19", "2.2"),
    ("Kafka 3.6.2", "Kafka 4.4.0"),
    ("Kafka 3.6.1", "Kafka 4.4.0"),
    ("Kafka 3.6", "Kafka 4.4"),
    ("3.6.2", "4.4.0"),
    ("3.6.1", "4.4.0"),
    ("Paimon 0.8", "Paimon 2.0"),
    ("3.2.1", "3.7.0"),
]
MAP.sort(key=lambda x: -len(x[0]))

DIRS = ["book2", "design", "code2", "assets/svg2"]
EXTS = (".md", ".html", ".py", ".sql", ".svg", ".yml", ".yaml")
# 这些文件是历史实测台账/升级记录，含"未跑通"等状态描述，机械替换后需人工复核
SKIP = {"02-卷二实测台账.md"}


def main():
    changed = []
    for d in DIRS:
        for root, _, files in os.walk(d):
            for f in files:
                if not f.endswith(EXTS) or f in SKIP:
                    continue
                p = os.path.join(root, f)
                s = open(p, encoding="utf-8").read()
                orig = s
                for old, new in MAP:
                    s = s.replace(old, new)
                if s != orig:
                    open(p, "w", encoding="utf-8").write(s)
                    changed.append(p)
    for p in changed:
        print(p)
    print("changed:", len(changed))


if __name__ == "__main__":
    main()
