-- 第 14 章 POC：CI 里用 EXPLAIN 校验 SQL（不真正提交作业）
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'table.dml-sync' = 'false';

ADD JAR '/opt/flink/usrlib/lib/flink-sql-connector-kafka-3.2.0-1.19.jar';

CREATE TABLE src_chk (
  k BIGINT, seg STRING, ts BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'fp-udf-in',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'poc-14-explain',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE snk_chk (
  k BIGINT, seg STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'fp-udf-out',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'json'
);

EXPLAIN INSERT INTO snk_chk SELECT k, seg FROM src_chk WHERE k >= 0;
