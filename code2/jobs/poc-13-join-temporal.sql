-- 第 13 章 POC：temporal join（按事件时间取维表版本）
-- 维表 dim_cust 是 upsert-kafka 版本表（k 为主键，带 ts_ltz 水位线）；
-- 成交流 deal 按 ts_ltz join 维表当时（FOR SYSTEM_TIME AS OF）的版本
-- 提交：docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/poc-13-join-temporal.sql
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'poc-13-join-temporal';
SET 'execution.checkpointing.interval' = '2s';
SET 'pipeline.auto-watermark-interval' = '100ms';

ADD JAR '/opt/flink/usrlib/lib/flink-sql-connector-kafka-3.2.0-1.19.jar';

CREATE TABLE deal (
  k      BIGINT,
  v      BIGINT,
  ts     BIGINT,
  ts_ltz AS TO_TIMESTAMP_LTZ(ts, 3),
  WATERMARK FOR ts_ltz AS ts_ltz - INTERVAL '2' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'fp-deal-t',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'fp-deal-t',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE dim_cust (
  k      BIGINT,
  seg    STRING,
  ts     BIGINT,
  ts_ltz AS TO_TIMESTAMP_LTZ(ts, 3),
  WATERMARK FOR ts_ltz AS ts_ltz - INTERVAL '2' SECOND,
  PRIMARY KEY (k) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'fp-dim-t',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

CREATE TABLE snk_t (
  k    BIGINT,
  v    BIGINT,
  seg  STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'fp-out-temp',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'json'
);

INSERT INTO snk_t
SELECT d.k, d.v, c.seg
FROM deal AS d
JOIN dim_cust FOR SYSTEM_TIME AS OF d.ts_ltz AS c
ON d.k = c.k;
