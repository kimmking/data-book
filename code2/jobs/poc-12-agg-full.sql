-- 第 12 章 POC：全量聚合（COLLECT 把窗口内所有值存进状态）
-- 与 poc-12-agg-inc.sql 读同一个 topic fp-aggtest，输入完全一样
-- 147 验证：Flink 1.19 SQL 流模式支持 COLLECT（ARRAY_AGG 语法报错，不可用）
-- 提交：docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/poc-12-agg-full.sql
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'poc-12-agg-full';
SET 'execution.checkpointing.interval' = '2s';
SET 'pipeline.auto-watermark-interval' = '100ms';

ADD JAR '/opt/flink/usrlib/lib/flink-sql-connector-kafka-3.2.0-1.19.jar';

CREATE TABLE src_wm (
  k      BIGINT,
  v      BIGINT,
  ts     BIGINT,
  ts_ltz AS TO_TIMESTAMP_LTZ(ts, 3),
  WATERMARK FOR ts_ltz AS ts_ltz - INTERVAL '2' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'fp-aggtest',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'fp-aggtest-full',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE snk (
  w_end  STRING,
  k      BIGINT,
  vals   STRING,
  PRIMARY KEY (w_end, k) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'fp-aggtest-full',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

INSERT INTO snk
SELECT CAST(window_end AS STRING) AS w_end, k, CAST(COLLECT(v) AS STRING) AS vals
FROM TABLE(TUMBLE(TABLE src_wm, DESCRIPTOR(ts_ltz), INTERVAL '5' SECOND))
GROUP BY window_start, window_end, k;
