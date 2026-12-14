-- 第 12 章 POC：增量聚合（COUNT/SUM）的状态 vs 全量聚合（COLLECT 存全部值）的状态
-- 与 poc-12-agg-full.sql 读同一个 topic fp-aggtest，输入完全一样
-- 提交：docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/poc-12-agg-inc.sql
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'poc-12-agg-inc';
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
  'properties.group.id' = 'fp-aggtest-inc',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE snk (
  w_end  STRING,
  k      BIGINT,
  cnt    BIGINT,
  s      BIGINT,
  PRIMARY KEY (w_end, k) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'fp-aggtest-inc',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

INSERT INTO snk
SELECT CAST(window_end AS STRING) AS w_end, k, COUNT(*) AS cnt, SUM(v) AS s
FROM TABLE(TUMBLE(TABLE src_wm, DESCRIPTOR(ts_ltz), INTERVAL '5' SECOND))
GROUP BY window_start, window_end, k;
