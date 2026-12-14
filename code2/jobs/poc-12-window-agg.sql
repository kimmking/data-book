-- 第 12 章 POC：事件时间 5 秒滚动窗口 + 按 key 聚合（状态随窗口关闭被清理）
-- 提交：docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/poc-12-window-agg.sql
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '2';
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'poc-12-window-agg';
SET 'execution.checkpointing.interval' = '5s';

ADD JAR '/opt/flink/usrlib/lib/flink-sql-connector-kafka-3.2.0-1.19.jar';

CREATE TABLE src_wm (
  k      BIGINT,
  v      BIGINT,
  ts     BIGINT,
  ts_ltz AS TO_TIMESTAMP_LTZ(ts, 3),
  WATERMARK FOR ts_ltz AS ts_ltz - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'fp-in',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'fp-winagg',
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
  'topic' = 'fp-out-winagg',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

INSERT INTO snk
SELECT CAST(window_end AS STRING) AS w_end, k, COUNT(*) AS cnt, SUM(v) AS s
FROM TABLE(TUMBLE(TABLE src_wm, DESCRIPTOR(ts_ltz), INTERVAL '5' SECOND))
GROUP BY window_start, window_end, k;
