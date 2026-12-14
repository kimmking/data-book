-- 第 11 章 POC：事件时间 + 水位线 + 5 秒滚动窗口，数迟到被丢的记录
-- 水位线延迟由 poc/17-flink-watermark.py 改写（INTERVAL '5' SECOND）
-- 提交：docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/poc-11-window.sql
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'poc-11-window';
SET 'execution.checkpointing.interval' = '10s';
-- 水位线默认 200 ms 发射一次；测试里批间停 350 ms，100 ms 更稳
SET 'pipeline.auto-watermark-interval' = '100ms';

ADD JAR '/opt/flink/usrlib/lib/flink-sql-connector-kafka-3.2.0-1.19.jar';

CREATE TABLE src_wm (
  k      BIGINT,
  v      BIGINT,
  ts     BIGINT,
  ts_ltz AS TO_TIMESTAMP_LTZ(ts, 3),
  WATERMARK FOR ts_ltz AS ts_ltz - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'fp-wm',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'fp-wm',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE snk_wm (
  w_end  STRING,
  cnt    BIGINT,
  s      BIGINT,
  PRIMARY KEY (w_end) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'fp-out-wm',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

INSERT INTO snk_wm
SELECT CAST(window_end AS STRING) AS w_end, COUNT(*) AS cnt, SUM(v) AS s
FROM TABLE(TUMBLE(TABLE src_wm, DESCRIPTOR(ts_ltz), INTERVAL '5' SECOND))
GROUP BY window_start, window_end;
