-- 第 11 章 POC：事件时间停住时窗口会不会自己关闭（午休/夜间休市）
-- 输入 fp-idle：先灌 5 个窗口的数据，静置 20 秒（无新记录），再灌一条事件时间 +1 小时的记录
-- 提交：docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/poc-11-idle.sql
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'poc-11-idle';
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
  'topic' = 'fp-idle',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'fp-idle',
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
  'topic' = 'fp-out-idle',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

INSERT INTO snk_wm
SELECT CAST(window_end AS STRING) AS w_end, COUNT(*) AS cnt, SUM(v) AS s
FROM TABLE(TUMBLE(TABLE src_wm, DESCRIPTOR(ts_ltz), INTERVAL '5' SECOND))
GROUP BY window_start, window_end;
