-- 第 12 章 POC：固定每窗 1,000 个 key，窗口数 10 / 40 / 160（总 key 数 1 万 / 4 万 / 16 万）
-- 目的：看窗口聚合的稳态状态是否随"窗口数（≈ 总 key 数）"线性增长；
--       对照 poc-12-state-unbound.sql 在同样输入下的状态
-- 提交：docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/poc-12-window-state.sql
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'poc-12-window-state';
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
  'topic' = 'fp-wtest',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'fp-wtest-window',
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
  'topic' = 'fp-wtest-out',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

INSERT INTO snk
SELECT CAST(window_end AS STRING) AS w_end, k, COUNT(*) AS cnt, SUM(v) AS s
FROM TABLE(TUMBLE(TABLE src_wm, DESCRIPTOR(ts_ltz), INTERVAL '5' SECOND))
GROUP BY window_start, window_end, k;
