-- 第 12 章 POC：精确 COUNT(DISTINCT) vs APPROX_COUNT_DISTINCT 的状态量与误差
-- 两个作业共用同一输入 fp-uv；区别只在聚合函数。
-- 提交：docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/poc-12-distinct-exact.sql
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'poc-12-distinct-exact';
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
  'topic' = 'fp-uv',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'fp-uv-exact',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE snk (
  w_end  STRING,
  uv     BIGINT,
  PRIMARY KEY (w_end) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'fp-out-uv-exact',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

INSERT INTO snk
SELECT CAST(window_end AS STRING) AS w_end, COUNT(DISTINCT k) AS uv
FROM TABLE(TUMBLE(TABLE src_wm, DESCRIPTOR(ts_ltz), INTERVAL '5' SECOND))
GROUP BY window_start, window_end;
