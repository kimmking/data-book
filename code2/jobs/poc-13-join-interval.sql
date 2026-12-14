-- 第 13 章 POC：interval join（同 key + 时间窗 5 秒，状态随水位线推进被清理）
-- 输入 fp-ja / fp-jb 同一批数据；对比 regular join 的 state_size
-- 提交：docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/poc-13-join-interval.sql
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'poc-13-join-interval';
SET 'execution.checkpointing.interval' = '5s';

ADD JAR '/opt/flink/usrlib/lib/flink-sql-connector-kafka-3.2.0-1.19.jar';

CREATE TABLE src_a (
  k      BIGINT,
  v      BIGINT,
  ts     BIGINT,
  ts_ltz AS TO_TIMESTAMP_LTZ(ts, 3),
  WATERMARK FOR ts_ltz AS ts_ltz - INTERVAL '2' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'fp-ja',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'fp-ja-int',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE src_b (
  k      BIGINT,
  v      BIGINT,
  ts     BIGINT,
  ts_ltz AS TO_TIMESTAMP_LTZ(ts, 3),
  WATERMARK FOR ts_ltz AS ts_ltz - INTERVAL '2' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'fp-jb',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'fp-jb-int',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE snk (
  k     BIGINT,
  av    BIGINT,
  bv    BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'fp-out-join-int',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'json'
);

INSERT INTO snk
SELECT a.k, a.v, b.v
FROM src_a AS a
JOIN src_b AS b
  ON a.k = b.k
 AND b.ts_ltz BETWEEN a.ts_ltz - INTERVAL '5' SECOND AND a.ts_ltz + INTERVAL '5' SECOND;
