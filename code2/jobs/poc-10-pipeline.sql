-- 第 10 章 POC：Kafka(JSON) -> Flink -> Kafka(JSON) 直通（无状态）
-- 测并行度与吞吐；parallelism.default 由 poc/16-flink-parallel.py 改写
-- 提交：docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/poc-10-pipeline.sql
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '2';
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'poc-10-pipeline';
SET 'execution.checkpointing.interval' = '5s';

ADD JAR '/opt/flink/usrlib/lib/flink-sql-connector-kafka-3.2.0-1.19.jar';

CREATE TABLE src (
  k   BIGINT,
  v   BIGINT,
  ts  BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'fp-in',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'fp-pipe',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE snk (
  k   BIGINT,
  v   BIGINT,
  ts  BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'fp-out-pipe',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'json'
);

INSERT INTO snk SELECT k, v, ts FROM src;
