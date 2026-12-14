-- 第 13 章 POC：regular join（双流 append JOIN，状态无界增长）
-- 输入 fp-ja / fp-jb 各 5 万条、同 key 一一对应；无水位线、无时间约束
-- 提交：docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/poc-13-join-regular.sql
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'poc-13-join-regular';
SET 'execution.checkpointing.interval' = '5s';

ADD JAR '/opt/flink/usrlib/lib/flink-sql-connector-kafka-3.2.0-1.19.jar';

CREATE TABLE src_a (
  k   BIGINT,
  v   BIGINT,
  ts  BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'fp-ja',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'fp-ja-reg',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE src_b (
  k   BIGINT,
  v   BIGINT,
  ts  BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'fp-jb',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'fp-jb-reg',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE snk (
  k     BIGINT,
  av    BIGINT,
  bv    BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'fp-out-join',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'json'
);

INSERT INTO snk
SELECT a.k, a.v, b.v
FROM src_a AS a
JOIN src_b AS b ON a.k = b.k;
