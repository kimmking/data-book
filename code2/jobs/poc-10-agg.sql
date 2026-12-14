-- 第 10/12 章 POC：有状态聚合（按 k 累计 SUM/COUNT，无窗口 = 状态无界）
-- 与带窗口聚合（poc-12-window-agg.sql）对比 checkpoint 里的 state_size
-- 注意：GROUP BY 产生的是更新流（changelog），Kafka 只能用 upsert-kafka 接
-- 提交：docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/poc-10-agg.sql
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '2';
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'poc-10-agg';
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
  'properties.group.id' = 'fp-agg',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE snk (
  k    BIGINT,
  cnt  BIGINT,
  s    BIGINT,
  PRIMARY KEY (k) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'fp-out-agg',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

INSERT INTO snk
SELECT k, COUNT(*) AS cnt, SUM(v) AS s
FROM src
GROUP BY k;
