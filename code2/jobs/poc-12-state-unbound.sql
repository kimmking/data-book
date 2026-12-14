-- 第 12 章 POC：无界 keyed 聚合（无窗口，状态只增不减）
-- 输入 fp-state（200,000 条、key 全不同），分 10 批灌入；看 checkpoint state_size 轨迹
-- 提交：docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/poc-12-state-unbound.sql
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '2';
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'poc-12-state-unbound';
SET 'execution.checkpointing.interval' = '2s';

ADD JAR '/opt/flink/usrlib/lib/flink-sql-connector-kafka-3.2.0-1.19.jar';

CREATE TABLE src (
  k   BIGINT,
  v   BIGINT,
  ts  BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'fp-state',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'fp-state-unbound',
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
  'topic' = 'fp-out-state-unbound',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

INSERT INTO snk
SELECT k, COUNT(*) AS cnt, SUM(v) AS s
FROM src
GROUP BY k;
