-- 第 19 章 POC：Flink 2.2.2 → StarRocks 4.2.0 主键表（PRIMARY KEY）upsert
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'poc-25-flink-sr42';
SET 'execution.checkpointing.interval' = '2s';
ADD JAR '/opt/flink/usrlib/lib/flink-sql-connector-kafka-5.1.0-2.2.jar';
ADD JAR '/opt/flink/usrlib/lib/flink-connector-starrocks-1.2.18_flink-2.2-SNAPSHOT.jar';

CREATE TABLE src_trade (
  trade_id BIGINT, acct_id BIGINT, amount DECIMAL(18,2), ts BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'fp-sr42-in',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'poc-25',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE snk_sr (
  trade_id BIGINT, acct_id BIGINT, amount DECIMAL(18,2),
  PRIMARY KEY (trade_id) NOT ENFORCED
) WITH (
  'connector' = 'starrocks',
  'jdbc-url' = 'jdbc:mysql://172.17.0.1:9030',
  'load-url' = '172.17.0.1:8030',
  'username' = 'root',
  'password' = '',
  'database-name' = 'rt_poc',
  'table-name' = 't2',
  'sink.semantic' = 'at-least-once',
  'sink.version' = 'AUTO',
  'sink.buffer-flush.interval-ms' = '1000',
  'sink.properties.format' = 'json',
  'sink.properties.strip_outer_array' = 'true'
);

INSERT INTO snk_sr SELECT trade_id, acct_id, amount FROM src_trade;
