-- 第 19 章 POC：Flink 1.19.1 → Doris 4.2.0 主键表（UNIQUE KEY）upsert
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'poc-25-flink-doris42';
SET 'execution.checkpointing.interval' = '2s';
ADD JAR '/opt/flink/usrlib/lib/flink-sql-connector-kafka-3.2.0-1.19.jar';
ADD JAR '/opt/flink/usrlib/lib/flink-doris-connector-1.19-26.4.1.jar';

CREATE TABLE src_trade (
  trade_id BIGINT, acct_id BIGINT, amount DECIMAL(18,2), ts BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'fp-doris42-in',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'poc-25',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE snk_doris (
  trade_id BIGINT, acct_id BIGINT, amount DECIMAL(18,2),
  PRIMARY KEY (trade_id) NOT ENFORCED
) WITH (
  'connector' = 'doris',
  'fenodes' = '172.17.0.1:8030',
  'username' = 'root',
  'password' = '',
  'table.identifier' = 'rt_poc.t2',
  'sink.enable-2pc' = 'false',
  'sink.buffer-flush.max-rows' = '10000',
  'sink.buffer-flush.interval' = '1s'
);

INSERT INTO snk_doris SELECT trade_id, acct_id, amount FROM src_trade;
