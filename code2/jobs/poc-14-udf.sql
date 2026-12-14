-- 第 14 章 POC：UDF + 参数化 + 视图分层
-- ${KAFKA_BOOTSTRAP} / ${TOPIC_IN} / ${TOPIC_OUT} 由部署脚本 envsubst 替换
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'poc-14-udf';
SET 'execution.checkpointing.interval' = '2s';

ADD JAR '/opt/flink/usrlib/lib/flink-sql-connector-kafka-3.2.0-1.19.jar';
ADD JAR '/opt/flink/usrlib/lib/kimmking-udf-1.0.jar';
CREATE FUNCTION fee_tier AS 'kimmking.FeeTierUDF';

CREATE TABLE src_seg (
  k BIGINT, seg STRING, ts BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = '${TOPIC_IN}',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'poc-14-udf',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

-- 视图层：把 UDF 封装成可复用逻辑
CREATE VIEW v_seg_tier AS
SELECT k, seg, fee_tier(seg) AS tier FROM src_seg;

CREATE TABLE snk_seg (
  k BIGINT, seg STRING, tier STRING
) WITH (
  'connector' = 'kafka',
  'topic' = '${TOPIC_OUT}',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'format' = 'json'
);

INSERT INTO snk_seg SELECT k, seg, tier FROM v_seg_tier;
