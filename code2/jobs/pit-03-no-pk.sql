-- 第 6 章坑 3 复现：无主键表的 CDC
-- pit_no_pk 没有主键，CDC 无法给出确定性 upsert key。
-- 预期：Flink CDC 报错，或者在"必须声明主键"这一步就失败。
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'pit-no-pk-with-chunk-key';

ADD JAR '/opt/flink/usrlib/lib/flink-sql-connector-mysql-cdc-3.7.0-2.2.jar';
ADD JAR '/opt/flink/usrlib/lib/flink-sql-connector-kafka-5.1.0-2.2.jar';
ADD JAR '/opt/flink/usrlib/lib/mysql-connector-j-8.4.0.jar';

-- 反例：按"无主键"定义，Flink 表级主键缺失
CREATE TABLE src_no_pk (
  symbol     STRING,
  tick_time  TIMESTAMP(3),
  last_price DECIMAL(10,3),
  volume     BIGINT
) WITH (
  'connector'   = 'mysql-cdc',
  'hostname'    = 'mysql',
  'port'        = '3306',
  'username'    = 'cdc_user',
  'password'    = 'cdc_pwd_2026',
  'database-name' = 'trade',
  'table-name'  = 'pit_no_pk',
  'server-id'   = '5501',
  'scan.incremental.snapshot.enabled' = 'true',
  -- 报错提示必须给 chunk key；但 pit_no_pk 没有唯一列，这里硬指一个不唯一的列
  'scan.incremental.snapshot.chunk.key-column' = 'symbol'
);

CREATE TABLE sink_no_pk (
  symbol     STRING,
  tick_time  TIMESTAMP(3),
  last_price DECIMAL(10,3),
  volume     BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'pit-no-pk',
  'properties.bootstrap.servers' = 'kafka:9092',
  -- 无主键表产出的是 changelog（I/U/D），JSON append 格式接不了，必须用 debezium-json
  'format' = 'debezium-json'
);

INSERT INTO sink_no_pk SELECT symbol, tick_time, last_price, volume FROM src_no_pk;
