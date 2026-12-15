-- 第 5 章端到端案例（上）：MySQL binlog -> Flink CDC -> Kafka
-- 提交：docker exec -i rt-jm ./bin/sql-client.sh -f /opt/flink/usrlib/cdc-deal-to-kafka.sql
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '2';
SET 'table.dml-sync' = 'false';
SET 'pipeline.name' = 'cdc-trade-deal-to-kafka';

ADD JAR '/opt/flink/usrlib/lib/flink-sql-connector-mysql-cdc-3.7.0-2.2.jar';
ADD JAR '/opt/flink/usrlib/lib/flink-sql-connector-kafka-5.1.0-2.2.jar';
-- CDC source 内部走 JDBC 连库，uber jar 里不含驱动，必须单独加载
ADD JAR '/opt/flink/usrlib/lib/mysql-connector-j-8.4.0.jar';

CREATE TABLE src_deal (
  deal_id     BIGINT,
  order_id    BIGINT,
  account_id  BIGINT,
  symbol      STRING,
  market      STRING,
  side        STRING,
  price       DECIMAL(12,3),
  qty         INT,
  amount      DECIMAL(18,2),
  fee         DECIMAL(12,2),
  trade_time  TIMESTAMP(3),
  settle_date DATE,
  status      INT,
  created_at  TIMESTAMP(3),
  updated_at  TIMESTAMP(3),
  PRIMARY KEY (deal_id) NOT ENFORCED
) WITH (
  'connector'   = 'mysql-cdc',
  'hostname'    = 'mysql',
  'port'        = '3306',
  'username'    = 'cdc_user',
  'password'    = 'cdc_pwd_2026',
  'database-name' = 'trade',
  'table-name'  = 'deal',
  -- 从库/POC 单实例都必须避开已有 server-id（本机主库是 100）
  'server-id'   = '5401-5404',
  'scan.incremental.snapshot.enabled' = 'true',
  'scan.incremental.snapshot.chunk.size' = '8096',
  'scan.snapshot.fetch.size' = '1024',
  'scan.startup.mode' = 'initial',
  'connect.timeout' = '30s',
  'connect.max-retries' = '3',
  'connection.pool.size' = '5',
  'heartbeat.interval' = '10s',
  'debezium.snapshot.locking.mode' = 'none'
);

CREATE TABLE sink_deal (
  deal_id     BIGINT,
  order_id    BIGINT,
  account_id  BIGINT,
  symbol      STRING,
  market      STRING,
  side        STRING,
  price       DECIMAL(12,3),
  qty         INT,
  amount      DECIMAL(18,2),
  fee         DECIMAL(12,2),
  trade_time  TIMESTAMP(3),
  settle_date DATE,
  status      INT,
  proc_time   TIMESTAMP(3)    -- 处理时间，用来算端到端延迟
  -- 注意：Kafka 表不能声明 PRIMARY KEY。JSON 是 append 流，
  -- 引擎无法保证"同一主键只有一条"，主键唯一性必须由下游 StarRocks upsert 兜住。
) WITH (
  'connector' = 'kafka',
  'topic' = 'rt-trade-deal',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.enable.idempotence' = 'true',
  'properties.acks' = 'all',
  -- debezium-json：保留 op(c/u/d) 与 before/after，Kafka 只做管道不做状态收敛，
  -- 下游（StarRocks / 另一套 Flink / 数据订阅方）各自决定怎么消费。跨系统通用格式。
  'format' = 'debezium-json',
  'debezium-json.schema-include' = 'false',
  'debezium-json.timestamp-format.standard' = 'SQL',
  -- 按主键哈希，保证同一 deal_id 落在同一分区（下游 StarRocks 按分区并行导入不乱序）
  'sink.partitioner' = 'fixed'
);

INSERT INTO sink_deal
SELECT deal_id, order_id, account_id, symbol, market, side, price, qty,
       amount, fee, trade_time, settle_date, status, PROCTIME()
FROM src_deal;
