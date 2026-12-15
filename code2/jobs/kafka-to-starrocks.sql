-- 第 5 章标准写法：Kafka（debezium-json）→ StarRocks 主键表 upsert
-- 见 book2/part1/05-CDC工具实战.md §5.6.1
CREATE TABLE kafka_deal (
  deal_id     BIGINT,
  account_id  BIGINT,
  symbol      STRING,
  price       DECIMAL(12,3),
  qty         INT,
  amount      DECIMAL(18,2),
  trade_time  TIMESTAMP(3),
  status      INT,
  PRIMARY KEY (deal_id) NOT ENFORCED   -- 必须声明，否则接不了 I/U/D
) WITH (
  'connector' = 'kafka',
  'topic' = 'rt-trade-deal',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-sr-deal',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'debezium-json',
  'debezium-json.schema-include' = 'false'
);

CREATE TABLE sr_deal (
  deal_id     BIGINT,
  account_id  BIGINT,
  symbol      STRING,
  price       DECIMAL(12,3),
  qty         INT,
  amount      DECIMAL(18,2),
  trade_time  TIMESTAMP(3),
  status      INT,
  PRIMARY KEY (deal_id) NOT ENFORCED
) WITH (
  'connector' = 'starrocks',
  'jdbc-url' = 'jdbc:mysql://starrocks-fe:9030',
  'load-url' = 'starrocks-fe:8030',
  'database-name' = 'rt',
  'table-name' = 'ods_deal',
  'username' = 'root',
  'password' = '',
  'sink.buffer-flush.max-bytes' = '90000000',
  'sink.buffer-flush.interval-ms' = '3000',
  'sink.max-retries' = '3',
  'sink.properties.format' = 'json',
  'sink.properties.strip_outer_array' = 'true'
);

INSERT INTO sr_deal SELECT * FROM kafka_deal;
