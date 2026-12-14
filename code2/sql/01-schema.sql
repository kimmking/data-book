-- 卷二 POC：交易库最小表集
-- 与卷一第 9 章的 MySQL 源库对齐：trade 库只放"会变更"的交易数据，
-- 清算、报送等 T+1 终值数据不进 CDC（见第 6 章 6.13）。
--
-- 字符集统一 utf8mb4：券商老库里 latin1 / gbk 混用是 CDC 乱码的头号原因，
-- 第 6 章 6.8 用 pit_charset 表单独复现。
SET NAMES utf8mb4;

CREATE DATABASE IF NOT EXISTS trade
  DEFAULT CHARACTER SET utf8mb4
  DEFAULT COLLATE utf8mb4_0900_ai_ci;

USE trade;

-- ---------- 正表：三张，对应第 5 章端到端案例 ----------

DROP TABLE IF EXISTS account;
CREATE TABLE account (
  account_id  BIGINT        NOT NULL                COMMENT '资金账号',
  branch_id   INT           NOT NULL                COMMENT '营业部编号',
  cust_name   VARCHAR(64)   NOT NULL                COMMENT '客户姓名',
  id_no       VARCHAR(32)   NOT NULL                COMMENT '证件号（脱敏后前6后4）',
  balance     DECIMAL(18,2) NOT NULL DEFAULT 0.00   COMMENT '可用资金',
  frozen      DECIMAL(18,2) NOT NULL DEFAULT 0.00   COMMENT '冻结资金',
  status      TINYINT       NOT NULL DEFAULT 1      COMMENT '1正常 2冻结 3销户',
  opened_at   DATETIME      NOT NULL                COMMENT '开户时间',
  updated_at  DATETIME(3)   NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
                            ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (account_id),
  KEY idx_branch (branch_id)
) ENGINE=InnoDB COMMENT='资金账户';

DROP TABLE IF EXISTS deal;
CREATE TABLE deal (
  deal_id     BIGINT        NOT NULL                COMMENT '成交编号',
  order_id    BIGINT        NOT NULL                COMMENT '委托编号',
  account_id  BIGINT        NOT NULL                COMMENT '资金账号',
  symbol      VARCHAR(16)   NOT NULL                COMMENT '证券代码',
  market      CHAR(2)       NOT NULL                COMMENT 'SH/SZ/BJ',
  side        CHAR(1)       NOT NULL                COMMENT 'B买 S卖',
  price       DECIMAL(12,3) NOT NULL                COMMENT '成交价',
  qty         INT           NOT NULL                COMMENT '成交数量（股）',
  amount      DECIMAL(18,2) NOT NULL                COMMENT '成交金额',
  fee         DECIMAL(12,2) NOT NULL DEFAULT 0.00   COMMENT '手续费合计',
  trade_time  DATETIME(3)   NOT NULL                COMMENT '成交时间（毫秒）',
  settle_date DATE          NOT NULL                COMMENT '清算日期 T+1',
  status      TINYINT       NOT NULL DEFAULT 0      COMMENT '0待清算 1已清算 2已撤销',
  created_at  DATETIME(3)   NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at  DATETIME(3)   NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
                            ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (deal_id),
  KEY idx_acc_time (account_id, trade_time),
  KEY idx_settle (settle_date)
) ENGINE=InnoDB COMMENT='成交明细';

DROP TABLE IF EXISTS position;
CREATE TABLE position (
  account_id  BIGINT        NOT NULL                COMMENT '资金账号',
  symbol      VARCHAR(16)   NOT NULL                COMMENT '证券代码',
  qty         INT           NOT NULL DEFAULT 0      COMMENT '持仓数量',
  avail_qty   INT           NOT NULL DEFAULT 0      COMMENT '可卖数量',
  cost        DECIMAL(12,4) NOT NULL DEFAULT 0.0000 COMMENT '摊薄成本价',
  mkt_value   DECIMAL(18,2) NOT NULL DEFAULT 0.00   COMMENT '市值',
  updated_at  DATETIME(3)   NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
                            ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (account_id, symbol)
) ENGINE=InnoDB COMMENT='持仓（联合主键）';

-- ---------- 坑表：第 6 章逐条复现用，不进生产链路 ----------

-- 坑 2：无主键表。MySQL 允许，但 CDC 无法给出确定性 upsert key
DROP TABLE IF EXISTS pit_no_pk;
CREATE TABLE pit_no_pk (
  symbol      VARCHAR(16) NOT NULL,
  tick_time   DATETIME(3) NOT NULL,
  last_price  DECIMAL(10,3) NOT NULL,
  volume      BIGINT NOT NULL
) ENGINE=InnoDB COMMENT='无主键：行情流水';

-- 坑 3：大字段。binlog_row_image=FULL 下每次 update 都带上整列
DROP TABLE IF EXISTS pit_blob;
CREATE TABLE pit_blob (
  id          BIGINT NOT NULL AUTO_INCREMENT,
  account_id  BIGINT NOT NULL,
  biz_type    VARCHAR(16) NOT NULL,
  payload     LONGBLOB NOT NULL COMMENT '影像件/回单 PDF',
  note        TEXT NULL,
  updated_at  DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
              ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (id)
) ENGINE=InnoDB COMMENT='大字段：影像件';

-- 坑 4：分区表。分区的 DDL 与普通 DDL 在 binlog 里形态不同
DROP TABLE IF EXISTS pit_partition;
CREATE TABLE pit_partition (
  deal_id     BIGINT NOT NULL,
  account_id  BIGINT NOT NULL,
  trade_time  DATETIME(3) NOT NULL,
  amount      DECIMAL(18,2) NOT NULL,
  PRIMARY KEY (deal_id, trade_time)
) ENGINE=InnoDB COMMENT='分区表：按日分区'
PARTITION BY RANGE (TO_DAYS(trade_time)) (
  PARTITION p20261214 VALUES LESS THAN (TO_DAYS('2026-12-15')),
  PARTITION p20261215 VALUES LESS THAN (TO_DAYS('2026-12-16')),
  PARTITION p20261216 VALUES LESS THAN (TO_DAYS('2026-12-17')),
  PARTITION pmax      VALUES LESS THAN MAXVALUE
);

-- 坑 5：老库遗留的 latin1/gbk 表。字节进 Kafka 后按 utf8 解会花
DROP TABLE IF EXISTS pit_charset;
CREATE TABLE pit_charset (
  id       INT NOT NULL AUTO_INCREMENT,
  cust_name VARCHAR(64) CHARACTER SET gbk NOT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=gbk COMMENT='老库 gbk 表';

-- 坑 6：审计字段刷写。每次 update 都改 updated_at，
-- 下游若把 updated_at 当业务时间会算出"全表每分钟都在变"
DROP TABLE IF EXISTS pit_audit;
CREATE TABLE pit_audit (
  id          BIGINT NOT NULL,
  biz_date    DATE NOT NULL,
  amount      DECIMAL(18,2) NOT NULL,
  updated_at  DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
              ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (id)
) ENGINE=InnoDB COMMENT='审计字段刷写';

-- 坑 7：软删除 + 物理删除混用。这张表用 status 标记删除
DROP TABLE IF EXISTS pit_soft_delete;
CREATE TABLE pit_soft_delete (
  id         BIGINT NOT NULL,
  account_id BIGINT NOT NULL,
  status     TINYINT NOT NULL DEFAULT 1 COMMENT '1有效 0已删',
  PRIMARY KEY (id)
) ENGINE=InnoDB COMMENT='软删除';
