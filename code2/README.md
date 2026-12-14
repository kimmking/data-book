# code2：卷二可运行环境

卷二要求"每段 DDL / Flink SQL / pipeline 都能在这里跑通"，跑不通的正文里会标「示意」。本目录就是那个验证环境。

## 目录

| 路径 | 内容 | 对应章节 |
|---|---|---|
| `docker-compose.yml` | MySQL 8.0 + Kafka 3.6（KRaft）+ Flink 1.19 + Doris 2.1 + MinIO | 第 2、5 章 |
| `sql/` | 源库建表与造数（`trade` / `margin` / `account`） | 第 3、6、16 章 |
| `cdc/` | Flink CDC 3.x pipeline YAML（整库同步、46 张表过滤、路由到 Kafka） | 第 4、5 章 |
| `jobs/` | Flink SQL 作业（ODS→DWD→DWS→ADS 四层） | 第 14~17 章 |
| `rules/` | 质量规则 SQL（流上断言、双流比对、流批对账） | 第 22 章 |
| `loadgen/` | 压测脚本（可推到 1.5 万 evt/s） | 第 21 章 |

## 起环境

```sh
cd code2
docker compose up -d          # 首次拉镜像约 4 GB
docker compose ps             # 5 个容器 healthy 即可
```

| 服务 | 地址 | 账号 |
|---|---|---|
| MySQL | `127.0.0.1:3306` | root / root123 |
| Kafka | `127.0.0.1:9092` | 无认证 |
| Flink UI | http://127.0.0.1:8081 | — |
| Doris FE | http://127.0.0.1:8030 | root / 空密码 |
| Doris SQL | `mysql -h127.0.0.1 -P9030 -uroot` | — |
| MinIO | http://127.0.0.1:9001 | minioadmin / minioadmin |

## 三个必须先确认的前提

```sql
-- 1. binlog 格式必须是 ROW，且行镜像必须 FULL（缺 before 镜像，去重与状态机都做不了）
SHOW VARIABLES LIKE 'binlog_format';      -- ROW
SHOW VARIABLES LIKE 'binlog_row_image';   -- FULL

-- 2. GTID 必须开（位点失效时靠它恢复）
SHOW VARIABLES LIKE 'gtid_mode';          -- ON

-- 3. server_id 不能和其他从库重复，否则从库互踢
SHOW VARIABLES LIKE 'server_id';
```

## 内存要求

单机跑全套约需 **12 GB 空闲内存**（Flink TM 4 GB + Doris BE 4 GB + 其余）。低于 8 GB 时把 `taskmanager.memory.process.size` 降到 2048m，并只起 1 个 BE。

## 说明

- 这套配置用于**验证语义**（CDC 能不能拿到完整镜像、upsert 会不会重复、窗口会不会跨午休），不用于压测性能。
- 真实压测数据（14,200 evt/s、P99 时延）来自 147 机器，正文标注了「147 实测」，与本目录的环境区分开。
