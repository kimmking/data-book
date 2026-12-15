# code2：卷二可运行环境

卷二要求"每段 DDL / Flink SQL / pipeline 都能在这里跑通"，跑不通的正文里会标「示意」。本目录就是那个验证环境。

## 目录

| 路径 | 内容 | 对应章节 |
|---|---|---|
| `docker-compose.yml` | MySQL 8.4 + Kafka 4.4（KRaft）+ Flink 2.2.2 + MinIO（StarRocks 4.2.0 单独二进制部署，不在 compose 内） | 第 2、5 章 |
| `sql/` | 源库建表与造数（`trade` / `margin` / `account`） | 第 3、6、16 章 |
| `cdc/` | Flink CDC 3.7 pipeline YAML（整库同步、46 张表过滤、路由到 Kafka） | 第 4、5 章 |
| `jobs/` | Flink SQL 作业（ODS→DWD→DWS→ADS 四层） | 第 14~17 章 |
| `rules/` | 质量规则 SQL（流上断言、双流比对、流批对账） | 第 22 章 |
| `loadgen/` | 压测脚本（可推到 1.5 万 evt/s） | 第 21 章 |
| `poc/` | 147 上跑过的验证脚本（binlog 镜像 / 快照 / Kafka 分区与副本 / 积压 / 扩分区 / 压缩） | 第 3~9 章 |

## 起环境

```sh
cd code2
docker compose up -d          # 首次拉镜像约 4 GB
docker compose ps             # 4 个容器 healthy（MySQL/Kafka/JM/TM，外加 MinIO 共 5 个服务）
```

| 服务 | 地址 | 账号 |
|---|---|---|
| MySQL | `127.0.0.1:3306` | root / root123 |
| Kafka | `127.0.0.1:9092` | 无认证 |
| Flink UI | http://127.0.0.1:8081 | — |
| StarRocks FE | http://127.0.0.1:8030 | root / 空密码 |
| StarRocks SQL | `mysql -h127.0.0.1 -P9030 -uroot` | — |
| MinIO | http://127.0.0.1:9001 | minioadmin / minioadmin |

StarRocks 4.2.0 不在 compose 里，按文末「说明」用二进制包单独部署；上表 FE 地址是部署完成后的访问方式。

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

单机跑全套约需 **12 GB 空闲内存**（Flink TM 4 GB + StarRocks BE 4 GB + 其余）。低于 8 GB 时把 `taskmanager.memory.process.size` 降到 2048m，并只起 1 个 BE。

## Kafka 消息层实测（第 7~9 章）

在 147 上跑过的脚本，按章节：

| 脚本 | 内容 | 关键数字 |
|---|---|---|
| `poc/08-kafka-partition.sh` | 分区数 1/4/8 与 acks 三档的吞吐/延迟；KRaft 元数据 | 1 分区 133 万条/秒；限速 14,200 时 p99 5 ms |
| `poc/09-kafka-encodings.py` | 同一事件的 JSON / Avro / Protobuf 字节数 | 314 / 281 / 114 / 128 B |
| `poc/10-kafka-schema-registry.py` | 7 种 schema 演进 × 3 种兼容级别 | 只有「加字段带默认值」三列全绿 |
| `poc/11-kafka-stability.sh` | 积压（lag）与分区倾斜 | 每区 lag 5 万/10 万；热点键 0/0/1000/0 |
| `poc/12-kafka-rehash.py` | 扩分区 4→8 的 key 重映射 | 197/400 = 49.2% 换分区 |
| `poc/13-kafka-compression.sh` | 主题磁盘占用与压缩比（多样化负载） | 346.1 B/条；zstd 64.6 B（5.36×） |
| `poc/14-kafka-replication.sh` | 双副本 acks / 停 broker2 / msr 开关 | acks=all 44.3 万条/秒；ISR<msr 抛 NotEnoughReplicas |
| `poc/15-lag-triage.py <group>` | 积压三段法的第一段（max/avg 分型） | max/avg 1.01 → 形态 A |

注意：`kafka-producer-perf-test.sh` 是**单 producer**，延迟是 produce ack 往返（含 linger），不是端到端；脚本里的单副本与双副本分开标注。`poc/14` 会临时起 `rt-kafka2`（与 `rt-kafka` 同 cluster id、node.id=2），不修改 compose。

## Schema Registry（第 8 章实测）

```sh
# 依赖：docker compose 的 code2_default 网络里已有 rt-kafka
docker run -d --name rt-schema-registry --network code2_default -p 8085:8085 \
  -e SCHEMA_REGISTRY_HOST_NAME=schema-registry \
  -e SCHEMA_REGISTRY_LISTENERS=http://0.0.0.0:8085 \
  -e SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS=rt-kafka:9092 \
  confluentinc/cp-schema-registry:8.1.0

curl -s http://localhost:8085/config     # {"compatibilityLevel":"BACKWARD"}
python3 poc/10-kafka-schema-registry.py  # 兼容性矩阵（147 实测）
```

镜像 `confluentinc/cp-schema-registry:8.1.0` 约 3.6 GB；Registry 的 schema 存在 Kafka 的 `_schemas` topic 里。`poc/10` 用 `POST /compatibility/...` 只校验不注册，跑完不留 subject。

## 说明

- 这套配置用于**验证语义**（CDC 能不能拿到完整镜像、upsert 会不会重复、窗口会不会跨午休），不用于压测性能。
- 真实压测数据（14,200 evt/s、P99 时延）来自 147 机器，正文标注了「147 实测」，与本目录的环境区分开。
- StarRocks 4.2.0 不在 compose 里，147 用二进制包（`releases.mirrorship.cn` 下载，约 2.47 GB）裸机部署已跑通：FE + BE 同机，端口与 Doris 完全一致（FE 8030/9030、BE 8040/9050）。前置条件：JDK 17+（FE 会提示 21+ 更好）、`vm.max_map_count≥2000000`、关 swap、`nofile≥655350`；FE/BE 的 `priority_networks` 设为容器可达段（147 用 `172.17.0.1/32`），单 BE 建表必须 `PROPERTIES("replication_num"="1")`。Flink 侧 connector 用 master 的 `flink-connector-starrocks-2.x` 模块自编译（`flink-connector-starrocks-1.2.18_flink-2.2-SNAPSHOT.jar`，2.x 尚未发 release），放进 Flink lib 后 `ADD JAR`。Flink→StarRocks 实测见 `poc/25-flink-sr42.py` 与实测台账；纯 CDC→StarRocks 链路仍标「配置建议，非实测」。
