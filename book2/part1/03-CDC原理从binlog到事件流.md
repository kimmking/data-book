# 第 3 章　CDC 原理：从 binlog 到事件流

> 本章要解决的问题：**CDC 不是"装个连接器连上 binlog"，它是一套对 binlog 语义的精确复述；参数错一个，出来的数据就静默地少几列。**
> 读完本章，你应该能回答三个问题：为什么必须 `binlog_format=ROW` 且 `binlog_row_image=FULL`；一个 ROW 事件由哪五段组成、每段占多少字节；位点在什么情况下会失效、失效之后怎么救。

---

## 3.1 一条"少了一列"的持仓

2025 年 3 月，一家券商的两融预警系统误报了一批客户。规则很简单：维持担保比例低于 130% 就预警。误报的原因是**实时持仓表里 `avail_qty` 这一列全是 0**——不是全部，是"白天改过的那部分"全是 0。

追了两周，结论写在他们的复盘里，一共三行：

1. 从库的 `binlog_row_image` 是 `MINIMAL`。这是 2019 年为了省 binlog 空间调过的，之后就没人记得。
2. 白天 `avail_qty` 由可用数量刷新任务单独更新，这条 UPDATE 只改 `avail_qty` 一列。MINIMAL 镜像下，binlog 里 before 只带主键、after 只带**变了的列**。
3. 下游解析器把"没出现在事件里的列"当成了空值写入。于是每刷一次，`qty`、`cost`、`mkt_value` 就被"写成空"一次，只有被改的 `avail_qty` 是对的。

三行里没有一行是"Flink 用错了"。故障在**采集层的语义假设**上：解析器假设"事件里带全列"，而 binlog 的实际契约是"事件里带多少列，取决于源库参数"。

这一章讲的就是这个契约。它比任何连接器的配置项都重要，因为**连接器会报错，契约不会**。

---

## 3.2 binlog 是什么：三种格式与三层镜像

MySQL 的 binlog 是逻辑日志，记录"数据怎么变"。它有两个正交的旋钮：**格式**决定记"语句"还是记"行"，**行镜像**决定记行时带哪些列。CDC 的可行性完全由这两个旋钮决定。

### 3.7.0 格式：STATEMENT / ROW / MIXED

| 格式 | 记录内容 | 体积 | 能否重放出相同结果 | CDC 可用性 |
|---|---|---|---|---|
| STATEMENT | 原始 SQL 语句 | 最小 | **不能**（`NOW()`、`RAND()`、`UUID()`、`@@hostname`、`LIMIT` 无 `ORDER BY`） | 不可用 |
| ROW | 每行变更前后的列值 | 大 | 能 | **唯一可用** |
| MIXED | 默认 STATEMENT，不确定时切 ROW | 中 | 部分能 | 不可用（不可预测） |

STATEMENT 不可重放的根因很朴素：它记的是"做了什么"，不是"结果是什么"。同一条 `UPDATE ... SET t = NOW()`，在主库执行时是 10:00:00.123，在两小时后重放时是 12:00:00.456。对账、审计、补数这三个场景全都要的是结果，不是动作。

MIXED 更麻烦。它看起来"聪明"，实际上把不确定性留给了运维：你不知道哪条语句这一次被记成了 ROW、下一次成了 STATEMENT。**做 CDC 时，MIXED 等于 STATEMENT**，因为下游无法依赖事件的统一形态。

一条工程规则：**只要系统要接 CDC，源库必须是 ROW，且写进建库规范、写进变更评审。** 不要靠 DBA 的记忆。

### 3.2.2 行镜像：FULL / MINIMAL / NOBLOB

格式定了 ROW，还有第二个旋钮：一条 UPDATE 在 binlog 里带多少列。

| 取值 | before 镜像 | after 镜像 | 典型用途 |
|---|---|---|---|
| `FULL` | 全列 | 全列 | **CDC 唯一正确取值** |
| `MINIMAL` | 仅主键（及唯一键） | 仅被修改的列 | 省空间，非 CDC 场景 |
| `NOBLOB` | 全列，BLOB/TEXT 未变则不带 | 全列，BLOB/TEXT 未变则不带 | 大字段表省空间 |

在 147 上用一个 15 列的 `trade.deal` 表实测（脚本 `code2/poc/01-binlog-image.sh`），同一条单行 UPDATE 在三档镜像下的事务总字节：

| binlog_row_image | 事务总字节 | 其中 Update_rows 事件体 |
|---|---|---|
| FULL | 500 | 214 |
| MINIMAL | 348 | 62 |
| NOBLOB | 500 | 214（该表无 BLOB，与非 NOBLOB 等价） |

两条结论直接可用：

**第一，行镜像的放大倍数和表宽成正比，和事务总量不成正比。** 这条 UPDATE 只改 2 列，FULL 比 MINIMAL 多带 13 列，行体从 62 涨到 214 字节，是 **3.45 倍**；但整个事务只从 348 涨到 500，是 1.44 倍——因为事务里有 286 字节的固定开销（下一节拆给你看）。

**第二，大字段表上 FULL 的代价是指数级的，不是线性的。** 换一张带 1 MB `LONGBLOB` 影像件的表，只改 `note` 一个 10 KB 的 TEXT 字段：

| binlog_row_image | 事务总字节 | 相对 FULL |
|---|---|---|
| FULL | 2,118,016 | 1× |
| NOBLOB | 10,614 | **1/199.5** |
| MINIMAL | 10,570 | 1/200.4 |

改 1 个字符，FULL 镜像往 binlog 里写了 **2.02 MB**——因为 before 和 after 各复制了一遍 1 MB 的 BLOB。差了 200 倍。

这就是很多团队"CDC 一上线，从库磁盘一天就满"的原因：不是流量涨了，是原本没人看的大字段被每一条 UPDATE 反复搬运。

![图 3-1 binlog 三种格式与三层行镜像的取舍](fig:rt-binlog-modes)
### 3.2.3 为什么"必须 FULL"不能被 NOBLOB 替代

看到上面 200 倍的差距，第一反应一定是"那用 NOBLOB"。这个想法对一半。

NOBLOB 解决的是"**BLOB/TEXT 没变时不要带**"。它在两种情况下仍然是错的：

1. **BLOB 真的变了**。NOBLOB 会把变化的大字段完整带上，一次 1 MB。如果你的业务是"影像件每天重新上传"，那 NOBLOB 和 FULL 一样贵。
2. **下游需要"完整行"语义**。CDC 的消费方（StarRocks 的 Unique 表、Kafka 的下游订阅方）大多数按"整行 upsert"写。你给它的行缺了 `payload`，它要么写空、要么拒绝。**只有单列更新密集、且下游只做部分列更新的表，NOBLOB 才是安全的。**

工程上的分档做法（华信就是这么干的）：

| 表类型 | 行镜像 | 理由 |
|---|---|---|
| 交易主表（deal/order/account/position） | FULL | 下游按整行 upsert，缺列即错数 |
| 带影像件/回单的大字段表 | **不接 CDC**，走 T+1 归档 | 变更少、价值低、代价高 |
| 日志类宽表 | FULL + 限流 | 有完整的"事件"价值，但要控速 |

第二行是关键：**不是所有表都值得接实时。** 卷二第 2 章算过，1,842 张表里只接 46 张；剩下 1,796 张里，相当一部分就是这种"变更少、行很宽"的表，接进来的唯一结果是烧磁盘。

### 3.2.4 把 MINIMAL 改成 FULL：一次不需要重启的在线变更

发现从库是 MINIMAL 之后，第二个问题一定是"要不要重启 MySQL"。

答案是不要。`binlog_row_image` 是**全局动态变量**，可以在线改：

```sql
-- ① 先看现状（所有实例都要看，包括主库、从库、容灾库）
SHOW GLOBAL VARIABLES LIKE 'binlog_row_image';

-- ② 在线改，立即生效，不需要重启
SET GLOBAL binlog_row_image = 'FULL';

-- ③ 写进配置文件，防止重启后回退（这是最容易漏的一步）
--    my.cnf:
--    [mysqld]
--    binlog_row_image = FULL
```

但"改了"不等于"生效了"，还有三个必须注意的坑：

| 坑 | 说明 | 验证方式 |
|---|---|---|
| 只改了主库没改从库 | CDC 从从库读，从库的镜像参数才是生效值 | 每个实例逐个 `SHOW GLOBAL VARIABLES` |
| 改完没有落盘到 my.cnf | 下次重启静默回退，故障在几个月后重现 | `grep binlog_row_image /etc/my.cnf` 纳入巡检 |
| 会话级变量覆盖了全局 | 应用连接串或 init_sql 里设了 `SESSION binlog_row_image` | `SHOW SESSION VARIABLES` 抽样若干个业务连接 |

第三条最隐蔽。`binlog_row_image` 是少见的**同时有全局和会话作用域**的变量，一个 DBA 为了临时省空间，在自己的会话里 `SET SESSION binlog_row_image='MINIMAL'`，然后这条连接被连接池复用了一整天——这一整天的变更就都是缺列的。

所以核对的粒度不是"实例"，是"实例 + 会话"：

```sql
-- 找出所有活跃会话里的非 FULL 设置（8.0 可在 performance_schema 里看会话变量）
SELECT t.PROCESSLIST_ID, t.PROCESSLIST_USER, t.PROCESSLIST_DB,
       v.VARIABLE_VALUE
FROM performance_schema.variables_by_thread v
JOIN performance_schema.threads t USING (THREAD_ID)
WHERE v.VARIABLE_NAME = 'binlog_row_image'
  AND v.VARIABLE_VALUE <> 'FULL';
```

这条 SQL 的价值在于：它能抓出"全局是对的、会话是错的"这类问题。华信上线前的核对就是这么做的——44 个实例、2,100 多个活跃会话，抓到 3 个会话级覆盖，全部来自一个三年前的临时脚本。

---

## 3.3 一个 ROW 事件的解剖

知道"要 FULL"，还得知道 binlog 里到底长什么样。不然排查时只能靠猜。

### 3.3.1 一个事务的五段结构

还是那条单行 UPDATE，`binlog_row_image=FULL`，用 `SHOW BINLOG EVENTS` 逐段看（这是 147 上的真实输出，位置号是字节偏移）：

| 段 | 事件类型 | 起止位置 | 字节数 | 内容 |
|---|---|---|---|---|
| ① | `Gtid` | 197 → 276 | 79 | `SET @@SESSION.GTID_NEXT='4b863b0a-...:29'` |
| ② | `Query` | 276 → 368 | 92 | `BEGIN` |
| ③ | `Table_map` | 368 → 452 | 84 | `table_id: 92 (trade.deal)` + 列类型数组 |
| ④ | `Update_rows` | 452 → 666 | 214 | before 镜像 + after 镜像 + 列位图 |
| ⑤ | `Xid` | 666 → 697 | 31 | `COMMIT /* xid=36 */` |

合起来 500 字节，其中 **286 字节是固定开销，214 字节才是"数据"**。用一个字形容这个结构：**贵在信封，不在信纸**。

![图 3-2 一个 ROW 事务的五段结构与字节分布](fig:rt-binlog-event)
这个比例在批量事务里会翻转。10 万行 UPDATE 实测 17,682,552 字节，286 字节的固定开销摊到 10 万行上等于不存在，每行 176.8 字节——**接近"纯信纸"**。

所以"binlog 体积"这件事要分两个尺度看：单行高频变更（如账户余额）时信封贵，批量变更（如日终状态刷写）时信纸贵。前者的优化手段是"合并写"，后者是"分批"。

### 3.3.2 Table_map：为什么 CDC 必须先读它

`Update_rows` 事件里**没有表名**，只有一个 4 字节的 `table_id`。表名在 `Table_map` 事件里，而且这个映射是有生命周期的：

- MySQL 为每张表分配 `table_id`，缓存在线程的 table cache 里；
- **`FLUSH TABLES`、表被 DDL 重建、MySQL 重启，`table_id` 都会变**；
- 一个新的 binlog 文件开头，必然有一个完整长度的 `Table_map`（8 字节 id），之后的文件里只有 6 字节的短版本，靠"复用前一个文件里的映射"来省空间。

这带来一个对 CDC 至关重要的推论：**解析器必须自己维护 `table_id → 表结构` 的映射表，并且要能处理"同一个 id 在不同时间指向不同表"**。这不是实现细节，是 MySQL 的日志格式契约。你去看所有成熟的 CDC 工具（Debezium、Canal、Flink CDC），第一个核心数据结构都是这张映射表。

它也是"**CDC 工具重启后必须从位点重读 Table_map**"的原因。跳过 Table_map 直接读行事件，一定会读到错表的列。

### 3.3.3 before/after 与列位图：MINIMAL 缺的列去哪了

`Update_rows` 事件的真实结构是：

```
[table_id]
[列数 N]
[before 位图: N bit]  ← 哪些列在 before 镜像里
[before 列值: 变长]
[after 位图: N bit]   ← 哪些列在 after 镜像里
[after 列值: 变长]
```

MINIMAL 下，before 位图只有主键位是 1，after 位图只有"改了的列"是 1。**缺失的列不是 null，是"不在事件里"。** 这两者的区别就是 3.1 节那个故障：解析器把"不在事件里"当成了 null。

FULL 下两个位图全 1，214 字节；MINIMAL 下两个位图只亮两三个位，62 字节。152 字节的差就是"没带 13 列"。

一句话记住：**位图是 binlog 表达"哪些列存在"的唯一方式；任何 CDC 解析器都必须按位图逐列解码，不能按"列顺序读到底"。**

### 3.3.4 事务边界：为什么"提交了才看得见"

binlog 是按事务写的。事务未提交时，事件还在 binlog cache 里（`binlog_cache_size` 控制内存部分，超了落临时文件），**根本不在 binlog 文件里**。CDC 读的是已落盘的部分，所以：

**CDC 的最小可见单位是"一个完整事务"。** 不存在"读到半个事务"这回事，也不存在"事务里先到的行先处理"。

这就是下一条要讲的问题的根源，也是实时链路"延迟尖峰"最常见的成因：一个 30 秒的大事务，会让下游在这 30 秒里看不到任何数据，然后在第 31 秒一次性涌进来。

### 3.3.5 用 mysqlbinlog 亲手还原一条 UPDATE

理论说完了，做一次实操。这一步值得每个人亲手跑一遍，因为它把"事件结构"从概念变成字节。

```sh
# ① 找到当前位点，记下 start-position
docker exec -i rt-mysql mysql -uroot -proot123 -e "SHOW MASTER STATUS\G"

# ② 做一次单行更新
docker exec -i rt-mysql mysql -uroot -proot123 -e \
  "UPDATE trade.deal SET status=1 WHERE deal_id=900000000001"

# ③ 再次取位点，得到 stop-position，然后把区间解析出来
docker exec -i rt-mysql sh -c "mysqlbinlog -v --base64-output=DECODE-ROWS \
  --start-position=197 --stop-position=697 /var/lib/mysql/mysql-bin.000004"
```

`-v`（verbose）会把行事件解成伪 SQL，`--base64-output=DECODE-ROWS` 是关键——不加它，行事件会以 `BINLOG '...'` 的 base64 形式输出，人看不懂。

解析结果里有一段形如：

```
### UPDATE `trade`.`deal`
### WHERE
###   @1=900000000001           /* 主键 */
###   @2=800000000001
###   ...（FULL 镜像下，before 带全部 15 列）
### SET
###   @1=900000000001
###   @13=1                    /* status 被改成 1 */
###   @15='2026-12-15 09:30:00.123'
###   ...（after 也带全部 15 列）
```

`@N` 是列序号（从 1 开始，按建表顺序），这就是 3.3.3 说的"位图逐列解码"在工具层的呈现。把 `binlog_row_image` 改成 MINIMAL 再跑一遍，你会看到 `WHERE` 只剩主键、`SET` 只剩被改的列——**视觉上的差别，就是 3.1 节那个故障的全部原因。**

这一步还能验证一个常被忽略的事实：**binlog 里的列值不带列名**。解析器必须有表结构才能把 `@13` 翻译成 `status`。这就是为什么 CDC 工具在启动时要先 `SHOW CREATE TABLE`，也是为什么 DDL 之后必须重新拉表结构（3.6 节）。

---

## 3.4 位点：file+pos、GTID、心跳表

CDC 工具重启后要"从上次的地方继续"。用什么表示"上次的地方"，是一个比看起来重要得多的选择。

### 3.4.1 file+pos 的三个漂移

`mysql-bin.000037:194827361` 这种 `文件 + 偏移` 的位点是最朴素的做法，它有三个致命漂移：

| 漂移场景 | 后果 |
|---|---|
| 从库被提升为主库（主从切换） | 新主库的 `mysql-bin.000037` 和旧主库的完全不是同一份日志 |
| binlog 被 purge（`binlog_expire_logs_seconds` 到期或磁盘紧张） | 位点指向的文件不存在，`ERROR 1236` |
| 主库重建/扩容（重新初始化数据） | 文件名重新从 `000001` 开始，位点看起来"合法"其实无效 |

前两个会报错，第三个最阴——**它不报错，它从头开始重复消费**。

### 3.4.2 GTID：让位点变成集合

GTID（`server_uuid:transaction_id`）把"位置"变成了"集合"。位点不再是文件偏移，而是"已执行过的事务集合"：

- `gtid_executed`：本实例执行过的所有 GTID；
- `gtid_purged`：已经从 binlog 里清掉、无法再重放的 GTID；
- `gtid_subset(A, B)`：判断 A 是否被 B 覆盖。

CDC 侧只需要保存"消费到哪个 GTID 集合"，重启时把它发给 MySQL，MySQL 自动算出"从哪个文件哪个位置开始发"。主从切换、purge、重建，全都变成"集合运算"。

一个可复算的判据，用 CDC 的真实痛点表达：

```sql
-- CDC 请求的位点是否已被 purge（返回 1 表示已被清掉，无法从该点恢复）
SELECT GTID_SUBSET('4b863b0a-f7e0-11f1-a240-4a2efe96df0d:1-100', @@GLOBAL.gtid_purged);
```

返回 1，意味着你要的位点已经有事务被清掉了，CDC 从这一点起**必然丢数**；唯一的正确动作不是"跳过继续"，而是"停下来做全量 + 增量重建"。

GTID 落到连接器配置上，就是 `scan.startup.mode` 这一组选项。Flink CDC 支持六种，选错了会直接改变数据结果：

| startup.mode | 从哪儿开始 | 适用场景 | 风险 |
|---|---|---|---|
| `initial` | **先全量快照，再从快照位点接增量** | 首次初始化（默认） | 对源库有压力，要有低水位/限速 |
| `earliest` | 从 binlog 最早可用位置 | 补历史、找回丢失窗口 | binlog 保留期多长就重放多长，可能压垮下游 |
| `latest` | 只从当前位点起，不要历史 | 新加表、且历史已由 T+1 补过 | **全量历史不会被采**，容易和离线表对不上 |
| `specific-offset` | 指定 file + pos | 排障、精确回放 | file+pos 的三个漂移（§3.4.1）全暴露 |
| `timestamp` | 从某个时间点起 | "把今天 09:30 之后的重放一遍" | 依赖 binlog 中有该时间点，且时间戳精度只到秒 |
| `gtid-set` | 从某个 GTID 集合起 | **生产推荐**，容灾恢复 | 需要实例开启 GTID |

华信的四条使用规则（写进运行手册）：

1. 新建表用 `initial`，但要配 `scan.incremental.snapshot.chunk.size` 与限速；
2. **任何情况下不用 `latest` 做"追平"**——它看起来"立刻就能跑"，实际等于宣布"这段时间的数据我不要了"；
3. 容灾恢复只用 `gtid-set`，且恢复前必须先跑 §3.4.2 的 `GTID_SUBSET` 判据；
4. `timestamp` 只用于排障，不用于生产（时钟、时区、秒级精度三重不确定）。

### 3.4.3 券商特殊点：从库 `gtid_purged` 被清

这是华信踩过的一个坑，值得单列。

生产上 CDC 通常从**只读从库**读 binlog（保护主库）。从库的 binlog 由主库复制而来，正常情况下 `gtid_purged` 应该和主库对齐。但有两种操作会把它清空或错位：

1. **重建从库**：`RESET MASTER` 之后重新 `CHANGE MASTER`，如果 `gtid_purged` 没按主库当前值设置，从库的 GTID 集合会从"当前"开始，历史全部丢失。
2. **从库只保留很短的 binlog**（DBA 为了省空间把 `binlog_expire_logs_seconds` 调成 1 天），而 CDC 的容灾窗口是 7 天。

后果是：CDC 停机维护 3 天，回来发现位点已经被从库自己 purge 掉了。**这类故障不会在监控里报警，只会在第二天对账时表现为"少了 3 天的数据"。**

正确的做法（写进运维手册，不靠记性）：

| 项 | 要求 |
|---|---|
| 从库 binlog 保留 | ≥ CDC 最长停机窗口 × 2（华信取 7 天，从库与主库一致） |
| CDC 位点备份 | 每小时把 GTID 集合与采集到的最大时间戳写入外部存储 |
| 停机保护 | CDC 停止超过 2 小时，自动告警并冻结从库 purge |
| 恢复检查 | 启动前先跑 `GTID_SUBSET` 判据，返回 1 直接转全量重建流程，不允许"跳过" |

![图 3-3 GTID 集合与 purge 边界：位点为什么会失效](fig:rt-gtid-timeline)
### 3.4.4 心跳表：让位点在空闲时也前进

还有一个隐蔽问题：**没有写入的库，binlog 不前进**。

如果交易库在 15:00 收盘后到次日 09:15 之间只有零星写入，binlog 位点几乎不动，那么：

- CDC 的"延迟"指标（当前时间 − 最后事件时间）会显得极大，监控上像卡住了；
- 更糟的是，DBA 看到"这个库今天几乎没写，binlog 可以清"，一次 purge 就把位点扫掉了。

标准解法是**心跳表**：CDC 每隔 N 秒往一张专用表写一行（或更新一行），强制 binlog 前进。

```sql
CREATE TABLE IF NOT EXISTS trade.cdc_heartbeat (
  id          TINYINT     NOT NULL DEFAULT 1,
  ts          DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  src_host    VARCHAR(64) NOT NULL DEFAULT @@hostname,
  PRIMARY KEY (id)
) ENGINE=InnoDB COMMENT='CDC 心跳：保证空闲时段 binlog 仍前进';

-- 每 10 秒执行一次（由调度器或 CDC 守护进程发起）
INSERT INTO trade.cdc_heartbeat (id, ts) VALUES (1, NOW(3))
ON DUPLICATE KEY UPDATE ts = VALUES(ts);
```

这张表的代价是一天 8,640 条 binlog 事件、约 2 MB，收益是"位点永远不会因为没人写而被误判为可清理"。值得。

注意：心跳表本身也会被 CDC 采集到（如果没被过滤），所以要么把它放进 `table.exclude.list`，要么在下游明确丢弃。

### 3.4.5 `server_id`：多个作业共用一个从库时的身份冲突

CDC 读 binlog 的方式是**伪装成一个从库**（`COM_BINLOG_DUMP`）。伪装需要一个 `server_id`，而 MySQL 的规则是：**同一个主库上，`server_id` 不能重复**。

重复的后果不是报错，是**后连上的那个把先连上的踢掉**：

```
ERROR 1236 (HY000): A slave with the same server_uuid/server_id as this slave
has connected to the master
```

在 POC 里很容易验证：起两个 `mysql-cdc` 源用同一个 `server-id`，第二个起来几秒后，第一个的 job 就会 failover，然后反过来把第二个踢掉，两个作业来回抢，形成一个"看起来在跑、实际吞吐减半"的僵局。

工程上的做法是**给 `server_id` 划段**，像划 IP 地址一样：

| 用途 | server_id 段 | 说明 |
|---|---|---|
| MySQL 实例本身 | 1 ~ 999 | 与实例编号对齐 |
| 主从复制（真实从库） | 1000 ~ 1999 | DBA 管理 |
| Flink CDC 作业（生产） | 5400 ~ 5499 | 每个作业一段，并行度上限即段长 |
| Flink CDC 作业（POC/测试） | 5500 ~ 5599 | 与生产隔离 |
| 临时排查 / 数据订阅 | 9000 ~ 9999 | 用完即释放 |

Flink CDC 的 `server-id` 参数支持范围写法（`'5401-5404'`），含义是"并行度多少个，就从这个区间里顺序取多少个 id"。**段长必须 ≥ 并行度**，否则并行度一调高就会撞号。

这个细节在小规模 POC 里几乎不会暴露，在"一个从库上挂 40 多个同步作业"的生产环境里，是每周都会遇到一次的故障。

---

## 3.5 大事务：CDC 的心跳骤停

前四节讲的都是"事件长什么样"。这一节讲"事件什么时候到"——这是实时链路里最容易被低估的一环。

### 3.5.1 实测：一个批量更新在 binlog 里有多大

在 147 上对 15 列的 `trade.deal` 表做批量状态更新（脚本 `code2/poc/02-big-txn.sh`）：

| 场景 | 执行耗时 | binlog 增量 | 每行 | 事务数 |
|---|---|---|---|---|
| 10 万行 UPDATE | 365 ms | 17,682,552 B（17.68 MB） | 176.8 B | 1 |
| 20 万行 UPDATE | 待补 | 35,365,516 B（35.37 MB） | 176.8 B | 1 |
| 单事务 INSERT 2,000 万行 | **443 s 未提交**，之后被 kill 回滚 | — | — | 1 |
| 分批 INSERT 200 万行 × 10 批 | 待补 | 不进 binlog（`sql_log_bin=0`） | — | 10 |

第三行是这次 POC 里最难看的一个：单事务插 2,000 万行，跑了 **443 秒**，`information_schema.innodb_trx.trx_rows_modified` 显示已改 1,429 万行，还没到 2,000 万——最后只能 `KILL`，然后等它回滚。回滚又要重做一遍。

这个数字在 POC 里只是"白等 8 分钟"，在生产上意味着：

- 事务期间 undo 表空间持续膨胀，可能撑满磁盘；
- 主从延迟持续拉大，从库只能看到"一个还没提交的事务"；
- **CDC 在这 443 秒里一条都读不到**，第 444 秒一次性收到 2,000 万条事件。

最后一条就是"心跳骤停"：监控上表现为 `currentFetchEventTimeLag` 从 5 ms 跳到 400 多秒，然后瞬间归零，同时下游写入队列打满。

### 3.5.2 为什么事务不能拆

Flink CDC 的 `scan.incremental.snapshot.chunk.size` 能拆快照，但**拆不了增量事务**。原因在 3.3.4 说过：事务在 binlog 里是一个不可分割的单元，`BEGIN ... COMMIT` 之间的所有行事件必须整体可见。

所以"CDC 侧切分大事务"这条路在语义上就是错的——除非你愿意牺牲原子性（下游会看到"改了一半"的状态）。

唯一的正解在**源端**：把大批量写操作拆成多个小事务提交。

### 3.5.3 源端分批：三条硬线

| 约束 | 取值 | 依据 |
|---|---|---|
| 单事务行数 | ≤ 5,000 行 | 5,000 × 176.8 B ≈ 884 KB，下游可瞬时消化 |
| 单事务 binlog 字节 | ≤ 8 MB | 生产上按最宽表估算，留 2 倍余量 |
| 批量任务的批次间隔 | ≥ 200 ms | 给下游追赶窗口，避免连续事务把队列打满 |

对应的写法：

```sql
-- 反例：一条 UPDATE 扫 800 万行（生产 deal 表按天分区，这里是单日分区）
UPDATE trade.deal SET status = 1 WHERE settle_date = '2026-12-15' AND status = 0;

-- 正例：按主键范围分批，每批 5,000 行，批间 sleep
-- （应用层循环，这里是第 i 批的 SQL）
UPDATE trade.deal SET status = 1
WHERE deal_id BETWEEN ? AND ?      -- 主键区间，走 PK 范围扫描
  AND status = 0
LIMIT 5000;
```

`LIMIT` 在这里不是"限制影响行数"的保险，而是**批次边界的定义**。每一批都是一个独立事务，对应的 binlog 事务也是独立的，CDC 就能均匀地、每几百毫秒收到一批。

用 176.8 B/行做一次外推，说明为什么"分批"不是洁癖：

| 操作 | 单事务 binlog |
|---|---|
| 5,000 行 | 0.88 MB |
| 10 万行 | 17.68 MB |
| 生产 deal 表一次全表 UPDATE（8 亿行） | **141 GB** |

141 GB 的单事务在任何 MySQL 上都不可能完成——不是慢，是 undo、redo、binlog cache 三重都撑不住。所以"分批"在 8 亿行的表上不是优化项，是唯一可行的方式。

### 3.5.4 延迟要拆三段，不然你永远不知道卡在哪

"实时慢了"是最没用的故障描述。CDC 这条链上至少有四段可能慢，而每一段的观测手段完全不同。

| 段 | 从 → 到 | 观测手段 | POC 实测 |
|---|---|---|---|
| ① 源端落盘 | 事务提交 → binlog 文件可见 | `Binlog_bytes_written` 增速、磁盘 IO | 忽略（< 1 ms，本地盘） |
| ② CDC 读取解析 | binlog 可见 → Flink source 产出 | `currentFetchEventTimeLag` | **2 ~ 62 ms**（多数 2~4 ms） |
| ③ 算子处理 | source 产出 → 写出到 sink | `currentEmitEventTimeLag` | **16 ~ 64 ms** |
| ④ 下游写入 | sink 发出 → 目标表可查 | 目标表 `MAX(ts)` 与当前时间之差 | 依赖下游，见第 5 篇 |

POC 里的两个指标是从 Flink Web API 直接采的（脚本 `code2/poc/04-lag.py`）：

```
time	fetch_lag_ms	emit_lag_ms	in_qps	out_qps	total_in
01:08:33	6369	6845	0.9	210.1	68
01:08:36	4	16	2.0	28.5	186
01:08:39	4	16	2.0	28.5	186
01:08:48	2	40	2.0	29.5	210
01:09:00	62	64	2.0	29.5	234
```

读这张表要注意三件事：

**第一行 6,369 ms 不是故障。** 那是作业刚启动、还在追平初始快照期间产生的事件，属于"追赶态"。稳态从第二行开始，是 4 ms。

**`fetch_lag` 几乎等于"binlog 到 CDC 的延迟"。** 它是 Flink source 的标准指标，含义是"当前时间 − 当前处理到的事件的时间戳"。这一段的耗时由 binlog dump 的网络往返、事件解析、`max.batch.size` 攒批共同决定。

**`emit_lag − fetch_lag` 是算子与写出耗时。** 这里 16 − 4 = 12 ms，主要是 Kafka producer 的 `linger.ms`（默认 0，这里没调）与 JSON 序列化。它会在生产上大得多，因为要走 StarRocks Stream Load。

有了这三段，排查就有顺序了：先看 `fetch_lag` 是否大（源端/网络/大事务），再看两指标之差（算子/状态/序列化），最后才怀疑下游。**不看这三段就调参数，等于在黑屋子里找螺丝。**

一个反例特别能说明问题：某券商的实时大屏延迟 8 秒，运维第一反应是"Flink 不行了"，加了一倍 TaskManager。加完没变化。后来按三段一拆，`fetch_lag` 只有 5 ms，`emit_lag` 是 8.1 秒——问题在 StarRocks 的 Stream Load 队列，sink 反压把上游全堵住了。加 TaskManager 只会让更多任务堆在同一个反压上。

### 3.5.5 事务缓存：CDC 侧唯一能调的三个参数

增量阶段 CDC 没有"切分事务"的能力，但它有"攒批"的能力。三个参数决定了它在内存里怎么攒：

| 参数 | 默认 | 作用 | 调大的代价 |
|---|---|---|---|
| `debezium.max.queue.size` | 8192 | 事务队列长度（事件数） | 内存涨；队列满后 source 会阻塞，反压到 binlog 读取 |
| `debezium.max.batch.size` | 1024 | 单次从队列取的事件数 | 单批处理时间变长，checkpoint 对齐变难 |
| `debezium.poll.interval.ms` | 500 | 无数据时的轮询间隔 | 空闲时延迟变大（对心跳表敏感） |

一个必须点破的误解：**这三个参数都不改变"事务完整性"**。它们只影响"一批处理多少事件"，而一个事务无论多大，都必须在队列里攒齐才能发出。所以 3.5.1 里那个 17.68 MB 的单事务，CDC 侧的表现是"队列里堆 10 万个事件 → 一次推给下游 10 万条"，而不是"分成 20 批推"。

真正会因大事务出问题的是内存。粗算：单事件在 Debezium 队列里约占 1~2 KB（含对象开销），10 万个事件就是 100~200 MB；如果表更宽、事务更大，堆内存会在几秒内被打满，表现是 `OutOfMemoryError: Java heap space` 后反复重启，重启后从位点重读、再 OOM——一个自锁死循环。

所以大事务的处置顺序永远是：**先在源端分批（治本），再调 `max.queue.size`（缓解），最后才是加内存（掩盖）**。顺序反了，你会在"加内存 → 事务更大 → 再 OOM"里循环。

---

## 3.6 DDL：binlog 里的 QUERY 事件

数据变更走 `Update_rows`，**结构变更走 `Query` 事件**。这是一条容易忽略的分界线。

`ALTER TABLE trade.deal ADD COLUMN channel VARCHAR(8) DEFAULT 'APP'` 在 binlog 里长这样：

```
Gtid        SET @@SESSION.GTID_NEXT='...:102'
Query       ALTER TABLE trade.deal ADD COLUMN channel VARCHAR(8) DEFAULT 'APP'
```

没有 `Table_map`，没有行数据，就是一条**原样的 SQL 语句**。这带来三个后果：

1. **DDL 是不可重放的 SQL**，也是唯一"语句形式"留在 ROW 模式的 binlog 里的东西；
2. **DDL 会改变列数**，所有缓存的 `table_id → 列结构` 映射立即失效，CDC 必须重新读表结构；
3. **大表的 DDL 在大事务之外还有"长事务"问题**：`ALTER` 期间表被锁，binlog 里那条 Query 事件的产生时间与它"生效"的时间可能差几分钟。

CDC 侧的 schema 演进策略，华信定的是三条（第 5 章会给配置）：

| 变更 | 策略 | 理由 |
|---|---|---|
| 加列 | 自动跟随，下游宽容模式 | 最常见，且向后兼容 |
| 改类型（放大，如 `INT → BIGINT`） | 自动跟随 + 告警 | 兼容，但要有人知道 |
| 改类型（缩小）、删列、改主键 | **拒绝并停机**，走变更评审 | 破坏性，必须人工介入 |

"自动跟随"听起来省事，代价是下游要能接受"多了一个没见过的字段"。Kafka 侧的 Schema Registry、StarRocks 侧的 Schema Change，都是为这件事服务的。

---

## 3.7 Oracle 与 PostgreSQL：一页带过

同一套原理，换个数据库换一套名词。不做展开，只给对照表——因为迁移项目里最常被问的就是"CDC 能不能换库"。

| 维度 | MySQL | Oracle | PostgreSQL | 说明 |
|---|---|---|---|---|
| 日志 | binlog | redo log + archive log | WAL | 都是物理/逻辑混合 |
| CDC 读取方式 | 伪装成从库，dump binlog | LogMiner 解析 redo，或 OGG/XStream | 逻辑复制槽（logical replication slot） | Oracle 方案最重 |
| 位点 | GTID 集合 | SCN（System Change Number） | LSN + 复制槽 | 复制槽会阻塞 WAL 清理 |
| 行镜像参数 | `binlog_row_image` | 默认全列 | `REPLICA IDENTITY FULL`（否则只有主键） | **PG 的坑和 MySQL 的 MINIMAL 一模一样** |
| 全量快照 | 一致性快照 + 低水位 | SCN 一致性读 | 导出一致性快照 | 原理相同 |
| 大字段 | BLOB/TEXT 全带 | LOB 需要 `LOB_LOCATOR` 特殊处理 | TOAST 表可能独立记录 | Oracle 的 LOB 最麻烦 |
| 典型工具 | Flink CDC / Canal / Debezium | OGG / LogMiner / Debezium | Debezium / Flink CDC | — |

一个必须点出的对称性：**PostgreSQL 的 `REPLICA IDENTITY DEFAULT` 只带主键，就是 MySQL 的 `binlog_row_image=MINIMAL`**。跨库迁移时，这两个参数要一起改，不然故障会以"换了库之后数据又不全了"的形式重演一遍。

---

## 3.8 决策与权衡

| 决策点 | 方案 A | 方案 B | 推荐 | 理由 | 何时推翻 |
|---|---|---|---|---|---|
| 从哪儿读 binlog | 主库 | **只读从库** | B | 快照的 `SELECT` 与 binlog dump 都不碰主库；从库延迟 1~2 秒可接受 | 业务要求 < 1 秒且从库延迟不可控；或从库 binlog 保留不足 |
| 位点表示 | file+pos | **GTID 集合** | B | 主从切换/purge/重建都能正确判断 | 源库是 5.6 且未开 GTID（这时必须先开 GTID） |
| 行镜像 | MINIMAL（省空间） | **FULL** | B | 下游按整行 upsert；MINIMAL 会让"缺列"变成"写空" | 表里没有下游需要的全列，且改名确认为部分列更新 |
| 大字段表 | 接 CDC | **不接，走 T+1** | B | 单次 UPDATE 放大 200 倍，价值远低于代价 | 影像件状态变更是核心实时需求（此时用 NOBLOB + 单独 topic） |
| 批量写 | 一条大 UPDATE | **分批 5,000 行** | B | 单事务 141 GB 不可行；分批让延迟平滑 | 数据量 < 1 万行且一次性任务 |
| DDL 跟随 | 全自动 | **白名单自动 + 破坏性停机** | B | 加列自动、改主键必须人来判 | 团队有完善的 schema 契约测试，可放宽到全自动 |

---

## 3.9 五个原理层面的坑

第 6 章会讲十二个落地的坑，这里只列**根因在 binlog 语义**上的五个——它们的共同点是"不报错"。

| # | 坑 | 现象 | 根因 | 提前发现 |
|---|---|---|---|---|
| 1 | 从库 `binlog_row_image=MINIMAL` | 下游部分列周期性变 0/null | 位图缺列，解析器当 null | 上线前 `SHOW VARIABLES LIKE 'binlog_row_image'` 逐个实例核对；监控"每次更新后非变更列是否变化" |
| 2 | `binlog_format=MIXED` | 偶发"无法解析的事件" | 某条语句被记成 STATEMENT | 建库规范写死 ROW；巡检脚本扫全部实例 |
| 3 | 从库 `gtid_purged` 被清 | 重启后 `ERROR 1236` 或静默重复 | 从库重建时 GTID 集合错位 | 启动前跑 `GTID_SUBSET` 判据；位点每小时外部备份 |
| 4 | 空闲库位点被 purge | 长假期后回来位点失效 | 没有心跳表，binlog 不前进 | 心跳表 + "最大空闲时长"告警 |
| 5 | 大事务 | 延迟曲线尖刺、下游队列打满 | 事务不可拆，提交才可见 | 监控 `binlog` 单事务字节（解析侧统计 `Transaction` 事件大小） |

一个通用的排查动作，值得写进值班手册：

```sql
-- 一次看清四个关键参数（所有可能接 CDC 的实例都要跑）
SELECT @@server_id, @@binlog_format, @@binlog_row_image, @@gtid_mode,
       @@binlog_expire_logs_seconds / 86400 AS binlog_keep_days;
```

---

## 3.10 工具小抄

| 目的 | 命令 |
|---|---|
| 看当前位点 | `SHOW MASTER STATUS;`（8.0.22+ 也可 `SHOW BINARY LOG STATUS`） |
| 看所有 binlog 文件 | `SHOW BINARY LOGS;` |
| 看事件（不落盘） | `SHOW BINLOG EVENTS IN 'mysql-bin.000004' FROM 197 LIMIT 12;` |
| 解析成可读文本 | `mysqlbinlog -v --base64-output=DECODE-ROWS mysql-bin.000004` |
| 只看某个位点区间 | `mysqlbinlog --start-position=197 --stop-position=697 mysql-bin.000004` |
| 看 GTID 集合 | `SELECT @@GLOBAL.gtid_executed, @@GLOBAL.gtid_purged;` |
| 判断位点是否失效 | `SELECT GTID_SUBSET('<要读的集合>', @@GLOBAL.gtid_purged);` |
| 看事务实时状态 | `SELECT * FROM information_schema.innodb_trx\G` |
| 看 binlog 落盘速度 | `SHOW GLOBAL STATUS LIKE 'Binlog_bytes_written';`（两次采样求差） |
| 强刷一个事务看延迟 | `INSERT INTO trade.cdc_heartbeat (id) VALUES (1) ON DUPLICATE KEY UPDATE ts=NOW(3);` |

POC 环境的起法（`code2/`）：

```sh
cd code2
docker compose up -d mysql kafka jobmanager taskmanager
docker exec -it rt-mysql mysql -uroot -proot123 -e "SHOW VARIABLES LIKE 'binlog%'"
sh poc/01-binlog-image.sh     # 三档行镜像体积
sh poc/02-big-txn.sh          # 大事务尺寸与耗时
```

---

## 3.11 本章产出物

| 产出 | 用途 | 落地位置 |
|---|---|---|
| 源库 binlog 参数核对清单（四个参数 + 全部实例） | 上线前检查 | 附录 D-8 |
| 「哪些表接 CDC」的判定表（表类型 / 行镜像 / 是否接入 / 理由） | 范围收敛 | 第 2 章 §2.2.1 复用 |
| 源端分批写法模板（主键区间 + LIMIT + 批间 sleep） | 开发规范 | `code2/sql/` |
| 心跳表建表语句 + 调度配置 | 运维 | `code2/sql/04-heartbeat.sql` |
| 位点失效的判定 SQL + 处置流程 | 值班手册 | 本章 §3.4.2 / §3.4.3 |

---

## 3.12 小结

1. **binlog 的语义由两个参数决定：格式必须 ROW，镜像必须 FULL。** 前者决定"能不能重放"，后者决定"下游能不能拼出完整行"。这两个参数错误的表现都是静默少数据，不是报错。
2. **一个 ROW 事务 = 286 字节固定开销 + 行数据。** 单行高频变更时信封贵（57%），批量变更时信纸贵（每行 176.8 字节）。优化手段因此不同：前者合并写，后者分批。
3. **位点要用 GTID 集合，不要用 file+pos。** 主从切换、purge、重建三种场景里，file+pos 有两种会静默出错；GTID 让"位点是否还有效"变成一个可以查询的集合判断。
4. **大事务是实时链路的天敌，且只能在源端解决。** 单事务 2,000 万行实测 443 秒未完成；8 亿行表一次全表 UPDATE 外推 141 GB。分批不是优化，是前提。
5. **行镜像的代价是非线性的。** 1 MB BLOB 的窄改动，FULL 下 binlog 膨胀 200 倍。大字段表要么不接，要么用 NOBLOB 并确认下游只做部分列更新。

第 4 章接着往下：**binlog 里只有"变更"，那历史数据怎么办？** 全量快照与增量追平的接口处，是 CDC 最容易丢数或重数的地方——8 亿行的 `trade.deal` 初始化，怎么做到业务不停、数据不重。
