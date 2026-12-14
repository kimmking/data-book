#!/bin/sh
# 第 6 章：十二坑里可在单机 POC 复现的九个
# 每个坑只输出"现象"：binlog 事件形态 / 报错原文 / 查询结果
# 用法（147 上）：sh code2/poc/05-pitfalls.sh
MYSQL() { docker exec -i rt-mysql mysql -uroot -proot123 -N -B --default-character-set=utf8mb4 -e "$1" 2>&1 | grep -v "Using a password"; }
POS() { MYSQL "SHOW MASTER STATUS" | awk '{print $2}'; }
FILE() { MYSQL "SHOW MASTER STATUS" | awk '{print $1}'; }

# 打印 pos 之后的事件类型
EV() {
  F=$(FILE); P0=$1
  MYSQL "SHOW BINLOG EVENTS IN '$F' FROM $P0 LIMIT 10" | awk -F'\t' '{printf "    %-12s %s\n", $3, $4}'
}

echo "=========== 坑 1：物理删除 vs 软删除 ==========="
MYSQL "DELETE FROM trade.pit_soft_delete"
MYSQL "INSERT INTO trade.pit_soft_delete (id, account_id, status) VALUES (1,10000001,1),(2,10000002,1),(3,10000003,1)"
P=$(POS)
MYSQL "DELETE FROM trade.pit_soft_delete WHERE id = 2"
echo "  DELETE 一个物理行后，binlog 事件："
EV $P
echo "  剩余行：$(MYSQL "SELECT GROUP_CONCAT(id) FROM trade.pit_soft_delete")"
echo "  → Delete_rows 只有一个事件；下游必须真删。若下游是只追加的明细表，"
echo "    被删的行会永久留在实时表里，而离线全量已经没了——这是最常见的对账不平"

echo ""
echo "=========== 坑 4：主键更新 ==========="
P=$(POS)
MYSQL "UPDATE trade.pit_soft_delete SET id = id + 1000000 WHERE id = 1"
echo "  把 id=1 改成 id=1000001 之后："
EV $P
echo "  id=1 行数：$(MYSQL "SELECT COUNT(*) FROM trade.pit_soft_delete WHERE id=1")　id=1000001 行数：$(MYSQL "SELECT COUNT(*) FROM trade.pit_soft_delete WHERE id=1000001")"
echo "  → 源库是改，binlog 是一条 Update_rows（before PK=1 / after PK=1000001）；"
echo "    下游按主键 upsert 会把 1000001 当新行插入，而 1 永远不会被删——一条变两条"

echo ""
echo "=========== 坑 7：字符集（gbk 老表） ==========="
echo "  表/列字符集：$(MYSQL "SELECT table_collation FROM information_schema.tables WHERE table_schema='trade' AND table_name='pit_charset'") / $(MYSQL "SELECT character_set_name FROM information_schema.columns WHERE table_schema='trade' AND table_name='pit_charset' AND column_name='cust_name'")"
P=$(POS)
MYSQL "SET NAMES gbk; INSERT INTO trade.pit_charset (cust_name) VALUES ('张三')"
echo "  按 gbk 连接写入后：LENGTH=$(MYSQL "SELECT LENGTH(cust_name) FROM trade.pit_charset ORDER BY id DESC LIMIT 1") 字节, CHAR_LENGTH=$(MYSQL "SELECT CHAR_LENGTH(cust_name) FROM trade.pit_charset ORDER BY id DESC LIMIT 1") 字符"
echo "  客户端不带 default-character-set（镜像默认 latin1）时的报错："
docker exec -i rt-mysql mysql -uroot -proot123 --default-character-set=latin1 -N -B \
  -e "INSERT INTO trade.pit_charset (cust_name) VALUES ('李四')" 2>&1 | grep -v "Using a password" | head -1

echo ""
echo "=========== 坑 12：审计字段刷写 ==========="
MYSQL "DELETE FROM trade.pit_audit"
MYSQL "INSERT INTO trade.pit_audit (id, biz_date, amount) VALUES (1, '2026-12-15', 100.00)"
echo "  插入后 updated_at：$(MYSQL "SELECT updated_at FROM trade.pit_audit WHERE id=1")"
sleep 1
P=$(POS)
MYSQL "UPDATE trade.pit_audit SET amount = 200.00 WHERE id = 1"
echo "  只改 amount 后 updated_at：$(MYSQL "SELECT updated_at FROM trade.pit_audit WHERE id=1")"
echo "  binlog 里这次更新的事件："
EV $P
echo "  → ON UPDATE CURRENT_TIMESTAMP(3) 让每个事件都带新时间戳；"
echo "    下游若拿 updated_at 当数据新鲜度或变更时间，全表每分钟都在变"

echo ""
echo "=========== 坑 5：时区 ==========="
echo "  容器时区：$(docker exec -i rt-mysql date '+%Z %z')　MySQL time_zone：$(MYSQL "SELECT @@global.time_zone")"
echo "  同一 UNIX 时间戳 1797268000 在两个会话时区下的读出："
MYSQL "SET time_zone='+00:00'; SELECT 'UTC ', FROM_UNIXTIME(1797268000)"
MYSQL "SET time_zone='+08:00'; SELECT 'CST ', FROM_UNIXTIME(1797268000)"
echo "  → 差 8 小时。TIMESTAMP 按会话时区转换，DATETIME 不转换；"
echo "    同一张表混用两种类型，CDC 出来的时间会一半对一半错"

echo ""
echo "=========== 坑 8：权限不足 ==========="
MYSQL "DROP USER IF EXISTS 'cdc_noperm'@'%'"
MYSQL "CREATE USER 'cdc_noperm'@'%' IDENTIFIED BY 'noperm_2026'"
MYSQL "GRANT SELECT ON trade.* TO 'cdc_noperm'@'%'"
echo "  只给 SELECT（缺 REPLICATION CLIENT）时："
docker exec -i rt-mysql mysql -h127.0.0.1 -ucdc_noperm -pnoperm_2026 -N -B -e "SHOW MASTER STATUS" 2>&1 | grep -v "Using a password" | head -1
MYSQL "GRANT REPLICATION CLIENT ON *.* TO 'cdc_noperm'@'%'"
echo "  补上 REPLICATION CLIENT 后："
docker exec -i rt-mysql mysql -h127.0.0.1 -ucdc_noperm -pnoperm_2026 -N -B -e "SHOW MASTER STATUS" 2>&1 | grep -v "Using a password" | head -1
MYSQL "DROP USER 'cdc_noperm'@'%'"

echo ""
echo "=========== 坑 10：DDL 变更 ==========="
P=$(POS)
MYSQL "ALTER TABLE trade.pit_soft_delete DROP COLUMN channel" >/dev/null 2>&1
MYSQL "ALTER TABLE trade.pit_soft_delete ADD COLUMN channel VARCHAR(8) NOT NULL DEFAULT 'APP'"
echo "  ALTER TABLE 之后："
EV $P
echo "  → Query 事件，原样 SQL，没有 Table_map、没有行数据；列数变化让缓存表结构全部失效"

echo ""
echo "=========== 坑 11：分区表维护 ==========="
echo "  建表时已带 MAXVALUE 分区，直接 ADD PARTITION 会失败："
MYSQL "ALTER TABLE trade.pit_partition ADD PARTITION (PARTITION p20261217 VALUES LESS THAN (TO_DAYS('2026-12-18')))" | head -1
P=$(POS)
MYSQL "ALTER TABLE trade.pit_partition REORGANIZE PARTITION pmax INTO (PARTITION p20261217 VALUES LESS THAN (TO_DAYS('2026-12-18')), PARTITION pmax VALUES LESS THAN MAXVALUE)"
echo "  正确写法 REORGANIZE 的 binlog 事件："
EV $P
echo "  → 分区维护也是 Query 事件；CDC 按分区并行快照时，分区数变化会让 chunk 计划漂移"

echo ""
echo "=========== 坑 2/6：体积类（已在 01 脚本实测） ==========="
echo "  10 万行 UPDATE：17,682,552 B（17.68 MB）单事务，365 ms"
echo "  1 MB LONGBLOB 只改 1 字符：FULL 2,118,016 B vs NOBLOB 10,614 B（199.5 倍）"

echo ""
echo "=========== 坑 9：从库延迟（单机无法复现，给判据） ==========="
echo "  判据：SHOW SLAVE STATUS 的 Seconds_Behind_Master 与 Read_Master_Log_Pos；"
echo "  CDC 从从库读，这段延迟直接叠加到端到端时延上（第 2 章 2.3 秒预算的第一段）"
