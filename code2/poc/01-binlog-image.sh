#!/bin/sh
# POC 1：binlog 三种行镜像下，同一条 UPDATE 的事件尺寸
# 结论进第 3 章 3.4 与第 6 章坑 6（BLOB/TEXT）
set -e
M() { docker exec -i rt-mysql mysql -uroot -proot123 -N -B -e "$1" 2>/dev/null; }

echo "== 1. 单行 UPDATE（窄表 deal，15 列）=="
M "FLUSH BINARY LOGS"
F=$(M "SHOW MASTER STATUS" | awk '{print $1}')
for img in FULL MINIMAL NOBLOB; do
  M "SET GLOBAL binlog_row_image='$img'"
  P1=$(M "SHOW MASTER STATUS" | awk '{print $2}')
  M "UPDATE trade.deal SET status=1, fee=fee+0.01 WHERE deal_id=900000000001"
  P2=$(M "SHOW MASTER STATUS" | awk '{print $2}')
  echo "  $img  事务总字节 $((P2-P1))"
done
M "SET GLOBAL binlog_row_image='FULL'"

echo "== 2. 单行 UPDATE（宽字段表 pit_blob，1 MB LONGBLOB + 10 KB TEXT）=="
M "INSERT INTO trade.pit_blob(account_id,biz_type,payload,note) VALUES (10000001,'IDCARD',REPEAT(0x41,1048576),REPEAT('n',10240))"
ID=$(M "SELECT MAX(id) FROM trade.pit_blob")
M "FLUSH BINARY LOGS"
for img in FULL MINIMAL NOBLOB; do
  M "SET GLOBAL binlog_row_image='$img'"
  P1=$(M "SHOW MASTER STATUS" | awk '{print $2}')
  M "UPDATE trade.pit_blob SET note=CONCAT(note,'x') WHERE id=$ID"
  P2=$(M "SHOW MASTER STATUS" | awk '{print $2}')
  echo "  $img  事务总字节 $((P2-P1))"
done
M "SET GLOBAL binlog_row_image='FULL'"

echo "== 3. 一次批量 UPDATE 的事务尺寸与耗时 =="
M "FLUSH BINARY LOGS"
P1=$(M "SHOW MASTER STATUS" | awk '{print $2}')
S=$(date +%s%3N)
M "UPDATE trade.deal SET status=2 WHERE deal_id < 900000100000"
E=$(date +%s%3N)
P2=$(M "SHOW MASTER STATUS" | awk '{print $2}')
echo "  10 万行: $((E-S)) ms, binlog $((P2-P1)) 字节"
