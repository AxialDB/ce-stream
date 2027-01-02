#!/bin/sh
# Spike: one-row update transactions from eight sessions at once, with and
# without change tracking. Usage: tracking-writers.sh SERVER. Drops its databases.
S="$1"; q() { sqlcmd -S "$S" -E -C -W -h -1 "$@"; }
for d in ctw_si ctw_ct; do
  q -Q "CREATE DATABASE $d; ALTER DATABASE $d SET RECOVERY FULL; ALTER DATABASE $d SET ALLOW_SNAPSHOT_ISOLATION ON; ALTER DATABASE $d MODIFY FILE (NAME=${d}_log, SIZE=256MB); BACKUP DATABASE $d TO DISK='NUL'" >/dev/null
  [ $d = ctw_ct ] && q -Q "ALTER DATABASE $d SET CHANGE_TRACKING = ON" >/dev/null
  q -d $d -Q "CREATE TABLE dbo.t (id int PRIMARY KEY, v int NOT NULL, note char(150) NOT NULL); INSERT dbo.t SELECT TOP 80000 ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 0, 'x' FROM sys.all_columns a, sys.all_columns b" >/dev/null
  [ $d = ctw_ct ] && q -d $d -Q "ALTER TABLE dbo.t ENABLE CHANGE_TRACKING" >/dev/null
done
for round in 1 2 3; do for d in ctw_si ctw_ct; do
  for w in 0 1 2 3 4 5 6 7; do
    q -d $d -Q "SET NOCOUNT ON; DECLARE @e datetime2 = DATEADD(second, 4, SYSUTCDATETIME()), @n int = 0; WHILE SYSUTCDATETIME() < @e BEGIN UPDATE dbo.t SET v += 1 WHERE id = $w * 10000 + 1 + @n % 10000; SET @n += 1; END; SELECT 'n', @n" &
  done | awk -v d=$d -v r=$round '$1=="n"{s+=$2} END{printf "round %s %s transactions/s %d\n", r, d, s/4}'
done; done
for d in ctw_si ctw_ct; do q -Q "ALTER DATABASE $d SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE $d" >/dev/null; done
