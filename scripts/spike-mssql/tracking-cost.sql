-- Spike: what change tracking adds to a write. Three throwaway databases:
--   ctc_plain  full recovery, nothing else
--   ctc_si     snapshot isolation allowed: all that reading the log needs
--   ctc_ct     the same, with change tracking on the database and the table
-- Small transactions run twice: "disk" waits for the log write on every commit,
-- "engine" uses delayed durability, so the time is the engine's own.
-- The order of the databases changes every round. Drops everything at the end.
SET NOCOUNT ON;
USE master;
DECLARE @d sysname, @s nvarchar(max);
DECLARE c CURSOR LOCAL STATIC FOR SELECT v FROM (VALUES ('ctc_plain'),('ctc_si'),('ctc_ct')) x(v);
OPEN c; FETCH c INTO @d;
WHILE @@FETCH_STATUS = 0 BEGIN
  SET @s = N'CREATE DATABASE ' + @d + N'; ALTER DATABASE ' + @d + N' SET RECOVERY FULL; ALTER DATABASE ' + @d + N' SET DELAYED_DURABILITY = ALLOWED; '
    + N'ALTER DATABASE ' + @d + N' MODIFY FILE (NAME=' + @d + N'_log, SIZE=512MB); ALTER DATABASE ' + @d + N' MODIFY FILE (NAME=' + @d + N', SIZE=256MB); BACKUP DATABASE ' + @d + N' TO DISK=''NUL'';';
  EXEC(@s);
  IF @d <> 'ctc_plain' EXEC(N'ALTER DATABASE ' + @d + N' SET ALLOW_SNAPSHOT_ISOLATION ON');
  IF @d = 'ctc_ct' EXEC(N'ALTER DATABASE ctc_ct SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 2 DAYS, AUTO_CLEANUP = ON)');
  SET @s = N'USE ' + @d + N'; CREATE TABLE dbo.t (id int NOT NULL CONSTRAINT pk_t PRIMARY KEY, customer int NOT NULL, amount decimal(12,2) NOT NULL, status varchar(20) NOT NULL, note varchar(200) NOT NULL);'
    + CASE WHEN @d = 'ctc_ct' THEN N'ALTER TABLE dbo.t ENABLE CHANGE_TRACKING;' ELSE N'' END;
  EXEC(@s);
  FETCH c INTO @d;
END;
CREATE TABLE #r (round int, db sysname, work varchar(30), n int, ms float, cpu_ms float, log_bytes float, log_records float);
DECLARE @work nvarchar(max) = N'
SET NOCOUNT ON;
DECLARE @k int, @i int, @t datetime2, @cpu int, @l nvarchar(46), @n int, @w varchar(30), @dur bit, @op int;
DECLARE w CURSOR LOCAL STATIC FOR SELECT w, n, dur, op FROM (VALUES
  (1,''disk insert'',@small,0,1),(2,''disk update'',@small,0,2),(3,''disk delete'',@small,0,3),
  (4,''engine insert'',@many,1,1),(5,''engine update'',@many,1,2),(6,''engine delete'',@many,1,3),
  (7,''bulk insert'',@bulk,0,4),(8,''bulk update'',@bulk,0,5),(9,''bulk delete'',@bulk,0,6)) v(o,w,n,dur,op) ORDER BY o;
OPEN w; FETCH w INTO @w, @n, @dur, @op;
WHILE @@FETCH_STATUS = 0 BEGIN
  EXEC sys.sp_flush_log; CHECKPOINT;
  SELECT @l = log_end_lsn FROM sys.dm_db_log_stats(DB_ID());
  SELECT @cpu = cpu_time FROM sys.dm_exec_requests WHERE session_id = @@SPID; SET @t = SYSUTCDATETIME(); SET @i = 1;
  IF @op <= 3 WHILE @i <= @n BEGIN
    BEGIN TRAN;
    IF @op = 1 INSERT dbo.t VALUES (@i, @i % 97, @i, ''new'', REPLICATE(''n'', 120));
    IF @op = 2 UPDATE dbo.t SET amount = amount + 1, status = ''paid'' WHERE id = @i;
    IF @op = 3 DELETE dbo.t WHERE id = @i;
    IF @dur = 1 COMMIT WITH (DELAYED_DURABILITY = ON) ELSE COMMIT;
    SET @i += 1;
  END;
  IF @op = 4 INSERT dbo.t SELECT TOP (@n) ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 1, 1, ''new'', REPLICATE(''n'', 120) FROM sys.all_columns a CROSS JOIN sys.all_columns b;
  IF @op = 5 UPDATE dbo.t SET amount = amount + 1, status = ''paid'';
  IF @op = 6 DELETE dbo.t;
  EXEC sys.sp_flush_log;
  DECLARE @ms float = DATEDIFF_BIG(microsecond, @t, SYSUTCDATETIME()) / 1000.0, @c2 int;
  SELECT @c2 = cpu_time FROM sys.dm_exec_requests WHERE session_id = @@SPID;
  -- The commit table is flushed by a checkpoint, so its records count too.
  CHECKPOINT; EXEC sys.sp_flush_log;
  INSERT #r SELECT @round, DB_NAME(), @w, @n, @ms, @c2 - @cpu, SUM(CAST([Log Record Length] AS float)), COUNT(*) FROM sys.fn_dblog(N''0x'' + @l, NULL);
  FETCH w INTO @w, @n, @dur, @op;
END;
BACKUP LOG ' + N'@@DB TO DISK = ''NUL'';';
DECLARE @round int = 0, @j int;
WHILE @round <= $(ROUNDS) BEGIN            -- round 0 warms up and is not counted
  SET @j = 0;
  WHILE @j < 3 BEGIN
    SET @d = CHOOSE((@round + @j) % 3 + 1, 'ctc_plain', 'ctc_si', 'ctc_ct');
    SET @s = N'USE ' + @d + N'; ' + REPLACE(@work, N'@@DB', @d);
    EXEC sp_executesql @s, N'@round int, @small int, @many int, @bulk int', @round, $(SMALL), $(MANY), $(BULK);
    SET @j += 1;
  END;
  SET @round += 1;
END;
SELECT 'workload|db|us per row, each round|cpu us per row, median|log bytes per row|log records per row';
SELECT work + '|' + db + '|' + STRING_AGG(CAST(CAST(ms * 1000 / n AS decimal(12,1)) AS varchar(20)), ' ') WITHIN GROUP (ORDER BY round)
  + '|' + CAST(CAST(MAX(med) * 1000 / MAX(n) AS decimal(12,1)) AS varchar(20)) + '|' + CAST(CAST(AVG(log_bytes / n) AS decimal(12,0)) AS varchar(20)) + '|' + CAST(CAST(AVG(log_records / n) AS decimal(12,2)) AS varchar(20))
FROM (SELECT *, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY cpu_ms) OVER (PARTITION BY db, work) med FROM #r WHERE round > 0) q
GROUP BY work, db ORDER BY work, CASE db WHEN 'ctc_plain' THEN 1 WHEN 'ctc_si' THEN 2 ELSE 3 END;
SELECT 'storage kept by change tracking after ' + CAST((SELECT SUM(n) FROM #r WHERE db = 'ctc_ct') AS varchar(20)) + ' row changes';
SELECT it.name + ' rows=' + CAST(SUM(p.rows) AS varchar(20)) + ' kb=' + CAST(SUM(au.used_pages) * 8 AS varchar(20))
FROM ctc_ct.sys.internal_tables it JOIN ctc_ct.sys.partitions p ON p.object_id = it.object_id AND p.index_id IN (0,1) JOIN ctc_ct.sys.allocation_units au ON au.container_id = p.partition_id
WHERE it.internal_type_desc LIKE '%TRACK%' GROUP BY it.name;
SELECT 'commit table rows=' + CAST(COUNT(*) AS varchar(20)) FROM ctc_ct.sys.dm_tran_commit_table;
DROP DATABASE ctc_plain; DROP DATABASE ctc_si; DROP DATABASE ctc_ct;
