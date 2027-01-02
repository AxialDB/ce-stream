-- Spike: batches of keys from change tracking, rows from a snapshot. After each
-- batch the copy is compared with the whole tables in that same snapshot.
-- Run in a database with change tracking and snapshot isolation on.
-- Variables: MODE, SECONDS.
--   setup    creates the tables, on the primary
--   writer   random transactions, on the primary
--   primary  the consumer, everything on the primary, as Microsoft documents it.
--            "good" starts the next batch at the version read in the snapshot;
--            "bad" one version later, which must go wrong.
-- There is no mode for a secondary. CHANGETABLE fails there (error 22117), and a
-- linked server to the primary cannot be used in a snapshot (error 7420).
SET NOCOUNT ON;
GO
IF '$(MODE)' = 'setup' BEGIN
  DROP TABLE IF EXISTS dbo.a; DROP TABLE IF EXISTS dbo.b;
  CREATE TABLE dbo.a (id int NOT NULL PRIMARY KEY, v int NOT NULL, note varchar(3000) NULL);
  CREATE TABLE dbo.b (region varchar(12) NOT NULL, code int NOT NULL, v int NOT NULL, big nvarchar(max) NULL, PRIMARY KEY (region, code));
  ALTER TABLE dbo.a ENABLE CHANGE_TRACKING; ALTER TABLE dbo.b ENABLE CHANGE_TRACKING;
END;
GO
IF '$(MODE)' = 'writer' BEGIN
  DECLARE @end datetime2 = DATEADD(second, $(SECONDS), SYSUTCDATETIME()), @n int, @k int, @k2 int, @o int, @c int = 0, @rb int = 0, @er int = 0, @w char(12);
  WHILE SYSUTCDATETIME() < @end BEGIN
    BEGIN TRY
      BEGIN TRAN; SET @n = 1 + ABS(CHECKSUM(NEWID())) % 4;
      WHILE @n > 0 BEGIN
        SELECT @k = ABS(CHECKSUM(NEWID())) % 300, @k2 = ABS(CHECKSUM(NEWID())) % 300, @o = ABS(CHECKSUM(NEWID())) % 9;
        IF @o <= 1 INSERT dbo.a SELECT @k, 1, REPLICATE('n', @k2 * 8) WHERE NOT EXISTS (SELECT 1 FROM dbo.a WITH (UPDLOCK, HOLDLOCK) WHERE id = @k);
        IF @o IN (2, 3) UPDATE dbo.a SET v += 1 WHERE id BETWEEN @k AND @k + 3;
        IF @o = 4 DELETE dbo.a WHERE id = @k;
        IF @o = 5 UPDATE dbo.a SET id = @k2 WHERE id = @k AND NOT EXISTS (SELECT 1 FROM dbo.a WHERE id = @k2);
        IF @o = 6 INSERT dbo.b SELECT CONCAT('r', @k % 5), @k, 1, REPLICATE(CAST(N'q' AS nvarchar(max)), @k2 * 30) WHERE NOT EXISTS (SELECT 1 FROM dbo.b WITH (UPDLOCK, HOLDLOCK) WHERE region = CONCAT('r', @k % 5) AND code = @k);
        IF @o = 7 UPDATE dbo.b SET v += 1 WHERE code BETWEEN @k AND @k + 3;
        IF @o = 8 DELETE dbo.b WHERE code = @k;
        SET @n -= 1;
      END;
      IF @k = 7 BEGIN SET @w = CONCAT('00:00:00.', 100 + @k2); WAITFOR DELAY @w; END;
      IF @k2 % 10 = 0 BEGIN ROLLBACK; SET @rb += 1; END ELSE BEGIN COMMIT; SET @c += 1; END;
    END TRY BEGIN CATCH IF @@TRANCOUNT > 0 ROLLBACK; SET @er += 1; END CATCH;
  END;
  SELECT CONCAT('writer commits=', @c, ' rollbacks=', @rb, ' errors=', @er);
END;
GO
IF '$(MODE)' = 'primary' BEGIN
  CREATE TABLE #ra (rule_ char(4), id int, v int, note varchar(3000), PRIMARY KEY (rule_, id));
  CREATE TABLE #rb (rule_ char(4), region varchar(12), code int, v int, big nvarchar(max), PRIMARY KEY (rule_, region, code));
  CREATE TABLE #ka (id int PRIMARY KEY); CREATE TABLE #kb (region varchar(12), code int, PRIMARY KEY (region, code));
  CREATE TABLE #f (rule_ char(4) PRIMARY KEY, from_ bigint, bad_batches int, bad_rows int);
  INSERT #f VALUES ('good', NULL, 0, 0), ('bad', NULL, 0, 0);
  DECLARE @end datetime2 = DATEADD(second, $(SECONDS), SYSUTCDATETIME()), @low bigint, @high bigint, @last bigint, @r char(4), @batches int = -1, @bad int, @keys int = 0, @done bit = 0, @t datetime2, @key_ms int = 0;
  SET TRANSACTION ISOLATION LEVEL SNAPSHOT;
  WHILE @done = 0 BEGIN
    IF SYSUTCDATETIME() > @end BEGIN WAITFOR DELAY '00:00:04'; SET @done = 1; END;   -- the last batch runs with the writers finished
    BEGIN TRAN;
    DECLARE @x int; SELECT TOP 1 @x = id FROM dbo.a;                  -- opens the snapshot
    SELECT @low = CHANGE_TRACKING_CURRENT_VERSION(), @high = @low + 1;
    DECLARE rc CURSOR LOCAL STATIC FOR SELECT rule_, from_ FROM #f; OPEN rc; FETCH rc INTO @r, @last;
    WHILE @@FETCH_STATUS = 0 BEGIN
      IF @last IS NULL BEGIN INSERT #ra SELECT @r, * FROM dbo.a; INSERT #rb SELECT @r, * FROM dbo.b; END
      ELSE BEGIN
        TRUNCATE TABLE #ka; TRUNCATE TABLE #kb; SET @t = SYSUTCDATETIME();
          INSERT #ka EXEC sp_executesql N'SELECT id FROM CHANGETABLE(CHANGES dbo.a, @l) c', N'@l bigint', @last;
          INSERT #kb EXEC sp_executesql N'SELECT region, code FROM CHANGETABLE(CHANGES dbo.b, @l) c', N'@l bigint', @last;
        IF @r = 'good' SET @key_ms += DATEDIFF(millisecond, @t, SYSUTCDATETIME());
        IF @r = 'good' SET @keys += (SELECT COUNT(*) FROM #ka) + (SELECT COUNT(*) FROM #kb);
        DELETE r FROM #ra r JOIN #ka k ON k.id = r.id WHERE r.rule_ = @r; INSERT #ra SELECT @r, t.* FROM dbo.a t JOIN #ka k ON k.id = t.id;
        DELETE r FROM #rb r JOIN #kb k ON k.region = r.region AND k.code = r.code WHERE r.rule_ = @r; INSERT #rb SELECT @r, t.* FROM dbo.b t JOIN #kb k ON k.region = t.region AND k.code = t.code;
        SELECT @bad = (SELECT COUNT(*) FROM (SELECT * FROM dbo.a EXCEPT SELECT id, v, note FROM #ra WHERE rule_ = @r) q) + (SELECT COUNT(*) FROM (SELECT id FROM #ra WHERE rule_ = @r EXCEPT SELECT id FROM dbo.a) q)
          + (SELECT COUNT(*) FROM (SELECT * FROM dbo.b EXCEPT SELECT region, code, v, big FROM #rb WHERE rule_ = @r) q) + (SELECT COUNT(*) FROM (SELECT region, code FROM #rb WHERE rule_ = @r EXCEPT SELECT region, code FROM dbo.b) q);
        UPDATE #f SET bad_batches += SIGN(@bad), bad_rows = @bad WHERE rule_ = @r;
      END;
      FETCH rc INTO @r, @last;
    END;
    CLOSE rc; DEALLOCATE rc;
    COMMIT;
    UPDATE #f SET from_ = CASE WHEN rule_ = 'good' THEN @low ELSE @high END;
    SET @batches += 1;
  END;
  SELECT CONCAT('$(MODE) batches=', @batches, ' rows=', (SELECT COUNT(*) FROM #ra WHERE rule_ = 'good') + (SELECT COUNT(*) FROM #rb WHERE rule_ = 'good'), ' keys_read=', @keys, ' ms_per_key_query=', @key_ms / NULLIF(@batches, 0));
  SELECT CONCAT('  rule ', rule_, ' wrong_batches=', bad_batches, ' rows_wrong_at_the_end=', bad_rows) FROM #f ORDER BY rule_ DESC;
END;
GO
