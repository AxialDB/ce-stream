-- Spike: does the documented check notice a TRUNCATE? The check is: copy the
-- table again when the last synced version is below the minimum valid version.
-- Run in a database with change tracking on.
SET NOCOUNT ON;
DECLARE @case int = 1, @last bigint, @min0 bigint, @min bigint, @n int;
WHILE @case <= 3 BEGIN
  DROP TABLE IF EXISTS dbo.tr; DROP TABLE IF EXISTS dbo.other;
  CREATE TABLE dbo.tr (id int PRIMARY KEY); CREATE TABLE dbo.other (id int PRIMARY KEY);
  ALTER TABLE dbo.tr ENABLE CHANGE_TRACKING; ALTER TABLE dbo.other ENABLE CHANGE_TRACKING;
  INSERT dbo.tr VALUES (1), (2), (3);
  SELECT @last = CHANGE_TRACKING_CURRENT_VERSION(), @min0 = CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID('dbo.tr'));   -- synced here, with three rows
  IF @case = 2 INSERT dbo.other VALUES (1);     -- any other tracked commit in between
  IF @case = 3 INSERT dbo.tr VALUES (4);
  TRUNCATE TABLE dbo.tr;
  SELECT @min = CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID('dbo.tr'));
  SELECT @n = COUNT(*) FROM CHANGETABLE(CHANGES dbo.tr, @last) c;
  SELECT CONCAT('case ', @case, ' ', CHOOSE(@case, 'nothing in between', 'another table changed', 'this table changed'), ': last=', @last, ' min_valid ', @min0, ' -> ', @min, ' changes_reported=', @n,
    CASE WHEN @last < @min THEN ' documented check: NOTICED' ELSE ' documented check: MISSED' END, CASE WHEN @min <> @min0 AND @min >= @last THEN ', remembered minimum: noticed' ELSE ', remembered minimum: missed' END);
  SET @case += 1;
END;
DROP TABLE dbo.tr; DROP TABLE dbo.other;
