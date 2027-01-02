# Spike: the log file moves on disk and its size ends up the same, so a volume
# reader that refreshes its cluster map only on a size change reads the old
# place. Shrinks the log, lets another database take the space, grows it back.
# Creates and drops ce_stream_move_tmp and ce_stream_fill_tmp.
param([Parameter(Mandatory = $true)][ValidateSet("2022", "2025")][string] $Instance, [Parameter(Mandatory = $true)][string] $Token)
$ErrorActionPreference = "Stop"; $server = if ($Instance -eq "2022") { "localhost" } else { "localhost\MSSQL2025" }; . "$PSScriptRoot\win-log-lib.ps1"
$db = "ce_stream_move_tmp"; $fill = "ce_stream_fill_tmp"; $m = Connect "master"
$null = Run $m "CREATE DATABASE $db; ALTER DATABASE $db SET RECOVERY FULL; ALTER DATABASE $db MODIFY FILE (NAME=${db}_log, SIZE=128MB); BACKUP DATABASE $db TO DISK='NUL'"
$write = "SET NOCOUNT ON; DECLARE @i int = 0; WHILE @i < 5000 BEGIN INSERT dbo.t (x) SELECT TOP (20) REPLICATE('m', 700) FROM sys.all_columns; SET @i += 1; END; SELECT 1"
try {
    $c = Connect $db; $null = Run $c "CREATE TABLE dbo.t (id int IDENTITY PRIMARY KEY, x varchar(800) NOT NULL)"
    $tcp = Open-Runner; $old = Open-Log $tcp "${db}_log.ldf" "raw"; $a0 = Read-Log $tcp $old
    1..3 | ForEach-Object { $null = Run $c "CHECKPOINT; BACKUP LOG $db TO DISK='NUL'; DBCC SHRINKFILE(2, 8) WITH NO_INFOMSGS; SELECT 1" }
    $small = [long](Ask $tcp "size`t$old"); $null = Run $m "CREATE DATABASE $fill; ALTER DATABASE $fill MODIFY FILE (NAME=$fill, SIZE=600MB)"
    $null = Run $m "ALTER DATABASE $db MODIFY FILE (NAME=${db}_log, SIZE=128MB)"
    # The reader that slept through it: a second handle opened now stands for the right map.
    $tcp2 = Open-Runner; $new = Open-Log $tcp2 "${db}_log.ldf" "raw"; $null = Run $c $write
    "$Instance log 128 MB, shrunk to $($small / 1MB) MB, back at $([long](Ask $tcp2 "size`t$new") / 1MB) MB"
    $null = Run $c "CHECKPOINT; EXEC sys.sp_flush_log"; $b = Read-Log $tcp2 $new
    # "size" does not refresh the map; "read" does only when the size differs. The shrunken size was never seen by a read.
    $a = Read-Log $tcp $old; $same = 0; $diff = 0; for ($o = 0; $o -lt $b.Length; $o += 1MB) { if ($latin.GetString($a, $o, 1MB) -ceq $latin.GetString($b, $o, 1MB)) { $same++ } else { $diff++ } }
    $wa = [LogCheck]::Walk($a, $true); $wb = [LogCheck]::Walk($b, $true); $right = @{}; foreach ($x in $wb) { $right[$x.Lsn] = $x.Sum }; $bad = @($wa | Where-Object { $right[$_.Lsn] -ne $_.Sum }).Count
    "$Instance old map: $diff of $($same + $diff) MB differ from the file; blocks in the file $($wb.Count), found through the old map $($wa.Count), wrong blocks accepted $bad"
    $again = Open-Runner; $id = Open-Log $again "${db}_log.ldf" "raw"; $wc = [LogCheck]::Walk((Read-Log $again $id), $true); "$Instance map asked for again: blocks found $($wc.Count) of $($wb.Count)"; $again.Close()
} finally { foreach ($t in $tcp, $tcp2) { if ($t) { $t.Close() } }; if ($c) { $c.Close() }; Start-Sleep -Milliseconds 300; $null = Run $m "DROP DATABASE IF EXISTS $db, $fill"; $m.Close() }
