# Spike: commits the reader delivered that the database then loses. The loss is
# made by restoring a backup taken before them. Does the block at the saved
# position, or the server, show it? Creates and drops ce_stream_fork_tmp.
param([Parameter(Mandatory = $true)][ValidateSet("2022", "2025")][string] $Instance, [Parameter(Mandatory = $true)][string] $Token)
$ErrorActionPreference = "Stop"; $server = if ($Instance -eq "2022") { "localhost" } else { "localhost\MSSQL2025" }; . "$PSScriptRoot\win-log-lib.ps1"; $db = "ce_stream_fork_tmp"; $m = Connect "master"
$bak = (Run $m "SELECT CAST(SERVERPROPERTY('InstanceDefaultBackupPath') AS nvarchar(400))") + "\ce_stream_fork_tmp.bak"
function Snap { $tcp = Open-Runner; try { $id = Open-Log $tcp "${db}_log.ldf" "raw"; , (Read-Log $tcp $id) } finally { $tcp.Close() } }
function Fork { Run $m "SELECT CAST(recovery_fork_guid AS varchar(40)) FROM sys.database_recovery_status WHERE database_id = DB_ID('$db')" }
$fill = "SET NOCOUNT ON; DECLARE @i int = 0; WHILE @i < 400 BEGIN INSERT dbo.t (x) VALUES ('{0}' + CAST(NEWID() AS char(36))); SET @i += 1; END; SELECT 1"
$null = Run $m "CREATE DATABASE $db; ALTER DATABASE $db SET RECOVERY FULL; BACKUP DATABASE $db TO DISK='NUL'"
try {
    $c = Connect $db; $null = Run $c "CREATE TABLE dbo.t (id int IDENTITY PRIMARY KEY, x char(60) NOT NULL)"; $null = Run $c ($fill -f "kept"); $null = Run $m "BACKUP DATABASE $db TO DISK='$bak' WITH INIT, FORMAT"
    $null = Run $c ($fill -f "lost"); $a = Snap; $w = [LogCheck]::Walk($a, $true); $newest = ($w | Measure-Object Seq -Maximum).Maximum; $saved = @($w | Where-Object { $_.Seq -eq $newest })[-1]; $f0 = Fork
    # Nothing lost: the saved block must still be there, unchanged, after more commits and a clean restart of the database.
    $null = Run $c ($fill -f "more"); $c.Close(); $null = Run $m "ALTER DATABASE $db SET OFFLINE WITH ROLLBACK IMMEDIATE; ALTER DATABASE $db SET ONLINE"; $x = @([LogCheck]::Walk((Snap), $true) | Where-Object { $_.Lsn -eq $saved.Lsn })
    "$Instance saved $($saved.Lsn) checksum $($saved.Sum.ToString('x8')); after a restart of the database: " + $(if ($x -and $x[0].Sum -eq $saved.Sum) { "same block" } else { "NOT the same" }) + ", fork id " + $(if ((Fork) -eq $f0) { "same" } else { "changed" })
    $null = Run $m "RESTORE DATABASE $db FROM DISK='$bak' WITH REPLACE"
    $c = Connect $db; $x = @([LogCheck]::Walk((Snap), $true) | Where-Object { $_.Lsn -eq $saved.Lsn }); "$Instance after the loss: " + $(if (-not $x) { "no block at the saved position" } elseif ($x[0].Sum -eq $saved.Sum) { "SAME block" } else { "another block, checksum $($x[0].Sum.ToString('x8'))" }) + ", fork id " + $(if ((Fork) -eq $f0) { "same" } else { "changed" })
    $null = Run $c ($fill -f "new1"); $null = Run $c ($fill -f "new2"); $w = [LogCheck]::Walk((Snap), $true); $x = @($w | Where-Object { $_.Lsn -eq $saved.Lsn }); $past = @($w | Where-Object { $_.Lsn -gt $saved.Lsn }).Count
    "$Instance after 800 new commits: blocks past the saved position $past; at the saved position: " + $(if (-not $x) { "no block starts there" } elseif ($x[0].Sum -eq $saved.Sum) { "SAME block" } else { "another block, checksum $($x[0].Sum.ToString('x8'))" })
} finally { if ($c) { $c.Close() }; Start-Sleep -Milliseconds 300; $null = Run $m "DROP DATABASE IF EXISTS $db"; if ($bak -match "\\ce_stream_fork_tmp\.bak$") { $null = Try-Run $m "EXEC master.sys.xp_delete_files '$bak'" }; $m.Close() }
