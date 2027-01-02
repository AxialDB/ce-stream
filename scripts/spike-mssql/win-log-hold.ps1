# Spike: what SQL Server can still do with a database while a reader holds its
# log file, through win-log-server.ps1. Creates ce_stream_hold_tmp, recovers it
# if holding the file broke it, drops it, and checks that no file is left.
param([Parameter(Mandatory = $true)][ValidateSet("2022", "2025")][string] $Instance, [ValidateSet("dup", "raw")][string] $Method = "dup", [Parameter(Mandatory = $true)][string] $Token)
$ErrorActionPreference = "Stop"
$db = "ce_stream_hold_tmp"; $server = if ($Instance -eq "2022") { "localhost" } else { "localhost\MSSQL2025" }
function Sql($q, $on = "master") {
    $c = New-Object Data.SqlClient.SqlConnection "Server=$server;Database=$on;Integrated Security=true;Pooling=false"; $c.Open()
    try { $k = $c.CreateCommand(); $k.CommandText = $q; $k.CommandTimeout = 60; $k.ExecuteScalar() } finally { $c.Close() }
}
function Step($name, $q, $on = "master") {
    $w = [Diagnostics.Stopwatch]::StartNew()
    try { $null = Sql $q $on; $r = "ok"; $script:ok = $true } catch { $e = $_.Exception; while ($e.InnerException) { $e = $e.InnerException }; $r = "FAILED " + (($e.Errors | ForEach-Object { "$($_.Number) $($_.Message)" }) -join " / "); $script:ok = $false }
    "  ${name}: $r, $($w.ElapsedMilliseconds) ms"
}
function Hold {
    $script:tcp = New-Object Net.Sockets.TcpClient "127.0.0.1", 14620; $n = $tcp.GetStream()
    $b = [Text.Encoding]::ASCII.GetBytes("$Token`topen`t$Instance`t${db}_log.ldf`t$Method`n"); $n.Write($b, 0, $b.Length)
    $l = ""; while (($x = $n.ReadByte()) -ne 10) { if ($x -lt 0) { throw "runner closed" }; $l += [char]$x }; if (-not $l.StartsWith("OK")) { throw $l }; "  -- file held"
}
function Release { $tcp.Close(); Start-Sleep -Milliseconds 500; "  -- file released" }
"== $Instance, $Method"
$null = Sql "CREATE DATABASE $db; ALTER DATABASE $db SET RECOVERY FULL; BACKUP DATABASE $db TO DISK='NUL'"
$log = Sql "SELECT physical_name FROM sys.master_files WHERE database_id = DB_ID('$db') AND type = 1"; $data = Sql "SELECT physical_name FROM sys.master_files WHERE database_id = DB_ID('$db') AND type = 0"
try {
    Hold
    Step "grow the log" "ALTER DATABASE $db MODIFY FILE (NAME=${db}_log, SIZE=32MB)"
    Step "write and back up the log" "CREATE TABLE dbo.t (id int IDENTITY PRIMARY KEY, x char(100)); INSERT dbo.t SELECT TOP 2000 'a' FROM sys.all_columns; BACKUP LOG $db TO DISK='NUL'" $db
    Step "shrink the log" "DBCC SHRINKFILE(2, 8) WITH NO_INFOMSGS" $db
    Step "offline" "ALTER DATABASE $db SET OFFLINE WITH ROLLBACK IMMEDIATE"
    Step "online, file still held" "ALTER DATABASE $db SET ONLINE"
    "  state: " + (Sql "SELECT state_desc FROM sys.databases WHERE name = '$db'")
    Release
    if (-not $ok) { Step "online, file released" "ALTER DATABASE $db SET ONLINE" }
    "  state: " + (Sql "SELECT state_desc FROM sys.databases WHERE name = '$db'") + ", rows: " + (Sql "SELECT COUNT(*) FROM dbo.t" $db)
    Hold
    Step "drop, file held" "DROP DATABASE $db"
    "  log file still on disk: " + (Sql "SELECT file_exists FROM sys.dm_os_file_exists('$log')")
    Release
    "  log file still on disk: " + (Sql "SELECT file_exists FROM sys.dm_os_file_exists('$log')")
} finally {
    if ($tcp) { $tcp.Close() }
    if ((Sql "SELECT COUNT(*) FROM sys.databases WHERE name = '$db'") -gt 0) { Step "cleanup: online" "IF (SELECT state FROM sys.databases WHERE name = '$db') <> 0 ALTER DATABASE $db SET ONLINE"; Step "cleanup: drop" "DROP DATABASE $db" }
    foreach ($f in $log, $data) { if ($f -match "\\ce_stream_hold_tmp(_log)?\.[lm]df$" -and (Sql "SELECT CAST(file_exists AS int) FROM sys.dm_os_file_exists('$f')") -eq 1) { Step "cleanup: delete left-over $(Split-Path $f -Leaf)" "EXEC master.sys.xp_delete_files '$f'" } }
}
