# Spike: is the block checksum there with PAGE_VERIFY off? Creates and drops ce_stream_sum_tmp.
param([Parameter(Mandatory = $true)][ValidateSet("2022", "2025")][string] $Instance, [Parameter(Mandatory = $true)][string] $Token)
$ErrorActionPreference = "Stop"; $server = if ($Instance -eq "2022") { "localhost" } else { "localhost\MSSQL2025" }; . "$PSScriptRoot\win-log-lib.ps1"; $db = "ce_stream_sum_tmp"; $m = Connect "master"
foreach ($v in "CHECKSUM", "TORN_PAGE_DETECTION", "NONE") {
    $null = Run $m "CREATE DATABASE $db; ALTER DATABASE $db SET RECOVERY FULL; ALTER DATABASE $db SET PAGE_VERIFY $v; BACKUP DATABASE $db TO DISK='NUL'"
    try { $c = Connect $db; $from = Run $c "CREATE TABLE dbo.t (id int IDENTITY PRIMARY KEY, x varchar(800)); SELECT CAST(PARSENAME(REPLACE(log_end_lsn, ':', '.'), 2) AS varchar(20)) FROM sys.dm_db_log_stats(DB_ID())"; $null = Run $c "SET NOCOUNT ON; DECLARE @i int = 0; WHILE @i < 1000 BEGIN INSERT dbo.t (x) VALUES (REPLICATE('q', @i % 700)); SET @i += 1; END; SELECT 1"
        $tcp = Open-Runner; $id = Open-Log $tcp "${db}_log.ldf" "raw"; $a = Read-Log $tcp $id; $w = @([LogCheck]::Walk($a, $false) | Select-Object -Last 900); "$Instance PAGE_VERIFY ${v}: last $($w.Count) blocks, field is 0 in $(@($w | Where-Object { $_.Sum -eq 0 }).Count), checksum right in $(@($w | Where-Object { [LogCheck]::Good($a, $_) }).Count)" }
    finally { if ($tcp) { $tcp.Close() }; if ($c) { $c.Close() }; Start-Sleep -Milliseconds 300; $null = Run $m "DROP DATABASE $db" }
}; $m.Close()
