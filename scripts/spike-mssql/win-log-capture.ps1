# Spike: images of a throwaway database's live log file, one per reuse of the
# log, for the offline tests of log-block-check.ps1. Bytes come from
# win-log-server.ps1. Creates and drops ce_stream_cap_tmp.
param([Parameter(Mandatory = $true)][ValidateSet("2022", "2025")][string] $Instance, [Parameter(Mandatory = $true)][string] $Token, [Parameter(Mandatory = $true)][string] $OutDir, [int] $Images = 6)
$ErrorActionPreference = "Stop"
$db = "ce_stream_cap_tmp"; $server = if ($Instance -eq "2022") { "localhost" } else { "localhost\MSSQL2025" }
function Connect($on) { $c = New-Object Data.SqlClient.SqlConnection "Server=$server;Database=$on;Integrated Security=true;Pooling=false"; $c.Open(); $c }
function Run($c, $q) { $k = $c.CreateCommand(); $k.CommandText = $q; $k.CommandTimeout = 90; $k.ExecuteScalar() }
function Ask($cmd) {
    $q = [Text.Encoding]::ASCII.GetBytes("$Token`t$cmd`n"); $net.Write($q, 0, $q.Length); $l = New-Object Text.StringBuilder
    while (($x = $net.ReadByte()) -ne 10) { if ($x -lt 0) { throw "runner closed" }; $null = $l.Append([char]$x) }
    $p = $l.ToString().Split("`t"); if ($p[0] -ne "OK") { throw $l.ToString() }
    $n = [int]$p[-1]; $b = New-Object byte[] $n; $g = 0; while ($g -lt $n) { $g += $net.Read($b, $g, $n - $g) }; $script:body = $b; $p[1]
}
$m = Connect "master"; $null = Run $m "CREATE DATABASE $db; ALTER DATABASE $db SET RECOVERY FULL; BACKUP DATABASE $db TO DISK='NUL'"
try {
    $c = Connect $db; $null = Run $c "CREATE TABLE dbo.t (id int IDENTITY PRIMARY KEY, n int NOT NULL, x varchar(400) NOT NULL)"
    $tcp = New-Object Net.Sockets.TcpClient "127.0.0.1", 14620; $net = $tcp.GetStream(); $id = (Ask "open`t$Instance`t${db}_log.ldf`traw").Split(" ")[0]
    for ($i = 1; $i -le $Images; $i++) {
        # Commits of mixed sizes, about one log file's worth, with log backups so the space is reused.
        $null = Run $c "SET NOCOUNT ON; DECLARE @i int = 0; WHILE @i < 6000 BEGIN INSERT dbo.t (n, x) SELECT TOP (1 + @i % 7) $i, REPLICATE(CHAR(65 + @i % 26), 20 + @i * 37 % 380) FROM sys.all_columns; IF @i % 500 = 0 BEGIN TRUNCATE TABLE dbo.t; CHECKPOINT; BACKUP LOG $db TO DISK='NUL' WITH NO_COMPRESSION; END; SET @i += 1; END; SELECT 1"
        $size = [long](Ask "size`t$id"); $f = [IO.File]::Create("$OutDir\log-$Instance-$i.bin")
        for ($o = 0L; $o -lt $size; $o += 1MB) { $null = Ask "read`t$id`t$o`t$([math]::Min(1MB, $size - $o))"; $f.Write($body, 0, $body.Length) }; $f.Close()
        "$Instance image ${i}: $($size / 1MB) MB, virtual log files: " + (Run $c "SELECT STRING_AGG(CONCAT(vlf_sequence_number, ':', vlf_parity), ' ') WITHIN GROUP (ORDER BY vlf_begin_offset) FROM sys.dm_db_log_info(DB_ID())")
    }
} finally { if ($tcp) { $tcp.Close() }; if ($c) { $c.Close() }; Start-Sleep -Milliseconds 300; $null = Run $m "DROP DATABASE $db"; $m.Close() }
