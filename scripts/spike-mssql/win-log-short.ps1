# Spike: does a reader that opens, reads and closes on every poll still get in
# the way of offline/online and drop? Creates and drops ce_stream_short_tmp.
param([Parameter(Mandatory = $true)][ValidateSet("2022", "2025")][string] $Instance, [ValidateSet("dup", "raw")][string] $Method = "dup", [Parameter(Mandatory = $true)][string] $Token, [int] $PollMs = 50, [int] $Seconds = 18, [switch] $Poller)
$ErrorActionPreference = "Stop"; $server = if ($Instance -eq "2022") { "localhost" } else { "localhost\MSSQL2025" }; . "$PSScriptRoot\win-log-lib.ps1"; $db = "ce_stream_short_tmp"
if ($Poller) {
    $tcp = Open-Runner; $held = New-Object Collections.Generic.List[double]; $miss = 0; $end = [DateTime]::UtcNow.AddSeconds($Seconds + 3); "ready"
    while ([DateTime]::UtcNow -lt $end) {
        $w = [Diagnostics.Stopwatch]::StartNew(); $id = $null
        try { $id = Open-Log $tcp "${db}_log.ldf" $Method; $null = Ask $tcp "read`t$id`t8192`t65536" } catch { $miss++ } finally { if ($id) { $null = Ask $tcp "close`t$id"; $held.Add($w.Elapsed.TotalMilliseconds) } }
        Start-Sleep -Milliseconds $PollMs
    }
    $s = @($held | Sort-Object); "polls $($s.Count), found nothing to open $miss; open, read and close, ms: median $([math]::Round($s[[int]($s.Count / 2)], 2)), 95% under $([math]::Round($s[[int]($s.Count * 0.95)], 2))"; return
}
$m = Connect "master"; $rnd = New-Object Random 7
$create = "CREATE DATABASE $db; SELECT physical_name FROM sys.master_files WHERE database_id = DB_ID('$db') AND type = 1"
$log = Run $m $create; $out = [IO.Path]::GetTempFileName()
$p = Start-Process powershell.exe -PassThru -WindowStyle Hidden -RedirectStandardOutput $out -ArgumentList "-NoProfile -ExecutionPolicy Bypass -File `"$PSCommandPath`" -Instance $Instance -Method $Method -Token $Token -PollMs $PollMs -Seconds $Seconds -Poller"
$on = 0; $onFail = 0; $retry = 0; $drop = 0; $left = 0; $codes = @{}
try {
    while (-not (Get-Content $out)) { Start-Sleep -Milliseconds 100 }
    $end = [DateTime]::UtcNow.AddSeconds($Seconds)
    while ([DateTime]::UtcNow -lt $end) {
        Start-Sleep -Milliseconds $rnd.Next(60); $null = Run $m "ALTER DATABASE $db SET OFFLINE WITH ROLLBACK IMMEDIATE"; $on++
        $e = Try-Run $m "ALTER DATABASE $db SET ONLINE"; if ($e) { $onFail++; $codes[$e] = 1; $n = 0; do { $n++; Start-Sleep -Milliseconds 20; $e = Try-Run $m "ALTER DATABASE $db SET ONLINE" } while ($e -and $n -lt 50); $retry = [math]::Max($retry, $n) }
        Start-Sleep -Milliseconds $rnd.Next(60); $e = Try-Run $m "DROP DATABASE $db"; $drop++; if ($e) { $codes[$e] = 1 }
        if ((Run $m "SELECT CAST(file_exists AS int) FROM sys.dm_os_file_exists('$log')") -eq 1) { $left++; Start-Sleep -Milliseconds 100; if ($log -match "\\ce_stream_short_tmp_log\.ldf$") { $null = Run $m "EXEC master.sys.xp_delete_files '$log'" } }
        $null = Run $m $create
    }
} finally { $p.WaitForExit(8000) | Out-Null; $null = Try-Run $m "IF (SELECT state FROM sys.databases WHERE name = '$db') <> 0 ALTER DATABASE $db SET ONLINE"; $null = Try-Run $m "DROP DATABASE IF EXISTS $db"; $m.Close() }
"$Instance $Method every $PollMs ms: online $on, failed $onFail (worked after at most $retry tries); drop $drop, log file left behind $left; errors: $($codes.Keys -join ' | '); $((Get-Content $out)[-1])"; Remove-Item $out
