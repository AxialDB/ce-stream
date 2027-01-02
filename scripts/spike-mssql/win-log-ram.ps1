# Spike: can a commit be acknowledged and still be only in memory, so that a
# read of the disk misses it? Commits one row at a time, then reads the log
# once at once, through win-log-server.ps1, and looks for the row's marker.
# Runs with normal commits and with delayed durability.
# Creates and drops ce_stream_ram_tmp.
param([Parameter(Mandatory = $true)][ValidateSet("2022", "2025")][string] $Instance, [ValidateSet("dup", "raw")][string] $Method = "raw", [Parameter(Mandatory = $true)][string] $Token, [int] $Rounds = 2000)
$ErrorActionPreference = "Stop"
$db = "ce_stream_ram_tmp"; $server = if ($Instance -eq "2022") { "localhost" } else { "localhost\MSSQL2025" }; $latin = [Text.Encoding]::GetEncoding(28591)
function Connect($on) { $c = New-Object Data.SqlClient.SqlConnection "Server=$server;Database=$on;Integrated Security=true;Pooling=false"; $c.Open(); $c }
function Run($c, $q) { $k = $c.CreateCommand(); $k.CommandText = $q; $k.CommandTimeout = 60; $k.ExecuteScalar() }
function Ask($cmd) {
    $q = [Text.Encoding]::ASCII.GetBytes("$Token`t$cmd`n"); $net.Write($q, 0, $q.Length); $l = New-Object Text.StringBuilder
    while (($x = $net.ReadByte()) -ne 10) { if ($x -lt 0) { throw "runner closed" }; $null = $l.Append([char]$x) }
    $p = $l.ToString().Split("`t"); if ($p[0] -ne "OK") { throw $l.ToString() }
    $n = [int]$p[-1]; $b = New-Object byte[] $n; $g = 0; while ($g -lt $n) { $g += $net.Read($b, $g, $n - $g) }; $script:body = $b; $p[1]
}
function Find($marker, $off, $len) { $null = Ask "read`t$id`t$off`t$len"; $i = $latin.GetString($body).IndexOf($marker, [StringComparison]::Ordinal); if ($i -ge 0) { $off + $i } else { -1 } }
function FindAnywhere($marker) { $size = [long](Ask "size`t$id"); for ($o = 0L; $o -lt $size; $o += 1MB) { $f = Find $marker $o (1MB + 4096); if ($f -ge 0) { return $f } }; -1 }
$m = Connect "master"; $null = Run $m "CREATE DATABASE $db; ALTER DATABASE $db SET RECOVERY FULL; BACKUP DATABASE $db TO DISK='NUL'"
try {
    $c = Connect $db; $null = Run $c "CREATE TABLE dbo.t (id int IDENTITY PRIMARY KEY, x char(72) NOT NULL)"
    $tcp = New-Object Net.Sockets.TcpClient "127.0.0.1", 14620; $tcp.NoDelay = $true; $net = $tcp.GetStream(); $id = (Ask "open`t$Instance`t${db}_log.ldf`t$Method").Split(" ")[0]
    foreach ($mode in "DISABLED", "FORCED") {
        $null = Run $m "ALTER DATABASE $db SET DELAYED_DURABILITY = $mode"
        $k = $c.CreateCommand(); $k.CommandText = "INSERT dbo.t (x) VALUES (@x)"; $par = $k.Parameters.Add("@x", [Data.SqlDbType]::Char, 72)
        $at = -1L; $hit = 0; $moved = 0; $absent = 0; $late = 0; $gaps = New-Object Collections.Generic.List[double]
        for ($i = 0; $i -lt $Rounds; $i++) {
            # Twice, because the first byte of each sector on disk is not data.
            $g = [guid]::NewGuid().ToString(); $par.Value = $g + $g; $null = $k.ExecuteNonQuery(); $w = [Diagnostics.Stopwatch]::StartNew()
            if ($at -ge 0) {
                $f = Find $g ($at -band -bnot 4095L) 131072; $gaps.Add($w.Elapsed.TotalMilliseconds)
                if ($f -ge 0) { $hit++; $at = $f; continue }
            }
            # The first round, the log moved to another part of the file, or not on disk.
            $f = FindAnywhere $g; if ($f -ge 0) { if ($at -ge 0) { $moved++ }; $at = $f; continue }
            $absent++
            $null = Run $c "EXEC sys.sp_flush_log"; $f = FindAnywhere $g; if ($f -ge 0) { $late++; $at = $f }
        }
        $s = $gaps | Sort-Object
        "$Instance $Method delayed durability ${mode}: $Rounds commits; there at the first read $hit, found by a second look $moved, not on disk $absent (of which on disk after sp_flush_log $late); read finished after commit, ms: median $([math]::Round($s[[int]($s.Count / 2)], 2)) max $([math]::Round($s[-1], 2))"
    }
} finally { if ($tcp) { $tcp.Close() }; if ($c) { $c.Close() }; Start-Sleep -Milliseconds 300; $null = Run $m "DROP DATABASE $db"; $m.Close() }
