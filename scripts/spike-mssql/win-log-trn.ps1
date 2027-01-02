# Spike: does a log backup hold the same blocks as the live log, so that one
# parser reads both? Creates and drops ce_stream_trn_tmp; the .trn files go to
# -OutDir, which the SQL Server service account must be able to write, and are
# deleted at the end.
param([Parameter(Mandatory = $true)][ValidateSet("2022", "2025")][string] $Instance, [Parameter(Mandatory = $true)][string] $Token, [Parameter(Mandatory = $true)][string] $OutDir)
$ErrorActionPreference = "Stop"; $server = if ($Instance -eq "2022") { "localhost" } else { "localhost\MSSQL2025" }; . "$PSScriptRoot\win-log-lib.ps1"; $db = "ce_stream_trn_tmp"; $m = Connect "master"
Add-Type -TypeDefinition @'
using System; using System.Collections.Generic; using System.Text;
public static class Trn { public static string Scan(byte[] t, byte[] live, List<string> lsn, HashSet<long> mods) {
    // Every place in the backup where a whole block with a right checksum starts.
    var found = new Dictionary<string, long[]>(); for (long o = 0; o + 512 <= t.Length; o += 4) { if ((t[o] & 0x10) == 0 || t[o + 1] != 0 || BitConverter.ToUInt16(t, (int)o + 20) != 1) continue; uint s = BitConverter.ToUInt32(t, (int)o + 12), b = BitConverter.ToUInt32(t, (int)o + 16); int z; if (s == 0 || !typeof(LogCheckRef).IsVisible || !LogCheckRef.Marks(t, o, t.Length, s, b, out z)) continue; if (BitConverter.ToUInt32(t, (int)o + 24) != LogCheckRef.Sum(t, o, z)) continue; string k = s.ToString("x8") + ":" + b.ToString("x8"); if (!found.ContainsKey(k)) { found[k] = new[] { o, (long)z }; lsn.Add(k); mods.Add(o % 512); } }
    int same = 0, differ = 0, absent = 0; for (long v = 8192; v + 8192 < live.Length && live[v] == 0xAB; ) { long len = BitConverter.ToInt64(live, (int)v + 16); uint seq = BitConverter.ToUInt32(live, (int)v + 4); if (len <= 0) break; for (long o = v + 8192; ; ) { int z; if (!LogCheckRef.Marks(live, o, v + len, seq, (uint)((o - v) / 512), out z)) break; long[] f; if (!found.TryGetValue(seq.ToString("x8") + ":" + ((uint)((o - v) / 512)).ToString("x8"), out f)) absent++; else { bool eq = f[1] == z; for (int i = 0; eq && i < z; i++) eq = t[f[0] + i] == live[o + i]; if (eq) same++; else differ++; } o += z; } v += len; }
    return "blocks in the backup " + found.Count + "; of the live file's blocks, byte for byte the same " + same + ", different " + differ + ", not in this backup " + absent; } }
public static class LogCheckRef { static uint U(byte[] b, long i) { return BitConverter.ToUInt32(b, (int)i); }
  public static uint Sum(byte[] b, long o, int size) { uint r = 0; int n = size / 512; for (int s = 0; s < n; s++) { uint q = 0; for (int i = 0; i < 512; i += 4) if (s != 0 || i != 24) q ^= U(b, o + s * 512 + i); int k = (n - 1 - s) & 31; r ^= k == 0 ? q : (q << k) | (q >> (32 - k)); } return r; }
  public static bool Marks(byte[] b, long o, long end, uint seq, uint blk, out int size) { size = 0; if (o + 512 > end || o + 512 > b.Length) return false; int par = b[o] & 0xC0; if ((par != 0x40 && par != 0x80) || (b[o] & 0x10) == 0) return false; int z = BitConverter.ToUInt16(b, (int)o + 6); if (U(b, o + 12) != seq || U(b, o + 16) != blk || z == 0 || z % 512 != 0 || o + z > end || o + z > b.Length) return false; for (int s = 0, last = z / 512 - 1; s <= last; s++) if ((b[o + s * 512] & 0xD8) != (par | (s == 0 ? 0x10 : 0) | (s == last ? 8 : 0))) return false; size = z; return true; } }
'@
$files = @()
$null = Run $m "CREATE DATABASE $db; ALTER DATABASE $db SET RECOVERY FULL; BACKUP DATABASE $db TO DISK='NUL'"
try {
    $c = Connect $db; $null = Run $c "CREATE TABLE dbo.t (id int IDENTITY PRIMARY KEY, x varchar(800) NOT NULL)"
    $n = 0; foreach ($opt in "NO_COMPRESSION", "NO_COMPRESSION, CHECKSUM", "COMPRESSION") {
        $null = Run $c "SET NOCOUNT ON; DECLARE @i int = 0; WHILE @i < 1200 BEGIN INSERT dbo.t (x) VALUES (CAST(NEWID() AS char(36)) + REPLICATE('b', @i * 37 % 700)); SET @i += 1; END; SELECT 1"
        $tcp = Open-Runner; $id = Open-Log $tcp "${db}_log.ldf" "raw"; $live = Read-Log $tcp $id; $tcp.Close(); $n++; $f = "$OutDir\$Instance-ce_stream_trn_tmp_$n.trn"; $files += $f
        $w = [Diagnostics.Stopwatch]::StartNew(); $null = Run $m "BACKUP LOG $db TO DISK='$f' WITH INIT, FORMAT, $opt"; $ms = $w.ElapsedMilliseconds
        $t = [IO.File]::ReadAllBytes($f); $l = New-Object Collections.Generic.List[string]; $mod = New-Object Collections.Generic.HashSet[long]; $r = [Trn]::Scan($t, $live, $l, $mod)
        $h = Run $m "SELECT TOP 1 CONCAT(first_lsn, ' to ', last_lsn) FROM msdb.dbo.backupset WHERE database_name = '$db' AND type = 'L' ORDER BY backup_set_id DESC"
        "$Instance $opt, $([math]::Round($t.Length / 1KB)) KB in $ms ms: $r; first $(if ($l.Count) { $l[0] + ' last ' + $l[$l.Count - 1] }); offsets mod 512: $(($mod | Select-Object -First 4) -join ','); msdb: $h"
    }
} finally { if ($c) { $c.Close() }; Start-Sleep -Milliseconds 300; $null = Run $m "DROP DATABASE IF EXISTS $db"; foreach ($f in $files) { if (Test-Path $f) { Remove-Item $f } }; $m.Close() }
