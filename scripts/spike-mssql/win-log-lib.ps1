# Spike: shared by the win-log-*.ps1 tests. A client of win-log-server.ps1, and
# the checks on one log block: sector marks, own position, and checksum.
$latin = [Text.Encoding]::GetEncoding(28591)
function Connect($on) { $c = New-Object Data.SqlClient.SqlConnection "Server=$server;Database=$on;Integrated Security=true;Pooling=false"; $c.Open(); $c }
function Run($c, $q) { $k = $c.CreateCommand(); $k.CommandText = $q; $k.CommandTimeout = 90; $k.ExecuteScalar() }
function Try-Run($c, $q) { try { $null = Run $c $q; "" } catch { $e = $_.Exception; while ($e.InnerException) { $e = $e.InnerException }; ($e.Errors | ForEach-Object { $_.Number }) -join "," } }
function Open-Runner { $t = New-Object Net.Sockets.TcpClient "127.0.0.1", 14620; $t.NoDelay = $true; $t }
function Ask($tcp, $cmd) {
    $net = $tcp.GetStream(); $q = [Text.Encoding]::ASCII.GetBytes("$Token`t$cmd`n"); $net.Write($q, 0, $q.Length); $l = New-Object Text.StringBuilder
    while (($x = $net.ReadByte()) -ne 10) { if ($x -lt 0) { throw "runner closed" }; $null = $l.Append([char]$x) }
    $p = $l.ToString().Split("`t"); $n = [int]$p[-1]; $b = New-Object byte[] $n; $g = 0; while ($g -lt $n) { $g += $net.Read($b, $g, $n - $g) }
    if ($p[0] -ne "OK") { throw $l.ToString() }; $script:body = $b; $p[1]
}
function Open-Log($tcp, $file, $method) { (Ask $tcp "open`t$Instance`t$file`t$method").Split(" ")[0] }
function Read-Log($tcp, $id) { $size = [long](Ask $tcp "size`t$id"); $all = New-Object byte[] $size; for ($o = 0L; $o -lt $size; $o += 1MB) { $null = Ask $tcp "read`t$id`t$o`t$([math]::Min(1MB, $size - $o))"; [Array]::Copy($body, 0, $all, $o, $body.Length) }; , $all }
Add-Type -TypeDefinition @'
using System; using System.Collections.Generic;
public class LogBlock { public uint Seq, Blk, Sum; public long Off; public int Size; public string Lsn { get { return Seq.ToString("x8") + ":" + Blk.ToString("x8"); } } }
public static class LogCheck {
    static uint U(byte[] b, long i) { return BitConverter.ToUInt32(b, (int)i); }
    // The page checksum, over the block as it lies on disk: each sector's xor,
    // rotated by its distance from the last sector. The field itself counts as 0.
    public static uint Sum(byte[] b, long o, int size) {
        uint r = 0; int n = size / 512; for (int s = 0; s < n; s++) { uint q = 0; for (int i = 0; i < 512; i += 4) if (s != 0 || i != 24) q ^= U(b, o + s * 512 + i); int k = (n - 1 - s) & 31; r ^= k == 0 ? q : (q << k) | (q >> (32 - k)); } return r;
    }
    // What the reader checked until now: the sector marks and the block's own position.
    public static bool Marks(byte[] b, long o, long end, uint seq, uint blk, out int size) {
        size = 0; if (o + 512 > end || o + 512 > b.Length) return false; int par = b[o] & 0xC0; if ((par != 0x40 && par != 0x80) || (b[o] & 0x10) == 0) return false;
        int z = BitConverter.ToUInt16(b, (int)o + 6); if (U(b, o + 12) != seq || U(b, o + 16) != blk || BitConverter.ToUInt16(b, (int)o + 20) != 1 || z == 0 || z % 512 != 0 || o + z > end || o + z > b.Length) return false;
        for (int s = 0, last = z / 512 - 1; s <= last; s++) if ((b[o + s * 512] & 0xD8) != (par | (s == 0 ? 0x10 : 0) | (s == last ? 8 : 0))) return false; size = z; return true;
    }
    public static bool Good(byte[] b, LogBlock x) { return U(b, x.Off + 24) == Sum(b, x.Off, x.Size); }
    // Blocks of each virtual log file in the order written, up to the first that does not pass.
    public static List<LogBlock> Walk(byte[] d, bool checksum) {
        var l = new List<LogBlock>(); for (long v = 8192; v + 8192 < d.Length && d[v] == 0xAB; ) { long len = BitConverter.ToInt64(d, (int)v + 16); uint seq = U(d, v + 4); if (len <= 0) break;
            for (long o = v + 8192; ; ) { int z; if (!Marks(d, o, v + len, seq, (uint)((o - v) / 512), out z)) break; var x = new LogBlock { Seq = seq, Blk = (uint)((o - v) / 512), Off = o, Size = z, Sum = U(d, o + 24) }; if (checksum && !Good(d, x)) break; l.Add(x); o += z; } v += len; } return l;
    }
    // Tears: some sectors of a block, never all, still hold what an older image had there, or zeros.
    public static string Tear(byte[] now, byte[] old, int seed, int perBlock) {
        var rnd = new Random(seed); int n = 0, marks = 0, sum = 0, intact = 0, good = 0; foreach (var x in Walk(now, false)) { intact++; if (Good(now, x)) good++; int s = x.Size / 512; if (s < 2) continue;
            for (int t = 0; t < perBlock; t++) { var b = new byte[x.Size]; Array.Copy(now, x.Off, b, 0, x.Size); int keep = rnd.Next(s), mode = rnd.Next(3), cut = rnd.Next(1, s); bool changed = false;
                for (int i = 0; i < s; i++) { bool lost = i != keep && (mode == 0 ? i >= cut : mode == 1 ? i < cut : rnd.Next(2) == 0); if (!lost) continue; for (int j = 0; j < 512; j++) { byte y = old == null ? (byte)0 : old[x.Off + i * 512 + j]; if (b[i * 512 + j] != y) { b[i * 512 + j] = y; changed = true; } } }
                if (!changed) continue; n++; int z; if (Marks(b, 0, b.Length, x.Seq, x.Blk, out z)) { marks++; if (z != x.Size || Good(b, new LogBlock { Off = 0, Size = z })) sum++; } } }
        return "whole blocks " + intact + ", checksum right " + good + "; torn " + n + ", passed the sector marks " + marks + ", passed marks and checksum " + sum;
    }
    // A later block on disk before an earlier one: what the walk returns past the hole.
    public static string Hole(byte[] now, int seed, int rounds) {
        var rnd = new Random(seed); var all = Walk(now, true); int past = 0; for (int r = 0; r < rounds; r++) { var x = all[rnd.Next(all.Count)]; var d = (byte[])now.Clone(); Array.Clear(d, (int)x.Off, x.Size); foreach (var y in Walk(d, true)) if (y.Seq == x.Seq && y.Blk >= x.Blk) past++; }
        return "holes " + rounds + ", blocks returned past a hole " + past;
    }
}
'@
