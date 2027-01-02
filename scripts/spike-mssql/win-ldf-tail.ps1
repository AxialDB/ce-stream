# Spike: tail a live SQL Server log file on Windows. The same parser as
# ldf_tail.py; the bytes come from win-log-server.ps1, which needs the rights.
#   -Mode compare  every record against fn_dblog, for the database -Database
#   -Mode serve    keys for keys-batch.ps1 on 127.0.0.1:-Port, one client
#   -Mode speed    how fast the log can be read, and how soon a commit shows
#   -Mode load     eight writers with and without a reader, and a bulk load
#   -Mode why      what in the reader slows writers: its reads, or its CPU
#   -Short         open and close the file on every poll
#   -Mode effects  grow, shrink, offline, online, and drop with the file held;
#                  creates and drops ce_stream_wine_tmp itself
param(
    [Parameter(Mandatory = $true)][ValidateSet("compare", "serve", "speed", "load", "why", "effects")][string] $Mode,
    [Parameter(Mandatory = $true)][ValidateSet("2022", "2025")][string] $Instance,
    [Parameter(Mandatory = $true)][string] $Database,
    [ValidateSet("dup", "raw")][string] $Method = "dup",
    [Parameter(Mandatory = $true)][string] $Token,
    [int] $Port = 14510,
    [switch] $Short
)
$ErrorActionPreference = "Stop"
Add-Type -ReferencedAssemblies System.Data, System.Xml -TypeDefinition @'
using System;
using System.Collections.Generic;
using System.Data.SqlClient;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;

public class Remote {
    NetworkStream ns; string token, id, open; public string Info; public bool Short;
    public Remote(string tok, string inst, string file, string method) {
        var c = new TcpClient("127.0.0.1", 14620); c.NoDelay = true; ns = c.GetStream(); token = tok; open = "open\t" + inst + "\t" + file + "\t" + method; Begin();
    }
    // With Short the file is held only inside Begin and End, once for each poll.
    public void Begin() { if (id != null) return; Info = Head(open); id = Info.Split(' ')[0]; }
    public void End() { if (!Short || id == null) return; Head("close\t" + id); id = null; }
    byte[] body; string Head(string cmd) {
        var q = Encoding.ASCII.GetBytes(token + "\t" + cmd + "\n"); ns.Write(q, 0, q.Length);
        var l = new StringBuilder(); int x; while ((x = ns.ReadByte()) != 10) { if (x < 0) throw new Exception("log server closed"); l.Append((char)x); }
        var p = l.ToString().Split('\t'); int n = int.Parse(p[p.Length - 1]), g = 0; body = new byte[n]; while (g < n) g += ns.Read(body, g, n - g);
        if (p[0] != "OK") throw new Exception(l.ToString()); return p[1];
    }
    public long Size() { return long.Parse(Head("size\t" + id)); }
    public byte[] Read(long off, int len) { Head("read\t" + id + "\t" + off + "\t" + len); return body; }
}

public class Tail {
    public class Row { public string Lsn, Op, Ctx; public long Rowset; public int Flags; public byte[] C0, C2; }
    public class Tx { public string Commit, Begin, Name; public string Id; public List<Row> Rows = new List<Row>(); }
    readonly Remote f; readonly Dictionary<uint, long[]> vlfs = new Dictionary<uint, long[]>();
    uint seq; long blk = -1; long lastSize; int window = 65536; public int Torn, Remaps; public long Bytes;
    public Dictionary<string, Tx> Open = new Dictionary<string, Tx>(); public List<Tx> Done = new List<Tx>();
    public Dictionary<long, int[]> Rowsets = new Dictionary<long, int[]>();
    public Action<string, byte[]> Each; public bool ReadOnly;
    static readonly Dictionary<byte, string> Ops = new Dictionary<byte, string> { { 2, "LOP_INSERT_ROWS" }, { 3, "LOP_DELETE_ROWS" }, { 4, "LOP_MODIFY_ROW" }, { 6, "LOP_MODIFY_COLUMNS" } };
    public Tail(Remote r) { f = r; }
    static ushort U16(byte[] b, int i) { return BitConverter.ToUInt16(b, i); }
    static string L(uint s, long b, int k) { return s.ToString("x8") + ":" + b.ToString("x8") + ":" + k.ToString("x4"); }
    void Map() {
        long size = f.Size(), off = 8192; vlfs.Clear(); Remaps++;
        while (off < size) {
            var h = f.Read(off, 64); if (h.Length < 64 || h[0] != 0xAB || BitConverter.ToInt64(h, 24) != off || BitConverter.ToInt64(h, 16) <= 0) break;
            uint s = BitConverter.ToUInt32(h, 4); long len = BitConverter.ToInt64(h, 16); if (s != 0) vlfs[s] = new[] { off, len }; off += len;
        }
        lastSize = size;
    }
    // One whole block out of a window, or null: not there yet, or half written.
    byte[] Block(byte[] w, int at, long len, out int size) {
        size = 0; if (at + 72 > w.Length || blk * 512 + 512 > len) return null;
        int par = w[at] & 0xC0; if ((par != 0x40 && par != 0x80) || (w[at] & 0x10) == 0) return null;
        size = U16(w, at + 6);
        if (BitConverter.ToUInt32(w, at + 12) != seq || BitConverter.ToUInt32(w, at + 16) != blk || U16(w, at + 20) != 1 || size == 0 || size % 512 != 0) { size = 0; return null; }
        if (at + size > w.Length) return null;
        int last = size / 512 - 1; for (int s = 0; s <= last; s++) if ((w[at + s * 512] & 0xD8) != (par | (s == 0 ? 0x10 : 0) | (s == last ? 8 : 0))) { Torn++; size = 0; return null; }
        var b = new byte[size]; Array.Copy(w, at, b, 0, size); for (int s = 0; s <= last; s++) b[s * 512] = b[size - 1 - s]; return b;
    }
    public string Advance() { f.Begin(); try { return Step(); } finally { f.End(); } }
    string Step() {
        if (blk < 0) { Map(); seq = vlfs.Keys.Min(); blk = 16; }
        while (true) {
            if (!vlfs.ContainsKey(seq)) { Map(); if (!vlfs.ContainsKey(seq)) throw new Exception("history lost at " + L(seq, blk, 1)); }
            var v = vlfs[seq]; long left = v[1] - blk * 512; bool any = false;
            if (left >= 512) {
                var w = f.Read(v[0] + blk * 512, (int)Math.Min(left, window)); Bytes += w.Length; int at = 0, size; byte[] b;
                while ((b = Block(w, at, v[1], out size)) != null) { Records(b); at += size; blk += size / 512; any = true; }
                // Room for a whole block was left and none was there: this is the end for now.
                bool caughtUp = any && w.Length - at > 61440; window = caughtUp ? 65536 : any ? Math.Min(window * 2, 1 << 20) : window;
                if (caughtUp) return L(seq, blk, 1);
            }
            if (any) continue;
            // Nothing new here. Move on only when the engine has: the next file is in use.
            Map(); long[] v2; if (!vlfs.TryGetValue(seq, out v2)) throw new Exception("history lost at " + L(seq, blk, 1));
            if (!vlfs.ContainsKey(seq + 1)) return L(seq, blk, 1);
            if (left >= 512) { var w = f.Read(v[0] + blk * 512, (int)Math.Min(left, 262144)); int size; if (Block(w, 0, v[1], out size) != null) continue; }
            seq++; blk = 16;
        }
    }
    static List<byte[]> Contents(byte[] r) {
        int fix = U16(r, 2), n = U16(r, fix), at = (fix + 2 + 2 * n + 3) & ~3; var o = new List<byte[]>();
        for (int i = 0; i < n; i++) { int len = U16(r, fix + 2 + 2 * i); var p = new byte[Math.Max(0, Math.Min(len, r.Length - at))]; if (p.Length > 0) Array.Copy(r, at, p, 0, p.Length); o.Add(p); at = (at + len + 3) & ~3; } return o;
    }
    void Records(byte[] b) {
        if (ReadOnly) return;
        int count = U16(b, 2), used = U16(b, 4);
        for (int k = 1; k <= count; k++) {
            int s = U16(b, used - 2 * k), e = k < count ? U16(b, used - 2 * (k + 1)) : used - 2 * count; var r = new byte[e - s]; Array.Copy(b, s, r, 0, r.Length); string lsn = L(seq, blk, k);
            if (Each != null) { Each(lsn, r); continue; }
            byte op = r[22], cx = r[23]; string tx = BitConverter.ToUInt32(r, 16).ToString("x") + ":" + U16(r, 20).ToString("x"); Tx t;
            if (op == 0x80) { var c = Contents(r); Open[tx] = new Tx { Begin = lsn, Id = tx, Name = c.Count > 0 ? Encoding.Unicode.GetString(c[0]).TrimEnd('\0') : "" }; }
            else if (op == 0x82) Open.Remove(tx);
            else if (op == 0x81) { if (Open.TryGetValue(tx, out t)) { Open.Remove(tx); t.Commit = lsn; Done.Add(t); } }
            else if (op == 2 && cx == 2 && BitConverter.ToInt64(r, 48) == 327680) { var c = Contents(r)[0]; Rowsets[BitConverter.ToInt64(c, 4)] = new[] { BitConverter.ToInt32(c, 13), BitConverter.ToInt32(c, 17) }; }
            else if (Ops.ContainsKey(op) && (cx == 2 || cx == 19) && Open.TryGetValue(tx, out t)) { var c = Contents(r); t.Rows.Add(new Row { Lsn = lsn, Op = Ops[op], Ctx = cx == 2 ? "LCX_CLUSTERED" : "LCX_MARK_AS_GHOST", Rowset = BitConverter.ToInt64(r, 48), Flags = U16(r, 14), C0 = c.Count > 0 ? c[0] : new byte[0], C2 = c.Count > 2 ? c[2] : new byte[0] }); }
        }
    }
}

public static class WinLdf {
    static string Hex(byte[] b) { return BitConverter.ToString(b).Replace("-", "").ToLowerInvariant(); }
    static SqlConnection Sql(string srv, string db) { var c = new SqlConnection("Server=" + srv + ";Database=" + db + ";Integrated Security=true;Pooling=false"); c.Open(); return c; }
    static object One(SqlConnection c, string q) { using (var k = new SqlCommand(q, c)) { k.CommandTimeout = 100; return k.ExecuteScalar(); } }

    public static void Compare(string srv, string db, Remote r) {
        var file = new Dictionary<string, byte[]>(); var t = new Tail(r); t.Each = (l, b) => file[l] = b;
        int n = 0, both = 0, same = 0; string first = null, lastFn = "", miss = "";
        using (var c = Sql(srv, db)) {
            One(c, "EXEC sys.sp_flush_log; SELECT 1"); var fn = new List<KeyValuePair<string, byte[]>>();
            using (var k = new SqlCommand("SELECT LOWER([Current LSN]), [Log Record] FROM sys.fn_dblog(NULL,NULL)", c)) { k.CommandTimeout = 100; using (var q = k.ExecuteReader()) while (q.Read()) fn.Add(new KeyValuePair<string, byte[]>(q.GetString(0), (byte[])q.GetValue(1))); }
            string end = t.Advance();
            foreach (var x in fn) {
                n++; if (string.CompareOrdinal(x.Key, lastFn) > 0) lastFn = x.Key; byte[] b; if (!file.TryGetValue(x.Key, out b)) { if (miss == "") miss = x.Key; continue; }
                both++; int m = Math.Min(b.Length, x.Value.Length); bool ok = b.Length >= x.Value.Length - 8; for (int i = 2; ok && i < m; i++) ok = b[i] == x.Value[i]; if (ok) same++; else if (first == null) first = x.Key + " fn=" + Hex(x.Value) + " file=" + Hex(b);
            }
            Console.WriteLine("compare " + db + ": fn_dblog=" + n + " in_the_file=" + both + " identical=" + same + " file_only=" + (file.Count - both) + " file_end=" + end + " fn_last=" + lastFn + (miss == "" ? "" : " FIRST MISSING " + miss) + (first == null ? "" : " FIRST DIFFERENT " + first));
        }
    }
    public static void Serve(Remote r, int port) {
        var t = new Tail(r); t.Advance(); var l = new TcpListener(IPAddress.Loopback, port); l.Start(); Console.WriteLine("ready"); Console.Out.Flush();
        using (var c = l.AcceptTcpClient()) { l.Stop(); c.NoDelay = true; var rd = new StreamReader(c.GetStream()); var w = new StreamWriter(c.GetStream()); w.NewLine = "\n"; string line;
            while ((line = rd.ReadLine()) != null) {
                var p = line.Split('\t'); string end = t.Advance();
                if (p[0] == "commits") {
                    foreach (var x in t.Rowsets) w.WriteLine("M\t" + x.Key + "\t" + x.Value[0] + "\t" + x.Value[1]);
                    int i = t.Done.Count; while (i > 0 && string.CompareOrdinal(t.Done[i - 1].Commit, p[2].ToLowerInvariant()) >= 0) i--;
                    for (; i < t.Done.Count; i++) { var d = t.Done[i]; w.WriteLine("T\t" + d.Commit + "\t" + d.Begin + "\t" + d.Id + "\t" + d.Name); foreach (var y in d.Rows) w.WriteLine("R\t" + y.Lsn + "\t" + y.Op + "\t" + y.Ctx + "\t" + y.Rowset + "\t" + (y.Flags & 1) + "\t" + Hex(y.C0) + "\t" + Hex(y.C2)); }
                }
                w.WriteLine("E\t" + end + "\t" + end + "\t" + t.Torn); w.Flush();
            } }
        Console.WriteLine("bytes read=" + t.Bytes + " half written=" + t.Torn);
    }
    static int Writers(string srv, string db, int n, double seconds) {
        int total = 0; var ts = Enumerable.Range(0, n).Select(i => { var t = new Thread(() => { using (var c = Sql(srv, db)) { int k = (int)One(c, "SET NOCOUNT ON; DECLARE @e datetime2 = DATEADD(millisecond, " + (int)(seconds * 1000) + ", SYSUTCDATETIME()), @n int = 0; WHILE SYSUTCDATETIME() < @e BEGIN UPDATE dbo.l SET v += 1 WHERE id = " + i + " * 1000 + 1 + @n % 1000; SET @n += 1; END; SELECT @n"); Interlocked.Add(ref total, k); } }); t.Start(); return t; }).ToList(); foreach (var t in ts) t.Join(); return (int)(total / seconds);
    }
    public static void Load(string srv, string db, Remote r) {
        using (var c = Sql(srv, db)) {
            One(c, "DROP TABLE IF EXISTS dbo.l; CREATE TABLE dbo.l (id int PRIMARY KEY, v int NOT NULL, note char(150) NOT NULL); INSERT dbo.l SELECT TOP 8000 ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 0, 'x' FROM sys.all_columns; IF (SELECT size FROM sys.database_files WHERE file_id = 2) < 131072 ALTER DATABASE " + db + " MODIFY FILE (NAME=" + db + "_log, SIZE=1024MB); SELECT 1");
            var t = new Tail(r); t.Advance(); Writers(srv, db, 8, 1);
            foreach (int pause in new[] { -1, 1, 10, 50, 200, -1, 1, 10, 50, 200, -1, 1, 10, 50, 200 }) {
                One(c, "BACKUP LOG " + db + " TO DISK='NUL'; SELECT 1"); t.Advance(); t.Done.Clear(); bool stop = false; int polls = 0; long b0 = t.Bytes; int torn0 = t.Torn; Exception bad = null;
                var rd = new Thread(() => { try { while (!stop) { t.Advance(); polls++; if (pause > 0) Thread.Sleep(pause); } } catch (Exception e) { bad = e; } }); if (pause >= 0) rd.Start();
                int tps = Writers(srv, db, 8, 2); stop = true; if (pause >= 0) rd.Join(); if (bad != null) throw bad;
                t.Advance(); int rows = t.Done.SelectMany(d => d.Rows).Count(x => x.Op.StartsWith("LOP_MODIFY")); int want = tps * 2;
                Console.WriteLine((pause < 0 ? "no reader          " : pause == 0 ? "reader without pause" : "reader every " + pause + " ms ") + " transactions/s=" + tps + (pause < 0 ? "" : " polls=" + polls + " MB_read=" + (t.Bytes - b0) / 1048576 + " half_written_blocks=" + (t.Torn - torn0)) + " updates_seen=" + rows + " of about " + want);
            }
            One(c, "BACKUP LOG " + db + " TO DISK='NUL'; SELECT 1"); t.Advance(); t.Done.Clear(); long s0 = t.Bytes; var sw = Stopwatch.StartNew(); double done = 0;
            var w = new Thread(() => { using (var d = Sql(srv, db)) One(d, "SET NOCOUNT ON; DROP TABLE IF EXISTS dbo.bulk1; CREATE TABLE dbo.bulk1 (id int PRIMARY KEY, note char(200) NOT NULL); INSERT dbo.bulk1 SELECT TOP 1500000 ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 'x' FROM sys.all_columns a CROSS JOIN sys.all_columns b; SELECT 1"); done = sw.Elapsed.TotalSeconds; }); w.Start();
            while (!t.Done.Any(d => d.Rows.Count >= 1500000) && sw.Elapsed.TotalSeconds < 40) t.Advance(); w.Join(); var big = t.Done.FirstOrDefault(d => d.Rows.Count >= 1500000);
            Console.WriteLine("bulk insert of 1500000 rows: committed after s=" + done.ToString("F1") + " fully read after s=" + sw.Elapsed.TotalSeconds.ToString("F1") + " log MB=" + (t.Bytes - s0) / 1048576 + " rows seen=" + (big == null ? "NOT ALL" : big.Rows.Count.ToString()) + " half_written_blocks=" + t.Torn);
            One(c, "DROP TABLE dbo.bulk1; DROP TABLE dbo.l; SELECT 1");
        }
    }
    public static void Make(string srv, string db) {
        using (var c = Sql(srv, "master")) One(c, "CREATE DATABASE " + db + "; ALTER DATABASE " + db + " SET RECOVERY FULL; BACKUP DATABASE " + db + " TO DISK='NUL'; SELECT 1");
        using (var c = Sql(srv, db)) One(c, "CREATE TABLE dbo.t (id int IDENTITY PRIMARY KEY, x char(100) NOT NULL); INSERT dbo.t SELECT TOP 500 'a' FROM sys.all_columns; SELECT 1");
    }
    public static void Effects(string srv, string db, Remote r) {
        var t = new Tail(r); t.Advance();
        Action<string, string, string> step = (name, on, q) => { var sw = Stopwatch.StartNew(); string res = "ok"; try { using (var c = Sql(srv, on)) One(c, q); } catch (SqlException e) { res = "SQL ERROR " + string.Join(" / ", e.Errors.Cast<SqlError>().Select(x => x.Number + " " + x.Message)); }
            string read; try { read = "reader at " + t.Advance() + " of " + db + " file size " + r.Size() / 1048576 + " MB"; } catch (Exception e) { read = "reader: " + e.Message; } Console.WriteLine(name + ": " + res + " in " + sw.ElapsedMilliseconds + " ms; " + read); };
        Func<string, string> ins = v => "INSERT dbo.t SELECT TOP 400 '" + v + "' FROM sys.all_columns; SELECT 1";
        step("insert", db, ins("b"));
        step("grow the log to 64 MB", db, "ALTER DATABASE " + db + " MODIFY FILE (NAME=" + db + "_log, SIZE=64MB); SELECT 1");
        step("fill it", db, "DECLARE @i int = 0; WHILE @i < 60 BEGIN INSERT dbo.t SELECT TOP 2000 'c' FROM sys.all_columns; SET @i += 1; END; SELECT 1");
        step("log backup", db, "BACKUP LOG " + db + " TO DISK='NUL'; SELECT 1"); step("insert", db, ins("d"));
        step("shrink the log", db, "DBCC SHRINKFILE(2, 8) WITH NO_INFOMSGS; SELECT 1"); step("insert", db, ins("e"));
        // The active part has to leave the end of the file first, reader or not.
        step("log backup", db, "BACKUP LOG " + db + " TO DISK='NUL'; SELECT 1"); step("shrink again", db, "DBCC SHRINKFILE(2, 8) WITH NO_INFOMSGS; SELECT 1"); step("insert", db, ins("g"));
        step("offline", "master", "ALTER DATABASE " + db + " SET OFFLINE WITH ROLLBACK IMMEDIATE; SELECT 1"); step("online", "master", "ALTER DATABASE " + db + " SET ONLINE; SELECT 1"); step("insert", db, ins("f"));
        int rows = t.Done.Where(d => d.Name == "INSERT").Sum(d => d.Rows.Count(x => x.Op == "LOP_INSERT_ROWS")); int sql; using (var c = Sql(srv, db)) sql = (int)One(c, "SELECT COUNT(*) FROM dbo.t"); Console.WriteLine("rows inserted: in the table " + sql + ", read from the log " + rows);
        SqlConnection.ClearAllPools(); step("drop", "master", "DROP DATABASE " + db + "; SELECT 1");
    }
    public static void Why(string srv, string db, Remote r) {
        using (var c = Sql(srv, db)) {
            One(c, "DROP TABLE IF EXISTS dbo.l; CREATE TABLE dbo.l (id int PRIMARY KEY, v int NOT NULL, note char(150) NOT NULL); INSERT dbo.l SELECT TOP 8000 ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 0, 'x' FROM sys.all_columns; SELECT 1");
            var t = new Tail(r); t.Advance(); Writers(srv, db, 8, 1);
            for (int round = 0; round < 3; round++) foreach (string kind in new[] { "nothing", "tail every 50 ms", "tail every 50 ms, do not parse", "read 1 MB of old log every 10 ms", "keep one core busy" }) {
                One(c, "BACKUP LOG " + db + " TO DISK='NUL'; SELECT 1"); t.Advance(); t.Done.Clear(); bool stop = false; long old = 0; string res = "";
                {
                    t.ReadOnly = kind.EndsWith("parse"); var rd = new Thread(() => { while (!stop) { if (kind[0] == 't') { t.Advance(); Thread.Sleep(50); } else if (kind[0] == 'r') { r.Read(old = (old + (1 << 20)) % (900L << 20), 1 << 20); Thread.Sleep(10); } else if (kind[0] == 'k') Thread.SpinWait(1000); else Thread.Sleep(5); } }); rd.Start();
                    long b0 = t.Bytes; res = Writers(srv, db, 8, 1.5) + " transactions/s"; stop = true; rd.Join(); t.ReadOnly = false; res += ", read MB=" + (t.Bytes - b0) / 1048576;
                }
                Console.WriteLine(kind.PadRight(34) + res);
            }
            One(c, "DROP TABLE dbo.l; SELECT 1");
        }
    }
    public static void Speed(string srv, string db, Remote r) {
        long size = r.Size(); var sw = Stopwatch.StartNew(); long got = 0; while (sw.ElapsedMilliseconds < 3000) for (long o = 0; o < size && sw.ElapsedMilliseconds < 3000; o += 1 << 20) got += r.Read(o, 1 << 20).Length;
        Console.WriteLine("sequential read MB/s=" + (got / 1048576.0 / sw.Elapsed.TotalSeconds).ToString("F0"));
        sw.Restart(); int calls = 0; while (sw.ElapsedMilliseconds < 1000) { r.Read(8192, 512); calls++; } Console.WriteLine("one small read us=" + (1e6 / calls * sw.Elapsed.TotalSeconds).ToString("F0"));
        var t = new Tail(r); t.Advance(); var lag = new List<double>();
        using (var c = Sql(srv, db)) { One(c, "IF OBJECT_ID('dbo.lag') IS NULL CREATE TABLE dbo.lag (id int IDENTITY PRIMARY KEY, x int); SELECT 1"); t.Advance();
            for (int i = 0; i < 300; i++) { int n = t.Done.Count; One(c, "INSERT dbo.lag VALUES (1); SELECT 1"); sw.Restart(); while (!t.Done.Skip(n).Any(d => d.Rows.Count == 1 && d.Name == "INSERT")) { t.Advance(); if (sw.ElapsedMilliseconds > 5000) throw new Exception("commit never seen"); } lag.Add(sw.Elapsed.TotalMilliseconds); Thread.Sleep(3); } }
        lag.Sort(); Console.WriteLine("a commit is readable after ms: median=" + lag[150].ToString("F2") + " p95=" + lag[285].ToString("F2") + " max=" + lag[299].ToString("F2"));
    }
}
'@
$server = if ($Instance -eq "2022") { "localhost" } else { "localhost\MSSQL2025" }
if ($Mode -eq "effects") { $Database = "ce_stream_wine_tmp"; [WinLdf]::Make($server, $Database) }
$remote = New-Object Remote $Token, $Instance, "$($Database)_log.ldf", $Method; $remote.Short = $Short
"method=$Method instance=$Instance opened: $($remote.Info)"
switch ($Mode) { "compare" { [WinLdf]::Compare($server, $Database, $remote) } "serve" { [WinLdf]::Serve($remote, $Port) } "speed" { [WinLdf]::Speed($server, $Database, $remote) } "load" { [WinLdf]::Load($server, $Database, $remote) } "why" { [WinLdf]::Why($server, $Database, $remote) } "effects" { [WinLdf]::Effects($server, $Database, $remote) } }
