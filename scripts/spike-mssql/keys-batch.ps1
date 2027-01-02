# Spike: keys from the log, rows from a snapshot. CDC stays off.
# Creates its own database (ce_stream_keys_tmp) and drops it at the end.
# fn_dblog stands in for the file reader. After every batch each replica is
# compared, row by row, with the whole tables read in the same snapshot.
#
# Three rules for where the next batch starts, on the same snapshots:
#   from_high  the mark read after the snapshot opened
#   from_low   the mark read before the snapshot opened
#   carry      from_low, plus the transactions still open at that mark
param(
    [Parameter(Mandatory = $true)][string] $Server,
    [Parameter(Mandatory = $true)][string] $OutFile,
    [int] $Seconds = 90,
    [int] $Writers = 8,
    # compressed: PAGE and ROW tables. delayed: every commit delayed durable.
    # delayed_flush: the same, and sp_flush_log before the high mark. adr:
    # accelerated database recovery. rebuild: both tables are rebuilt all the
    # time, offline and online; needs -FilePort. With CE_KEYS_NO_LEARN set, new
    # rowsets are ignored, which must go wrong.
    [ValidateSet("plain", "compressed", "delayed", "delayed_flush", "adr", "rebuild")][string] $Variant = "plain",
    # Keys from the live log file, through ldf_tail.py serve on this port. The
    # database (CE_KEYS_DB) exists already; CE_KEYS_WRITE and CE_KEYS_READ are
    # the connection strings of the primary and of the server the rows and the
    # file are read from. -Secondary: that server is a readable secondary.
    [int] $FilePort = 0,
    [string] $LogFile = "",
    [switch] $Secondary
)
$ErrorActionPreference = "Stop"

Add-Type -ReferencedAssemblies System.Data, System.Xml -TypeDefinition @'
using System;
using System.Collections.Generic;
using System.Data.SqlClient;
using System.Linq;
using System.Text;
using System.Threading;

public class KeysSpike {
    static string Db = "ce_stream_keys_tmp", variant = "plain";
    static string server;
    static StringBuilder log = new StringBuilder();
    static void Say(string s) { lock (log) log.AppendLine(s); }

    public static int FilePort; public static string LogFile; public static bool Secondary;
    static System.IO.StreamReader fr; static System.IO.StreamWriter fw; static string tailEnd = ""; static int torn;
    static List<Rec> AskFile(string cmd) {
        if (fr == null) { var t = new System.Net.Sockets.TcpClient("127.0.0.1", FilePort); t.NoDelay = true; var ns = t.GetStream(); ns.ReadTimeout = 60000; fr = new System.IO.StreamReader(ns); fw = new System.IO.StreamWriter(ns); fw.NewLine = "\n"; }
        fw.WriteLine(cmd); fw.Flush(); var list = new List<Rec>(); string tx = "", cm = "";
        while (true) {
            string line = fr.ReadLine(); if (line == null) throw new Exception("the file reader ended: log space was reused before it was read, or it failed");
            var p = line.Split('\t');
            if (p[0] == "E") { tailEnd = p[1]; torn = int.Parse(p[3]); if (cm != "") list.Add(new Rec { Lsn = cm, Op = "LOP_COMMIT_XACT", Tx = tx, Name = "", Desc = "" }); return list; }
            if (p[0] == "M") { long nr = long.Parse(p[1]); Table known; if (p[3] == "1" && Environment.GetEnvironmentVariable("CE_KEYS_NO_LEARN") == null && !tables.ContainsKey(nr) && byObject.TryGetValue(int.Parse(p[2]), out known)) { tables[nr] = known; learned++; } continue; }
            if (p[0] == "T") { if (cm != "") list.Add(new Rec { Lsn = cm, Op = "LOP_COMMIT_XACT", Tx = tx, Name = "", Desc = "" }); cm = p[1]; tx = p[3] + "@" + p[2]; list.Add(new Rec { Lsn = p[2], Op = "LOP_BEGIN_XACT", Tx = tx, Name = p[4], Desc = "" }); }
            else { long rs = long.Parse(p[4]); if (tables.ContainsKey(rs)) list.Add(new Rec { Lsn = p[1], Op = p[2], Ctx = p[3], Tx = tx, Name = "", Au = rs, Desc = (int.Parse(p[5]) & 1) != 0 ? "COMPENSATION" : "", C0 = Un(p[6]), C2 = Un(p[7]) }); }
        }
    }
    static byte[] Un(string h) { var b = new byte[h.Length / 2]; for (int i = 0; i < b.Length; i++) b[i] = Convert.ToByte(h.Substring(2 * i, 2), 16); return b; }
    static SqlConnection OpenRead() {
        if (FilePort == 0) return Open(Db);
        var c = new SqlConnection(Environment.GetEnvironmentVariable("CE_KEYS_READ")); c.Open(); return c;
    }
    static SqlConnection Open(string db) {
        if (FilePort != 0) { var w = new SqlConnection(Environment.GetEnvironmentVariable("CE_KEYS_WRITE")); w.Open(); return w; }
        var c = new SqlConnection("Server=" + server + ";Database=" + db + ";Integrated Security=true;Pooling=false;Connect Timeout=15");
        c.Open(); return c;
    }
    static void Exec(SqlConnection c, string sql) {
        using (var k = new SqlCommand(sql, c)) { k.CommandTimeout = 120; k.ExecuteNonQuery(); }
    }
    static object One(SqlConnection c, string sql) {
        using (var k = new SqlCommand(sql, c)) { k.CommandTimeout = 120; return k.ExecuteScalar(); }
    }

    // ---- row and key decoding -------------------------------------------
    class Col { public string Name; public string Type; public int Leaf; public int Len; public int KeyOrd; }
    class Table { public string Name; public List<Col> Keys = new List<Col>(); }
    static Dictionary<long, Table> tables = new Dictionary<long, Table>();

    static void LoadCatalog(SqlConnection c) {
        tables.Clear();
        string sql = @"SELECT " + (FilePort != 0 ? "p.partition_id" : "au.allocation_unit_id") + @", OBJECT_NAME(p.object_id), col.name, TYPE_NAME(col.system_type_id),
            pc.leaf_offset, CAST(pc.max_length AS int), CAST(ic.key_ordinal AS int)
          FROM sys.partitions p
          JOIN sys.system_internals_allocation_units au ON au.container_id = p.partition_id AND au.type = 1
          JOIN sys.index_columns ic ON ic.object_id = p.object_id AND ic.index_id = 1 AND ic.key_ordinal > 0
          JOIN sys.columns col ON col.object_id = p.object_id AND col.column_id = ic.column_id
          JOIN sys.system_internals_partition_columns pc ON pc.partition_id = p.partition_id AND pc.partition_column_id = col.column_id
          WHERE p.index_id = 1 AND OBJECTPROPERTY(p.object_id, 'IsUserTable') = 1
          ORDER BY 1, ic.key_ordinal";
        using (var k = new SqlCommand(sql, c)) using (var r = k.ExecuteReader()) while (r.Read()) {
            long au = r.GetInt64(0); Table t;
            if (!tables.TryGetValue(au, out t)) tables[au] = t = new Table { Name = r.GetString(1) };
            t.Keys.Add(new Col { Name = r.GetString(2), Type = r.GetString(3), Leaf = Convert.ToInt32(r.GetValue(4)), Len = r.GetInt32(5), KeyOrd = r.GetInt32(6) });
        }
    }
    static string Val(Col c, byte[] b, int at, int len) {
        switch (c.Type) {
            case "int": return BitConverter.ToInt32(b, at).ToString();
            case "varchar": return Encoding.GetEncoding(1252).GetString(b, at, len);
            case "nvarchar": return Encoding.Unicode.GetString(b, at, len);
            case "uniqueidentifier": return new Guid(b.Skip(at).Take(16).ToArray()).ToString();
        }
        throw new Exception("key type " + c.Type);
    }
    static ushort U16(byte[] b, int at) { return BitConverter.ToUInt16(b, at); }
    // A compressed record: a nibble per column, the key columns first, then the
    // short values, then the long ones. Numbers are big-endian, offset by half.
    static string KeyOfCompressed(Table t, byte[] b) {
        int cols = b[1], at = 2 + (cols + 1) / 2, shortLen = 0; if (cols > 30) throw new Exception("more than 30 columns");
        Func<int, int> cd = i => (b[2 + i / 2] >> (i % 2 * 4)) & 15;
        for (int i = 0; i < cols; i++) { int d = cd(i); if (d >= 2 && d <= 9) shortLen += d - 1; else if (d > 11) throw new Exception("column code " + d); }
        int lng = at + shortLen + 1, n = (b[0] & 0x20) != 0 ? U16(b, lng) : 0, data = lng + 2 + 2 * n, seen = 0;
        var parts = new List<string>();
        for (int i = 0; i < t.Keys.Count; i++) {
            int d = cd(i), from, len;
            if (d == 10) { from = data + (seen == 0 ? 0 : U16(b, lng + 2 * seen) & 0x7FFF); len = data + (U16(b, lng + 2 + 2 * seen) & 0x7FFF) - from; seen++; }
            else { from = at; len = d >= 2 ? d - 1 : 0; at += len; }
            switch (t.Keys[i].Type) {
                case "int": long v = 0; for (int j = 0; j < len; j++) v = v * 256 + b[from + j]; if (len > 0) v -= 1L << (8 * len - 1); parts.Add(v.ToString()); break;
                case "varchar": parts.Add(Encoding.GetEncoding(1252).GetString(b, from, len)); break;
                case "nvarchar": parts.Add(len % 2 == 0 ? Encoding.Unicode.GetString(b, from, len) : Scsu(b, from, len)); break;
                default: throw new Exception("compressed key type " + t.Keys[i].Type);
            }
        }
        return string.Join("|", parts);
    }
    // The Unicode compression of nvarchar (SCSU), the single-byte part of it.
    static string Scsu(byte[] b, int at, int len) {
        int[] win = { 0x80, 0xC0, 0x400, 0x600, 0x900, 0x3040, 0x30A0, 0xFF00 }; int w = 0; var s = new StringBuilder();
        for (int i = at; i < at + len; i++) {
            byte x = b[i];
            if (x >= 0x10 && x <= 0x17) w = x - 0x10; else if (x >= 0x80) s.Append((char)(win[w] + x - 0x80));
            else if (x >= 0x20 || x == 0 || x == 9 || x == 10 || x == 13) s.Append((char)x); else throw new Exception("SCSU tag " + x);
        }
        return s.ToString();
    }
    // A whole data row, as an insert or a delete logs it.
    static string KeyOfRow(Table t, byte[] b) {
        if ((b[0] & 1) != 0) return KeyOfCompressed(t, b);
        int fixedEnd = U16(b, 2), cols = U16(b, fixedEnd), var = fixedEnd + 2 + (cols + 7) / 8;
        var parts = new List<string>();
        foreach (var c in t.Keys) {
            if (c.Leaf > 0) { parts.Add(Val(c, b, c.Leaf, c.Len)); continue; }
            int i = -c.Leaf, n = U16(b, var), data = var + 2 + 2 * n;
            if (i > n) { parts.Add(""); continue; }
            int start = i == 1 ? data : U16(b, var + 2 + 2 * (i - 2)) & 0x7FFF, end = U16(b, var + 2 + 2 * (i - 1)) & 0x7FFF;
            parts.Add(Val(c, b, start, end - start));
        }
        return string.Join("|", parts);
    }
    // The clustering key beside a change: an index record, fixed columns first.
    static string KeyOfIndexRecord(Table t, byte[] b) {
        if ((b[0] & 1) != 0) return KeyOfCompressed(t, b);
        int at = 1; var got = new Dictionary<string, string>();
        foreach (var c in t.Keys.Where(k => k.Leaf > 0)) { got[c.Name] = Val(c, b, at, c.Len); at += c.Len; }
        if ((b[0] & 0x10) != 0) { int cols = U16(b, at); at += 2 + (cols + 7) / 8; }
        if ((b[0] & 0x20) != 0) {
            int n = U16(b, at), start = at + 2 + 2 * n, i = 0;
            foreach (var c in t.Keys.Where(k => k.Leaf < 0)) {
                if (i >= n) { got[c.Name] = ""; continue; }
                int end = U16(b, at + 2 + 2 * i) & 0x7FFF;
                got[c.Name] = Val(c, b, start, end - start); start = end; i++;
            }
        }
        return string.Join("|", t.Keys.Select(k => got.ContainsKey(k.Name) ? got[k.Name] : ""));
    }

    // ---- log reading ----------------------------------------------------
    class Rec { public string Lsn, Op, Ctx, Tx, Name, Desc; public long Au; public byte[] C0, C2; }
    static Dictionary<string, int> undecoded = new Dictionary<string, int>();
    static Dictionary<string, int> shapes = new Dictionary<string, int>();

    static List<Rec> ReadLog(SqlConnection c, string from) {
        if (FilePort != 0) return AskFile("commits\t" + LogFile + "\t" + (from ?? "00000000:00000000:0000"));
        var list = new List<Rec>();
        string sql = @"SELECT [Current LSN], Operation, Context, [Transaction ID], [Transaction Name], ISNULL(AllocUnitId,0),
              [RowLog Contents 0], [RowLog Contents 2], Description FROM sys.fn_dblog(@from, NULL)
            WHERE Operation IN (N'LOP_BEGIN_XACT', N'LOP_COMMIT_XACT') OR (AllocUnitId IN (" + string.Join(",", tables.Keys) + @")
              AND Operation NOT IN (N'LOP_FORMAT_PAGE', N'LOP_MODIFY_HEADER', N'LOP_SET_BITS', N'LOP_SET_FREE_SPACE', N'LOP_LOCK_XACT', N'LOP_EXPUNGE_ROWS', N'LOP_INSYSXACT') AND Context NOT IN (N'LCX_INDEX_INTERIOR', N'LCX_PFS'))";
        using (var k = new SqlCommand(sql, c)) {
            k.CommandTimeout = 300;
            k.Parameters.Add("@from", System.Data.SqlDbType.NVarChar, 60).Value = from == null ? (object)DBNull.Value : "0x" + from;
            using (var r = k.ExecuteReader()) while (r.Read())
                list.Add(new Rec { Lsn = r.GetString(0), Op = r.GetString(1), Ctx = r.GetString(2), Tx = r.GetString(3), Name = r.IsDBNull(4) ? "" : r.GetString(4),
                    Au = r.GetInt64(5), C0 = r.IsDBNull(6) ? new byte[0] : (byte[])r.GetValue(6), C2 = r.IsDBNull(7) ? new byte[0] : (byte[])r.GetValue(7), Desc = r.IsDBNull(8) ? "" : r.GetString(8) });
        }
        return list;
    }
    static void Bump(Dictionary<string, int> d, string k) { int n; d.TryGetValue(k, out n); d[k] = n + 1; }

    // A rollback writes undo records without a key; the change they undo named it.
    static bool Undo(Rec r) { return r.Desc.IndexOf("COMPENSATION", StringComparison.OrdinalIgnoreCase) >= 0; }
    static string KeyOf(Rec r, Table t) {
        string shape = r.Op + "/" + r.Ctx; Bump(shapes, shape + (Undo(r) ? " (undo)" : ""));
        try {
            if (r.Op == "LOP_INSERT_ROWS" || r.Op == "LOP_DELETE_ROWS") {
                if (r.C0.Length == 0) return null;           // a compensation: its forward record has the key
                return KeyOfRow(t, r.C0);
            }
            if (r.Op == "LOP_MODIFY_ROW") {
                if (r.C2.Length == 0) { if (!Undo(r)) Bump(undecoded, shape + " no key, desc=" + r.Desc); return null; }
                return KeyOfIndexRecord(t, r.C2);
            }
        } catch (Exception e) { Bump(undecoded, shape + " " + e.GetType().Name); return null; }
        if (r.Op == "LOP_MODIFY_COLUMNS") {
            // Its contents are arrays; the key is in one of them. Asked by the caller.
            Bump(undecoded, shape); return null;
        }
        Bump(undecoded, shape); return null;
    }

    static byte[][] AllContents(SqlConnection c, string lsn) {
        using (var k = new SqlCommand("SELECT [RowLog Contents 0],[RowLog Contents 1],[RowLog Contents 2],[RowLog Contents 3],[RowLog Contents 4],[RowLog Contents 5] FROM sys.fn_dblog(@l,@l)", c)) {
            k.Parameters.AddWithValue("@l", "0x" + lsn);
            using (var r = k.ExecuteReader()) { r.Read(); return Enumerable.Range(0, 6).Select(i => r.IsDBNull(i) ? new byte[0] : (byte[])r.GetValue(i)).ToArray(); }
        }
    }
    static string Hex(byte[] b, int max) { return BitConverter.ToString(b.Take(max).ToArray()).Replace("-", "") + (b.Length > max ? "..(" + b.Length + ")" : ""); }

    // ---- setup ----------------------------------------------------------
    static void Create() {
        if (FilePort == 0) using (var m = Open("master")) {
            if (!(One(m, "SELECT DB_ID('" + Db + "')") is DBNull)) throw new Exception(Db + " already exists; not touching it");
            Exec(m, "CREATE DATABASE " + Db);
            Exec(m, "ALTER DATABASE " + Db + " SET RECOVERY FULL");
            if (variant.StartsWith("delayed")) Exec(m, "ALTER DATABASE " + Db + " SET DELAYED_DURABILITY = FORCED");
            if (variant == "adr") Exec(m, "ALTER DATABASE " + Db + " SET ACCELERATED_DATABASE_RECOVERY = ON");
            Exec(m, "ALTER DATABASE " + Db + " SET ALLOW_SNAPSHOT_ISOLATION ON");
            Exec(m, "BACKUP DATABASE " + Db + " TO DISK = N'NUL'");   // starts the log chain; writes nothing
        }
        using (var c = Open(Db)) {
            if (FilePort != 0) Exec(c, "IF OBJECT_ID('dbo.a') IS NOT NULL DROP TABLE dbo.a; IF OBJECT_ID('dbo.b') IS NOT NULL DROP TABLE dbo.b");
            Exec(c, @"CREATE TABLE dbo.a (id int NOT NULL PRIMARY KEY, v int NOT NULL, w int NULL, note varchar(3000) NULL, z int NOT NULL);
              CREATE TABLE dbo.b (v int NOT NULL, region varchar(12) NOT NULL, code int NOT NULL, label nvarchar(20) NOT NULL, big nvarchar(max) NULL,
                CONSTRAINT pk_b PRIMARY KEY (region, code, label));");
            if (variant == "compressed") Exec(c, "ALTER TABLE dbo.a REBUILD WITH (DATA_COMPRESSION=PAGE); ALTER TABLE dbo.b REBUILD WITH (DATA_COMPRESSION=ROW)");
        }
    }
    static void Drop() {
        if (FilePort != 0) return;
        using (var m = Open("master")) {
            Exec(m, "ALTER DATABASE " + Db + " SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE " + Db);
        }
    }

    // ---- writers --------------------------------------------------------
    static volatile bool stop; static int backups;
    static int commits, rollbacks, errors;
    static string BKey(Random r) { return "region='" + new[] { "north", "s", "", "east-west" }[r.Next(4)] + "' AND code=" + r.Next(40) + " AND label=N'" + new[] { "x", "\u0416\u0416", "long-label" }[r.Next(3)] + "'"; }
    static string Statement(Random r) {
        int id = r.Next(400); string k = BKey(r);
        switch (r.Next(13)) {
            case 0: case 1: return "IF NOT EXISTS (SELECT 1 FROM dbo.a WHERE id=" + id + ") INSERT dbo.a VALUES (" + id + "," + r.Next(100000) + ",NULL,REPLICATE('n'," + r.Next(300) + "),0)";
            case 2: case 3: return "UPDATE dbo.a SET v=v+1 WHERE id=" + id;
            case 4: return "UPDATE dbo.a SET v=v+7, z=z+1 WHERE id=" + id;                          // two separate columns
            case 5: return "UPDATE dbo.a SET note=REPLICATE('m'," + r.Next(2500) + ") WHERE id=" + id; // page splits
            case 6: return "DELETE dbo.a WHERE id=" + id;
            case 7: return "UPDATE dbo.a SET id=" + r.Next(400) + " WHERE id=" + id;                    // key change
            case 8: { var p = k.Replace("region=", "").Replace(" AND code=", ",").Replace(" AND label=", ","); return "IF NOT EXISTS (SELECT 1 FROM dbo.b WHERE " + k + ") INSERT dbo.b (region,code,label,v,big) VALUES (" + p + "," + r.Next(1000) + ",NULL)"; }
            case 9: return "UPDATE dbo.b SET v=v+1 WHERE " + k;
            case 10: return "UPDATE dbo.b SET big=REPLICATE(CAST(N'" + (char)('a' + r.Next(26)) + "' AS nvarchar(max))," + r.Next(9000) + ") WHERE " + k;
            case 11: return "DELETE dbo.b WHERE " + k;
            default: return "UPDATE dbo.a SET w=" + (r.Next(2) == 0 ? "NULL" : r.Next(9).ToString()) + " WHERE id BETWEEN " + id + " AND " + (id + 5);
        }
    }
    static void Writer(int seed) {
        var r = new Random(seed);
        using (var c = Open(Db)) {
            while (!stop) {
                try {
                    Exec(c, "SET XACT_ABORT OFF; BEGIN TRAN");
                    int n = 1 + r.Next(4);
                    for (int i = 0; i < n; i++) {
                        bool save = r.Next(12) == 0;
                        if (save) Exec(c, "SAVE TRAN s");
                        Exec(c, Statement(r));
                        if (save) Exec(c, "ROLLBACK TRAN s");
                    }
                    if (seed % 8 == 1 && r.Next(4) == 0) Thread.Sleep(r.Next(3000));   // held open across batches
                    if (r.Next(10) == 0) { Exec(c, "ROLLBACK"); Interlocked.Increment(ref rollbacks); }
                    else { Exec(c, "COMMIT"); Interlocked.Increment(ref commits); }
                } catch (SqlException) {
                    Interlocked.Increment(ref errors);
                    try { Exec(c, "IF @@TRANCOUNT > 0 ROLLBACK"); } catch (SqlException) { }
                }
                Thread.Sleep(r.Next(12));
            }
        }
    }

    // ---- the consumer ---------------------------------------------------
    static string Row(SqlDataReader r) { var s = new StringBuilder(); for (int i = 0; i < r.FieldCount; i++) s.Append(r.IsDBNull(i) ? "<null>" : r.GetValue(i).ToString()).Append('\u0001'); return s.ToString(); }
    static Dictionary<string, string> ReadAll(SqlConnection s) {
        var d = new Dictionary<string, string>();
        using (var k = new SqlCommand("SELECT id,v,w,note,z FROM dbo.a; SELECT region,code,label,v,big FROM dbo.b", s)) using (var r = k.ExecuteReader()) {
            while (r.Read()) d["a:" + r.GetInt32(0)] = Row(r);
            r.NextResult();
            while (r.Read()) d["b:" + r.GetString(0) + "|" + r.GetInt32(1) + "|" + r.GetString(2)] = Row(r);
        }
        return d;
    }
    static string ReadKey(SqlConnection s, string key) {
        using (var k = new SqlCommand("", s)) {
            if (key[0] == 'a') { k.CommandText = "SELECT id,v,w,note,z FROM dbo.a WHERE id=@i"; k.Parameters.AddWithValue("@i", int.Parse(key.Substring(2))); }
            else {
                var p = key.Substring(2).Split('|'); k.CommandText = "SELECT region,code,label,v,big FROM dbo.b WHERE region=@r AND code=@c AND label=@l";
                k.Parameters.Add("@r", System.Data.SqlDbType.VarChar, 12).Value = p[0]; k.Parameters.AddWithValue("@c", int.Parse(p[1])); k.Parameters.Add("@l", System.Data.SqlDbType.NVarChar, 20).Value = p[2];
            }
            using (var r = k.ExecuteReader()) return r.Read() ? Row(r) : null;
        }
    }
    static string Hex(decimal v) {
        long vlf = (long)Math.Floor(v / 1000000000000000m); v -= vlf * 1000000000000000m; long blk = (long)Math.Floor(v / 100000m);
        return vlf.ToString("x8") + ":" + blk.ToString("x8") + ":" + ((long)(v - blk * 100000m)).ToString("x4");
    }
    // A secondary has no log_end_lsn. What it has replayed is the low mark; the
    // end of its own log file, read after the snapshot opened, is the high one.
    static string High(SqlConnection c) {
        if (FilePort == 0) return LogEnd(c);
        string want = Secondary ? Hex((decimal)One(c, "SELECT last_hardened_lsn FROM sys.dm_hadr_database_replica_states WHERE is_local=1")) : LogEnd(c);
        for (int i = 0; i < 400; i++) { AskFile("tail\t" + LogFile); if (Cmp(tailEnd, want) >= 0) return Secondary ? tailEnd : want; Thread.Sleep(5); fileWaits++; }
        throw new Exception("the file never reached " + want + ", it is at " + tailEnd);
    }
    static int fileWaits, learned, rebuilds, retries; static Dictionary<int, Table> byObject = new Dictionary<int, Table>();
    static void Rebuilder() {
        using (var c = Open(Db)) for (int i = 0; !stop; i++) {
            try { Exec(c, "SET DEADLOCK_PRIORITY LOW; ALTER INDEX ALL ON dbo." + "ab"[i / 2 % 2] + " REBUILD" + (i % 2 == 1 ? " WITH (ONLINE = ON)" : "")); rebuilds++; } catch (SqlException) { }
            Thread.Sleep(700);
        }
    }
    static string LogEnd(SqlConnection c) { if (Secondary) return Hex((decimal)One(c, "SELECT last_redone_lsn FROM sys.dm_hadr_database_replica_states WHERE is_local=1"));
        return (string)One(c, "SELECT log_end_lsn FROM sys.dm_db_log_stats(DB_ID())"); }
    static HashSet<string> OpenBegins(SqlConnection c) {
        var h = new HashSet<string>();
        using (var k = new SqlCommand("SELECT database_transaction_begin_lsn FROM sys.dm_tran_database_transactions WHERE database_id=DB_ID() AND database_transaction_begin_lsn IS NOT NULL", c))
        using (var r = k.ExecuteReader()) while (r.Read()) {
            decimal v = r.GetDecimal(0); long vlf = (long)Math.Floor(v / 1000000000000000m); v -= vlf * 1000000000000000m;
            long blk = (long)Math.Floor(v / 100000m); long slot = (long)(v - blk * 100000m);
            h.Add(vlf.ToString("x8") + ":" + blk.ToString("x8") + ":" + slot.ToString("x4"));
        }
        return h;
    }
    static int Cmp(string x, string y) { return string.CompareOrdinal(x.ToLowerInvariant(), y.ToLowerInvariant()); }

    class Rule { public string Name; public Dictionary<string, string> Rep; public string From; public HashSet<string> Carry = new HashSet<string>(); public int BadBatches, BadRows; public string First = ""; public int Reads; }

    static void Trace(SqlConnection c, string key, string from, string low, string high, string read, Dictionary<string, HashSet<string>> seen, Dictionary<string, Rec> begin, Dictionary<string, string> commit) {
        Say("TRACE " + key + " from=" + from + " low=" + low + " high=" + high + " read_from=" + read);
        var recs = ReadLog(c, null); var b = new Dictionary<string, string>(); var m = new Dictionary<string, string>();
        foreach (var r in recs) { if (r.Op == "LOP_BEGIN_XACT") b[r.Tx] = r.Lsn + " " + r.Name; if (r.Op == "LOP_COMMIT_XACT") m[r.Tx] = r.Lsn; }
        foreach (var r in recs.Where(x => x.Au != 0)) {
            Table t = tables[r.Au]; string k = null; try { k = r.Op == "LOP_MODIFY_COLUMNS" ? (r.C2.Length > 0 ? KeyOfIndexRecord(t, r.C2) : null) : KeyOf(r, t); } catch { }
            if (t.Name + ":" + k != key) continue; string x1, x2; b.TryGetValue(r.Tx, out x1); m.TryGetValue(r.Tx, out x2);
            Say("  " + r.Lsn + " " + r.Op + " " + r.Desc + " tx=" + r.Tx + " begin=" + x1 + " commit=" + x2 + " seen=" + seen.ContainsKey(r.Tx));
        }
    }

    static void Batches(int seconds, int writers) {
        var ts = Enumerable.Range(1, writers).Select(i => { var t = new Thread(() => Writer(i)); t.Start(); return t; }).ToList();
        try {
            Thread.Sleep(1500);
            if (FilePort != 0) { var bk = new Thread(() => { using (var b = Open(Db)) while (!stop) { Exec(b, "BACKUP LOG " + Environment.GetEnvironmentVariable("CE_KEYS_DB") + " TO DISK = N'NUL'"); backups++; Thread.Sleep(2500); } }); bk.Start(); ts.Add(bk); if (Secondary) Thread.Sleep(2500); }
            using (var c = OpenRead()) {
                LoadCatalog(c);
                foreach (var t in tables.Values.Distinct()) byObject[(int)One(c, "SELECT OBJECT_ID('dbo." + t.Name + "')")] = t;
                if (variant == "rebuild") { var rb = new Thread(Rebuilder); rb.Start(); ts.Add(rb); }
                Say("isolation=" + One(c, "SELECT snapshot_isolation_state_desc + ' cdc=' + CAST(is_cdc_enabled AS varchar) + ' durability=' + delayed_durability_desc COLLATE DATABASE_DEFAULT + ' adr=' + CAST(is_accelerated_database_recovery_on AS varchar) FROM sys.databases WHERE database_id=DB_ID()"));
                Rule[] rules = null; string readFrom = null; int batches = 0, raceSeen = 0, carried = 0; double logMs = 0;
                var end = DateTime.UtcNow.AddSeconds(seconds); bool last = false;
                while (true) {
                    if (DateTime.UtcNow > end && !stop) { stop = true; foreach (var t in ts) t.Join(); last = true; if (Secondary) Thread.Sleep(3000); }
                    string pre = LogEnd(c); var open = OpenBegins(c); string low = LogEnd(c); open.UnionWith(OpenBegins(c));
                    var saved = rules == null ? null : rules.Select(u => new { Rep = new Dictionary<string, string>(u.Rep), u.BadBatches, u.BadRows, u.First, u.Reads }).ToArray(); string savedFrom = readFrom;
                    try { using (var s = OpenRead()) {
                        Exec(s, "SET TRANSACTION ISOLATION LEVEL SNAPSHOT; BEGIN TRAN; DECLARE @x int; SELECT TOP 1 @x=id FROM dbo.a");
                        if (variant == "delayed_flush") Exec(c, "EXEC sys.sp_flush_log");
                        string high = High(c);
                        var truth = ReadAll(s);
                        if (rules == null) {   // the seed copy, in its snapshot
                            rules = new[] { "from_high", "from_low", "carry" }.Select(n => new Rule { Name = n, Rep = new Dictionary<string, string>(truth) }).ToArray();
                            Say("seed rows=" + truth.Count + " open_at_mark=" + open.Count);
                        } else {
                            var sw = System.Diagnostics.Stopwatch.StartNew();
                            var recs = ReadLog(c, readFrom); logMs += sw.Elapsed.TotalMilliseconds;
                            var begin = new Dictionary<string, Rec>(); var commit = new Dictionary<string, string>();
                            foreach (var r in recs) { if (r.Op == "LOP_BEGIN_XACT") begin[r.Tx] = r; else if (r.Op == "LOP_COMMIT_XACT") commit[r.Tx] = r.Lsn; }
                            var keys = new Dictionary<string, HashSet<string>>();
                            foreach (var r in recs) {
                                string cm; if (r.Op == "LOP_BEGIN_XACT" || r.Op == "LOP_COMMIT_XACT" || !commit.TryGetValue(r.Tx, out cm) || Cmp(cm, high) >= 0) continue;
                                Rec b; if (!begin.TryGetValue(r.Tx, out b)) { if (rules.Any(u => Cmp(cm, u.From) >= 0)) Bump(undecoded, "row still needed whose begin is before the read"); continue; }
                                if (b.Name == "SplitPage") continue;   // moves rows, changes none
                                if (!rules.Any(u => Cmp(cm, u.From) >= 0 || u.Carry.Contains(b.Lsn.ToLowerInvariant()))) continue;
                                Table t = tables[r.Au]; string key = null;
                                if (r.Op == "LOP_MODIFY_COLUMNS") {
                                    Bump(shapes, r.Op + "/" + r.Ctx + (Undo(r) ? " (undo)" : ""));
                                    // As in LOP_MODIFY_ROW, contents 2 is the clustering key.
                                    if (r.C2.Length > 0) key = KeyOfIndexRecord(t, r.C2);
                                    if (key == null && !Undo(r)) Bump(undecoded, "LOP_MODIFY_COLUMNS no key found, desc=" + r.Desc + " " + string.Join(",", AllContents(c, r.Lsn).Select(x => Hex(x, 24))));
                                } else key = KeyOf(r, t);
                                if (key == null) continue;
                                HashSet<string> h; if (!keys.TryGetValue(r.Tx, out h)) keys[r.Tx] = h = new HashSet<string>();
                                h.Add(t.Name + ":" + key);
                            }
                            foreach (var u in rules) {
                                var want = new HashSet<string>();
                                foreach (var e in keys) {
                                    string cm = commit[e.Key]; bool isCarry = u.Carry.Contains(begin[e.Key].Lsn.ToLowerInvariant());
                                    if (Cmp(cm, u.From) >= 0 || isCarry) want.UnionWith(e.Value);
                                    if (u.Name == "carry" && isCarry) { carried++; if (Cmp(cm, u.From) < 0) raceSeen++; }
                                }
                                u.Reads += want.Count;
                                foreach (var key in want) { var row = ReadKey(s, key); if (row == null) u.Rep.Remove(key); else u.Rep[key] = row; }
                                int bad = truth.Count(e => { string v; return !u.Rep.TryGetValue(e.Key, out v) || v != e.Value; }) + u.Rep.Keys.Count(k => !truth.ContainsKey(k));
                                if (bad > 0) {
                                    u.BadBatches++; u.BadRows = bad;
                                    if (u.First == "" && u.Name == "carry") Trace(c, truth.Where(e => { string v; return !u.Rep.TryGetValue(e.Key, out v) || v != e.Value; }).Select(e => e.Key).Concat(u.Rep.Keys.Where(k => !truth.ContainsKey(k))).First(), u.From, low, high, readFrom, keys, begin, commit);
                                    if (u.First == "") u.First = "batch " + batches + " e.g. " + truth.Where(e => { string v; return !u.Rep.TryGetValue(e.Key, out v) || v != e.Value; }).Select(e => e.Key).Concat(u.Rep.Keys.Where(k => !truth.ContainsKey(k))).First();
                                } else u.BadRows = 0;
                            }
                            batches++;
                            // Read again from the oldest record any rule can still need.
                            string need = pre; foreach (var o in open) if (Cmp(o, need) < 0) need = o;
                            var older = recs.Where(r => Cmp(r.Lsn, need) <= 0).Select(r => r.Lsn).ToList();
                            if (FilePort != 0) readFrom = need; else if (older.Count > 0) readFrom = older.Max(x => x);
                        }
                        foreach (var u in rules) { u.From = u.Name == "from_high" ? high : low; if (u.Name == "carry") u.Carry = new HashSet<string>(open); }
                        Exec(s, "COMMIT");
                    } } catch (SqlException e) {
                        // 3961: the table was altered after this snapshot opened. Take the batch again.
                        if (e.Number != 3961) throw;
                        retries++; readFrom = savedFrom;
                        if (saved == null) rules = null; else for (int i = 0; i < rules.Length; i++) { rules[i].Rep = saved[i].Rep; rules[i].BadBatches = saved[i].BadBatches; rules[i].BadRows = saved[i].BadRows; rules[i].First = saved[i].First; rules[i].Reads = saved[i].Reads; }
                        continue;
                    }
                    if (last) break;
                }
                Say("batches=" + batches + " commits=" + commits + " rollbacks=" + rollbacks + " statement_errors=" + errors + " avg_log_read_ms=" + (logMs / Math.Max(1, batches)).ToString("F0"));
                if (FilePort != 0) Say("from the live file: end=" + tailEnd + " log_backups=" + backups + " blocks_seen_half_written=" + torn + " waits_for_the_file=" + fileWaits);
                if (variant == "rebuild") Say("rebuilds=" + rebuilds + " rowsets_learned_from_the_log=" + learned + " batches_taken_again_after_error_3961=" + retries);
                Say("carried_transactions=" + carried + " committed_below_low_mark_but_open_there=" + raceSeen);
                foreach (var u in rules) Say("rule " + u.Name + ": batches_not_equal_to_snapshot=" + u.BadBatches + " rows_wrong_at_the_end=" + u.BadRows + " key_reads=" + u.Reads + (u.First == "" ? "" : " first=" + u.First));
                foreach (var e in shapes.OrderBy(x => x.Key)) Say("  record " + e.Key + " = " + e.Value);
                foreach (var e in undecoded.OrderBy(x => x.Key)) Say("  NOT DECODED " + e.Key + " = " + e.Value);
            }
        } finally { stop = true; foreach (var t in ts) t.Join(); }
    }

    // ---- single statements: is the key in the log? ------------------------
    static void Cases() {
        using (var c = Open(Db)) {
            Say("--- cases: which records name the key ---");
            foreach (var comp in new[] { "NONE", "ROW", "PAGE" }) {
                string t = "c_" + comp.ToLower();
                Exec(c, "CREATE TABLE dbo." + t + " (v int NOT NULL, k varchar(20) NOT NULL PRIMARY KEY, x varchar(200) NULL, big nvarchar(max) NULL, y int NOT NULL) WITH (DATA_COMPRESSION=" + comp + ")");
                Exec(c, "INSERT dbo." + t + " SELECT n, 'KEY-0000-'+RIGHT('00000'+CAST(n AS varchar),5), REPLICATE('x',100), REPLICATE(CAST(N'q' AS nvarchar(max)),9000), n FROM (SELECT TOP 2000 ROW_NUMBER() OVER (ORDER BY (SELECT 1)) n FROM sys.all_columns a CROSS JOIN sys.all_columns b) s");
                Exec(c, "ALTER INDEX ALL ON dbo." + t + " REBUILD WITH (DATA_COMPRESSION=" + comp + ")");
                string w = " WHERE k='KEY-0000-00777'";
                var steps = new[] {
                    new[] { "update_int", "UPDATE dbo." + t + " SET v=v+1" + w },
                    new[] { "update_two_apart", "UPDATE dbo." + t + " SET v=v+1,y=y+1" + w },
                    new[] { "update_varchar", "UPDATE dbo." + t + " SET x='changed'" + w },
                    new[] { "lob_replace", "UPDATE dbo." + t + " SET big=REPLICATE(CAST(N'r' AS nvarchar(max)),9000)" + w },
                    new[] { "lob_write_in_place", "UPDATE dbo." + t + " SET big.WRITE(N'ZZ',5000,2)" + w },
                    new[] { "delete", "DELETE dbo." + t + w },
                    new[] { "insert", "INSERT dbo." + t + " VALUES (1,'KEY-0000-00777','n',NULL,1)" } };
                foreach (var st in steps) {
                    string name = "case_" + st[0] + "_" + comp;
                    Exec(c, "BEGIN TRAN " + name + "; " + st[1] + "; COMMIT");
                    var recs = new List<string>(); bool found = false;
                    using (var k = new SqlCommand(@"SELECT Operation, Context, [RowLog Contents 0],[RowLog Contents 1],[RowLog Contents 2],[RowLog Contents 3],[RowLog Contents 4],[RowLog Contents 5]
                        FROM sys.fn_dblog(NULL,NULL) WHERE [Transaction ID] = (SELECT MAX([Transaction ID]) FROM sys.fn_dblog(NULL,NULL) WHERE [Transaction Name]=@n) AND Operation LIKE 'LOP_[MID]%' ORDER BY [Current LSN]", c)) {
                        k.Parameters.AddWithValue("@n", name.Substring(0, Math.Min(32, name.Length))); k.CommandTimeout = 120;
                        using (var r = k.ExecuteReader()) while (r.Read()) {
                            string where = "";
                            for (int i = 0; i < 6; i++) if (!r.IsDBNull(2 + i)) {
                                var b = (byte[])r.GetValue(2 + i); string a = Encoding.GetEncoding(1252).GetString(b);
                                if (a.Contains("KEY-0000-00777")) { where += " full_key@" + i; found = true; } else if (a.Contains("777")) where += " part_of_key@" + i + "=" + Hex(b, 40);
                            }
                            recs.Add(r.GetString(0) + "/" + r.GetString(1) + where);
                        }
                    }
                    Say((found ? "KEY  " : "NOKEY") + " " + comp + " " + st[0] + ": " + (recs.Count == 0 ? "(no records)" : string.Join("; ", recs.GroupBy(x => x).Select(g => g.Key + (g.Count() > 1 ? " x" + g.Count() : "")))));
                }
            }
        }
    }

    public static string Run(string srv, int seconds, int writers, string v) {
        server = srv; variant = v; if (v != "plain") Db += "_" + v; Say("server=" + srv + " variant=" + v);
        Create();
        try {
            using (var m = Open("master")) Say("version=" + One(m, "SELECT CAST(SERVERPROPERTY('ProductVersion') AS varchar(40))"));
            try { Batches(seconds, writers); } catch (Exception e) { Say("BATCHES FAILED " + e); }
            if (v == "plain" && FilePort == 0) try { Cases(); } catch (Exception e) { Say("CASES FAILED " + e); }
        } finally { Drop(); if (FilePort == 0) Say("dropped " + Db); }
        return log.ToString();
    }
}
'@

[KeysSpike]::FilePort = $FilePort; [KeysSpike]::LogFile = $LogFile; [KeysSpike]::Secondary = $Secondary
$text = [KeysSpike]::Run($Server, $Seconds, $Writers, $Variant)
$text | Set-Content -Path $OutFile -Encoding utf8
$text
