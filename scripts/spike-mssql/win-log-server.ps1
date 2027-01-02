# Spike: the only part of the Windows live log read that needs administrator
# rights. It hands out bytes of a live log file and does nothing else:
#   - only files named ce_stream_*_tmp*.ldf in the DATA folder of the two local
#     instances, held open by those instances' own sqlservr process
#   - only on 127.0.0.1, only with the token it was started with
#   - it never writes a file, runs no command, and ends after -Hours
# Two ways to read:
#   dup  duplicate the engine's own handle, read access only
#   raw  find the file's clusters and read them from the volume
param(
    [int] $Port = 14620,
    [Parameter(Mandatory = $true)][string] $Token,
    [double] $Hours = 4,
    # Self-test without elevation: a process id and a file it holds open.
    [int] $TestPid = 0,
    [string] $TestPath = ""
)
$ErrorActionPreference = "Stop"
$Host.UI.RawUI.WindowTitle = "ce-stream spike: read-only log server. Close this window to stop it."
Add-Type -TypeDefinition @'
using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Security.Principal;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;

public static class LogServer {
    [DllImport("kernel32", SetLastError = true, CharSet = CharSet.Unicode)] static extern IntPtr CreateFileW(string n, uint a, uint s, IntPtr sa, uint c, uint f, IntPtr t);
    [DllImport("kernel32", SetLastError = true)] static extern bool CloseHandle(IntPtr h);
    [DllImport("kernel32", SetLastError = true)] static extern IntPtr OpenProcess(uint a, bool i, int pid);
    [DllImport("kernel32")] static extern IntPtr GetCurrentProcess();
    [DllImport("kernel32", SetLastError = true)] static extern bool DuplicateHandle(IntPtr sp, IntPtr h, IntPtr tp, out IntPtr o, uint a, bool i, uint opt);
    [DllImport("kernel32", SetLastError = true, CharSet = CharSet.Unicode)] static extern uint GetFinalPathNameByHandleW(IntPtr h, StringBuilder b, uint n, uint f);
    [DllImport("kernel32", SetLastError = true)] static extern bool GetFileSizeEx(IntPtr h, out long s);
    [DllImport("kernel32", SetLastError = true)] static extern bool ReadFile(IntPtr h, IntPtr b, int n, IntPtr read, IntPtr ov);
    [DllImport("kernel32", SetLastError = true)] static extern bool GetOverlappedResult(IntPtr h, IntPtr ov, out int n, bool wait);
    [DllImport("kernel32", SetLastError = true)] static extern IntPtr CreateEventW(IntPtr a, bool m, bool s, string n);
    [DllImport("kernel32", SetLastError = true)] static extern bool DeviceIoControl(IntPtr h, uint c, byte[] i, int il, byte[] o, int ol, out int n, IntPtr ov);
    [DllImport("kernel32", SetLastError = true, CharSet = CharSet.Unicode)] static extern bool GetDiskFreeSpaceW(string r, out uint spc, out uint bps, out uint f, out uint t);
    [DllImport("kernel32")] static extern IntPtr VirtualAlloc(IntPtr a, UIntPtr n, uint t, uint p);
    [DllImport("ntdll")] static extern int NtQueryInformationProcess(IntPtr h, int c, IntPtr b, int n, out int r);
    [DllImport("advapi32", SetLastError = true)] static extern bool OpenProcessToken(IntPtr p, uint a, out IntPtr t);
    [DllImport("advapi32", SetLastError = true, CharSet = CharSet.Unicode)] static extern bool LookupPrivilegeValueW(string s, string n, out long l);
    [StructLayout(LayoutKind.Sequential, Pack = 4)] struct TP { public int Count; public long Luid; public int Attr; }
    [DllImport("advapi32", SetLastError = true)] static extern bool AdjustTokenPrivileges(IntPtr t, bool d, ref TP n, int l, IntPtr p, IntPtr r);
    const uint ReadData = 0x1, ReadAttr = 0x80, Sync = 0x100000;
    static readonly IntPtr Bad = new IntPtr(-1);

    static string Debug(bool on) {
        IntPtr t; long l; if (!OpenProcessToken(GetCurrentProcess(), 0x28, out t)) return "no token";
        LookupPrivilegeValueW(null, "SeDebugPrivilege", out l);
        var tp = new TP { Count = 1, Luid = l, Attr = on ? 2 : 0 }; AdjustTokenPrivileges(t, false, ref tp, 0, IntPtr.Zero, IntPtr.Zero);
        int e = Marshal.GetLastWin32Error(); CloseHandle(t); return e == 0 ? (on ? "enabled" : "disabled") : "error " + e;
    }

    // ---- which files may be read ------------------------------------------
    static int testPid; static string testPath;
    static Dictionary<string, string> roots = new Dictionary<string, string> { { "2022", @"C:\Program Files\Microsoft SQL Server\MSSQL16.MSSQLSERVER\MSSQL\" }, { "2025", @"C:\Program Files\Microsoft SQL Server\MSSQL17.MSSQL2025\MSSQL\" } };
    static string PathOf(string inst, string file) {
        if (testPid != 0) return testPath;
        if (!roots.ContainsKey(inst) || !Regex.IsMatch(file, @"^ce_stream_[a-z0-9_]+_tmp[a-z0-9_]*\.ldf$")) throw new Exception("refused: not a throwaway log file");
        return roots[inst] + @"DATA\" + file;
    }
    static List<int> Pids() { if (testPid != 0) return new List<int> { testPid }; var l = new List<int>(); foreach (var p in Process.GetProcessesByName("sqlservr")) l.Add(p.Id); return l; }

    // ---- the engine's handle ----------------------------------------------
    static List<uint[]> Handles(IntPtr proc) {
        int n = 1 << 20, need;
        while (true) {
            IntPtr b = Marshal.AllocHGlobal(n);
            try {
                int st = NtQueryInformationProcess(proc, 51, b, n, out need);
                if (st == unchecked((int)0xC0000004)) { n = Math.Max(need + 65536, n * 2); continue; }
                if (st != 0) throw new Exception("handle list: status " + st.ToString("x"));
                long count = Marshal.ReadInt64(b); var l = new List<uint[]>();
                for (long i = 0; i < count; i++) { IntPtr e = new IntPtr(b.ToInt64() + 16 + i * 40); l.Add(new[] { (uint)Marshal.ReadInt64(e), (uint)Marshal.ReadInt32(e, 24), (uint)Marshal.ReadInt32(e, 28) }); }
                return l;
            } finally { Marshal.FreeHGlobal(b); }
        }
    }
    static string NameOf(IntPtr h) {   // can hang on a pipe, so not on this thread
        string s = null; var t = new Thread(() => { var b = new StringBuilder(1024); if (GetFinalPathNameByHandleW(h, b, 1024, 0) > 0) s = b.ToString(); });
        t.IsBackground = true; t.Start(); return t.Join(300) ? s : null;
    }
    static IntPtr Dup(string inst, string path, out string info) {
        IntPtr own = CreateFileW(Process.GetCurrentProcess().MainModule.FileName, 0x80000000, 7, IntPtr.Zero, 3, 0, IntPtr.Zero);
        uint fileType = 0; foreach (var e in Handles(GetCurrentProcess())) if (e[0] == (uint)own.ToInt64()) fileType = e[2];
        CloseHandle(own);
        int seen = 0; string refused = "";
        foreach (int pid in Pids()) {   // the file's path says whose it is
        IntPtr p = OpenProcess(0x0440, false, pid);   // duplicate a handle, query
        if (p == IntPtr.Zero) { refused += " process " + pid + ": error " + Marshal.GetLastWin32Error(); continue; }
        try {
            foreach (var e in Handles(p)) {
                if (e[2] != fileType || (e[1] & ReadData) == 0) continue;
                IntPtr h; if (!DuplicateHandle(p, new IntPtr(e[0]), GetCurrentProcess(), out h, ReadData | ReadAttr | Sync, false, 0)) continue;
                seen++; string n = NameOf(h);
                if (n != null && string.Equals(n.Replace(@"\\?\", ""), path, StringComparison.OrdinalIgnoreCase)) { info = "engine_access=0x" + e[1].ToString("x") + " file_handles_looked_at=" + seen; return h; }
                CloseHandle(h);
            }
        } finally { CloseHandle(p); }
        }
        throw new Exception("no handle for " + path + " among " + seen + refused);
    }

    // ---- one open file ----------------------------------------------------
    class Source {
        public bool Raw; public IntPtr H, Vol = Bad, Buf, Ov, Ev; public string Info = ""; long cluster; List<long[]> extents; long mapped = -1;
        public long Size() { long s; if (!GetFileSizeEx(H, out s)) throw new Win32Exception(); return s; }
        public Source(string inst, string path, bool raw) {
            Raw = raw; Buf = VirtualAlloc(IntPtr.Zero, (UIntPtr)(5u << 20), 0x3000, 4); Ov = Marshal.AllocHGlobal(32); Ev = CreateEventW(IntPtr.Zero, true, false, null);
            if (!raw) { H = Dup(inst, path, out Info); return; }
            // Attributes only: the engine's exclusive open does not refuse that.
            H = CreateFileW(path, ReadAttr | Sync, 7, IntPtr.Zero, 3, 0, IntPtr.Zero); if (H == Bad) throw new Win32Exception();
            Vol = CreateFileW(@"\\.\" + path.Substring(0, 2), 0x80000000, 3, IntPtr.Zero, 3, 0x60000000, IntPtr.Zero); if (Vol == Bad) throw new Win32Exception();
            uint a, b, c, d; GetDiskFreeSpaceW(path.Substring(0, 3), out a, out b, out c, out d); cluster = (long)a * b; Map(); Info = "cluster=" + cluster + " extents=" + extents.Count;
        }
        void Map() {
            var l = new List<long[]>(); long vcn = 0; var o = new byte[65536];
            while (true) {
                int n; bool ok = DeviceIoControl(H, 0x00090073, BitConverter.GetBytes(vcn), 8, o, o.Length, out n, IntPtr.Zero); int err = Marshal.GetLastWin32Error();
                if (!ok && err != 234) throw new Win32Exception(err);
                int count = BitConverter.ToInt32(o, 0); long at = BitConverter.ToInt64(o, 8);
                for (int i = 0; i < count; i++) { long next = BitConverter.ToInt64(o, 16 + i * 16); l.Add(new[] { at, next, BitConverter.ToInt64(o, 24 + i * 16) }); at = next; }
                if (ok) break; vcn = at;
            }
            extents = l; mapped = Size();
        }
        int ReadAt(IntPtr h, long off, int n) {
            for (int i = 0; i < 32; i++) Marshal.WriteByte(Ov, i, 0);
            Marshal.WriteInt32(Ov, 16, (int)(off & 0xffffffff)); Marshal.WriteInt32(Ov, 20, (int)(off >> 32));
            // The low bit keeps the completion out of any port of the engine's.
            Marshal.WriteInt64(Ov, 24, Ev.ToInt64() | 1);
            int got; if (!ReadFile(h, Buf, n, IntPtr.Zero, Ov)) { int e = Marshal.GetLastWin32Error(); if (e == 38) return 0; if (e != 997) throw new Win32Exception(e); }
            if (!GetOverlappedResult(h, Ov, out got, true)) { int e = Marshal.GetLastWin32Error(); if (e == 38) return 0; throw new Win32Exception(e); }
            return got;
        }
        public byte[] Read(long off, int len) {
            if (off < 0 || len < 1 || len > 4 << 20) throw new Exception("bad range");
            long from = off & ~4095L; int n = (int)(((off + len + 4095) & ~4095L) - from), have = 0; var all = new byte[n];
            if (!Raw) { have = ReadAt(H, from, n); Marshal.Copy(Buf, all, 0, have); }
            else {
                if (Size() != mapped) Map();
                while (have < n && from + have < mapped) {
                    long pos = from + have, vcn = pos / cluster; long[] x = extents.Find(e => vcn >= e[0] && vcn < e[1]); if (x == null || x[2] < 0) break;
                    int part = (int)Math.Min(n - have, x[1] * cluster - pos), g = ReadAt(Vol, x[2] * cluster + pos - x[0] * cluster, part); if (g <= 0) break;
                    Marshal.Copy(Buf, all, have, g); have += g;
                }
                have = (int)Math.Min(have, Math.Max(0, mapped - from));
            }
            int skip = (int)(off - from), k = Math.Max(0, Math.Min(len, have - skip)); var r = new byte[k]; Array.Copy(all, skip, r, 0, k); return r;
        }
        public void Close() { CloseHandle(H); if (Vol != Bad) CloseHandle(Vol); CloseHandle(Ev); }
    }

    // What an ordinary open gives, per share mode.
    static string Probe(string inst, string path) {
        var s = new StringBuilder();
        foreach (var m in new[] { new { N = "read, share all", A = 0x80000000u, F = 0u }, new { N = "read, share all, backup semantics", A = 0x80000000u, F = 0x02000000u }, new { N = "attributes only", A = ReadAttr, F = 0u } }) {
            IntPtr h = CreateFileW(path, m.A, 7, IntPtr.Zero, 3, m.F, IntPtr.Zero); s.Append(m.N + ": " + (h == Bad ? "error " + Marshal.GetLastWin32Error() : "opened") + "; "); if (h != Bad) CloseHandle(h);
        }
        foreach (bool on in new[] { false, true }) {
            string d = Debug(on); foreach (int pid in Pids()) foreach (uint a in new[] { 0x40u, 0x440u }) { IntPtr p = OpenProcess(a, false, pid); s.Append("process " + pid + " access 0x" + a.ToString("x") + " with SeDebugPrivilege " + d + ": " + (p == IntPtr.Zero ? "error " + Marshal.GetLastWin32Error() : "opened") + "; "); if (p != IntPtr.Zero) CloseHandle(p); }
        }
        return s.ToString();
    }

    static void Serve(TcpClient c, string token) {
        var open = new Dictionary<string, Source>(); int next = 1;
        try { using (c) { c.NoDelay = true; var ns = c.GetStream(); var rd = new StreamReader(ns, Encoding.ASCII);
            string line; while ((line = rd.ReadLine()) != null) {
                var p = line.Split('\t'); if (p[0] != token) return;
                byte[] body = new byte[0]; string head;
                try {
                    switch (p[1]) {
                        case "probe": head = "OK\t" + Probe(p[2], PathOf(p[2], p[3])); break;
                        case "open": var s = new Source(p[2], PathOf(p[2], p[3]), p[4] == "raw"); string id = (next++).ToString(); open[id] = s; head = "OK\t" + id + " size=" + s.Size() + " " + s.Info; Console.WriteLine(DateTime.Now.ToString("T") + " reading " + p[2] + " " + p[3] + " (" + p[4] + ")"); break;
                        case "size": head = "OK\t" + open[p[2]].Size(); break;
                        case "read": body = open[p[2]].Read(long.Parse(p[3]), int.Parse(p[4])); head = "OK\t"; break;
                        case "close": open[p[2]].Close(); open.Remove(p[2]); head = "OK\t"; break;
                        case "quit": Console.WriteLine("asked to stop"); Environment.Exit(0); return;
                        default: head = "ERR\tunknown"; break;
                    }
                } catch (Exception e) { head = "ERR\t" + e.Message.Replace("\r", " ").Replace("\n", " "); }
                var h = Encoding.ASCII.GetBytes(head + "\t" + body.Length + "\n"); ns.Write(h, 0, h.Length); ns.Write(body, 0, body.Length);
            } } } catch (IOException) { } finally { foreach (var s in open.Values) s.Close(); }
    }
    public static void Run(int port, string token, double hours, int tpid, string tpath) {
        testPid = tpid; testPath = tpath;
        bool admin = new WindowsPrincipal(WindowsIdentity.GetCurrent()).IsInRole(WindowsBuiltInRole.Administrator);
        var l = new TcpListener(IPAddress.Loopback, port); l.Start(); var end = DateTime.UtcNow.AddHours(hours);
        Console.WriteLine("ce-stream spike: read-only log server on 127.0.0.1:" + port + ", administrator=" + admin + ", SeDebugPrivilege " + Debug(true) + ", ends at " + DateTime.Now.AddHours(hours).ToString("t"));
        while (DateTime.UtcNow < end) { if (!l.Pending()) { Thread.Sleep(20); continue; } var c = l.AcceptTcpClient(); var t = new Thread(() => Serve(c, token)); t.IsBackground = true; t.Start(); }
    }
}
'@
[LogServer]::Run($Port, $Token, $Hours, $TestPid, $TestPath)
