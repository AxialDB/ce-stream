#!/usr/bin/env python3
"""Spike: tail a live SQL Server log file (.ldf). Reads the file only.

The layout is not documented. This is what 2022 CU26 on Linux writes, found by
comparing the file with fn_dblog's raw records. No TDE.

  ldf_tail.py dump FILE            every record: lsn, op, context, tx, raw hex
  ldf_tail.py events FILE OBJECT   commits that took a schema lock on that table
  ldf_tail.py serve PORT FILE...   for keys-batch.ps1, on 127.0.0.1
"""
import os, socket, struct, sys

OPS = {0x02: "LOP_INSERT_ROWS", 0x03: "LOP_DELETE_ROWS", 0x04: "LOP_MODIFY_ROW", 0x06: "LOP_MODIFY_COLUMNS",
       0x80: "LOP_BEGIN_XACT", 0x81: "LOP_COMMIT_XACT", 0x82: "LOP_ABORT_XACT"}
SYSROWSETS = 5 << 16      # the rowset of sys.sysrowsets, the same in every database
CTX = {2: "LCX_CLUSTERED", 19: "LCX_MARK_AS_GHOST"}


def lsn_text(l):
    return "%08x:%08x:%04x" % l


def lsn_parse(s):
    return tuple(int(p, 16) for p in s.split(":"))


class Tail:
    def __init__(self, path):
        self.f = open(path, "rb", buffering=0)
        self.vlfs = {}
        self.at = None        # (sequence, block) of the next block to read
        self.open = {}        # tx -> (begin lsn, name, [records])
        self.done = []        # (commit lsn, begin lsn, tx, name, [records])
        self.torn = 0
        self.rowsets = {}     # rowset -> (object, index), from the rows of sys.sysrowsets
        self.schema = {}      # tx -> objects it took a schema modification lock on
        self.events = []      # (commit lsn, transaction name, objects)
        self.unknown = {}

    def pread(self, n, off):
        # The engine writes past the page cache; do not trust a cached page.
        os.posix_fadvise(self.f.fileno(), off, n, os.POSIX_FADV_DONTNEED)
        return os.pread(self.f.fileno(), n, off)

    def map_vlfs(self):
        """Walk the virtual log files: sequence, size and offset are in each header."""
        size, off, self.vlfs = os.fstat(self.f.fileno()).st_size, 8192, {}
        while off < size:
            h = self.pread(64, off)
            seq, length, start = struct.unpack_from("<I", h, 4)[0], struct.unpack_from("<Q", h, 16)[0], struct.unpack_from("<Q", h, 24)[0]
            if h[0] != 0xAB or start != off or not length:
                break
            if seq:
                self.vlfs[seq] = (off, length)
            off += length

    def block(self, seq, blk):
        """One whole block with its sector bytes put back, or None."""
        off, length = self.vlfs[seq]
        at = blk * 512
        if at + 512 > length:
            return None
        h = self.pread(512, off + at)
        parity = h[0] & 0xC0
        if parity not in (0x40, 0x80) or not h[0] & 0x10:
            return None
        count, used, size = struct.unpack_from("<HHH", h, 2)
        if struct.unpack_from("<IIH", h, 12) != (seq, blk, 1) or not size or size % 512 or at + size > length:
            return None
        b = bytearray(self.pread(size, off + at))
        last = size // 512 - 1
        for s in range(last + 1):
            want = parity | (0x10 if s == 0 else 0) | (0x08 if s == last else 0)
            if b[s * 512] & 0xD8 != want:
                self.torn += 1           # still being written: ask again later
                return None
        for s in range(last + 1):
            b[s * 512] = b[size - 1 - s]
        return b, count, used, size

    def blocks(self):
        """New whole blocks from where the last call stopped."""
        self.map_vlfs()
        if self.at is None:
            self.at = (min(self.vlfs), 16)
        while True:
            seq, blk = self.at
            if seq not in self.vlfs:
                raise SystemExit("history lost: virtual log file %x is gone" % seq)
            got = self.block(seq, blk)
            if got is None:
                if seq + 1 in self.vlfs:
                    # The engine moved on. What was here is whole by now.
                    got = self.block(seq, blk)
                    if got is None:
                        self.at = (seq + 1, 16)
                        continue
                else:
                    return
            b, count, used, size = got
            self.at = (seq, blk + size // 512)
            yield seq, blk, b, count, used

    @staticmethod
    def records(seq, blk, b, count, used):
        starts = [struct.unpack_from("<H", b, used - 2 * k)[0] for k in range(1, count + 1)]
        for k, s in enumerate(starts):
            end = starts[k + 1] if k + 1 < count else used - 2 * count
            yield (seq, blk, k + 1), bytes(b[s:end])

    @staticmethod
    def contents(r):
        """The variable parts: a count, their lengths, then each at four bytes."""
        fixed = struct.unpack_from("<H", r, 2)[0]
        n, = struct.unpack_from("<H", r, fixed)
        lens = struct.unpack_from("<%dH" % n, r, fixed + 2)
        at, out = (fixed + 2 + 2 * n + 3) & ~3, []
        for l in lens:
            out.append(r[at:at + l])
            at = (at + l + 3) & ~3
        return out

    def advance(self):
        for blk in self.blocks():
            for lsn, r in self.records(*blk):
                op, ctx = r[22], r[23]
                tx = struct.unpack_from("<IH", r, 16)
                if op == 0x80:
                    name = b"".join(self.contents(r)[:1]).decode("utf-16-le", "replace")
                    self.open[tx] = (lsn, name, [])
                elif op == 0x82:
                    self.open.pop(tx, None)
                    self.schema.pop(tx, None)
                elif op == 0x81:
                    begin = self.open.pop(tx, None)
                    if begin:
                        if tx in self.schema:
                            self.events.append((lsn, begin[1].rstrip("\0"), self.schema.pop(tx)))
                        self.done.append((lsn, begin[0], tx, begin[1], begin[2]))
                elif op == 0x8D:
                    for c in self.contents(r):
                        if c[:6] == b"\x05\x01\x00\x0c\x00\x00":
                            self.schema.setdefault(tx, set()).add(struct.unpack_from("<i", c, 6)[0])
                elif op == 0x02 and ctx == 2 and struct.unpack_from("<q", r, 48)[0] == SYSROWSETS:
                    # rowsetid bigint, ownertype tinyint, idmajor int, idminor int
                    # idminor 1 is the clustered index, 254 an online rebuild's mapping index
                    rowset, _, obj, index = struct.unpack_from("<qBii", self.contents(r)[0], 4)
                    self.rowsets[rowset] = (obj, index)
                elif op in OPS and ctx in CTX and tx in self.open:
                    c = self.contents(r)
                    rowset, = struct.unpack_from("<q", r, 48)
                    undo = struct.unpack_from("<H", r, 14)[0]
                    self.open[tx][2].append((lsn, OPS[op], CTX[ctx], rowset, undo, c[0] if c else b"", c[2] if len(c) > 2 else b""))
        return lsn_text((self.at[0], self.at[1], 1))


def serve(port, paths):
    tails = {p: Tail(p) for p in paths}
    for t in tails.values():
        t.advance()
    s = socket.socket()
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind(("127.0.0.1", port))
    s.listen(1)
    print("ready", flush=True)
    c, _ = s.accept()
    f = c.makefile("rw", newline="\n")
    for line in f:
        cmd, path, *rest = line.rstrip("\n").split("\t")
        t = tails[path]
        end = t.advance()
        if cmd == "commits":
            for rs, (obj, index) in t.rowsets.items():
                f.write("M\t%d\t%d\t%d\n" % (rs, obj, index))
            low = lsn_parse(rest[0])
            for cm, bg, tx, name, recs in t.done:
                if cm < low:
                    continue
                f.write("T\t%s\t%s\t%x:%x\t%s\n" % (lsn_text(cm), lsn_text(bg), tx[0], tx[1], name.rstrip("\0")))
                for l, op, ctx, rs, undo, c0, c2 in recs:
                    f.write("R\t%s\t%s\t%s\t%d\t%d\t%s\t%s\n" % (lsn_text(l), op, ctx, rs, undo, c0.hex(), c2.hex()))
        oldest = min([v[0] for v in t.open.values()], default=lsn_parse(end))
        f.write("E\t%s\t%s\t%d\n" % (end, lsn_text(oldest), t.torn))
        f.flush()


if sys.argv[1] == "dump":
    t = Tail(sys.argv[2])
    for blk in t.blocks():
        for lsn, r in t.records(*blk):
            print(lsn_text(lsn), "%02x" % r[22], r[23], "%04x:%08x" % struct.unpack_from("<IH", r, 16)[::-1], r.hex())
elif sys.argv[1] == "events":
    t = Tail(sys.argv[2])
    t.advance()
    for lsn, name, objects in t.events:
        if int(sys.argv[3]) in objects:
            print(lsn_text(lsn), name)
elif sys.argv[1] == "serve":
    serve(int(sys.argv[2]), sys.argv[3:])
