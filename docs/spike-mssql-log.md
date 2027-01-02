# Spike: SQL Server transaction log (2026-10-07)

**Status:** 2022 CU26 fixture on `buildcomp`. CDC off. TDE decrypts with the certificate. The first parsers of the log file are spike scripts; there is no crate. The design that uses these notes was refreshed on 2026-12-25 against the v0.6.0 contract: [`mssql-design.md`](mssql-design.md). A second lab run the same day used local Windows SQL Server 2022 and 2025, first RTM and then the December 2026 CU+GDR builds; see [2026-12-25 Windows lab](#2026-12-25-windows-lab). Open points in the design stay open.

**Verdict so far:** With CDC off, a clustered primary key is in the log record. A heap update of a non-key column is not. The whole-transaction rollback is `LOP_ABORT_XACT`. A savepoint undo is a compensating modify inside the commit. A checkpoint in simple recovery dropped the rows from `fn_dblog`. On Linux a second process can read the live log file while `sqlservr` has it open. The file mode is `0640` and owned by `mssql`, so a user outside that group cannot.

## Lab

The Linux lab is `buildcomp` (address and login in the ignored `scripts/spike-mssql/local/lab.env`). The container is `ce-stream-mssql-spike`, published on `127.0.0.1:14333` only, memory cap 4 GiB. `mongo-rs`, `mongo-rs9`, and `mysql-ce` were left running.

| Item | Value |
|------|--------|
| Image | `mcr.microsoft.com/mssql/server:2022-CU26-ubuntu-22.04` |
| Version | `16.0.4265.3` RTM, Developer Edition (64-bit) |
| Database | `ce_stream_spike`, `RECOVERY FULL`, `is_cdc_enabled = 0`, `log_reuse_wait_desc = NOTHING` |
| Script | [`scripts/spike-mssql/run-on-buildcomp.sh`](../scripts/spike-mssql/run-on-buildcomp.sh), SQL in [`scripts/spike-mssql/fixture.sql`](../scripts/spike-mssql/fixture.sql) |
| Raw output | `scripts/spike-mssql/out/fixture-2022.txt` (gitignored) |

An earlier fixture ran on the Windows PC against the local `MSSQLSERVER` service, SQL Server 2025 RTM `17.0.1135.8`, Standard Developer Edition. That machine's Docker engine is Windows containers, so it cannot run the Linux image. The Start menu on that PC shows SQL Server 2025 Setup. The engine is a service (`sqlservr.exe -sMSSQLSERVER` under `MSSQL17.MSSQLSERVER`), not a Start-menu program, which is why it is easy to miss next to the installer. That pass is not the lab. Its opcode notes matched the 2022 run. Its log-file open failed on the data-directory ACL (the interactive Windows user, `UnauthorizedAccessException`), which does not answer sharing.

`fn_dblog` is the oracle. Column values below are `RowLog Contents 0/1/2` as `fn_dblog` returned them. Hex is truncated in the output at 180 characters. Lengths are `DATALENGTH`. The 2022 file has the same shapes. Clustered non-key modify of `dbo.fixed_pk` carries contents 2 `0x1601000000010000`. Heap non-key modify of `dbo.heap_pk` has an empty contents 2.

## What the records contained

| Case | Records | Key and images |
|------|---------|----------------|
| Insert, clustered `int` key, fixed columns | `LOP_INSERT_ROWS` / `LCX_CLUSTERED` | Full row. `id = 1`, `n = 10` are in contents 0 (`0x10000D00010000000A000000…`). |
| Update non-key column, same table (`n` 10 → 11) | `LOP_MODIFY_ROW` / `LCX_CLUSTERED` | Before byte `0x0A`, after byte `0x0B`. Contents 2 is `0x1601000000010000`, which carries the clustering key `1`. The unchanged `bit` column is not in the delta. |
| Update the clustering key (`id` 1 → 2) | `LOP_DELETE_ROWS` / `LCX_MARK_AS_GHOST`, then `LOP_INSERT_ROWS` | Old row and new row, both complete. |
| Delete, clustered | `LOP_DELETE_ROWS` / `LCX_MARK_AS_GHOST` | Deleted row image includes the key. |
| Insert and update, `nvarchar` column | `LOP_INSERT_ROWS`, then `LOP_MODIFY_ROW` | Insert holds `N'open'` as UTF-16. Update holds before `open` and after `shipped`, plus the clustering key in contents 2. |
| Insert, heap, nonclustered PK, second nonclustered index | `LOP_INSERT_ROWS` on `LCX_HEAP`, then two `LCX_INDEX_LEAF` | Heap row has `id` and `n`. Index leaf rows repeat the key. Those are not a second user change. |
| Update non-key column on that heap (`n` 10 → 11) | `LOP_MODIFY_ROW` / `LCX_HEAP`, plus index-leaf delete and insert on `ix_heap_n` | Heap modify is `0x0A` → `0x0B`. Contents 2 length is 0. The nonclustered PK index is not touched. The primary key is not in this update. |
| Delete on that heap | `LOP_DELETE_ROWS` on the nonclustered PK, the other index, and `LCX_HEAP` | The heap delete image includes `id`. |
| Two tables, one `COMMIT` | Two `LOP_INSERT_ROWS`, one `LOP_COMMIT_XACT` | One transaction. `two_b` shows as `Unknown Alloc Unit` because the table was dropped before `fn_dblog` resolved the name. |
| `ROLLBACK` | Insert, compensation delete with empty images, `LOP_ABORT_XACT` | No commit. |
| Nested `BEGIN TRAN` / `COMMIT` | One `LOP_BEGIN_XACT`, insert, modify, one `LOP_COMMIT_XACT` | The inner commit is not its own log transaction. |
| `ROLLBACK` to a savepoint | Insert, `LOP_MARK_SAVEPOINT`, modify `0x01` → `0x63` (1 → 99), compensating modify back to `0x01`, then commit | The undone value is in the log. Skipping the compensation would emit it. |
| `nvarchar(max)` of 100 characters | `LOP_INSERT_ROWS`, contents 0 length 215 | Inline. The `x` characters are in the row. |
| `nvarchar(max)` updated to 4000 characters | `LOP_MODIFY_ROW`, contents 1 length 8000 | The new value is in the log record, not a separate LOB chain, at this size. Larger than 8000 bytes was not tried. |
| `INSERT … WITH (TABLOCK)` of 100 rows, full recovery | 100 `LOP_INSERT_ROWS` / `LCX_HEAP`, then commit | Not minimally logged on this build in full recovery. |
| `TRUNCATE` | `LOP_SET_BITS`, `LOP_MODIFY_ROW` on PFS, `LOP_HOBT_DDL`, catalog rows | No per-row delete. Not a row image, and not a single truncate record. |
| `ALTER TABLE ADD`, `sp_rename`, `DROP TABLE` | System catalog rows (`sys.sysschobjs`, `sys.syscolpars`, and the rest) | Names show up as UTF-16 inside those rows (`extra`, `two_a_renamed`, `two_b`). There is no DDL statement text. Not a clean `Dropped` or `Renamed` without parsing the catalog format. |
| `LOP_LOCK_XACT` | Inside ordinary inserts | Not a row change. Failing the stream on it would reject every commit. |

`log_reuse_wait_desc` stayed `NOTHING` after the full-recovery commits. Nothing held the log.

## Simple recovery

Database `ce_stream_spike_simple`, one insert named `spike_simple`, then `CHECKPOINT`.

| | `fn_dblog` rows for that transaction |
|--|--------------------------------------|
| Before checkpoint | 4 |
| After checkpoint | 0 |

`is_cdc_enabled` was 0. Simple recovery dropped the records. Full recovery stays the rule.

## Live log file

Path inside the container: `/var/opt/mssql/data/ce_stream_spike_log.ldf`

`-rw-r----- mssql mssql`, 8388608 bytes, while the engine was accepting connections.

| Reader | Result |
|--------|--------|
| Second process as `mssql` (`uid` 10001), the container's default user | Read 8192 bytes. Head `01 0f 00 00 08 02 00 00 …`. |
| Second process as root | Read 512 bytes. |
| User `ce_reader`, not in the `mssql` group | `Permission denied` on open. |

The engine did not hold the file so that another process could not read it. The denial is the file mode. The ce-stream OS user has to be `mssql` or in that group (or root). This does not fall back to change tables or a CLR DLL.

The preferred production file is still the replica's log, not the primary's. This container is one instance. It only shows that a live log can be read beside `sqlservr`.

## TDE

A certificate `ce_stream_tde` was created in `master` on the same 2022 instance. The database encryption key is AES-256. `encryption_state` reached 3. The active VLF's `vlf_encryptor_thumbprint` is that certificate. Scripts: [`tde.sql`](../scripts/spike-mssql/tde.sql), [`tde-log.sql`](../scripts/spike-mssql/tde-log.sql), check [`decrypt-tde.py`](../scripts/spike-mssql/decrypt-tde.py). The certificate files are gitignored under `scripts/spike-mssql/out/`.

The raw `.mdf` and `.ldf` do not contain the marker strings. `DBCC PAGE` and `fn_dblog` do, because they run inside the engine.

Outside the process, with the exported certificate:

| Step | What matched |
|------|----------------|
| Private key | PVK, password from the backup. RSA-3072. |
| Database encryption key | On the boot page, after the certificate thumbprint. AES-256. The same blob is in the encrypted VLF header. |
| Data page `(1:360)` | Body after the 96-byte header, AES-CBC. IV is the page id, the file id, then eight zero bytes. The decrypted body matches `DBCC PAGE`, including `CESTREAM_TDE_MARKER_7f3a`. |
| Log block for LSN `0000002B:000003B8` | File offset `vlf_begin_offset + 0x3B8 * 512`. A 24-byte header is readable and carries that block id. The rest is AES-CBC with the same key. The 57-byte row image matches `fn_dblog` for `CESTREAM_TDE_LOG_9c2e`. |

That insert was made after `RECOVERY FULL` and a full backup, so a checkpoint could not drop it. EKM and Azure Key Vault were not tried.

## 2026-12-25 Windows lab

Local instances on this PC. CDC off. `fn_dblog` is still the oracle. Raw output is gitignored under `scripts/spike-mssql/out/`.

| Item | 2022 | 2025 |
|------|------|------|
| Instance | `localhost` (`MSSQLSERVER`) | `localhost\MSSQL2025` |
| Version | `16.0.1000.6` RTM, Developer | `17.0.1000.7` RTM, Enterprise Developer |
| Database | `ce_stream_spike`, `RECOVERY FULL`, `is_cdc_enabled = 0` | same |

The opcode fixture matched the 2022 CU26 notes on both builds: clustered non-key update carries the clustering key and not the unchanged columns; heap non-key update has empty contents 2; rollback is `LOP_ABORT_XACT`; savepoint undo is a compensating modify; simple recovery checkpoint drops the `fn_dblog` rows. Two 2025 differences in the same fixture: the 100-character `nvarchar(max)` insert row header is not byte-identical to 2022, and `ALTER TABLE ADD` logged `LOP_INVALIDATE_CACHE` before commit.

### Update images

Same as 2026-10-07. A clustered non-key update still logs the changed bytes and the clustering key. A heap non-key update still logs no key. Filling a full `before` / `after` row from those records is still an open design point.

### `nvarchar(max)` above 8000 bytes

`REPLICATE(CAST(N'q' AS nvarchar(max)), 5000)` is 10000 bytes. On both builds the update logged two `LOP_MODIFY_ROW` / `LCX_TEXT_MIX` records (contents 0/1 lengths 8000 and 1960) and a 1-byte clustered modify, then commit. The value is in the log. It is not one clustered row image.

### Seed wait

One held transaction, then `mark` as `sys.dm_db_log_stats.log_end_lsn`, then poll `sys.dm_tran_active_transactions` until that name is gone, then `SELECT`. On both builds:

| Moment | Result |
|--------|--------|
| At the mark, row inserted and not committed | `READUNCOMMITTED` sees it. A default `SELECT` hits lock timeout 200 ms and does not see it. |
| After the named transaction leaves `sys.dm_tran_active_transactions` | The committed `SELECT` sees the row. Wait was about 5.6 s, the hold delay. |

Four writers, 20 inserts each, mark while all four had an open transaction: committed row count at the mark was 28 on 2022 and 32 on 2025. After those sessions had no active user transaction, the count was 80 on both, and the first id of each writer was present.

That shows a snapshot after this wait contained the rows committed before the mark, and the row that committed during the wait. It does not lock the wait rule. `sys.dm_tran_active_transactions` is instance-wide; the four-writer wait used sessions in this database.

### `log_end_lsn` against `fn_dblog`

Microsoft's page calls `log_end_lsn` the last log record. On these builds that was not a stable reading:

| Moment | 2022 | 2025 |
|--------|------|------|
| Quiet, after the hold test | `log_end_lsn` `00000027:000004C0:0001`, last `fn_dblog` LSN `00000027:000004B8:0002` | `log_end_lsn` equalled the last `fn_dblog` LSN `0000002C:000004D8:0001` |
| Held insert, not committed | `log_end_lsn` `00000027:00000D80:0001`, last record `00000027:00000D80:002A` `LOP_INSERT_ROWS` | `log_end_lsn` `0000002C:00000998:0001`, last record `0000002C:00000998:002B` `LOP_INSERT_ROWS` |
| Four writers at the mark | `log_end_lsn` `00000027:00000C40:0001`, last `fn_dblog` `00000027:00000C58:0004` | `log_end_lsn` `0000002C:00000890:0001`, last `fn_dblog` `0000002C:000008B8:0001` |

While a transaction was open, `fn_dblog` already showed a later LSN in the same block as `log_end_lsn`. Whether `mark()` can be that `log_end_lsn` stays open.

### `covers` at a commit boundary

On 2022, one pair of adjacent records was `LOP_COMMIT_XACT` at `00000027:00000298:0012` then `LOP_BEGIN_XACT` at `00000027:00000298:0013`. No commit LSN equalled the next commit LSN. A commit starts at its own LSN. Whether `covers` compares by the commit LSN or by the next LSN stays open.

### Schema controls

`TRUNCATE`, `ALTER TABLE ADD`, `sp_rename`, and `DROP TABLE` still write catalog and allocation records, with no DDL text. Same as 2026-10-07. The stream-stop rule is unchanged.

### Windows log-file ACL

Paths from `sys.database_files`:

- `C:\Program Files\Microsoft SQL Server\MSSQL16.MSSQLSERVER\MSSQL\DATA\ce_stream_spike_log.ldf`
- `C:\Program Files\Microsoft SQL Server\MSSQL17.MSSQL2025\MSSQL\DATA\ce_stream_spike_log.ldf`

The interactive user cannot list those `DATA` directories. `icacls` and `[System.IO.File]::Open(..., Read, ReadWrite)` both fail with access denied. Sharing with `sqlservr` was not reached. This is the same class of denial as the earlier Windows pass.

Decision 2026-12-25: the ce-stream OS user must be able to read the log files. The default Windows ACL is not that grant.

Elevated `icacls` on both `DATA` directories, before the grant: `SYSTEM`, `Administrators`, and the instance service SID, all Full Control. Each `.ldf` itself: the service SID, `OWNER RIGHTS`, and `Administrators`. After the interactive user was granted read, `[System.IO.File]::Open` no longer failed with access denied. It failed with "being used by another process" on both instances, for share modes Read, Write, ReadWrite, and ReadWrite+Delete.

A second `CreateFile` still failed with error 32 after elevation, including `FILE_FLAG_BACKUP_SEMANTICS`. Microsoft documents that a `CreateFile` share mode of zero is exclusive: the file cannot be opened again until that handle closes. SQL Server holds that exclusive handle on the live `.ldf`.

Fivetran HVR Direct on Windows requires the agent to run as the SQL Server service account, or as another account with `SeDebugPrivilege`. Their HVA error `F_JD0A57` is `Failed to retrieve database server process handle`. On this PC, elevated `OpenProcess` on both `sqlservr` processes succeeded. Duplicating the exclusive `.ldf` handle from each process, then an overlapped 4096-byte read, returned the same head as the Linux spike: `01 0f 00 00 08 02 00 00`. Unelevated `OpenProcess` failed with access denied. A plain file open is not the Windows live-log path. The handle path is.

Decision 2026-12-25, for now: follow Fivetran HVR Direct. The Windows reader runs as the SQL Server service account, or as another account with `SeDebugPrivilege`. CLR stays out. Reopened the same day: see [below](#the-live-log-file-on-windows).

### After the CU upgrade

The PC was restarted, then both instances were patched to the December 8, 2026 CU+GDR builds: 2022 `16.0.4335.5`, 2025 `17.0.5075.4`.

The opcode fixture on those builds kept the same key shapes: clustered non-key modify still carries contents 2 `0x1601000000010000`; heap non-key modify still has empty contents 2; rollback is still `LOP_ABORT_XACT`; simple recovery checkpoint still drops the rows from `fn_dblog`. One 2025 change: the clustered insert of `dbo.fixed_pk` ended `19030000` on RTM and `01030000` on `17.0.5075.4`. The 2022 insert already ended `01030000`.

`log_end_lsn` still did not name the last `fn_dblog` record. Quiet, after the fixture:

| | `log_end_lsn` | last record | last commit |
|--|--|--|--|
| 2022 `16.0.4335.5` | `00000027:00000388:0001` | `00000027:00000388:0039` | `00000027:00000380:0001` |
| 2025 `17.0.5075.4` | `0000002C:000003E0:0001` | `0000002C:000003E0:0037` | `0000002C:000003D8:0001` |

The restart reset the earlier file grants. Unelevated `CreateFile` of the live `.ldf` failed with access denied. After the grant was restored, `CreateFile` failed with error 32 on both instances. An elevated process that opened `sqlservr` and duplicated its `.ldf` handle read 4096 bytes on both builds. The head was again `01 0f 00 00 08 02 00 00`.

The lab grant is now persistent. The interactive user has read on both `DATA` directories and on the files in them. A startup task `ce-stream-mssql-ldf-read` runs as `SYSTEM` two minutes after boot and applies that grant again. Script: [`scripts/spike-mssql/grant-ldf-read.ps1`](../scripts/spike-mssql/grant-ldf-read.ps1). A SQL Server service restart did not remove the file ACE.

### Mark candidates on the CU builds

`fn_dblog` stayed the oracle. Each sample read `log_end_lsn`, the last log record, and the last `LOP_COMMIT_XACT` in one statement.

Quiet, after 20 committed inserts, both builds had `log_end_lsn` on the next block at slot `0001`, and the last record equalled the last commit. No commit LSN was past `log_end_lsn`.

During a held insert, both builds again had `log_end_lsn` at slot `0001` of the current block, a later uncommitted record in that same block, and the last commit in the previous block. `log_end_lsn` was still at or past that last commit.

Four sessions committing inserts, sampled for about 8 seconds:

| | Samples | Last record past `log_end_lsn` | Commit past `log_end_lsn` | `log_end_lsn` behind last commit |
|--|--|--|--|--|
| 2022 `16.0.4335.5` | 140 | 114 | 0 | 0 |
| 2025 `17.0.5075.4` | 124 | 5 | 0 | 0 |

On these builds, `log_end_lsn` was not the last log record, and it was still at or past every commit that had already finished. Whether `mark()` stays that value is still open.

### Seed wait, `covers`, and update images on the CU builds

Same instances: 2022 `16.0.4335.5`, 2025 `17.0.5075.4`. CDC off. `fn_dblog` stayed the oracle.

**Seed wait.** One held insert, three committing writers, then `mark` as `log_end_lsn` while the hold was still named in `sys.dm_tran_active_transactions`. A default `SELECT` of the held row hit lock timeout 200 ms. After that named transaction left the DMV, a committed `SELECT` saw every id that had been committed at the mark, the two prior rows, and the held row. Wait was about 11.2 s on both builds, the rest of the 12 s hold.

| | 2022 | 2025 |
|--|--|--|
| Hold named at mark | yes | yes |
| Committed rows at mark, hold excluded | 38 | 38 |
| Ids from the mark missing after the wait | 0 | 0 |
| Held row after the wait | present | present |

The mark and the last commit were read in separate statements, so this run does not re-check `log_end_lsn` against the last commit. The wait polled the named hold. It did not lock which other sessions `wait_settled()` must watch. The wait rule stays open.

**`covers`.** Four sessions, 50 committed inserts each. No commit LSN equalled the next commit LSN. A later commit often started at the previous commit's next-record LSN:

| | Commits | Next commit starts at previous next-record LSN |
|--|--|--|
| 2022 | 1471 | 127 |
| 2025 | 1665 | 143 |

Examples: 2022 commit `00000029:00000D50:0005`, next record and next commit both `00000029:00000D50:0006`. 2025 commit `0000002F:00000470:0005`, next record and next commit both `0000002F:00000470:0006`. The last commit in each scan had no next record yet. Comparing by the commit LSN, or by the next LSN, stays open.

**Update images.** Table `dbo.upd_cu (id int PK, n int, flag bit, name nvarchar(20), extra int NULL)`, start row `(1, 10, 1, N'open', 7)`. Both builds logged the same shapes:

| Update | Contents 0 / 1 / 2 |
|--------|---------------------|
| `n` 10 → 11 | 1 / 1 / 8 bytes. `0x0A`, `0x0B`, key `0x1601000000010000`. `flag`, `name`, and `extra` are absent. |
| `n` 11 → 12 and `flag` 1 → 0 | 5 / 5 / 8. Changed bytes and the key. `name` and `extra` are absent. |
| `extra` 7 → NULL | 7 / 7 / 8. The null change and the key. Other columns are absent. |
| `name` `open` → `shipped` | 9 / 15 / 8. Old and new `nvarchar` bytes and the key. Other columns are absent. |
| Heap `n` 10 → 11 | 1 / 1 / 0. Changed byte only. No key. |

Filling a full `before` / `after` row from those records is still an open design point. A heap non-key update still carries no key.

### Keys from the log, rows from a snapshot

Script: [`scripts/spike-mssql/keys-batch.ps1`](../scripts/spike-mssql/keys-batch.ps1). It creates `ce_stream_keys_tmp` and drops it at the end. CDC off, `ALLOW_SNAPSHOT_ISOLATION ON`, a full backup to `NUL` first so the log chain exists. `fn_dblog` stands in for the file reader. The log gives only which keys committed transactions changed; the rows are read by key in a snapshot. After every batch the copy is compared, row by row, with both whole tables read in that same snapshot.

Eight writers, 30 seconds: multi-statement transactions, rollbacks, savepoint rollbacks, key changes, page splits, `nvarchar(max)` values, one writer holding transactions open for up to 3 seconds. One table has an `int` key, the other a `varchar` + `int` + `nvarchar` key.

| | 2022 `16.0.4335.5` | 2025 `17.0.5075.4` |
|--|--|--|
| Batches / commits | 2982 / 7424 | 2816 / 7811 |
| Next batch starts at the mark read **after** the snapshot opened | 2967 batches wrong, 7 rows wrong at the end | 2628 wrong, 1 row wrong at the end |
| Next batch starts at the mark read **before** the snapshot opened | 0 wrong | 0 wrong |
| The same, plus transactions open at that mark | 0 wrong | 0 wrong |

- **The next batch starts at the mark read before the snapshot.** A commit logged between the snapshot and a later mark is not in the snapshot, and starting at the later mark never reads it again.
- A commit logged before the mark and not yet visible in the snapshot was not caught here. Carrying the transactions open at the mark covers it and cost about 1% more key reads.
- **The reader has to go back to the start of the oldest transaction open at the mark.** The list of open transactions and the mark are two reads. A short transaction can begin and end around them and be in neither, so the position to read from is taken before the list.
- **With snapshot isolation on, most updates log `LOP_MODIFY_COLUMNS`, not `LOP_MODIFY_ROW`.** 8534 against 3212 on 2022. The earlier fixtures ran with it off and have only `LOP_MODIFY_ROW`. In both records contents 2 is the clustering key, as an index record. Contents 0 of `LOP_MODIFY_COLUMNS` can start with the same byte as a key and is not one.
- Undo records of a rollback have `COMPENSATION` in their description, and may have no key. The change they undo named it.
- Every other record on the clustered index named its key.

One-statement cases on `NONE`, `ROW`, and `PAGE` compression, with a `varchar(20)` key: update of one column, of two apart, of a `varchar`, an `nvarchar(max)` replaced, `.WRITE` in place, delete, insert. The whole key was in the log in all 21, on both builds. Integer keys in compressed tables are in the next section.

### Compression, delayed durability, and accelerated database recovery

The same script with `-Variant`, six writers, 22 seconds, both builds at once.

| Variant | Batches 2022 / 2025 | Start at the earlier mark | The same, plus open transactions |
|--|--|--|--|
| `compressed`: one `PAGE` and one `ROW` table | 1737 / 1675 | 0 wrong | 0 wrong |
| `adr` | 1657 / 1712 | 0 wrong | 0 wrong |
| `delayed`: `DELAYED_DURABILITY = FORCED` | 1865 / 1611 | **1839 / 1593 wrong**, 10 / 5 rows wrong at the end | **1839 / 1593 wrong** |
| `delayed_flush`: the same, with `sp_flush_log` before the later mark | 1562 / 1549 | 0 wrong | 0 wrong |

- **Delayed durability breaks the rule.** A snapshot sees a delayed commit before the commit is in the log file, and `log_end_lsn` does not count it.
- A compressed record keeps its key in a compressed form: four bits of length per column, integers big-endian with an offset, Unicode in SCSU. Only the single-byte part of SCSU was met.
- Under accelerated database recovery a savepoint rollback writes `LOP_REVERT_ROW`. The change it undoes named the key.
- The server's list of open transactions can miss one whose commit is still on its way to the file (2 rows with `adr` on 2022, more with delayed durability). No batch was wrong, but a reader must take its restart point from the log it has read.

### The live log file, and an availability-group secondary

[`ldf_tail.py`](../scripts/spike-mssql/ldf_tail.py) reads the `.ldf` and nothing else. Two throwaway 2022 CU26 containers (`16.0.4265.3`) on `buildcomp`, one availability group, `CLUSTER_TYPE = NONE`, asynchronous commit, readable secondary. The containers are removed.

- 2502 records in `fn_dblog`, 2502 in the file with the same bytes. The file had 378 more: some are older than what `fn_dblog` returns, some newer.
- The primary's and the secondary's file held the same 11665 records, byte for byte. When the database was quiet, both ended at the primary's `log_end_lsn`.
- The secondary's file was behind the primary's by 31 ms at the median, 76 ms at the 95th percentile, 218 ms at most, over 153 commits.

`keys-batch.ps1` with its keys from the file, six writers on the primary, a log backup every 2.5 seconds so log space is reused:

| Rows and file read from | Batches / commits | Start at the later mark | Start at the earlier mark | Plus open transactions |
|--|--|--|--|--|
| Primary | 32 / 1147 | 16 wrong | 0 wrong | 0 wrong |
| Secondary | 54 / 1403 | 54 wrong, 396 rows at the end | 0 wrong | 0 wrong |

On the secondary the earlier mark is `last_redone_lsn` and the later one is the end of its own file. The batches are few because every read crosses the network and the disk is slow. No block was met half written.

### Schema changes and rebuilds

With `fn_dblog` on both Windows builds, then from both live files.

- Every `TRUNCATE`, `ALTER TABLE`, `sp_rename`, `DROP TABLE`, and index rebuild leaves a schema modification lock that names the table, in the transaction that did it, also inside `BEGIN TRAN`. `REORGANIZE`, `CREATE INDEX`, `UPDATE STATISTICS`, and statements on other tables leave none. A rolled-back truncate has the lock and ends in `LOP_ABORT_XACT`.
- **An index rebuild gives the table a new rowset id.** The insert into `sys.sysrowsets` that announces it holds the new id, the object id, and the index id (1; 254 is an online rebuild's mapping index).
- Both tables rebuilt all the time, offline and online, under writers, keys from the primary's file: 12 rebuilds, 40 batches, 0 wrong. An earlier run of 17 rebuilds and 110 batches was also right, but took index 254 for the table and failed to decode 12 records. The control that ignores new rowsets was wrong in 84 of 84 batches.
- In that load the later mark was not wrong either, so this run says nothing about marks.
- A rebuild after the snapshot opened makes the next read fail with error 3961. 10 batches were taken again.

Not covered here: the parser with TDE, partitions, a secondary that falls far behind, a failover, and schema changes while reading on the secondary.

### Change tracking against reading the log

Scripts: [`tracking-cost.sql`](../scripts/spike-mssql/tracking-cost.sql), [`tracking-writers.sh`](../scripts/spike-mssql/tracking-writers.sh), [`tracking-batches.sql`](../scripts/spike-mssql/tracking-batches.sql), [`tracking-truncate.sql`](../scripts/spike-mssql/tracking-truncate.sql). They use databases of their own and leave none behind. The write cost was measured on the Windows desktop with both local instances, one after the other. "Before" is a database with snapshot isolation on, which both ways need. "After" is the same with change tracking on.

One row per transaction, median of three rounds:

| | 2022 before | 2022 after | 2025 before | 2025 after |
|--|--|--|--|--|
| Insert, µs | 56 | 72 | 64 | 75 |
| Update, µs | 60 | 72 | 68 | 77 |
| Delete, µs | 61 | 70 | 63 | 72 |
| CPU per transaction, µs | 17 to 20 | 23 to 27 | 19 to 21 | 25 to 29 |
| Log bytes: insert, update, delete | 518, 425, 501 | 1097, 1014, 1080 | 517, 425, 501 | 1095, 1014, 1080 |
| Eight writers, transactions per second | 106,900 | 54,200 | 110,000 | 62,700 |

50,000 rows in one transaction, per row:

| | 2022 before | 2022 after | 2025 before | 2025 after |
|--|--|--|--|--|
| Insert, µs | 2.3 | 4.6 | 3.1 | 3.9 |
| Update, µs | 2.3 | 4.2 | 2.3 | 3.4 |
| Delete, µs | 0.7 | 1.9 | 0.7 | 1.7 |
| Log bytes: insert, update, delete | 289, 182, 251 | 470, 334, 395 | 287, 182, 251 | 450, 334, 395 |

- These are tight loops on a small row and a fast local disk, so they show the most it can cost. An application that does more per transaction loses a smaller share. The PC was in use, so times are rougher than log bytes.
- Snapshot isolation alone cost nothing visible on small transactions, and up to 1.8 times the time of a bulk write.
- It keeps about 46 bytes per changed row and 54 per transaction until the retention ends. The cost of the cleanup was not measured.
- A tracked write always waits for the disk. With delayed durability it took 66 to 82 µs, against 6 to 9 without tracking.

Batches, on the primary, as Microsoft documents it (version, keys, and rows in one snapshot), four writers for 30 seconds: 0 of 3379 wrong on 2022 and 0 of 2710 on 2025, over 1431 and 1430 commits. The control that starts one version late was wrong in 2620 and 1769.

On an availability-group secondary, 2022 CU26 (`16.0.4265.3`):

- `CHANGETABLE` fails with error 22117. Microsoft says the same: run it on the primary.
- **`CHANGE_TRACKING_CURRENT_VERSION()` does not fail there. It returned 0** while the primary was at 3.
- Keys from the primary with rows from a secondary's snapshot was not tested. A linked server cannot do it (error 7420), so it needs a client with a connection to each.

Schema changes:

- An index rebuild, an added, altered, or dropped column, and a rename need nothing and are not reported. Dropping the primary key is refused (error 3727).
- **A `TRUNCATE` can be missed.** The documented check copies a table again when the last version is below the minimum valid one. If nothing was committed between the last sync and the truncate, the two are equal, no change is reported, and the copy keeps every row. Same on both builds. A consumer has to remember the minimum as well and copy again when it moves up to its own version.

### The live log file on Windows

Scripts: [`win-log-server.ps1`](../scripts/spike-mssql/win-log-server.ps1) runs as administrator and only hands out bytes of a throwaway database's log file. [`win-ldf-tail.ps1`](../scripts/spike-mssql/win-ldf-tail.ps1) is the parser, the same as `ldf_tail.py`, and needs no rights. 2022 `16.0.4335.5` and 2025 `17.0.5075.4`, Windows 11, NTFS on a local SSD.

Two ways of reading were tested: from the volume, and [through the engine's handle](#through-the-engines-handle).

**From the volume.** Open the file for its attributes only: the engine's exclusive open does not refuse that. Ask NTFS where the file's clusters are. Read those clusters from the volume. The `sqlservr` process is not touched.

- **Every record matched `fn_dblog`**: 4343 of 4343 on 2022 and 4434 of 4434 on 2025, and later 2,232,958 of 2,232,958 on 2022. The layout is the one found on Linux.
- One small read took 57 µs. Whole-file reading ran at about 650 MB/s. A commit was readable 1.2 ms after the client saw it, at the median, and 11 ms at most.
- 1,500,000 rows in one insert: committed after 1.3 s, read to the end after 3.4 s, no row missing.

`keys-batch.ps1` with its keys from the live file, eight writers for 25 seconds, a log backup every 2.5 seconds:

| | Batches / commits | Start at the later mark | Start at the earlier mark | Plus open transactions |
|--|--|--|--|--|
| 2022 | 1880 / 6216 | 1858 wrong | 0 wrong | 0 wrong |
| 2025 | 1900 / 6599 | 1784 wrong | 0 wrong | 0 wrong |
| 2022, 16 rebuilds meanwhile | 1221 / 5088 | 1221 wrong | 0 wrong | 0 wrong |
| 2025, 22 rebuilds meanwhile | 1553 / 6372 | 1330 wrong | 0 wrong | 0 wrong |

**Holding the file gets in nobody's way.** With the reader attached, the log was grown to 64 MB, filled, shrunk to 8 MB, and the database was taken offline, brought back, and dropped. Each step worked. The reader followed through all of it, and read all 122,500 inserted rows.

**What it costs the writers.** Eight writers flat out with the reader on the same PC, transactions per second, mean of three rounds:

| | 2022 | 2025 |
|--|--|--|
| No reader | 146,000 | 144,200 |
| Reader, every 50 ms | 106,900 (27% fewer) | 112,200 (22% fewer) |
| The same reads, not parsed | 134,300 (8% fewer) | 135,500 (6% fewer) |
| 100 MB/s of old log read | 142,200 | 149,500 |
| One core kept busy | 140,000 | 137,200 |

Most of the loss came with parsing, in a test parser that allocates an object per record. How a Rust parser compares is not known. The poll interval made no difference between 1 and 200 ms. A first version that never paused at the end of the log cost about 45%. Writers that are not flat out were tried, and the timings were too noisy to use. A reader on a secondary costs the primary's machine nothing.

- No block was met half written, on either build, at up to 160,000 transactions per second.
- Not tested, for either way of reading: the engine's service account, an availability-group secondary on Windows, a reader that falls behind until the space is reused, more than one log file, and TDE.

#### Through the engine's handle

The reader duplicates the `sqlservr` handle to the log file and reads through it. Same runner, parser, and builds, as administrator.

- **Every record matched `fn_dblog`**: 4356 of 4356 on 2022 and 4435 of 4435 on 2025.
- One small read took 57 µs. Whole-file reading ran at 625 MB/s on 2022 and 606 MB/s on 2025. A commit was readable after 0.7 ms at the median, and 5 ms at most.

The same batches, eight writers for 25 seconds, a log backup every 2.5 seconds:

| | Batches / commits | Start at the later mark | Start at the earlier mark | Plus open transactions |
|--|--|--|--|--|
| 2022 | 2392 / 6006 | 2333 wrong | 0 wrong | 0 wrong |
| 2025 | 2408 / 6965 | 2385 wrong | 0 wrong | 0 wrong |
| 2022, 9 rebuilds meanwhile | 1773 / 4001 | 1664 wrong | 0 wrong | 0 wrong |
| 2025, 15 rebuilds meanwhile | 1627 / 5823 | 1418 wrong | 0 wrong | 0 wrong |

**Holding the handle does get in the way.** Script: [`win-log-hold.ps1`](../scripts/spike-mssql/win-log-hold.ps1). Same result on both builds:

| While the reader holds the file | Engine's handle | Volume |
|--|--|--|
| Grow, write, log backup, shrink | Work | Work |
| `SET OFFLINE` | Works | Works |
| `SET ONLINE` | **Fails**, error 5120 (operating system error 32). The database is left in `RECOVERY_PENDING` | Works |
| `DROP DATABASE` | The database is gone, error 3737 after 1.1 s, and **the log file is still on disk**, also after the reader lets go | Works, file removed |

After the reader let go, `SET ONLINE` worked and all rows were there. The likely cause is that the duplicate keeps the engine's exclusive open alive after the engine has closed its own handle. A reader that takes the handle only for each read would shorten the time it is in the way; that was not tried. A failover or a restart of the database may meet the same lock; that was not tried either.

**What it costs the writers.** Same measurement, mean of three rounds, transactions per second. The rounds were noisier than in the volume run, up to a factor of two between rounds, so the small differences between the two ways mean nothing:

| | 2022 | 2025 |
|--|--|--|
| No reader | 131,500 | 144,600 |
| Reader, every 50 ms | 99,200 (25% fewer) | 106,400 (26% fewer) |
| The same reads, not parsed | 115,200 (12% fewer) | 123,900 (14% fewer) |

#### Committed, and still only in memory?

Script: [`win-log-ram.ps1`](../scripts/spike-mssql/win-log-ram.ps1). Commit one row, read the log from disk once at once, look for the row. The read ended 0.6 ms after the commit returned, at the median.

| | Commits looked for | There at the first read |
|--|--|--|
| Normal commits, volume | 2998 on 2022, 2998 on 2025 | All |
| Normal commits, engine's handle | 999 on 2022, 999 on 2025 | All |
| Delayed durability, volume | 1000 on 2022, 1000 on 2025 | 38 and 30 |
| Delayed durability, engine's handle | 1000 on 2022, 1000 on 2025 | 24 and 38 |

A normal commit returns only after its log is on disk, and both ways of reading see it there. A delayed one returns first. The rows missed at first were all on disk by a second look or after `sp_flush_log`. The two ways of reading do not differ here: neither sees the engine's memory. Not tested: a power cut, and a drive cache that loses writes.

The spike's volume reader asks for the file's cluster map again only when the file's size changes. If a defragmenter moves the file, the size stays the same and the map is out of date. The block checks should then refuse what it reads, so it would stall. That was not tested. A real reader has to check the map around each read.

#### Taking the risks out

2022 `16.0.4335.5` and 2025 `17.0.5075.4`, throwaway databases. The shared checks are in [`win-log-lib.ps1`](../scripts/spike-mssql/win-log-lib.ps1).

What the design makes of these results: [`mssql-design.md`](mssql-design.md#direct-reading-the-main-mode).

**A log block has a checksum.** Bytes 24 to 27 of its header. It is the data page checksum: the xor of each 512-byte sector's 32-bit words, rotated left by the sector's distance from the last one, all xored together, with the field itself as 0. It covers the bytes as they lie on disk, with the sector marks in place. It was right in all 3,768 whole blocks of the two images. The field is 0 when the database has `PAGE_VERIFY` set to `NONE` or `TORN_PAGE_DETECTION` ([`win-log-pagesum.ps1`](../scripts/spike-mssql/win-log-pagesum.ps1)). Not looked at under TDE.

**Torn and missing blocks.** Offline, on images of a live log taken as its space was reused ([`win-log-capture.ps1`](../scripts/spike-mssql/win-log-capture.ps1), [`log-block-check.ps1`](../scripts/spike-mssql/log-block-check.ps1)). Some sectors of a block were put back to what an older image had there, or to zeros. The images are three reuses apart, so the older content is staler than a real tear would find.

| | 2022 | 2025 |
|--|--|--|
| Torn blocks made | 370,176 | 372,891 |
| Passed the sector marks | 69,990 | 70,452 |
| Passed the marks and the checksum | 0 | 0 |
| Blocks returned past a missing one, 200 tries | 0 | 0 |

The sector marks alone are not enough: they hold one bit of history, so a sector from two reuses ago looks current.

**The file moved, the size the same** ([`win-log-moved.ps1`](../scripts/spike-mssql/win-log-moved.ps1)). The log was shrunk, another database took the space, and the log grew back to 128 MB. A volume reader with its old cluster map then read 92 of 128 MB from the wrong place. It found 457 of 5,081 blocks on 2022 and 464 of 5,092 on 2025, and accepted no wrong one. With the map asked for again it found all of them. A defragmenter was not run.

**The engine's handle, opened only for each poll** ([`win-log-short.ps1`](../scripts/spike-mssql/win-log-short.ps1)). A database was taken offline, brought online, and dropped over and over while a reader polled. 402 times online and 402 drops, on both builds, polls 50 ms apart and with no pause: **none failed and no log file was left behind**. A collision is still possible in the moment of a read. Opening took 10 to 21 ms, nearly all of it looking through the engine's handles; the spike's runner searches from the start every time.

The batches again, opened for each poll (`win-ldf-tail.ps1 -Short`), eight writers for 25 seconds:

| | Batches / commits | Start at the later mark | Start at the earlier mark | Plus open transactions |
|--|--|--|--|--|
| 2022 | 703 / 6782 | 580 wrong | 0 wrong | 0 wrong |
| 2025 | 407 / 7326 | 220 wrong | 0 wrong | 0 wrong |
| 2022, 10 rebuilds meanwhile | 380 / 3921 | 305 wrong | 0 wrong | 0 wrong |
| 2025, 15 rebuilds meanwhile | 244 / 5757 | 8 wrong | 0 wrong | 0 wrong |

Every record matched `fn_dblog` afterwards: 1930 of 1930, and 12,450 of 12,450. There are fewer batches because of the time each open takes.

**Commits delivered and then lost** ([`win-log-fork.ps1`](../scripts/spike-mssql/win-log-fork.ps1)). The reader saved the position of its last block and that block's checksum. The loss was made by restoring an older backup. A restart of the database with nothing lost: the same block. After the loss: no block there, and after 800 new commits another block with another checksum. `recovery_fork_guid` changed as well, but that is a restore's doing. A crash was not tried, and there only the block can be relied on.

**Log backups** ([`win-log-trn.ps1`](../scripts/spike-mssql/win-log-trn.ps1)). An uncompressed `.trn` holds the live log's blocks, byte for byte: 2,415 of 2,415 compared on 2022 and 2,420 of 2,420 on 2025, on 512-byte boundaries, with or without `CHECKSUM`. A compressed one shows no block. No batch was run from backups.

### AxialDB joined tables without `before`

AxialDB as of 2026-12-25, in a scratch copy on `buildcomp`. Every change was stripped before the apply: an update without `before`, a delete with its key only, an insert as an update, a key change as a delete and an update.

- 1000 random runs of up to 40 rounds, over a fact table and three levels of dimensions, half with left joins and half with an inner join: the joined rows equalled a full join after every round.
- Of the 49 join and star tests (two are those random runs), 45 passed. The four that failed check that AxialDB skips work: without `before` it cannot tell that a changed column is one the joined table does not read, so it rebuilds those rows. No row was wrong. With `before` left in, all 49 passed.
- Not run stripped: the large rejoin on DataFusion (`star_rejoin_equivalence`), and partitioned tables.

### Not run on this PC

- A partial trailing block, quiet-tail `Progress`.
- `tiberius`.
- TDE on these two instances.
- 2025 CU image on `buildcomp`.

## Not done

- 2025 CU9 (`2025-CU9-ubuntu-24.04`) on `buildcomp`.
- A parser in Rust. The Python one finds keys and is not decoded into `CommittedTransaction`.
- TDE protected by EKM or Azure Key Vault.
- `tiberius` against this container.
- A Windows live-log read without administrator rights.
