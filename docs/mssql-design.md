# SQL Server source — design

**Status:** **Preferred direction, design not closed.** The owner leans to reading the transaction log: directly, through the engine's own file handle on Windows, with [log backups](#log-backups-the-optional-second-mode) as an optional second mode. What is still open is in [Open points](#open-points). No crate work before the design is closed. The other options and the evidence for each stay in [Options](#options). Written 2026-10-07 against ce-stream v0.4.1. Refreshed 2026-12-25 against ce-stream **v0.6.0** (the source contract in [`issues/19.md`](issues/19.md)) and its first consumer, AxialDB. Checked again 2027-01-01 against **v0.7.0**: `ce-stream-core`, and so the contract, is the same as in v0.6.0. Rewritten on 2026-12-25: the log says which keys changed, and the consumer reads the rows in a snapshot. Spike notes: [`spike-mssql-log.md`](spike-mssql-log.md).

**Related:** [`planning.md`](planning.md) · contract [`issues/19.md`](issues/19.md) · values [`values.md`](values.md) · embedding [`library.md`](library.md) · delivery [`delivery.md`](delivery.md) · spike [`spike-mssql-log.md`](spike-mssql-log.md)

`ce-stream-mssql` is a later `ChangeSource`. One ordered reader, one `Delivery` at a time, no Kafka, no Debezium, no triggers. SQL Server has no documented binlog. The transaction log is the redo log. The reader parses that log in the ce-stream process.

**What it delivers differs from the other sources.** MySQL and PostgreSQL have a server setting that logs whole rows, and their gates require it. SQL Server's only equivalents are change data capture and a replication article, and this source uses neither. Without them an update logs the changed bytes and the clustering key, which is not enough to build a row, or even the changed column: `n` from 10 to 11 logs one byte of an `int`. So the reader delivers the operation and the key of each committed change, and the consumer reads the rows by key in a snapshot. The nearest shipped shape is MongoDB's `update_lookup`, with a stronger result: every row of a batch comes from one snapshot.

The reader opens the log files the operator exposes and decodes log records. It does not load a DLL into SQL Server, enable change data capture, or read change tables. Fivetran HVR's direct reader also parses the log file, but [requires a CDC table or a replication article for every table](https://fivetran.com/docs/hvr6/requirements/source-and-target-requirements/sql-server-requirements/sql-server-as-source) so that the engine logs whole rows; it then drops or disables the CDC jobs. Both stay out here. A change that does not carry the key fails that commit.

The first consumer is AxialDB. It already embeds `ce-stream-core`, `ce-stream-mysql`, `ce-stream-mongo`, and `ce-stream-postgres`, at 0.7.0. A SQL Server host there would take this crate the same way: capture outside the server, seed cut on the consumer's own connection, copy by the consumer.

## What changed in this refresh

The 2026-10-07 text delivered full row images decoded from log bytes. The spikes showed the log does not contain them for an update with CDC off. The first text of 2026-12-25 left that open. The text now describes **keys from the log, rows from a snapshot**, as the preferred direction and not yet as a decision. Value decoding, large values, and `before` / `after` images leave the reader. Capture is still the transaction log. CDC is ruled out by the owner. Change tracking is the alternative.

What the first design said, and why each part changed, is in [The first design](#the-first-design-2026-10-07).

The contract mapping named in issue 19 holds for the mark, the wait, and `Progress`. It does not hold for values, which no longer pass through this source.

## Options

The first column is the preferred direction. In both main options the consumer gets keys and reads the rows in a snapshot, so both need snapshot isolation, and both gave right batches in every test.

| | Read the transaction log | Change tracking |
|--|--|--|
| Right batches under writers | 0 wrong of 16,488 from live Windows files (2022 and 2025, both ways of reading them), and of 126 from Linux files (2022) | 0 wrong of 6,089, 2022 and 2025 |
| Cost to a write | Nothing is written. With the reader on the same PC and eight writers flat out, 22 to 27% fewer transactions, of which reading was 6 to 14% and the spike's own parser the rest. On a secondary the primary's machine does none of it | 13 to 27% longer for a one-row transaction, 2.1 to 2.4 times the log, 43 to 49% fewer transactions with eight writers |
| From a secondary | Yes, from the secondary's own file and snapshot. The primary does nothing | No. Error 22117. Every key query runs on the primary |
| Set up in the source | Full recovery, snapshot isolation | Change tracking on the database and on every table, snapshot isolation |
| Rights | Linux: read the log files. **Windows: the engine's account**, or `SeDebugPrivilege`, which administrators have: see [below](#the-live-log-on-windows). From log backups: read the backup folder | A database login |
| Documented by Microsoft | No. The layout can change with a build | Yes |
| Managed SQL Server (Azure SQL, RDS) | No | Not tested. Microsoft documents it for Azure SQL Database |
| `TRUNCATE` | Seen, by a lock record | Can be missed by the documented check; a second check catches it |
| Schema changes and rebuilds | Seen. The reader has to follow a new rowset after a rebuild | Need nothing, and are not reported |
| Losing history | A log backup lets the engine reuse the space. The backup then holds the same blocks | The retention period |
| Work in ce-stream | A parser, its fixtures, and a pass on every new build | A polling source, much smaller |

What the owner has said so far:

- The cost of reading the log is acceptable. It is taken off the primary by reading a **secondary, which is what we recommend**, as for the other sources ([`ops-e2e.md`](ops-e2e.md)).
- The rights are acceptable too: administrator, or running as the SQL Server service account. Fivetran HVR Direct asks for the same.
- The engine's handle is preferred over reading the volume, because we cannot predict how a user has set up storage.
- Log backups are an optional second mode, for a customer who accepts the delay and does not want to give strong permissions.

Not evaluated:

- **Keys from change tracking on the primary, rows from a secondary.** Takes the row reads off the primary.
- **Both**, behind one contract: the log where the file can be read, change tracking where it cannot.

Ruled out by the owner: change data capture, which costs too much and which many DBAs dislike. Not usable: Change Event Streaming, still preview and without a pull API.

### The live log on Windows

The engine opens the file for itself alone, so an ordinary open fails (error 32). Two ways around it:

| | Read the clusters from the volume | Duplicate the engine's handle |
|--|--|--|
| How | Open the file for its attributes only, which the engine does not block. Ask where its clusters are. Read them from the volume | Open the `sqlservr` process and copy its handle, for reading |
| Rights | Administrator | The engine's own account, or `SeDebugPrivilege` |
| What the right also gives | Every file on that disk | Control over any process |
| Touches the engine | No | Yes. It shares the engine's open file |
| Right batches | 0 wrong of 6,554 | 0 wrong of 9,934, of which 1,734 with the handle opened for each poll |
| Speed | About 650 MB/s, 57 µs for a small read | About 615 MB/s, 57 µs for a small read |
| Grow, shrink, offline while held | Work | Work |
| **Online while held** | Works | Held all the time: **fails** (error 5120), and the database stays in `RECOVERY_PENDING` until the reader lets go and `SET ONLINE` is run again. **Opened for each poll: 402 of 402 worked** |
| **Drop while held** | Works | Held all the time: the database goes, but **its log file stays on disk** (error 3737). **Opened for each poll: 402 of 402 clean** |
| Storage | Depends on how the disk is built: see [below](#where-the-log-can-be) | Whatever the engine has open as a Windows file |

Both were tested in full on 2022 and 2025: [notes](spike-mssql-log.md#the-live-log-file-on-windows). They are equal in results and speed. They differ in what they do to the engine: a held handle keeps the file locked after the engine has closed it. Opening it only for each poll took that away in every try. Neither way sees log that is still in the engine's memory. A normal commit is on disk before it returns, and was there at the first read every time; a delayed-durable one often was not, which is why the gate refuses delayed durability ([notes](spike-mssql-log.md#committed-and-still-only-in-memory)). Neither way was tried as the service account, or on a Windows availability-group secondary; the secondary was tested on Linux.

### Does the reader block SQL Server?

Three different things, and only the last was a problem:

- **Writes are not blocked.** The reader takes no lock, in the file or in the database. The engine writes at the end of the log and the reader reads blocks that are finished. If it meets an unfinished one, the checksum is wrong and it tries again at the next poll.
- **Opening is what the engine blocks.** It opens the file for itself alone, and Windows checks that only when a file is opened. The reader does not open the file. It asks Windows for a copy of the handle the engine already has, and uses it only to read.
- **A copy keeps the file open.** Windows treats a file as open until every copy of its handle is closed. A copy held all the time makes `SET ONLINE` fail and leaves the log file behind after a drop. So the reader copies, reads, and closes on every poll.

Not blocking is not free: a reader on the same machine uses its processor and disk. The cost is in [Options](#options).

On Linux none of this applies. The engine does not lock the file that way, and a reader with permission on the file opens it.

### Where the log can be

The owner's point: we cannot predict how a user has set up storage. That favours the handle, because the engine has already solved it. Only a local NTFS disk was tested. The rest is from Microsoft's pages and from how each method works.

| Log file on | Volume | Engine's handle | Log backups |
|--|--|--|--|
| Local NTFS disk | Tested | Tested | Tested, blocks only |
| SAN disk, Storage Spaces | Expected | Expected | Expected |
| ReFS, Cluster Shared Volumes, mount points | Unsure | Expected | Expected |
| SMB share ([supported by SQL Server](https://learn.microsoft.com/en-us/sql/database-engine/install-windows/install-sql-server-with-smb-fileshare-as-a-storage-option)) | No. There is no volume to read | Expected | Expected |
| Azure Blob, `https://` ([supported, log included](https://learn.microsoft.com/en-us/sql/relational-databases/databases/sql-server-data-files-in-microsoft-azure)) | No | No. It is not a Windows file | Expected |
| S3 | Documented for [backups](https://learn.microsoft.com/en-us/sql/relational-databases/backup-restore/sql-server-backup-to-url-s3-compatible-object-storage) only, from 2022 | The same | If log backups go there |

### Direct reading, the main mode

**On Windows, the engine's handle, opened for each poll. On Linux, the file itself.** Reading the volume is out. A secondary is the recommended place to read.

The reader runs as the SQL Server service account, or as an account with `SeDebugPrivilege`. The service account is the one to recommend: `SeDebugPrivilege` gives control over every process on the machine. It has not been tested yet.

| Risk | What takes it away | State |
|--|--|--|
| Commit still in memory | The gate refuses delayed durability. Any other commit is on disk before it returns | Tested |
| Block half written, or an earlier one missing | Check the block's checksum. Stop at the first block that is not right and try again. The gate requires `PAGE_VERIFY CHECKSUM` | Tested on images |
| The reader blocks online or drop | Hold the handle only while reading | Tested. Smaller, not zero: a collision fails that one statement |
| File moved, storage of an unknown kind | The engine's own handle does not depend on either | Follows from the method |
| Commit delivered, then lost by a power cut, a restore, or a failover | Cannot be prevented by any log reader. Save the last block's checksum with the position. On every reconnect the same block must still be there, or be in a log backup; if it is not, the tables are copied again | Tested with a restore, not with a crash |
| Log reused before it was read | Read the gap from the log backups, else `HistoryLost` | The blocks are the same; the switch is not written |
| Log on Azure Blob | Refuse direct reading at the gate, and point to log backups | From the documentation |

### Log backups, the optional second mode

For a customer who accepts a delay and does not want to give the reader strong permissions. Also the mode for a log on Azure Blob, which has no Windows file.

- The same blocks as the live log, and so the same parser. No administrator rights, no service account, and no contact with the engine's files. The reader needs to read the backup folder. The database login and snapshot isolation stay as in the main mode.
- As fresh as the customer's log backup schedule. ce-stream takes no backup itself.
- The operator picks the mode. A direct reader that cannot open the log stops and says so. It does not change to backups on its own.
- Uncompressed and unencrypted backups only, to begin with. The format inside a compressed one is not known.
- **It needs its own batch rule.** The keys end at the last backup and a snapshot shows the rows as of now, so a batch would mix two moments. Either the snapshot is held open until a backup covers it, which makes the version store grow, or a batch is only right once the next backup is read. Not worked out and not tested.

## Working assumptions

These hold for the preferred direction. They become decisions when the design is closed.

- **Capture is a parser of the SQL Server transaction log, in the ce-stream process.** The operator mounts the instance log directory. The reader tails those files. Resume is an LSN. An unknown operation code fails the stream. It does not skip the record.
- **On Windows the live log is read through the engine's handle, opened for each poll.** An ordinary open of the live `.ldf` fails with a sharing violation. Reading the file's clusters from the volume was tested, works, and is not used. See [Direct reading](#direct-reading-the-main-mode). CLR stays out.
- **Log backups are an optional second mode.** See [Log backups](#log-backups-the-optional-second-mode).
- **Change data capture is not used.** Not as the row source, and not as a logging switch. Enabling it creates change tables, a capture job, and a replication truncation hold, and it is unavailable on Express. This source does not call `sys.sp_cdc_enable_db` or `sys.sp_cdc_enable_table`.
- **Do not load a CLR assembly, or any other code, into SQL Server.** Fivetran's online reader does that (`UNSAFE ASSEMBLY`) because their service cannot see the customer's disk. ce-stream runs where the operator can mount the log files.
- **Do not call `sp_replcmds` or `sp_repldone`.** Those procedures belong to replication. This reader does not publish the database and does not advance a replication truncation point.
- **`fn_dblog` is the spike's oracle, not the reader.** It is undocumented ([Microsoft Q&A](https://learn.microsoft.com/en-us/answers/questions/269017/using-fn-dblog-cause-we-lost-support)), it only sees the active log, and a scan of it is the wrong shape for a tail. The file reader has to agree with it on the fixtures. Production does not call it.
- **This option uses neither change tracking nor Change Event Streaming.** Change tracking is the other [option](#options). CES is still preview, pushes only to Azure Event Hubs or Fabric Eventstream ([overview](https://learn.microsoft.com/en-us/sql/relational-databases/track-changes/change-event-streaming/overview?view=sql-server-ver17)), and is not a pull API.
- **The library creates nothing in the user database.** `SourceConfig.include_tables` filters client-side, after decode. A live include-list change takes effect at the start of the next transaction, as on every source.
- **There is no edition gate.** Express, Web, Standard, Enterprise, and Developer all write a transaction log. The lab image is Developer because that is what `mcr.microsoft.com/mssql/server` runs. Express is not refused.
- **The preferred log is the replica's, not the primary's.** Same rule as MySQL in [`ops-e2e.md`](ops-e2e.md): capture stays off the primary, so file reads and a slow consumer are not coupled to primary OLTP. For SQL Server the replica is an availability-group secondary. The reader opens that secondary's log files. A single-instance lab is only the opcode fixture. When a replica exists, the primary's log is not the source.
- **The marks are read on the consumer's own connection.** `SeedCut` is built from a connection the consumer supplies, under its own account, never the stream's. That is the contract. It is the primary, or the secondary whose files are tailed. See [Batches](#batches).
- **TDE uses the certificate that protects the database encryption key.** The files on disk are ciphertext. The reader takes that certificate and the password for its private key, the same files a restore uses, and unwraps the key itself. It does not ask SQL Server to return plaintext rows. No certificate means no read. EKM and Azure Key Vault are out. The 2022 CU26 test is in [Transparent data encryption](#transparent-data-encryption).
- **Recovery model is full.** In simple recovery a checkpoint can reuse a virtual log file the reader has not finished. Full recovery truncates only after a log backup. The reader still loses history if that backup's virtual log files are reused before the checkpoint LSN is consumed. That is `Error::HistoryLost`. This source does not pin the log.
- **The log gives keys; the consumer reads the rows.** An insert, an update, and a delete are delivered as the operation and the key. The consumer reads the changed keys in a snapshot of its own, and a key that is not there is a delete. ce-stream still never reads source rows. A consumer is consistent at each batch, not at each commit, and there is no `before`. AxialDB already folds the commits of a round into one change per key, and its joined tables gave the right rows without `before` ([spike](spike-mssql-log.md#axialdb-joined-tables-without-before)).
- **Values do not pass through the log.** The consumer reads them over its own connection, in the forms it wants. Only key columns are decoded, and they follow [`values.md`](values.md). Types travel in a `Schema` delivery, as each column's `host_type`. See [Values](#values).
- **Require a clustered primary key.** A heap update logs no key. A record that does not carry the key fails that commit. It does not emit a row keyed by a file:page:slot locator, and it does not enable CDC to obtain one.
- **The log does not contain DDL SQL.** `ddl` stays empty. A truncate or a schema change of an included table shows as a schema modification lock, and capture of that table stops until the consumer copies it again. An index rebuild shows the same lock and is followed. See [Schema changes](#schema-changes).
- **Self-hosted SQL Server only.** Azure SQL Database, Azure SQL Managed Instance, and RDS do not expose the log files to this process.
- **No host shim is required for capture.** Capture is the log files and a TDS login for gates, catalog, and the seed cut. A later AxialDB SQL Server host, if it is built, follows the engine-connects-out path AxialDB already uses for Mongo and for PostgreSQL without the extension. This crate does not load code into SQL Server.

## On the contract

Every source delivers `Delivery::{Commit, Progress, Schema}`. SQL Server fills that contract as follows. Names below are the current core types.

| Contract | SQL Server |
|----------|------------|
| Position | `adapter = "mssql"`. `at = { "commit_lsn": "<LSN of LOP_COMMIT_XACT>" }`. `after = { "lsn": "<commit LSN, slot + 1>", "restart_lsn": "<start of the oldest transaction open there>" }`. A part that is not the last has an empty `after`. A mark's `at` and `after` are both `{ "lsn": "<log_end_lsn>" }`. |
| `covers(at, target)` | Compare by `after.lsn`, the same rule as PostgreSQL: `target.after.lsn <= at.after.lsn`. A part that is not the last answers `Err` as `at`. Slot + 1 is a bound, not a record: the last commit in the log has no next record. |
| `Progress` | When the tail has read past a position and nothing in that stretch was for this consumer: a commit of tables not on the include list, and a quiet tail that has reached the current end of the log. `after` is `{ "lsn" }`, the same shape as a commit's. |
| `Schema` | Before a table's first commit on the session, and again when the catalog cache sees a different column list. `identity` is the table's `object_id` if that id survives a rename; the spike has not locked that. `host_type` is SQL Server's type text. `nullable` is `Some` from `sys.columns.is_nullable`. |
| `SeedCut` | On its own `tiberius` connection. `mark()` reads `sys.dm_db_log_stats.log_end_lsn`. `wait_settled()` waits for the transactions open at the mark. The same cut serves every later batch. See [Batches](#batches). |
| `Confirm` / checkpoint | Same as every source. Under `OnConfirm` the checkpoint moves only when the consumer confirms. The server retains nothing on this consumer's behalf: this reader does not pin the log, so `sync` is for the checkpoint file, not for a slot. |
| `HistoryLost` | The checkpoint LSN is no longer in the log the reader can open. The source does not skip ahead. |
| Queue | The core queue of #16. The reader keeps reading the file on its own, whatever the consumer does. |
| Values | Key columns only, as [`values.md`](values.md) says. |
| Row events | `data` has `op` and `key`, and no `before` or `after`. Today's `PayloadMode::Signal` drops the key, so this is a new shape in core. |
| Gate | One `GateReport`. Server checks at connect, table checks when a table enters the include list. |

A transaction's keys are delivered when it commits. `LOP_ABORT_XACT` discards the buffer. A rollback to a savepoint writes undo records inside the open transaction. They may carry no key, and need none: the change they undo named it, and a key delivered for a change that was undone costs one read.

A transaction larger than `part_max_rows` or `part_max_bytes` is delivered in parts, as #16 defined. The 2026-10-07 text held the whole transaction in memory. That is no longer allowed. SQL Server writes the transaction's records as they happen, including a rollback's compensations, so a part cannot go out before `LOP_COMMIT_XACT`. After the commit record, the buffered rows are delivered in parts. A restart in the middle of those parts reads the transaction again from its start. See [Open points](#open-points) for a transaction whose records themselves do not fit in memory.

## Prerequisites

Checked 2026-10-07 against the SQL Server log docs, and again on 2026-12-25 for the pages this refresh cites: [log architecture](https://learn.microsoft.com/en-us/sql/relational-databases/sql-server-transaction-log-architecture-and-management-guide?view=sql-server-ver17), [dm_db_log_stats](https://learn.microsoft.com/en-us/sql/relational-databases/system-dynamic-management-views/sys-dm-db-log-stats-transact-sql?view=sql-server-ver17), [dm_db_log_info](https://learn.microsoft.com/en-us/sql/relational-databases/system-dynamic-management-views/sys-dm-db-log-info-transact-sql?view=sql-server-ver17), [dm_tran_active_transactions](https://learn.microsoft.com/en-us/sql/relational-databases/system-dynamic-management-views/sys-dm-tran-active-transactions-transact-sql?view=sql-server-ver17), [SQL Server 2022 lifecycle](https://learn.microsoft.com/en-us/lifecycle/products/sql-server-2022), [CES overview](https://learn.microsoft.com/en-us/sql/relational-databases/track-changes/change-event-streaming/overview?view=sql-server-ver17), crates.io `tiberius` 0.13.0, and the [MCR tag list](https://mcr.microsoft.com/v2/mssql/server/tags/list) for `mssql/server`.

### Source server

| Need | Requirement | Why |
|------|-------------|-----|
| Server version | **2022 or newer** | 2022 is still in mainstream support (through 2028-01-12; extended support through 2033-01-12). 2025 is current (released 2025-11-18; mainstream support through 2031-01-07). The log layout is not a contract. The suite tests the builds it has read. |
| 2019 | Unsupported | Mainstream support ended 2025-03-01. Extended support runs to 2030-01-08. Untested, so unsupported. |
| 2016 and older | Unsupported | Extended support ended 2026-07-14 ([ESU FAQ](https://learn.microsoft.com/en-us/sql/sql-server/end-of-support/extended-security-updates-frequently-asked-questions?view=sql-server-ver17)). |
| Edition | Any edition that writes a transaction log | No feature in this design is edition-gated. Express is in scope. |
| Log files | The ce-stream OS user can read the log files of the instance the stream tails (`sys.database_files` where `type_desc = 'LOG'`). On Windows it needs more: see [The live log on Windows](#the-live-log-on-windows) | The reader has no other view of the log. Prefer the secondary. On Windows the default data-directory ACL does not grant that read, and a second `CreateFile` still fails with a sharing violation after the grant. A shared read while the engine holds the file open was shown on the 2022 Linux container. If the open fails, this design stops. It does not fall back to change tables or a CLR DLL. In the log-backup mode the reader needs the backup folder instead. |
| Page verify | `CHECKSUM`, the default | The log's blocks carry a checksum only then, and the reader needs it to refuse a torn block. |
| Recovery model | `FULL` | A checkpoint in simple recovery can reuse the log the reader has not read. |
| TDE | Off, or a certificate backup plus the private-key password | `encryption_state` 0 needs nothing. `encryption_state` 3 requires the certificate whose thumbprint is `encryptor_thumbprint`. Any other state fails the gate. |
| Clustered primary key | Every included table | It is the key an update logs. A locator is not a key. |
| Snapshot isolation | `ALLOW_SNAPSHOT_ISOLATION ON` | The consumer reads the changed rows in a snapshot. Off by default. |
| Delayed durability | `DISABLED`, the default | A delayed commit is visible to a snapshot before it is in the log file. |
| Capture login | Catalog `SELECT`; `VIEW SERVER PERFORMANCE STATE` for `sys.dm_db_log_stats`; `VIEW DATABASE PERFORMANCE STATE` for `sys.dm_db_log_info` | The 2026-10-07 text asked for `VIEW DATABASE PERFORMANCE STATE` for the log-stats DMV. The current Microsoft page asks for `VIEW SERVER PERFORMANCE STATE` on 2022 and later. Not `sysadmin`. Not `db_owner`. The spike's `fn_dblog` oracle is sysadmin-only and is not this login. |
| CDC | Off | `sys.databases.is_cdc_enabled = 0`. The gate fails if it is on, so a database that already has capture objects is not silently read as if this were a CDC client. |

`sys.dm_db_log_stats` on an availability-group secondary does not return `log_end_lsn` or `log_min_lsn`. The seed cut takes its marks on the primary, or from the secondary's own replica state: see [Batches](#batches).

### Client crates

| Crate | Version | License | Role |
|-------|---------|---------|------|
| `tiberius` | 0.13.0 (crates.io, still the current release on 2026-12-25; published 2026-09-25) | MIT OR Apache-2.0 | TDS connection: gates, catalog, seed cut, `sys.dm_db_log_stats`. Do not enable its `chrono`, `time`, or `rust_decimal` features. Values are decoded from log bytes, not from a TDS row. |

`tiberius` 0.13.0's own table says SQL Server 2022, 2019, and 2017 are tested in its CI. It does not list 2025. The release pass on the 2025 image is ours.

A crates.io search on 2026-10-07 found no decoder of SQL Server log records. The parser in this crate is new. That search was not repeated on 2026-12-25.

The workspace `rust-version` is now **1.95**. The 2026-10-07 text set `ce-stream-mssql` to 1.88 because of `tiberius`. The crate takes the workspace version unless the parser needs newer; the crate PR says which.

### Lab

The 2026-10-07/08 spike ran on `mcr.microsoft.com/mssql/server:2022-CU26-ubuntu-22.04` (`16.0.4265.3`) on `buildcomp`. The MCR tag list on 2026-12-25 still has that tag, and also `2022-CU28-ubuntu-22.04`, `2025-CU9-ubuntu-24.04`, and `2025-CU11-ubuntu-24.04`. The next spike pins a current CU tag of each supported major after checking the tag exists. It does not treat `2022-latest` or `2025-latest` as a pin.

Start a container with `ACCEPT_EULA=Y` and a strong `MSSQL_SA_PASSWORD`. On the 2022 image set `MSSQL_PID=Developer`. For 2025, Microsoft's table of environment variables lists `EnterpriseDeveloper` and `StandardDeveloper` and not `Developer`, while the Docker sample on the same page still passes `Developer`. Which value the 2025 image takes was not tried.

Linux lab runs on `buildcomp`. The container binds `127.0.0.1` on that host. The test mounts the instance log directory into the ce-stream process, read-only. The fixture database is created with `RECOVERY FULL` and CDC left off.

The Windows PC is not the Linux lab. A first fixture on 2026-10-07 used the local `MSSQLSERVER` service, SQL Server 2025 RTM. Its log-file open failed on the data-directory ACL. That pass is not the lab.

## What the other tools actually read

MySQL's binary log is a documented row stream with a GTID resume point. SQL Server's log is recovery redo. Microsoft documents the LSN and that a modification record holds a before image and an after image of the logged operation ([log architecture](https://learn.microsoft.com/en-us/sql/relational-databases/sql-server-transaction-log-architecture-and-management-guide?view=sql-server-ver17)). It does not publish the record layout. The opcodes below are the names `fn_dblog` returns, described from the outside by [SQLPerformance, 2022](https://sqlperformance.com/2022/07/transaction-log/part-4-log-records). They are the spike's vocabulary, not a Microsoft contract.

Checked 2026-10-07. The products below are context. This source does not follow their CDC or CLR setup.

| Tool | What it reads |
|------|----------------|
| Fivetran SaaS connector | Four incremental methods: change tracking, CDC, Binary Log Reader, and Teleport Sync ([overview](https://fivetran.com/docs/connectors/databases/sql-server)). Binary Log Reader reads log files. Online reads on Windows go through a Fivetran CLR DLL. Their reader also enables CDC so the log contains supplemental images. |
| Fivetran HVR 6 | `Capture_Method=DIRECT` reads the log file with file I/O ([direct capture](https://fivetran.com/docs/hvr6/requirements/source-and-target-requirements/sql-server-requirements/sql-server-as-source/capture-from-sql-server-using-direct-transaction-log-access)). It can also work [from log backups only](https://fivetran.com/docs/hvr6/requirements/source-and-target-requirements/sql-server-requirements/sql-server-as-source/capture-from-sql-server-using-archive-only). They still require a CDC table or a replication article for every table, so that the engine logs whole rows. |
| Qlik Replicate | The log endpoint reads active logs and can read backup logs at file level ([limitations](https://help.qlik.com/en-US/replicate/May2026/Content/Global_Common/Content/SharedReplicateHDD/SQLServer-Source/limitations_source_SQLServerDB.htm)). A separate endpoint reads change tables. |
| IBM InfoSphere CDC | Reads the online log files and the log backups from disk. Backups may not be compressed or encrypted ([logs and backups](https://www.ibm.com/docs/nl/SSTRGZ_11.4.0/com.ibm.cdcdoc.planningadeployment.doc/concepts/sql_transactionlogsandtransactionlogbackups.html), read 2026-12-25). |
| Oracle GoldenGate | Extract reads change tables ([operational considerations](https://docs.oracle.com/en/database/goldengate/core/26/coredoc/prepare-cdc-capture-method-operational-considerations-sqlserver.html)). |
| Striim | One reader uses change tables. MSJet reads transaction log backups on disk ([SQL Server CDC](https://developer.striim.com/onlinedocs/en/sql-server-cdc.html)). |
| AWS DMS | Replication for tables with a primary key, and change tables otherwise ([DMS SQL Server](https://docs.aws.amazon.com/dms/latest/userguide/CHAP_Source.SQLServer.CDC.html)). |

This source is a file reader on a database that is not enabled for CDC. The log then holds the key of a change and not its row, so the rows are read from the database. The other tools avoid that read by enabling CDC. This design does not.

## Transparent data encryption

Tested 2026-10-08 on `mcr.microsoft.com/mssql/server:2022-CU26-ubuntu-22.04` (`16.0.4265.3`), CDC off, on `buildcomp`. Certificate `ce_stream_tde` was created in `master`. The database encryption key is AES-256. `encryption_state` reached 3, and the active VLF's `vlf_encryptor_thumbprint` is that certificate. Scripts: [`tde.sql`](../scripts/spike-mssql/tde.sql), [`tde-log.sql`](../scripts/spike-mssql/tde-log.sql), [`decrypt-tde.py`](../scripts/spike-mssql/decrypt-tde.py). Notes: [`spike-mssql-log.md`](spike-mssql-log.md). The certificate files are gitignored under `scripts/spike-mssql/out/`.

`fn_dblog` and `DBCC PAGE` show the row, because they run inside the engine. The raw `.mdf` and `.ldf` do not contain the marker strings. The reader recovers them from the files.

| Piece | What the test locked |
|-------|----------------------|
| Private key | `BACKUP CERTIFICATE` writes a PVK. This certificate is RSA-3072. The 8-byte blob header is in the clear. The rest is RC4. The RC4 key is the first 16 bytes of SHA-1 over the salt and the backup password. |
| Database encryption key | On the boot page, after the 20-byte certificate thumbprint and a 4-byte length. The RSA ciphertext is little-endian PKCS #1. The plaintext is a 32-byte AES-256 key. The encrypted VLF header carries the same blob. |
| Data page | The first 96 bytes stay readable. The rest is AES-CBC. The IV is the page id, the file id, then eight zero bytes. Page `(1:360)` matched `DBCC PAGE`, including `CESTREAM_TDE_MARKER_7f3a`. |
| Log block | File offset is `vlf_begin_offset + block_id * 512`. The block id is the middle field of the LSN (`0000002B:000003B8` is block `0x3B8`). Twenty-four bytes of header stay readable and contain that id. The rest is AES-CBC with the same key. The 57-byte insert image matched `fn_dblog` for `CESTREAM_TDE_LOG_9c2e`. |

That insert ran after `RECOVERY FULL` and a full backup, so the later checkpoint left the record in `fn_dblog`.

The row in that block starts after the first AES block. CBC chaining fixes those bytes whatever the IV is. A record that begins in the first 16 bytes of the payload still needs the IV pinned. The crate does that before it parses such a record. The thumbprint on the VLF has to match the certificate. A mismatch fails the gate.

## Log records

A transaction on the log is `LOP_BEGIN_XACT` … row records … `LOP_COMMIT_XACT`, tied by transaction id. The source buffers that transaction and, at the commit record, delivers one commit, or several parts of it. `LOP_ABORT_XACT` discards the buffer. An inner `COMMIT` in T-SQL only decrements `@@TRANCOUNT`. The outer commit is the one that commits ([COMMIT](https://learn.microsoft.com/en-us/sql/t-sql/language-elements/commit-transaction-transact-sql?view=sql-server-ver17)). A rollback of the whole transaction ends in `LOP_ABORT_XACT` and is not emitted. A rollback to a savepoint stays inside the open transaction. On SQL Server 2025 RTM the forward change and a compensating `LOP_MODIFY_ROW` are both in the log before `LOP_COMMIT_XACT`. The reader skips the compensation and still names the key of the forward change: the consumer reads that row and finds it unchanged.

| Log | ce-stream |
|-----|-----------|
| `LOP_INSERT_ROWS` on the clustered index of an included table | Insert, with its key |
| `LOP_DELETE_ROWS` on that same rowset | Delete, with its key |
| `LOP_MODIFY_ROW`, `LOP_MODIFY_COLUMNS` | Update, with its key. One without a key fails the commit, unless it is a compensation. |
| Compensation records, and `LOP_REVERT_ROW` under accelerated database recovery | Skipped. The change they undo named the key. |
| `LOP_COMMIT_XACT` | Close the transaction and deliver it. |
| `LOP_ABORT_XACT` | Discard. |
| Nonclustered index rowsets of an included table | Ignored. Emitting them would repeat the row. The 2025 RTM fixture logs `LCX_INDEX_LEAF` for a heap's nonclustered indexes beside the `LCX_HEAP` row. |
| `LOP_LOCK_XACT` with a schema modification lock on an included table | The table was altered, truncated, or rebuilt: see [Schema changes](#schema-changes). Any other lock is ignored. |
| `LOP_INSERT_ROWS` into `sys.sysrowsets` | Names a new rowset and its table: see [Rowsets](#rowsets) |
| `LOP_EXPUNGE_ROWS`, `LOP_SET_BITS`, page-format and allocation records (`LCX_PFS`, `LCX_GAM`, `LCX_DIFF_MAP`, and the rest of that family) | Ignored. Not a user change. |
| Any other row opcode on the clustered index of an included table | Fail the stream. Do not skip. |
| Bulk or minimal logging with no row | Fail that commit. Full recovery logs every row; `INSERT … WITH (TABLOCK)` of 3000 rows into a filled table did. |

A record names its table by rowset id. A record for any other rowset is skipped. The include list is applied after the record is classified, so a live include change takes effect on the next commit and does not split the one in hand. A commit with nothing for the list is a `Progress`.

The trailing log block is incomplete while the engine is writing it. The reader does not parse a partial block. When the tail has caught up and the current block is partial, the reader delivers `Progress` at the last complete position, then waits for more bytes.

### File layout

Not documented. This is what 2022 on Linux and 2022 and 2025 on Windows write, read by [`ldf_tail.py`](../scripts/spike-mssql/ldf_tail.py) without asking the server. All 2502 records in `fn_dblog` were in the file with the same bytes.

| Piece | Where |
|-------|-------|
| Virtual log file | The first is at byte 8192 and each header gives its size, so the next one follows. First byte `AB`, sequence number at 4, size at 16, own offset at 24. Blocks start 8 KB in, at block 16. |
| Block | At the virtual log file's offset plus block id times 512. Header of 72 bytes: record count at 2, bytes used at 4, size at 6, its own LSN at 12. |
| Checksum | At 24. The data page checksum over the block as it lies on disk, with the field as 0. It is 0 unless the database has `PAGE_VERIFY CHECKSUM`: [notes](spike-mssql-log.md#taking-the-risks-out) |
| Whole or not | The first byte of every 512-byte sector holds a parity that flips when the space is reused, and marks the first and the last sector. A sector that does not match is from an older use or not written yet. |
| Displaced bytes | The bytes those marks replaced are at the end of the block, last sector first. |
| Records | Offsets of two bytes each, counted down from the end of the used part. The slot number is the order there. |
| Record | Fixed length at 2, previous LSN at 4, flags at 14 (bit 0 is a compensation), transaction id at 16, operation at 22, context at 23, rowset at 48 for a row record. Then a count, the lengths, and the parts, each on a four-byte boundary. |

The spike never met a half-written block in a live file. Torn blocks made from images were all caught by the checksum; the sector marks alone let some through.

### Rowsets

The catalog gives the rowset (partition) id of each included table at start. **Every index rebuild replaces it**, offline or online, and the old id is gone from the catalog. A reader that keeps its starting list skips every later change in silence: in the spike that was wrong in all 84 batches.

The log announces each new rowset before it is used: an insert into `sys.sysrowsets`, whose own rowset id is fixed, holds the new id, the object id, and the index id. The reader follows index 1. An online rebuild also makes a mapping index, id 254, which is not the table. With that rule 12 rebuilds under writers gave no wrong row.

The map belongs to a position in the log, so a restart needs the map as of `restart_lsn`, not today's catalog. It is part of what the source saves, or the source refuses to resume across a rebuild it did not read.

An online rebuild copies the whole table in transactions named `OnlineIndexInsertTxn`. They change no row and can be skipped by name.

### Row events

- `data` is `op` and `key`. `key` holds the primary key's columns.
- `subject` is `schema.table`. `TableRef.database` holds the schema and `TableRef.table` holds the table. One stream is one database, which goes in `source_id`. Include-list entries are `schema.table`.
- Extensions: `commit_lsn`, `begin_lsn`.
- A key change is a delete of the old key and an insert of the new one (`LOP_DELETE_ROWS` then `LOP_INSERT_ROWS`). The delivery follows those records.
- `op` is what the log record says. A consumer applies a batch by what its snapshot holds, not by `op`.

Where the key is, on every record seen on a clustered index:

| Record | Key |
|--------|-----|
| `LOP_INSERT_ROWS`, `LOP_DELETE_ROWS` | In the whole row, contents 0. Column offsets come from the catalog. |
| `LOP_MODIFY_ROW`, `LOP_MODIFY_COLUMNS` | Contents 2, as an index record: fixed key columns first, then variable ones. |

With snapshot isolation on, most updates are `LOP_MODIFY_COLUMNS`. The fixtures of 2026-10-07 ran with it off and do not contain one. The parser's fixtures are taken with it on.

A system transaction named `SplitPage` moves rows between pages and changes none. Its records are skipped.

Key columns and their offsets come from the catalog cache, not from the log record. If a logged key does not match the cached columns, that commit fails. The reader does not guess an alignment.

### Values

Only key columns are decoded: `tinyint`, `smallint`, `int`, `bigint`, `char`, `varchar`, `nchar`, `nvarchar`, `uniqueidentifier`, `decimal`, `date`, `datetime2`, `binary`, `varbinary`, each once the spike has matched it against the value SQL Server returns. A table whose key has another type fails its gate. [`values.md`](values.md) gets a SQL Server section in the crate PR.

Non-key columns, large values included, never pass through ce-stream. AxialDB maps what it reads, as its PostgreSQL host does for a copy.

### Schema changes

There is no DDL string on the log. There is a schema modification lock: every statement below leaves a `LOP_LOCK_XACT` that names the table's object id, inside the transaction that did it. Read with `fn_dblog` on 2022 and 2025, and most of it again from the live files of a primary and its secondary:

| Statement | Lock on the table | Transaction name |
|-----------|-------------------|------------------|
| `TRUNCATE TABLE` | yes | `TRUNCATE TABLE` |
| `ALTER TABLE`: add, drop, or alter a column, add a check, rebuild, switch the table in or out | yes | `ALTER TABLE` |
| `sp_rename` of the table or a column | yes | `user_transaction` |
| `DROP TABLE` | yes | `DROPOBJ` |
| Any of these inside `BEGIN TRAN` | yes | the transaction's own |
| `ALTER INDEX … REBUILD`, offline or online | yes | `ALTER INDEX` |
| `REORGANIZE`, `CREATE INDEX`, `UPDATE STATISTICS`, ordinary writes, the same on another table | no | |
| A `TRUNCATE` that is rolled back | yes, and the transaction ends in `LOP_ABORT_XACT`, so it is discarded | |

The rule for a commit that holds such a lock on an included table:

- The transaction is named `ALTER INDEX`: a rebuild. No row changed. The stream goes on with the new rowset.
- Anything else: the source reports that the table changed and stops there. The consumer copies the table again. This also catches a check constraint or an `ALTER TABLE … REBUILD`, which did not need it. It does not miss a truncate hidden in a longer transaction.

A user can name a transaction `ALTER INDEX`. The reader tells the two apart by the rowset: a rebuild inserts one and a truncate does not. The crate checks both.

Whether the source stops for one table or for the whole stream is settled in the crate PR.

## Position and truncation

One outer commit is one transaction. `position`:

```json
{
  "adapter": "mssql",
  "at":    { "commit_lsn": "00000031:00000da0:0001" },
  "after": { "lsn": "00000031:00000da0:0002", "restart_lsn": "00000031:00000d48:0003" }
}
```

- `commit_lsn` is the LSN of `LOP_COMMIT_XACT`, formatted as in the log architecture guide: 4 bytes, 4 bytes, 2 bytes, zero-padded hex. The text sorts in LSN order.
- `after.lsn` is the commit's LSN with its slot plus one. The next commit can start exactly there: 127 of 1471 did on 2022.
- `after.restart_lsn` is where a restart reads from: the start of the oldest transaction still open at that commit, or `after.lsn` when there is none. A transaction open at the checkpoint began before it. The reader takes it from the log it has read. A server's list of open transactions is not enough: a transaction can leave that list before its commit is in the file.
- On resume the reader reads from `restart_lsn` and delivers only commits whose LSN is **at or past** `after.lsn`. The earlier text left out a commit at `after.lsn`, which would have lost one.
- `commit_time` is set when the commit record carries a time the spike can render. Otherwise the field is omitted.

**Truncation.** Nothing in this design holds the log. Full recovery keeps a virtual log file until a log backup completes and the engine reuses it. If `restart_lsn` is no longer in the log the reader can open, the source returns `Error::HistoryLost` and does not skip ahead. The consumer seeds again. Reading the missing part from log backups is a later addition, so the parser takes blocks from a reader it does not know the kind of. The 2026-10-07 spike showed that a checkpoint in simple recovery drops the rows from `fn_dblog`. That run is evidence for the full-recovery rule, not a second supported mode.

## Batches

The copy and every later batch are the consumer's. ce-stream never reads source rows. A seed is the first batch, with every key.

1. Take the low mark and the transactions open at it.
2. Open a snapshot. The transaction uses `SNAPSHOT` isolation and touches a table, which fixes the snapshot.
3. Take the high mark, and wait until the stream covers it.
4. In the snapshot, read every key changed by a commit at or past **the previous batch's low mark**, and every key of a transaction that was open at that mark. A key that is not there is a delete.
5. The consumer is now the source as of that snapshot. This batch's low mark is where the next one starts.

**The next batch starts at the low mark, never at the high one.** A commit between the snapshot and the high mark is not in the snapshot, and starting at the high mark never reads it again. In the spike that rule was wrong in most batches and left wrong rows behind. Starting at the low mark matched the source in all 5798 batches on 2022 and 2025, under eight writers.

The transactions open at the low mark are carried because a commit reaches the log before a new snapshot sees it. The spike did not catch one, and carrying them cost about 1% more reads. It also means a batch does not wait for a long transaction. The seed can carry them too, or call `wait_settled()`.

The list of open transactions and the mark are two reads. A short transaction can begin and end around them and be in neither, so where to read from is taken before the list.

**On a readable secondary** the same cycle works on that server alone. The low mark is `last_redone_lsn` from `sys.dm_hadr_database_replica_states`, because a snapshot there holds what has been replayed. The high mark is the end of the secondary's log file, read after the snapshot opened. The spike ran 54 batches this way with writers on the primary, and none was wrong. The two log files were identical byte for byte, so a mark from the primary's `log_end_lsn` can also be awaited in the secondary's file.

**A rebuild can end a snapshot.** If an included table is altered or rebuilt after the snapshot opened, reading it fails with error 3961. The consumer drops the batch and takes it again from the same start.

`SNAPSHOT` isolation has to be allowed on the primary (`ALLOW_SNAPSHOT_ISOLATION ON`), which adds row versions in `tempdb` and 14 bytes to a changed row.

A consumer that wants only changes from now on still starts at `log_end_lsn` and does not copy.

## Gates

The source runs the server gates at connect (`skip_gate_check` for lab use). The table gates run for each `include_tables` entry, and the library exposes `gate()` so a consumer can re-run them. Each failure names the object and the fix.

| Check | How |
|-------|-----|
| Server 2022+ | `SERVERPROPERTY('ProductMajorVersion')` |
| Recovery model `FULL` | `sys.databases.recovery_model_desc` |
| CDC off | `sys.databases.is_cdc_enabled = 0` |
| TDE certificate, when `encryption_state` is 3 | `sys.dm_database_encryption_keys.encryptor_thumbprint` matches the supplied certificate |
| Log files readable | `sys.database_files` physical names, then an open of each log file the stream tails |
| Checkpoint LSN is still in the log | On the primary, `sys.dm_db_log_stats` against the checkpoint. A gap is `Error::HistoryLost`. The source does not skip ahead. |
| Primary key | `sys.indexes.is_primary_key` |
| Clustered primary key | `sys.indexes`. A heap update logs no key, so a heap fails the table gate. |
| Snapshot isolation allowed | `sys.databases.snapshot_isolation_state = 1`, on the server the rows are read from |
| Key column types | The list in [Values](#values) |
| Not partitioned, not a clustered columnstore, not memory-optimized | `sys.tables`, `sys.indexes` |
| Delayed durability off | `sys.databases.delayed_durability = 0`. `ALLOWED` fails too: a single commit can ask for it. |

## CLI

```toml
[source]
adapter = "mssql"
source_id = "mssql://127.0.0.1:1433/app"
host = "replica.example"   # availability-group secondary, not the primary
port = 1433
user = "ce_stream"
password = "CHANGE_ME"
database = "app"
tls = true
log_dir = "/var/opt/mssql/data"  # that secondary's log directory
# Seed cut and gates that need log_end_lsn. Same database, on the primary.
primary_host = "primary.example"
primary_port = 1433
primary_user = "ce_stream_seed"
primary_password = "CHANGE_ME"
# Present only when the database uses TDE. Same files as a certificate backup.
tde_certificate = "/var/opt/mssql/tde/app.cer"
tde_private_key = "/var/opt/mssql/tde/app.pvk"
tde_password = "CHANGE_ME"
delivery_unit = "transaction"
checkpoint = "on_confirm"
include_tables = ["dbo.orders"]
```

`log_dir` is the directory that contains the files from `sys.database_files` on the instance the stream tails. The CLI does not copy rows. A consumer that needs a seed uses the library `SeedCut`. Exact option names are settled in the crate PR. Sinks, `payload_mode`, and `sink.format = "avro"` stay the existing ones; commits use `committed-transaction-v4`.

## Set aside

| Approach | Why not |
|----------|---------|
| Change data capture | The capture job inserts every change back into the user database. Enabling it at all, including as a logging switch with the job stopped, still creates those tables and is refused on Express. Ruled out. |
| CLR / extended procedure inside SQL Server | Fivetran's online reader. `UNSAFE ASSEMBLY` in the engine's process. |
| `sys.fn_dblog` / `sys.fn_dump_dblog` as the reader | Undocumented. `fn_dblog` sees the active log only and is a heavy scan. The spike uses `fn_dblog` as an oracle next to the file parser. |
| `sp_replcmds` / `sp_repldone` | Replication procedures. The first `sp_replcmds` caller becomes the log reader (error 18752 for the next). This source does not publish the database. |
| Replication article | Turns extra logging on by installing distribution and the log reader. |
| Change Event Streaming | Still preview. Publishes to Azure Event Hubs or Fabric Eventstream. No pull API. |
| Log-backup tail as the only reader | Latency is the backup schedule. The main mode tails the active file. Backups are the [optional second mode](#log-backups-the-optional-second-mode). |
| TDE with EKM or Azure Key Vault | The reader takes a certificate file and a private-key password. It does not call an HSM. |
| Triggers, audit tables | Writes into the user database. |
| Hash diffs (Fivetran Teleport) | Full scans. No commit order, no resume LSN. |
| Debezium, Kafka Connect | Pipeline frameworks with their own runtime. ce-stream is the library layer. |
| A SQL Server shim as a capture requirement | Capture does not need code inside the server. |

## Open points

1. **Closing the choice.** The owner leans to [direct reading](#direct-reading-the-main-mode) with [log backups](#log-backups-the-optional-second-mode) as an optional second mode. Not closed yet.
2. **Windows live log.** Through the engine's handle, opened for each poll. Still to be tested: running as the engine's account, a log on an SMB share, and a secondary on Windows with a role change. See [The live log on Windows](#the-live-log-on-windows).
3. **Long transactions.** Only keys are held until `LOP_COMMIT_XACT`, which is far less than whole rows. A transaction whose keys do not fit in memory spills to disk or fails at a limit. Not decided.
4. **Rowset map on restart.** Where the map as of `restart_lsn` is kept: in the position, or in a `Schema` delivery the consumer stores.
5. **One table or the whole stream** when a table was altered. See [Schema changes](#schema-changes).
6. **The batch rule for log backups.** The rows a snapshot shows are newer than the last backup. See [Log backups](#log-backups-the-optional-second-mode). Compressed and encrypted backups are open too.
7. **Delayed durability.** Refused by the gate. `sp_flush_log` before the high mark gave no wrong row in the spike, so it could be admitted later. It runs on the primary, and the permission it needs was not checked.

Closed by the spike of 2026-12-25: the seed wait and the batch rule, update images, secondary LSNs, `covers`, schema controls, and the availability-group secondary. Heaps stay refused.

## Spike checklist

The 2026-10-07 list, plus the contract items this refresh added. On a pinned 2022 CU image, CDC off, before the mapping is locked. The file reader and `fn_dblog` are compared on the same commits. Script: [`scripts/spike-mssql.ps1`](../scripts/spike-mssql.ps1). Notes: [`spike-mssql-log.md`](spike-mssql-log.md).

Already done on 2022 CU26, unless a later CU changes the record:

- Shared read of the live log file while the engine is writing, on Linux.
- Insert, update (key unchanged, key changed), delete. Clustered primary key, and a heap with a nonclustered primary key. CDC stays off.
- Fixed-length columns, and a table with a variable-length column.
- A nonclustered index on an included table: those log records are not a second row event.
- A multi-statement transaction. A rolled-back one ends in `LOP_ABORT_XACT`. Nested `BEGIN TRAN` / `COMMIT` is one log transaction. `ROLLBACK` to a savepoint leaves a compensating modify before the commit.
- Two included tables in one transaction.
- `INSERT … WITH (TABLOCK)` of 100 rows, full recovery: not minimally logged on that build.
- `nvarchar(max)` of 100 and 4000 characters: inline.
- `TRUNCATE`, `ALTER TABLE ADD`, `sp_rename`, `DROP TABLE`: catalog rows, no DDL text.
- Simple recovery: checkpoint drops the records from `fn_dblog`.
- TDE on, with the exported certificate.

Done 2026-12-25, on the builds and with the limits the notes name:

- Keys from the log and rows from a snapshot, under writers: plain, `ROW` and `PAGE` compression with integer and Unicode keys, accelerated database recovery, delayed durability.
- A parser on the live log file: 2502 of 2502 records equal to `fn_dblog`. Log space reused under it, with a log backup every 2.5 seconds.
- The same on an availability-group secondary, from its own file.
- `TRUNCATE`, `ALTER TABLE`, rename, drop, and rebuilds, from the live file.
- The live log file on Windows, from the volume and through the engine's handle, on 2022 and 2025: compared with `fn_dblog`, under writers and rebuilds, and with the file grown, shrunk, taken offline, brought back, and dropped.
- Change tracking: write cost, batches, a secondary, schema changes.

Still to do:

- The [open points](#open-points).
- On Windows: running as the engine's service account, and reading on an availability-group secondary.
- A power cut or a killed engine under the reader: nothing delivered that recovery then drops.
- The block checksum under TDE. Batches from log backups, and compressed backups.
- The parser on a TDE file.
- Schema changes and rebuilds with the consumer reading on a secondary. A secondary that falls far behind, and a failover.
- Kill the reader on a partial trailing block. Restart from the checkpoint. No gap, no duplicate commit.
- Quiet database: the reader delivers `Progress` and no row.
- `tiberius` 0.13.0 against a current 2025 image.
- One pass of the opcode list on a current 2025 CU image before release. A record the 2022 fixture decoded and the 2025 log changed fails the release. The layout is pinned to builds the suite has read. The 2026-12-25 Windows pass included 2025 `17.0.5075.4`. One insert header differed from 2025 RTM; notes are in [`spike-mssql-log.md`](spike-mssql-log.md).

## Order

Only after the design is closed.

One issue, one branch, reviewable commits. Core gets one addition: a delivery that carries `op` and `key` without a row.

1. **Settle the [open points](#open-points) and close the design.** No crate work before that.
2. **File reader.** Tail the log, refuse a partial trailing block, match LSN and opcode to the `fn_dblog` fixture, follow rowsets. Unknown opcode fails. [`ldf_tail.py`](../scripts/spike-mssql/ldf_tail.py) is the spike's version.
3. **`ce-stream-mssql`:** map the fixture's opcodes onto `Delivery`, position, `covers`, `Progress`, `Schema`, `SeedCut`, gates. Unit tests on the captured bytes.
4. **Log backups as the second mode**, once its batch rule is settled. The same parser, another source of blocks.
5. **CLI** `source.adapter = "mssql"` to stdout and the existing sinks. Run the checklist as ignored live tests.
6. **Docs** (`library.md`, `ops-e2e.md`, `values.md`, README), changelog, release notes. Current 2025 CU pass.

If a later build moves an opcode, that is a new fixture and a reader change, not a silent skip.

## Tests

CI: unit tests for the fixture decoder, commit grouping, parts after commit, LSN formatting, position serde, `covers`, the partial-block rule, and the history-lost gate. Core and the shipped sources stay unchanged. CI does not need a SQL Server. The fixtures are checked in.

Lab (ignored by default, pinned 2022 CU image, log directory mounted): the spike checklist. One pass on a pinned 2025 CU image before release.

## The first design (2026-10-07)

The first text planned a reader that delivered whole rows from the log. The spikes changed most of it. Kept here so that nobody has to find it again:

| The first design said | Now | Why |
|--|--|--|
| A change carries `before` and `after`, built from the log record | The operation and the key. The consumer reads the rows in a snapshot | With CDC off, an update logs the changed bytes and the key, not the row |
| Values are text rendered from the logged bytes, with a style table checked against `CONVERT(nvarchar(max), column, style)` | Only key columns are decoded | Values no longer pass through the log |
| Large values only when they are inline in the record | No limit | The same |
| No seed. SQL Server has no snapshot tied to an LSN, so a copy either misses commits or overlaps the stream | A seed is the first batch | The next batch starts at the mark taken before the snapshot. Overlap is then harmless, since rows are read again by key |
| `LOP_LOCK_XACT` is ignored | A schema modification lock on an included table means it was altered, truncated, or rebuilt | It is the only sign of these that names the table |
| Tables are known by allocation unit, from the catalog at the start | By rowset, followed through the log | Every index rebuild replaces it |
| On resume, records at or below `after.lsn` are left out | Commits at or past `after.lsn` are delivered | The next commit can start exactly there |
| A heap with a primary key is allowed | A clustered primary key is required | A heap update logs no key |
| A shared read of the live file, or the design stops | On Windows, the engine's own handle | The engine opens the file for itself alone there |
| Change tracking is set aside, since it stores keys and no rows | It is the [alternative](#options) | This design delivers keys too. The comparison is now cost, rights, and secondaries |
| `LOP_MODIFY_ROW` is the usual update | `LOP_MODIFY_COLUMNS` is, with snapshot isolation on | Seen in the spike |

## Out of scope

SQL Server older than 2022, Azure SQL Database, Azure SQL Managed Instance, RDS, reading the primary's live log when a replica exists, TDE protected by EKM or Azure Key Vault, simple recovery, compressed or encrypted log backups, reading the log from the disk volume, a CLR assembly, `fn_dblog` as the production reader, replication procedures, change data capture, change tracking, Change Event Streaming, CLR column types, partitioned tables, memory-optimized tables, Windows authentication, and Avro schema changes.
