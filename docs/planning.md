# ce-stream — implementation plan

**Status:** Phases 0–5 done (MySQL 9.x JSON + Avro, E2E, harden, perf). **Phase 6 un-deferred for MongoDB only** ([#5](https://github.com/AxialDB/ce-stream/issues/5), 2026-10-01); other engines stay deferred. Lean OSS MVP landed in-repo — see [`oss-readiness.md`](oss-readiness.md). Maintained by [AxialDB](https://axialdb.com/) ([releases](https://github.com/AxialDB/releases)).

**Product:** Database change logs → **CloudEvents 1.0** (include-list, resume, Kafka optional). Not a warehouse ELT tool; not Debezium/Kafka Connect.

**Constraints (locked for v1):**

- Language: **Rust** (if crate spike fails on MySQL 9.x → **stop and discuss**; no silent Go/Java pivot)
- MySQL: **9.x only** at first (local lab / eval instance on port 3306); **8.4 LTS** too since v0.7.0 ([#22](https://github.com/AxialDB/ce-stream/issues/22))
- Capture: **ROW binlog** via sidecar client (prefer replica); not in-mysqld plugins for v1
- Capture concurrency: **single ordered reader** per source (one dump stream / GTID order). Do not parallelize binlog read. Optional sink worker pool + backpressure = Phase 4.
- Delivery: **library + CLI** (CLI is a thin host; embed in client process is supported). Ops default = sidecar/CLI. One `server_id` per dump client.
- Interchange: CloudEvents 1.0 **structured JSON** (default) with **full before/after** row images; optional `sink.format=avro` (Phase 5)
- Resume: **GTID** (confirmed ON on lab instance)
- Transport: **TLS** required for spike gate

**Lab instance (2026-08-01 check):** `log_bin=ON`, `binlog_format=ROW`, `binlog_row_image=FULL`, `gtid_mode=ON`, `enforce_gtid_consistency=ON`.

---

## Phase 0 — Spec freeze (docs)

- CloudEvent `type` / `source` / `subject` / `data` / extension attrs (`gtid`, `file`, `pos`, …)
- Include-list semantics (client-side filter; full binlog still exists on server)
- Checkpoint format (adapter + JSON payload)
- Sink contracts: `stdout`, `http` (more later)
- Explicit non-goals: Kafka Connect, warehouse load, MySQL &lt; 9, triggers

**Exit:** This doc + README agree; no code required beyond scaffold.

---

## Phase 1 — Binlog spike (gate for Rust)

Spike against **local MySQL 9.x** (lab or eval instance):

| Check | Pass criteria |
|-------|----------------|
| Connect as replica client | Auth + optional TLS |
| ROW events | INSERT/UPDATE/DELETE decoded for a test table |
| GTID resume | Kill/restart; no silent gap (or documented at-least-once) |
| Include-list | Unrelated tables ignored quickly |
| Throughput smoke | Catch-up on modest traffic without mysqld collapse |

**Candidate crates:** `mysql-binlog-connector-rust`, `mysql_cdc` (pick one or thin-wrap).

**Exit:** Short spike note in `docs/spike-mysql-binlog.md` (what worked, gaps owned by us). If both crates fail hard on 9.x → **stop and discuss with owner** (Rust-only policy).

**Result (2026-08-01):** TLS + ROW I/U/D + GTID + include-list **PASS** on MySQL 9.7 via git `mysql-binlog-connector-rust` + `rustls`. **Blocked without workaround:** empty `Latest` / auto-fetch uses removed `SHOW MASTER STATUS`. Decision: patch/vendor to **`SHOW BINARY LOG STATUS` only** (9.x; no older-version fallback) — **not** a language pivot.

**Patched (2026-08-01):** vendored under `vendor/mysql-binlog-connector-rust` (`PATCHES.md`). `Latest` verified. GTID-only workaround no longer required for spike.

**Do not** build sinks/product polish until Phase 2 MVP exit is met (done below).

---

## Phase 2 — MySQL source MVP

Wire `ce-stream-mysql`:

1. Map ROW events → `ce_stream_core::CloudEvent`
2. `FileCheckpointStore` (GTID / file+pos)
3. Include-list from `ce-stream.toml`
4. `ce-stream` CLI: load config → run source → `StdoutSink`

**Exit:** `cargo run -p ce-stream-cli -- --config …` prints CloudEvents for included tables; resume after restart.

**Result (2026-08-01):** MVP exit met on lab — stdout CloudEvents for `ce_stream_spike.t1`, file checkpoint GTID under `.ce-stream/`. Column names are `col_N` until server `binlog_row_metadata=FULL`.

---

## Phase 3 — Sinks + ops (E2E path)

- Prefer real column names: document / require `binlog_row_metadata=FULL` on capture source
- HTTP sink (POST CloudEvents JSON)
- Health / lag logging (`tracing`)
- Config validation + clear errors
- systemd / Docker example (optional)
- Basic integration test (testcontainers or scripted local MySQL 9.x)

**Exit:** Documented "replica + include-list + HTTP webhook" happy path; scripted E2E green.

**Result (2026-08-02):** HTTP `HttpSink` (`application/cloudevents+json`), config validation, `ce_stream::health` logs, [`docs/ops-e2e.md`](ops-e2e.md), [`docs/library.md`](library.md), `scripts/e2e-http.ps1`, `deploy/ce-stream.service`, `embed_callback` example.

---

## Phase 4 — Hardening

- At-least-once vs exactly-once honesty in docs
- Backpressure if sink slow (bounded queue; slow the reader — do not drop)
- Signal-only mode (no before/after images) for low-impact consumers
- Impact notes: capture on replica preferred; measure primary if not

**Exit:** v0.1 tag suitable for early OSS users (JSON CloudEvents E2E complete).

**Result (2026-08-02):** Checkpoint advances only after sink Ok; bounded `queue_capacity` backpressure; `payload_mode=full|signal`; [`docs/delivery.md`](delivery.md); prod continuous runbook in [`docs/ops-e2e.md`](ops-e2e.md); health includes `lag_ms`.

---

## Phase 4.5 — Performance harness (before Avro)

Location: [`scripts/perf/`](../scripts/perf/). Spec: [`docs/perf-harness.md`](perf-harness.md).

**Scenarios:** frequent changes (baseline), choking sink, burst catch-up, signal vs full, include-list noise, restart mid-stream.

**Order of work:** mock HTTP sink → loadgen + runner → baseline → choke (no drops) → burst/signal → restart smoke → comparison worksheet.

**Comparison:** measure our events/sec, lag, catch-up, choke behavior on lab MySQL 9.x. Optional side-by-side with Debezium on the **same** loadgen when available; Fivetran mostly qualitative / impact notes (see perf doc). Not a marketing gate.

**Exit:** Documented how to run; JSON summary artifacts; baseline + choke + sustained green on lab.

**Lab status (2026-08-02):** JSON baseline ~458 eps; choke no drops; sustained keep-up PASS at 300/600, FAIL at 1200 (ceiling ~600-650). Avro baseline ~495 eps (~15% fewer bytes); choke no drops; sustained 1000/s FAIL keep-up (second-half ~741 eps). See perf-harness.md.

---

## Phase 5 — Avro encoding (after E2E + perf harness)

**Only after** Phases 3–4 E2E (JSON CloudEvents) is implemented and tested.

- Optional sink / encoder: same logical CloudEvent → Avro binary (schema story TBD)
- Does not change capture model or replace JSON as the default interchange
- Schema Registry (if any) is part of this phase's design, not earlier

**Exit:** Documented optional Avro path; JSON remains default.

**Result (2026-08-02):** Implemented — `sink.format = json|avro`, schema [`schemas/cloudevent-v1.avsc`](../schemas/cloudevent-v1.avsc), docs [`avro.md`](avro.md). No Schema Registry yet. Perf runners accept `-Format avro`. Lab Avro numbers in [`perf-harness.md`](perf-harness.md).

---

## Phase 6 — Multi-DB adapters — **MongoDB shipped in v0.4.0, PostgreSQL in v0.6.0; others deferred**

Same `ChangeSource` / CloudEvent envelope:

| Adapter | Mechanism | Status |
|---------|-----------|--------|
| `ce-stream-mongo` | Change streams, MongoDB 8.0+ replica set | **Shipped** in v0.4.0 ([#5](https://github.com/AxialDB/ce-stream/issues/5), [`issues/5.md`](issues/5.md)) |
| `ce-stream-postgres` | Logical replication (`pgoutput`), PostgreSQL 17+ | **Shipped** in v0.6.0 ([#19](https://github.com/AxialDB/ce-stream/issues/19), [`issues/19.md`](issues/19.md)) |
| `ce-stream-sqlite` | In-process preupdate hook ([`sqlite-design.md`](sqlite-design.md)) | First design written, not refreshed since v0.4.1; deferred |
| MSSQL | Preferred: the transaction log, read directly; log backups as an optional second mode; CDC not used ([`mssql-design.md`](mssql-design.md)) | Tested on 2022 and 2025; design not closed; no crate |

**Exit (MongoDB):** `ce-stream-mongo` behind the same CLI `source.adapter = "mongo"`, released as v0.4.0. MySQL output unchanged.

**Decision (2026-08-02):** Park Phase 6. v1 stays **MySQL 9.x only**. Traits may remain adapter-shaped so a future second engine can plug in without redesign, but no Postgres/SQLite/MSSQL work until explicitly pulled back.

**Decision (2026-10-01):** Pull MongoDB back from Phase 6 ([#5](https://github.com/AxialDB/ce-stream/issues/5)). AxialDB needs MongoDB CDC without Kafka or Debezium, and change streams fit the existing `ChangeSource` and commit-boundary model. Scope: MongoDB 8.0+ replica sets, no sharded clusters. Postgres, SQLite, and MSSQL stay deferred.

**Decision (2026-10-07), from the design branch:** Capture designs for the three deferred engines, no crates. PostgreSQL reads `pgoutput` (shipped since; first design: [`postgres-design.md`](postgres-design.md)). SQLite is an in-process preupdate hook, not a file tail ([`sqlite-design.md`](sqlite-design.md)). SQL Server tails the transaction log in the ce-stream process, preferably an availability-group secondary's, the same rule as the MySQL replica. Change data capture is not used, also not as a logging switch. Express is not excluded. Change Event Streaming and Fivetran's CLR log reader stay out.

**Decision (2026-10-30):** Pull PostgreSQL back from Phase 6 and give every source one contract in `ce-stream-core` ([#19](https://github.com/AxialDB/ce-stream/issues/19), [`issues/19.md`](issues/19.md)). Its first consumer, AxialDB, was carrying a per-host module for each difference, and PostgreSQL would have added a third. There is no external consumer yet, so the old shapes go in one step. Nothing is released until AxialDB has built its hosts on it. SQLite and MSSQL stay deferred.

**Decision (2026-12-25):** Support MySQL 8.4 LTS beside 9.x ([#22](https://github.com/AxialDB/ce-stream/issues/22), [`issues/22.md`](issues/22.md)). It is the LTS line before 9.7, and most managed MySQL services offer it for production. The source needed no code change. MySQL 8.0 stays out: it reached its end of life in April 2026.

**Decision (2026-12-25):** Refresh the SQL Server design against the v0.6.0 contract ([`mssql-design.md`](mssql-design.md)). Capture stays a transaction-log reader. CDC, CLR, and Change Event Streaming stay out. The first consumer is AxialDB. Open points in that design stay open until the next spike. SQLite stays deferred.

**Decision (2026-12-25):** The ce-stream OS user must be able to read the SQL Server log files. On Windows that is an operator grant; the default data-directory ACL is not enough. A failed open still stops the source. It does not fall back to CDC or CLR.

**Decision (2026-12-25):** Windows live-log access follows Fivetran HVR Direct for now. The reader runs as the SQL Server service account, or as another account with `SeDebugPrivilege`, and reads through the engine's file handle. A second `CreateFile` of the live `.ldf` is not the path. CLR stays out.

**Finding (2026-12-25):** On SQL Server 2022 `16.0.4335.5` and 2025 `17.0.5075.4`, `sys.dm_db_log_stats.log_end_lsn` was often not the last log record. In the same hunt it was still at or past every commit that had already finished. `mark()` is not locked. A later CU pass ran seed wait, `covers`, and update images on the same builds. Those rules stay open. Notes: [`spike-mssql-log.md`](spike-mssql-log.md).

**Decision (2026-12-25):** No SQL Server option is chosen yet. Evidence is gathered first, then all the options are discussed together, then the design is closed, and only then does crate work start. This reopens the earlier decisions of the same day on how the log is read on Windows. CDC stays ruled out. If the log is read, a secondary is the recommended place to read it, and the cost and the rights it needs are acceptable to the owner. Options and evidence: [`mssql-design.md`](mssql-design.md#options).

**Direction (2026-12-25), not a closed decision:** The owner leans to reading the SQL Server log directly, on Windows through the engine's own file handle opened for each poll, and not from the disk volume, since we cannot predict a user's storage. Log backups (`.trn`) are an optional second mode for customers who accept the delay and do not want to give strong permissions. Before the design closes: the service account, a Windows secondary, and a batch rule for log backups. [`mssql-design.md`](mssql-design.md#direct-reading-the-main-mode).

---

## Out of scope (until explicitly pulled in)

- Other DB engines besides MongoDB and PostgreSQL (Phase 6 — deferred)
- Competing with Fivetran on quietness as a product claim (measure; don't market until proven)
- In-process MySQL transmit/trans observers as primary capture
- AxialDB coupling (optional subscriber later; separate repo)
- Parallel multi-dump on one binlog for "more throughput"
- Schema Registry / typed per-table Avro (optional later)

---

## Suggested order

```text
Phase 0 → 1 (spike) → 2 (MVP) → 3 (HTTP E2E) → 4 (harden)
  → 4.5 (perf harness) → 5 (Avro)  [done]
  → OSS readiness / v0.1 tag
  → v0.2.0 (#1 Gate 0) → v0.3.0 (#3 live include list)
  → Phase 6: MongoDB (#5, v0.4.0)
  → v0.4.2, v0.4.3, v0.5.0 (#16 long transactions in parts)
  → one contract for every source, PostgreSQL (#19, v0.6.0); other DBs only if un-deferred
  → MySQL 8.4 LTS (#22), `tls_ca` (#24), the seed mark on Atlas (#25), unsigned numbers (#26): v0.7.0
```

**Now:** v0.7.0 is released (MySQL 8.4 LTS [#22](https://github.com/AxialDB/ce-stream/issues/22), `tls_ca` [#24](https://github.com/AxialDB/ce-stream/issues/24), the seed mark on Atlas [#25](https://github.com/AxialDB/ce-stream/issues/25), unsigned numbers [#26](https://github.com/AxialDB/ce-stream/issues/26)), after AxialDB ran its release tests on it. [#19](https://github.com/AxialDB/ce-stream/issues/19) shipped in v0.6.0. The SQL Server source is in design on branch `mssql` ([`mssql-design.md`](mssql-design.md)), with no crate yet. SQLite stays deferred.
