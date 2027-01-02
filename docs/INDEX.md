# Documentation index

| Doc | Audience | Notes |
|-----|----------|--------|
| [`../README.md`](../README.md) | Everyone | Start here ([AxialDB](https://axialdb.com/) maintained) |
| [`../CONTRIBUTING.md`](../CONTRIBUTING.md) | Contributors | Bugs, PRs, Discussions |
| [`../SECURITY.md`](../SECURITY.md) | Security reports | Private advisory path |
| [`../CHANGELOG.md`](../CHANGELOG.md) | Everyone | Release notes |
| [`releases/v0.7.0.md`](releases/v0.7.0.md) | Everyone | **v0.7.0** release notes (MySQL 8.4 LTS, `tls_ca`, the seed mark on Atlas, unsigned numbers) |
| [`releases/v0.6.0.md`](releases/v0.6.0.md) | Everyone | v0.6.0 release notes (one contract for every source, PostgreSQL) |
| [`releases/v0.5.0.md`](releases/v0.5.0.md) | Everyone | v0.5.0 release notes (long transactions in parts) |
| [`releases/v0.4.3.md`](releases/v0.4.3.md) | Everyone | v0.4.3 release notes (MySQL: DDL on its own, transactions without an `Xid`) |
| [`releases/v0.4.2.md`](releases/v0.4.2.md) | Everyone | v0.4.2 release notes (Mongo server-side include filter) |
| [`releases/v0.4.0.md`](releases/v0.4.0.md) | Everyone | v0.4.0 release notes (MongoDB change streams) |
| [`releases/v0.3.0.md`](releases/v0.3.0.md) | Everyone | v0.3.0 release notes (live include list) |
| [`releases/v0.2.0.md`](releases/v0.2.0.md) | Everyone | v0.2.0 release notes (Gate 0) |
| [`releasing.md`](releasing.md) | Maintainers | Issue → branch → PR → tag workflow; GitHub Release |
| [`issues/29.md`](issues/29.md) | Maintainers | Release texts hold no relative link (#29) |
| [`issues/26.md`](issues/26.md) | Maintainers | MySQL: an unsigned whole number as the source holds it (#26, v0.7.0) |
| [`issues/25.md`](issues/25.md) | Maintainers | MongoDB: the seed mark is read from the copied collection (#25, v0.7.0) |
| [`issues/24.md`](issues/24.md) | Maintainers | MySQL: verify the server's certificate, `tls_ca` (#24, v0.7.0) |
| [`issues/22.md`](issues/22.md) | Maintainers | MySQL 8.4 LTS as a source (#22, v0.7.0) |
| [`issues/19.md`](issues/19.md) | Maintainers | One contract for every source, and `ce-stream-postgres` (#19, v0.6.0) |
| [`mssql-design.md`](mssql-design.md) | Maintainers | SQL Server source design, on the contract of v0.6.0, unchanged in v0.7.0; no crate yet |
| [`spike-mssql-log.md`](spike-mssql-log.md) | Maintainers | SQL Server log spike notes (2026-10-07/08, Windows 2022/2025 RTM and CU on 2026-12-25) |
| [`sqlite-design.md`](sqlite-design.md) | Maintainers | SQLite source, first design (2026-10-07, against v0.4.1); deferred, no crate |
| [`postgres-design.md`](postgres-design.md) | Maintainers | Historical: the first PostgreSQL design, before v0.6.0 shipped it |
| [`issues/13.md`](issues/13.md) | Maintainers | MySQL: a DDL statement on its own is never delivered (#13, v0.4.3) |
| [`issues/16.md`](issues/16.md) | Maintainers | Deliver a long transaction in parts instead of holding it whole (#16, v0.5.0) |
| [`issues/11.md`](issues/11.md) | Maintainers | Mongo resume after an event the filter leaves out (#11, with #9 in v0.4.2) |
| [`issues/9.md`](issues/9.md) | Maintainers | Mongo server-side include filter (#9, v0.4.2) |
| [`issues/5.md`](issues/5.md) | Maintainers | MongoDB change stream source (#5, v0.4.0) |
| [`issues/3.md`](issues/3.md) | Maintainers | Live include list (#3, v0.3.0) |
| [`issues/1.md`](issues/1.md) | Maintainers | Gate 0 plan (#1, v0.2.0) |
| [`planning.md`](planning.md) | Maintainers | Phase status; Phase 6: MongoDB in v0.4.0, PostgreSQL in v0.6.0, other DBs **deferred** |
| [`oss-readiness.md`](oss-readiness.md) | Maintainers | Lean OSS MVP (historical plan; see releasing.md for v0.2) |
| [`ops-e2e.md`](ops-e2e.md) | Operators | Continuous capture → HTTP |
| [`delivery.md`](delivery.md) | Operators / consumers | At-least-once, backpressure, payload modes |
| [`library.md`](library.md) | Embedders | In-process `ChangeSource` |
| [`values.md`](values.md) | Consumers | What a value of each host type looks like |
| [`avro.md`](avro.md) | Integrators | Optional `sink.format=avro` |
| [`../scripts/crash-harness/README.md`](../scripts/crash-harness/README.md) | Maintainers | Gate 0 crash regression (how to run) |
| [`../scripts/crash-harness/mysql/README.md`](../scripts/crash-harness/mysql/README.md) | Maintainers | MySQL adapter details |
| [`perf-harness.md`](perf-harness.md) | Maintainers | Lab scenarios + JSON/Avro results |
| [`spike-mysql-binlog.md`](spike-mysql-binlog.md) | Maintainers | Historical Phase 1 gate notes |

**Sources:** MySQL 8.4 LTS and 9.x ([#22](https://github.com/AxialDB/ce-stream/issues/22), v0.7.0), MongoDB 8.0+ ([#5](https://github.com/AxialDB/ce-stream/issues/5), v0.4.0), and PostgreSQL 17+ ([#19](https://github.com/AxialDB/ce-stream/issues/19), v0.6.0). SQL Server has a design ([`mssql-design.md`](mssql-design.md)) and no crate. Other engines are deferred (not scheduled).
