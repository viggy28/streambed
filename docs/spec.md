# Streambed Specification v1

This document defines what streambed guarantees when replicating Postgres
changes into a data lake, what it assumes about its environment, and how it
behaves under failure. It is the reference for the formal (TLA+) model and for
correctness tests.

The key words MUST, MUST NOT, SHOULD, and MAY are used as described in
[RFC 2119](https://www.rfc-editor.org/rfc/rfc2119).

---

## 1. Overview

Streambed is a change data capture (CDC) engine. It reads committed changes
from a Postgres source through logical replication and writes them to open
table formats on object storage, so the data can be queried by any engine that
supports those formats.

**Scope.** This spec covers both supported targets, Apache Iceberg and
DuckLake. Both are modeled through one abstract *lake commit* (section 2.3);
the guarantees in section 4 apply to both.

**Audience.** Maintainers, contributors, and anyone evaluating streambed's
correctness.

---

## 2. System model

### 2.1 Actors

| Actor | Role |
|---|---|
| **Source** (Postgres) | Produces committed changes; owns the replication slot and the publication. |
| **Replication slot** | Records the source-side position `confirmed_flush_lsn` and retains WAL after it. Lives only on the source. |
| **Pipeline** | Single consumer that receives changes, buffers them per table, flushes them to the lake, and acknowledges positions back to the source. |
| **Lake** | Parquet data files on object storage plus table metadata. Holds each table's durable position (`last_flush_lsn`). |
| **Local state** | Embedded SQLite database on the pipeline host: synced-table list, per-table backfill positions, and commit locks. |
| **Query server** | Postgres-wire server backed by embedded DuckDB. Reads the lake directly from object storage; never talks to the pipeline. Runs embedded in `sync` or as a separate `query` process. |

### 2.2 State

| State | Owner | Durable |
|---|---|---|
| Slot position (`confirmed_flush_lsn`) | Source | Yes |
| Unacknowledged WAL | Source | Yes, while the slot retains it |
| Table data and per-table `last_flush_lsn` | Lake | Yes |
| Synced-table list, `backfill_lsn`, commit locks | Local state | Only if the host's disk is durable |
| Buffered, unflushed changes | Pipeline memory | No |

### 2.3 Lake commit

A *lake commit* atomically makes a flush visible and records the table's new
`last_flush_lsn`. Each target maps it as follows:

| Concept | Iceberg | DuckLake |
|---|---|---|
| Commit point | Overwrite of `version-hint.text` pointing at a new `vN.metadata.json` | `COMMIT` of the catalog database transaction |
| Per-table position | Snapshot summary `last_flush_lsn` | Snapshot extra info `streambed.last_flush_lsn` |
| Durable storage required | Object storage | Object storage and the catalog database |

### 2.4 Data flow

1. The source sends committed transactions in commit order.
2. The pipeline decodes changes and buffers them per table.
3. A flush (triggered by row count or time interval) writes Parquet files and
   performs a lake commit per table.
4. The pipeline acknowledges a position to the source; the slot then advances
   and the source MAY recycle WAL before it.

---

## 3. Assumptions

Streambed's guarantees hold only when these preconditions are met.

- **A1. Supported source.** The source runs a supported Postgres version.
  Logical decoding on a standby requires Postgres 16+. Slot survival across a
  failover requires Postgres 17+ with failover slots configured
  (`failover = true`, `sync_replication_slots`).
- **A2. Replica identity.** Every replicated table has a replica identity, so
  UPDATE and DELETE changes identify the affected row.
- **A3. Single writer.** At most one pipeline writes to a given lake prefix.
  DuckLake enforces this through its catalog database; for Iceberg it is not
  enforced.
- **A4. Durable DuckLake catalog.** For DuckLake, the catalog database is on
  durable storage.
- **A5. Object storage semantics.** Single-object writes are atomic and reads
  are strongly consistent after writes. Individual requests may fail and are
  retried.
- **A6. WAL retention.** The source retains WAL for the slot until it is
  acknowledged. Bounding retention (`max_slot_wal_keep_size`) is an operator
  decision; exceeding the bound invalidates the slot (section 5).
- **A7. Trusted pipeline.** By default, streambed's translation of received
  changes into lake writes is trusted; verification is described in section 7.

---

## 4. Guarantees

### 4.1 Safety

- **S1. Ack safety.** The pipeline MUST NOT acknowledge a position to the
  source unless every change at or before that position is durably committed
  to the lake or intentionally filtered. The lake MAY be ahead of the slot.
- **S2. Commit order.** For each table, the lake state MUST equal the result
  of applying the source's changes to that table in commit order, up to some
  position. Only the effect is ordered; the physical order of rows within data
  files is not significant.
- **S3. No loss.** No committed change to an included table at or before the
  table's lake position may be missing from the lake. Intentional filtering
  (excluded tables, resync overlap) is not loss.
- **S4. No duplicates.** Each change MUST be applied to the lake at most once,
  including when changes are replayed after a restart.
- **S5. Monotonic reads.** Once a reader has observed a state of a table, it
  MUST NOT later observe an older state of that table.

**Delivery semantics.** The source delivers changes at least once: after a
restart, the slot replays everything after `confirmed_flush_lsn`, which can
include changes already committed to the lake (S1 allows the lake to be ahead
of the slot). Streambed skips a replayed change if its position is at or
before the table's `last_flush_lsn`, so each change takes effect at most once
(S4).

### 4.2 Liveness

- **L1.** While the lake is writable, the slot eventually advances.
- **L2.** While the source and lake are reachable, every committed change to
  an included table is eventually reflected in the lake.

### 4.3 Source of truth

All state streambed acts on SHOULD be derivable from the source's slot and the
lake. Local state is a cache.

This is verified by modeling *loss of local state* as a failure action that
can occur at any point: S1–S5 MUST continue to hold after it.

---

## 5. Failure behavior

| Failure | Effect | Recovery |
|---|---|---|
| Pipeline crash or restart | Unflushed buffers are lost; nothing past the last ack is lost at the source. | Automatic: the slot replays from `confirmed_flush_lsn`; per-table `last_flush_lsn` dedups changes already in the lake. |
| Flush partially written | Data files may exist without a lake commit. | Automatic: no commit means no ack, so the changes are replayed. Unreferenced files are garbage. |
| Object storage unavailable | Flushes fail; no ack is sent. | Automatic once storage recovers. |
| Source crash or restart | The slot is persisted on the source and survives. | Automatic. |
| Network partition | The connection drops; WAL accumulates on the source. With unbounded retention this can fill the source's disk. | Automatic on reconnect. |
| Local state lost | See section 8. | Automatic catch-up via the slot. |
| Slot dropped | Changes between the old position and a new slot are unavailable. | Manual resync. |
| Slot invalidated (WAL retention exceeded) | The source no longer has the WAL the slot needs. | Manual resync. |
| Failover before Postgres 17 | The new primary has no slot. | Manual resync. |
| Lake data damaged or deleted | The lake no longer matches the source; the slot holds only newer changes. | Manual resync. |

**Rule:** if the slot exists and still has its WAL, recovery is automatic.
Otherwise a resync is required.

---

## 6. Resync

A slot captures only changes made after it exists. Resync loads a table's
existing rows. It is required for:

- the initial load of a table;
- a table added to the include list after the slot was created;
- recovery after slot loss or lake damage (section 5).

**Procedure.** Resync runs per table while sync is stopped:

1. Create a temporary slot that exports a snapshot.
2. Copy the table under that snapshot and commit it to the lake.
3. Record the snapshot position as the table's `backfill_lsn`.
4. When sync resumes, the pipeline skips that table's changes at or before
   `backfill_lsn`, since the copy already contains them.

---

## 7. Corruption detection

- **Default.** The pipeline is trusted (A7). The WAL describes what the lake
  should contain, not whether it was written correctly.
- **Metadata checks.** Cheap checks that read only metadata and SHOULD be
  available by default:
  - net row count derived from the WAL vs the lake's row count;
  - `confirmed_flush_lsn` ≤ the lake's per-table positions (S1);
  - `last_flush_lsn` never decreases across a table's snapshots;
  - Parquet `null_count` is zero for columns that are `NOT NULL` at the source;
  - the slot identity recorded in the lake matches the current slot.

  These do not detect an incorrect value in a nullable column.
- **Full verification.** Comparing hashes of source and lake data is opt-in
  only, because it scans whole tables on both sides. Both sides MUST be read at
  the same position: a source snapshot at LSN *X* against the lake as of *X*.

---

## 8. Known gaps

Current behavior that falls short of section 4.

- **Local state loss causes duplicates (S4).** Per-table dedup positions are
  loaded only for tables in the local synced-table list. If local state is
  lost, changes that were flushed but not yet acknowledged are applied again.
  If a resync was in progress, the lost `backfill_lsn` widens that window.
- **Partial transactions are visible.** Flushes are triggered by row count or
  time, not transaction boundaries, so a reader can observe part of a
  transaction.
- **Silent slot recreation (S3).** If the slot is missing at startup, a new one
  is created at the current position. The resulting gap is logged at Info level
  and is not distinguishable from a table with no recent changes.
- **Local DuckLake catalog (A4).** Only local SQLite or DuckDB catalog files
  are supported, so A4 holds only if the host's disk is durable.
- **Catalog-less Iceberg.** Iceberg tables are not registered in a catalog.
  Engines that read by path work; catalog-based engines require registration
  first.
- **No automatic compaction.** Each flush adds files. Iceberg has a manual
  `streambed maintenance compact`; DuckLake has none.

---

## 9. Design directions (non-normative)

- **Lake as the only state.** Rebuild the synced-table list from the lake
  (table folders for Iceberg, catalog tables for DuckLake), and record
  `backfill_lsn` as the resync commit's `last_flush_lsn`, so local state can be
  discarded without violating S4.
- **Durable DuckLake catalog.** Support a Postgres-backed catalog to satisfy A4
  without a durable local disk.
- **Gap detection and automatic resync.** Record the slot identity in the lake
  to detect slot loss, and trigger resync automatically. Debezium's incremental
  snapshots (watermark-based, DBLog) snapshot without stopping streaming.
- **File pruning.** Streambed optionally uses a fork of the DuckLake extension
  (`viggy28/ducklake`, branch `streambed-logical-index`) that maintains
  value-to-file logical indexes. DuckLake 1.0+ offers bucketing
  (`bucket(N, col)`) and sorting (`SET SORTED BY`), which prune files without a
  fork. Either benefits from compaction.
- **Flush interval.** The interval trades freshness against file count,
  memory, and WAL retention on the source. It does not affect durability: by
  S1, nothing is acknowledged before it is in the lake.
- **WAL archive on object storage.** Writing received WAL to object storage
  adds a durable copy of the log, at the cost of latency and of defining
  ordering, dedup, and acknowledgment rules for that copy.
