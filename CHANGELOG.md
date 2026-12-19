# Changelog

Notable changes per release. The commit history is the detailed record — it is
written to be read, with the reasoning in the body — so this file summarises
rather than restates it.

This project follows [Semantic Versioning](https://semver.org/). Before 1.0 the
minor version carries breaking changes.

## 0.15.4 — 2026-12-18

### Added

- **`LogConfig.compact_max_files`: a count trigger for the in-progress file**
  ([#250](https://github.com/nhobin219/litelink/issues/250), SPEC §5, §6). On a log that
  flushes, every early copy stays published until the in-progress file is finished, so a
  stream that takes weeks to fill `target_compact_size` published one file per non-empty
  flush for weeks (6,714 files at a median of 42 rows on one such log, after 0.15.3). With
  `compact_max_files=M`, the in-progress file grows once M published copies wait after it,
  whatever the byte step says, and the next `publish` swaps it in unfinished over those
  copies and its own previous version, in one commit: at most finished + M + 1 published
  files. Only published files count and only they are folded, so an unpublished seal still
  never enters a file holding published rows (#162). A version still owed its swap does not
  grow until the swap lands, checked again under compaction's claim, so a swap interrupted
  after its upload is retried to the same name, while the owed file is still the open
  stretch's first file and M stays set. A `set_config` that turns M off or raises the target,
  or a file at the target landing after it, before the retry can leave that upload in the
  bucket with nothing to delete it; rows are unaffected
  ([#252](https://github.com/nhobin219/litelink/issues/252)). Nothing finishes a file early, and no rewrite counter stops the
  trigger: the cost is a formula of the config, about T / (M·b) rewrites per finished file,
  each uploaded once (docs/API.md, with worked examples). Measured in one session, 200
  flushed one-seal passes of a target never reached (4 rows, ~1.4 KB per seal): None leaves
  200 published files and uploads 285,387 bytes in 200 files; M=5 leaves 5 files and
  uploads 3,669,160 bytes in 239. Against a local rustfs, a publish pass that pushes one seal
  made 24 requests with the setting off and on; one that also swaps the in-progress file made
  47, so a swap costs 23 (1 data PUT, 1 data GET, 2 data HEAD, 3 metadata GET, 7 metadata
  HEAD, 7 metadata PUT, 1 metadata DELETE, 1 LIST), once per growth.

  None, the default, is the behaviour before: nothing grows by count and the in-progress
  file is swapped only once finished. Nonbreaking patch: the field is new, and 0.15.3's
  `from_json` ignores the key, so a log a 0.15.4 writer configured still opens there and
  runs as with None; its next growth then moves the debt to the new version, which it swaps
  once finished over the last version and the copies, all inside it. Streamcast's floor moves
  to 0.15.4 to use it.

### Fixed

- Two owners registering different files for one offset range no longer both land
  ([#247](https://github.com/nhobin219/litelink/issues/247)). pyiceberg 0.12 retried a
  commit that lost the compare-and-swap itself, up to 4 times, rebuilding it onto the
  new head without re-running any of litelink's checks (coverage, straddle, duplicate
  file), so both files landed and the range was served twice. Every table now carries
  `commit.retry.num-retries = 0`, which a writer's `open` adds to the staging table and
  a publish to the published one, so `LogTable._commit`'s own retry, which reloads and
  re-runs the checks, owns every retry. `replace_range` and `evict_below` lose the
  validation pyiceberg's retry ran, and check on each attempt instead that the live
  files over their range are the ones the caller decided on, raising pyiceberg's
  `ValidationException` as before when not. Every caller passes that list (`expected`),
  so the check also covers the moments between the decision and the first attempt, which
  pyiceberg's validation did not: a seal on another thread of the handle reloads its
  table in between, and a change landed under a lapsed claim could then be committed
  over. `_commit` now makes 40 attempts with backoff capped at 800 ms instead of 8,
  about the budget the nested loops gave: beside a sealer committing back to back (~8
  commits a second, one session), a maintainer cycling swap, eviction, property commit
  and expiry exhausted 8 attempts on 5–6 swaps and evictions in 20 s and 40 on none; at
  a seal every 100 ms or slower, 8 never ran out. The check costs `replace_range` and
  `evict_below` one walk of the current snapshot per attempt, one manifest at a time, in
  the maintenance and publish roles only: measured in one session on a one-column table,
  an uncontended `evict_below` took 292 ms without it and 357–364 ms with it at 2,001
  files, and 1,118–1,128 ms against 1,369–1,372 ms at 8,001; `replace_range` 632–634
  against 771–773 ms and 996–1,010 against 1,226–1,255 ms. On the published table the
  walk covers all of history: counted on local disk, one manifest list plus one read per
  1 MiB manifest (3 objects at 8,001 one-column files); on object storage those are GETs
  past the 64 MiB metadata cache, not measured against one. The loop does not renew the
  caller's claim, and its worst case (27.7 s of backoff plus 40 attempts' work) is past
  the 30 s TTL; SPEC §4a says what still holds then.

  pyiceberg reads the property from the table, so 0.15.3 and earlier writers obey it
  once a 0.15.4 writer has added it, and keep it. Measured on 0.15.1, 0.15.2 and 0.15.3:
  their register race then lands one file, but their deletes replay a lost race instead
  of raising, after a lapsed claim: evicted rows kept in staging, a merged file removed
  unqueued, or a merged file a swap partly overlaps rewritten copy-on-write at a path no
  SQLite row named first, with the overlapping merge removed unqueued. None serves a row
  twice. Beside a back-to-back sealer an older maintainer exhausted its 8 attempts on
  6–8 swaps in 20 s against 0–1 before; at a seal every 250 ms, on none. Finish the
  rolling restart rather than run mixed versions, and do not roll back: 0.15.3 removes
  no property, so its writers would then go without delete validation until the property
  is removed from every table by hand. The property changes in one release rather than
  AGENTS.md's two (expand, then contract): no reader reads it, and an expand release
  would only keep the duplicate register on every table one release longer (SPEC §4a).
  Nonbreaking patch: no API, schema, layout or dependency change, and the property is
  standard Iceberg that 0.15 readers and DuckDB ignore. Streamcast's floor moves to
  0.15.4 to get the fix.

## 0.15.3 — 2026-12-11

### Fixed

- Bound a staging commit's manifest work by a 1 MiB manifest target rather than by
  the table ([streamcast#295](https://github.com/nhobin219/streamcast/issues/295)).
  With manifest merging on and pyiceberg's 8 MiB default target, every seal decoded
  and rewrote one manifest naming every live file, and rolled the staging statistics
  up from a list of all of them. A streamcast seal role at ~7,400 small staging files
  was OOM-killed at 512 MiB this way. The staging and published tables now carry
  `commit.manifest.target-size-bytes = 1048576`, which a writer's `open` (and a
  publish, for the published table) adds to an existing table, and the staging rollup
  folds one manifest at a time. Measured in one session on a 27-column table of 7,400
  files of 17 KiB, a fresh process sealing five times: 0.15.2 peaks at 438.7 MiB
  (RssAnon 330 MiB, 5.2 s a seal) with one 4.3 MiB manifest; the target alone brings
  it to 229–231 MiB (RssAnon 141 MiB, 2.4 s a seal) once the table is in 1 MiB
  manifests, and the duplicate-file check below to 192 MiB at 8,000 files. Import
  and open alone are 152 MiB.

  The duplicate-file check of `add_files` is litelink's own, one manifest at a time,
  so the seal role's peak no longer grows with the file count. pyiceberg 0.12 runs it
  over every manifest at once on its process-wide thread pool, min(32, CPUs + 4)
  workers by default, each decoding a whole 1 MiB manifest, so the peak grew until
  the manifests outnumbered the workers. litelink now runs the same check on the
  committing thread and passes `check_duplicate_files=False`. A pyiceberg worker cap
  was not used: pyiceberg reads it once, when the first call in the process builds
  the pool, so a library cannot set it reliably for its host. Measured in one session
  on a 27-column table, a fresh process sealing five times: at 54,000 files in 30
  manifests, 352 MiB with pyiceberg's check on 12 workers and 626 MiB on 32, against
  187–190 MiB with litelink's on either; at 8,000 files in 5 manifests, 229 MiB
  against 192 MiB. Seals got faster, not slower: 12.9–13.4 s against 14.3–15.2 s at
  54,000 files, 2.2–2.3 s against 2.4–2.5 s at 8,000. The check covers the publish
  role's `register` and compaction's `replace_range` too. The `delete` in compaction's
  `replace_range` and in eviction still decodes every manifest on pyiceberg's pool,
  in the maintenance role.

  An upgraded table keeps the manifest it already has until compaction or eviction
  rewrites it, and a seal still decodes that one in full: 0.15.3 on the same table
  built by 0.15.2 peaks at 339 MiB. Seal time still grows with the file count, since
  the offset span and the rollup visit every manifest. A table holds one more
  manifest per ~1 MiB of entries (about 1,700 files of that table); one under that
  has a single manifest, as before. Nonbreaking patch: 0.15 readers and DuckDB read a
  table of several manifests as standard Iceberg, and an older writer keeps the
  property and commits within it, since pyiceberg reads it from the table. No schema, layout or
  dependency change; streamcast's floor moves to 0.15.3 to get the bound.

- A compaction pass over a backlog of small staging files no longer outlives its
  own snapshot ([#243](https://github.com/nhobin219/litelink/issues/243),
  [streamcast#295](https://github.com/nhobin219/streamcast/issues/295)). A merge
  planned the whole table once per input, N × N manifest entries for N inputs, so
  a pass over thousands of seals ran past `staging_snapshot_retention` and failed
  every time: `Failed to open local file …snap-*.avro` once the clean role
  drained the snapshot it planned from, `Cannot find starting snapshot` when its
  commit retried from an expired one, or `lost the claim on this range mid-pass`
  when any `open` recovered a claim renewed only per 64 MiB row group. A merge
  now reads each input from the file its run names (`LogTable.read_slice`),
  renews its claim by time after every input (`Renewal`, every 10 s), and builds
  its commit on the table re-read immediately before it, committing nothing if
  the live files over its range are no longer exactly its run (SPEC §4a, §6).
  It renews again after that reload and manifest walk, before queueing sources
  and swapping ([#246](https://github.com/nhobin219/litelink/pull/246)).
  One `compact()` over a synthetic staging table of 4,001 published seals (50
  rows, ~11.8 KB each, 27 columns, one merged manifest), same session on one
  8-vCPU ARM64 pod: 1,183.3 s with 4,001 `plan_files` calls before, 24.0 s with
  none after; peak RSS 450.0 MiB before and 436.3 MiB after, 302 MiB of it
  resident before the pass in both. At 1,001 seals: 78.4 s to 6.4 s, 274.8 MiB
  to 267.1 MiB.
  Nonbreaking patch: no API, schema, layout, persisted state or dependency
  change, and no consumer pin moves; any version reads the result. Streamcast's
  compact role merges a backlog it failed on before, and logs a warning instead
  of raising when a run changed under it without a claim.

## 0.15.2 — 2026-12-05

### Changed

- Stream S3 data-file uploads through filename-backed classic s3transfer, with
  configurable concurrency (default 4) and parts (default 16 MiB); copy local published files through
  FileIO in 1 MiB chunks ([#240](https://github.com/nhobin219/litelink/issues/240)).
  A failed S3 source read or part aborts rather than publishing a prefix over a
  registered key. The lease and uploader share endpoint and credential wiring. Published version
  hints also use the uploader, including retired-log truncation. Upload settings
  are persisted in LogConfig and refuse unsupported S3 parts or file capacity.
  The Streamcast incident's 538,954,194-byte upload peaks at 992 MiB RSS with
  0.15.1. In a same-machine loopback measurement of that file, 0.15.1 peaks at
  513.991 MiB traced Python heap and grows RSS by 1,096.957 MiB; this uploader
  peaks at 9.475 MiB heap and grows RSS by 9.574 MiB (154.324 to 163.898 MiB).
  After the settings and shared-hint changes, three interleaved loopback uploads
  of the incident-sized sparse file measure 43.37 MiB/s at 0.15.1 and 40.64 MiB/s
  here (6.3% lower), on the same machine/session with matching SHA-256 readback.
  Default-setting tests peak at 9.287 / 9.480 / 9.195 MiB Python heap for 64 MiB /
  512 MiB / incident-sized files; incident RSS grows 9.602 MiB. The tested ceilings
  are 32 MiB heap and 96 MiB RSS growth at defaults; filename-backed parts are
  read lazily, so measured RSS grows with concurrency rather than part size.
  These sparse-file measurements do not
  establish production memory or throughput. Rustfs
  checksum compatibility is checked in CI (including deliberate multipart-path
  falsification); a same-machine rustfs throughput comparison remains unmeasured
  locally because the endpoint is unavailable. CI reports current publish timing. Nonbreaking patch for the
  Streamcast publish role; no schema, layout, dependency or consumer pin change.
  Design #240 is approved; release remains a separate operation.

- Bound upload concurrency to 1–32. The clean review measured incident-sized RSS
  growth of 9.6 MiB at 4 × 16 MiB, 34.0 MiB at 16 × 16 MiB,
  64.6 MiB at 32 × 16 MiB, and 163 MiB at 128 × 5 MiB; 4 × 256 MiB grew
  7.5 MiB and 1 × 512 MiB grew 3.3 MiB (about 1.3–2 MiB per worker).
  The maximum of 32 keeps measured upload growth near 65 MiB, below the low
  hundreds that can exhaust a memory-limited publisher on top of its baseline.
  This is not a total-process memory guarantee. Thread stacks and malloc arenas
  also reserve address space: the review measured about 618 MiB at defaults and
  1.48 GiB at 16 workers; an RSS/cgroup limit differs from `RLIMIT_AS`.

  Version-hint writes require a writable system temp directory (`TMPDIR`); failures
  log a warning with their cause while retaining best-effort commit semantics.

## 0.15.1 — 2026-12-01

### Fixed

- Preserve null versus empty lists and maps of structs during compaction,
  recursively through nested collections and structs ([#237](https://github.com/nhobin219/litelink/pull/237),
  [#238](https://github.com/nhobin219/litelink/issues/238)).
  This affects logs containing null collections of structs: earlier versions
  can persist an empty collection in place of a null at the same offset.
  Data already compacted by an earlier version keeps that damage; upgrading
  does not repair the stored values.
  Read native Parquet arrays with the shared null-aware cast to the declared
  schema, preserving its widths and each offset's complete value. A file that
  predates a column a 0.5 release's `add_column` added still compacts, the
  column reading null as it does in a scan. Nonbreaking patch for
  0.15; no API, on-disk schema, dependency or consumer pin change.
- Round-trip null structs with non-nullable children through buffered, sealed and
  published scans, including nested structs and structs in lists and maps
  ([#236](https://github.com/nhobin219/litelink/issues/236)).
  Work around Arrow's parent-blind nullability cast while preserving declared
  types and required children on present parents. No API or on-disk change;
  this fix ships as a patch and requires no consumer pin change within 0.15.

## 0.15.0 — 2026-11-24

### Added

- `DuckDBPolicy` and `Spill` set per-database memory, threads, spill size and
  external file cache policy at connection creation, before extensions load.
  `duckdb_connection`, `new`, `open` and `restore` accept `duckdb=`; no policy
  preserves DuckDB defaults. Spill owners create their directories and parents.
- `LogHandle.query_once` materializes a query with a separate policy root and
  closes it on success or error without opening the handle's cached Reader.
- `bound_default_connection` replaces DuckDB's module default with a capped
  database, releasing the holder's old ownership while leaving caller aliases usable.

No on-disk or protocol change. The minor version introduces the resource-policy
API; consumers capped to 0.14 must move their pin to adopt it. Memory caps cover
DuckDB's buffer pool, not Python/Arrow allocations or whole-process RSS.

## 0.14.3 — 2026-11-24

### Fixed

- Break the ownership cycle between a cached `FileIO` and its S3 client, so evicting
  a cached client releases the client and its eventfds without waiting for a
  garbage-collection pass (#227). No public API change.
- Bound published-file summaries to in-flight publish intents and merged-file
  candidates; rare whole-history reads no longer cache their file list (#228).
  No public API or on-disk change. In a same-session local benchmark of five
  tables over 360 cycles (1,800 published files, empty staging and intents),
  retained summaries fall from 1,800 to zero. Publisher RSS grows from
  151.570 to 168.094 MiB before and 151.559 to 157.059 MiB after; traced bytes
  grow from 0.222 to 1.160 MiB before and 0.222 to 0.681 MiB after. Open file
  descriptors stay at 45 in both runs. Manifest decoding remains transiently
  proportional to history; these measurements do not establish an RSS plateau.

## 0.14.2 — 2026-11-19

### Fixed

- Collect the deletion veto's referenced paths from each unique manifest, without
  materializing whole-history Arrow file statistics (#224, #225). Retained snapshots'
  data files, delete files, manifest lists and manifests keep the same protection.
  In a same-session loopback S3 benchmark of five tables, each with 100 snapshots
  and 2,000 Parquet files, three complete cleanup cycles peak at 563.086 MiB RSS
  before and 257.855 MiB after (54.2% lower). Cycle times are 97.259–97.516 s
  before and 33.340–33.837 s after; sampled Arrow allocation peaks fall from
  161.085 MiB to zero. These synthetic measurements do not establish production
  RSS or long-idle allocator behavior.

### Changed

- Separate the buffer coordinator from its SQLite sessions and published catalog
  (#215, revision 5b). SQLite keeps the same public API and on-disk schema. A
  production write guard rejects statements that bypass the backend's write
  context, including after caller SQL and failed transactions. In a same-session
  quick benchmark (2,000 rows, 400 B, synchronous=FULL), batches of 1/10/50/200
  measured 54/408/1,544/3,328 rows/s before and 88/588/1,426/3,991 after. Reads
  of 20,000 sealed plus 1,000/5,000 buffered rows measured 205.4/204.3 ms
  before and 198.6/301.7 ms after; these short runs do not establish a general
  performance improvement. A focused follow-up (12 reads of 25,000 rows)
  reverses the read result: minimum/median 297.0/593.7 ms before versus
  109.2/203.5 ms after, demonstrating that the quick read comparison is unstable.

## 0.14.1 — 2026-10-22

### Added

- `litelink.lease(published, name, owner=..., ttl_s=60, skew_s=0)` (#207, SPEC §5a):
  optional published-location ownership using S3 conditional PUTs or local exclusive
  creation and locked atomic replacement. Acquire, renew, release and observed state
  share one contract; stale renewals and releases cannot overwrite a successor.
  Unsupported or ignored S3 write conditions are refused by a disposable probe.
  Release writes an expired tombstone rather than deleting. No renewal loop or fencing
  is implicit: consumers must stop their writer before expiry. Existing log operations
  remain independent of the lease. boto3 >=1.40.0 is a new runtime dependency.

## 0.14.0 — 2026-10-19

### Added

- **`log.transaction()`: a caller's statements in the buffer's write transaction** (#204, #205,
  SPEC §3c).
  `with log.transaction() as tx:` opens one write transaction on `buffer.db`. `append`, `extend`
  and `ingest` take `tx=tx`, and `tx.execute` / `tx.executemany` run the caller's own SQL on
  tables it owns. Everything given `tx` commits when the block ends, or rolls back if it raises.
  litelink keeps no state for the caller and records nothing about its tables in the published
  table.
  - **New invariant I18**: maintenance never touches a caller's tables. The one exception is
    `VACUUM`, which rewrites the file with their contents unchanged. A test runs every pass over
    a caller's table, index, trigger and view, and records each name litelink's statements reach.
  - **A caller's statement cannot reach litelink's state.** SQLite's authorizer refuses, with a
    `PermissionError`, before the statement runs: writes to litelink's tables and
    `sqlite_sequence`, its names and the `litelink_` prefix, `BEGIN`/`COMMIT`/`ROLLBACK`,
    savepoints, and PRAGMAs other than schema reads.
  - **Naming convention**: a library's tables and columns carry its name as a prefix, as
    litelink's `litelink_offset` does.
  - **Caller tables replicate with the WAL and are lost on a restore from the published table
    alone.**
  - **`ingest(tx=)` loads through the buffer**, because a Parquet load commits outside SQLite.
    `publish`'s default is now `None`, meaning `True` without `tx`; with `tx`, `publish=` and
    `flush=` raise.
  - **`litelink.Transaction`**, the protocol `tx` satisfies. It has no SQLite in it, so a Postgres
    backend (#201) can implement it over a Postgres transaction.
  - **A retired log still opens the block.** Every row is refused with `RetiredError`, inside a
    block as outside one, and the caller's tables stay readable and writable, so a caller can
    carry its state over to the log that replaces it.
  - **Older builds leave caller tables alone.** Run against a buffer holding a caller's table and
    index, 0.13.1 opens, appends, seals, publishes, evicts, vacuums and reopens it, and the
    caller's rows come through unchanged.
- The buffer's write lock is now a `WriteLock`, which refuses the transaction's own thread
  outside calls given `tx`. Calls on the write connection go through it as before. Measured:
  about 1.2–1.4 µs per acquisition against 0.8–0.9 µs for the `RLock`, three per `extend`
  whatever its batch size, so about 1.5 µs per call against about 2.5 ms of fsync. End-to-end
  throughput could not tell the two apart on the test disk (41k–81k rows/s at 1000-row batches,
  either build).

## 0.13.1 — 2026-10-16

### Fixed

- **A table's metadata JSON is fsynced before the catalog names it** (#198, #199).
  `SqlCatalog.commit_table` wrote the JSON through the FileIO and committed the SQLite
  pointer straight after; SQLite fsyncs the row, nothing fsynced the JSON, so a power loss
  or hard reset inside the filesystem's commit window kept the pointer and lost the file —
  a catalog naming a zero-byte metadata file, and a log that could not be opened.
  `_Catalog._write_metadata` now fsyncs a local metadata file and its directory before
  returning, the order I1 already gives data files and manifests. A remote location is
  left to its store's own durability.

## 0.13.0 — 2026-10-15

### Removed

- **Breaking: `litelink.replication` and `litelink.column_ddl` are private again** (#195).
  0.12.5 made them public for one consumer, which no longer uses them, and replicating
  arbitrary databases is not litelink's job. The module is `litelink._replication` and the
  function `litelink._buffer.column_ddl`, with no compatibility path; a log's own replication
  is unchanged. `restore_database`'s refusals and the config's validation of `published` from
  0.12.5 stay, since a log's replication runs them.

## 0.12.5 — 2026-10-14

### Added

- **`litelink.replication`: the WAL replication primitives, public** (#193). A public module
  beside `litelink.manifest`: `Replicated` (a name, a directory, the databases under it),
  `litestream_config`, `control_socket`, `destination`, `flush`, `restore_database` and
  `litestream_binary`. They are the functions a log's own replication calls, re-exported
  rather than copied, and they take any `Replicated`, of which a log's layout is one.
  litelink still never runs the continuous sidecar.
- **`flush(..., socket=)`.** A sidecar that merges several configs into one process listens on
  one control socket of its own, which no single directory derives; `socket=` names it. The
  default is the derived socket, unchanged.
- **`litelink.column_ddl(field)`**: one column of the buffer's DDL, the rule `validate_row`
  enforces as a SQLite column definition, for a `STRICT` table.

### Changed

- **`restore_database` refuses an existing database or a stray `-wal`**, before running
  litestream, and returns whether a replica existed. A log's `restore` already refused an
  existing buffer, so only a stray `buffer.db-wal` with no buffer is newly refused, which
  would otherwise have been replayed into the restored file.
- **The replication config validates `published`** before splitting it, so
  `WriteHandle.replication_config_for` with a malformed prefix raises `ValueError` instead of
  writing a config naming another bucket.

## 0.12.4 — 2026-10-10

### Fixed

- **A failure inside a claim's commit raises itself and orphans no claim**
  (#187). `Claim.acquire` rolled back with a bare `ROLLBACK`, which, after
  an error landing inside `COMMIT`, raised "cannot rollback - no transaction
  is active" in place of the real error. A `KeyboardInterrupt` became an
  `OperationalError`, which a per-pass `except Exception` then swallowed, so
  a stop signal could be lost. And since that `COMMIT` may have landed, the
  claim row stayed with nobody to release it, refusing every overlapping pass
  until its 30 s TTL lapsed. The rollback is now best-effort, the original
  error propagates, and the attempt's own row is deleted on the way out.

## 0.12.3 — 2026-10-10

### Added

- **A retired log can be truncated and deleted** (#181), from its published
  table alone, with no local directory needed.
  - `litelink.truncate(published, name, *, below)` follows
    `WriteHandle.truncate`'s rules, and deletes at once, as `retire` does: a
    retired log takes no maintenance passes, so nothing would delete later.
    Readers' grace is the caller's to give, by no longer pointing them at
    those rows a grace period before truncating.
  - `litelink.delete(published, name, *, root=None)` deletes the log
    entirely: everything under `<published>/<name>/` (the published table and
    the WAL replica), and its local directory when `root` is given. It is
    immediate, and resumable after a crash.

  Both refuse a log that isn't retired, and truncation never deletes a log.
  A read-only handle on a retired log now follows its published table's
  version hint, so it sees a truncate made from anywhere, and its
  `coverage()` reads the published table.

### Fixed

- **Metadata already read is not fetched from object storage again** (#184).
  Every manifest, manifest list and `metadata.json` is written once under a
  name no write reuses, so the FileIO litelink shares now keeps the bytes of
  each one it reads from object storage, in a cache bounded at 64 MiB per
  process (least recently used out first; nothing above 16 MiB held). Each
  entry belongs to the credentials that read it, so one set is never served
  bytes another fetched. A
  maintainer used to re-read them tick after tick: span, file lists and
  statistics each walk the manifests, and pyiceberg's merging commit reads
  the one the last commit wrote. Measured against rustfs, per tick: an idle
  one went from two `metadata.json` GETs to none (22 KiB to 1 KiB of
  metadata), and one that publishes from 13 metadata GETs to 4 (91 KiB to
  26 KiB), which are the four objects its commit wrote, each read once.
  `version-hint.text`, rewritten in place, is still read every time, and
  local files are not cached.

## 0.12.2 — 2026-10-09

### Changed

- **Seals are written to `data/sealed/`**, beside `data/compacted/` and
  `data/ingested/`, so a listing of a log's `data/` says how each file was
  made. Files sealed by an earlier version stay directly under `data/`:
  Iceberg finds files by the paths in its manifests, so nothing moves them,
  and they leave as compaction and eviction replace them. Nothing reads the
  layout, so this changes no behaviour; tooling that matches paths (an S3
  lifecycle rule on a prefix, say) should expect both places.

## 0.12.1 — 2026-10-09

### Added

- **`truncate(below=offset)` drops a log's history** (#80). It removes every
  file whose rows are all below `offset`, from the buffer, the staging table
  and the published table, and returns the floor it reached. A file
  straddling the offset in either table stays whole, so the floor can be
  below what was asked, and it never passes what the published table holds.
  The offset counter does not move. Nothing is deleted directly: the files are
  committed out and queued, and `reclaim` deletes them once the snapshot
  retention has passed and no snapshot references them, as with every other
  delete. It is the only way rows leave the published table. Before this, a
  log's published table grew for ever, and an S3 lifecycle rule (the obvious
  workaround) deletes files the table still references, breaking it.

## 0.12.0 — 2026-10-08

### Changed

- **Breaking: pyarrow 21 or later is required** (was 17). The
  single-request upload for small S3 objects (#171) needs `S3FileSystem`'s
  `allow_delayed_open`, which pyarrow 21 introduced.
- **Published snapshot expiry is batched.** It commits only once the oldest
  due snapshot is a quarter of `published_snapshot_retention` past due, then
  expires everything due in one commit. A log that publishes every pass used
  to make an expiry commit nearly every pass (a `metadata.json` and a version
  hint on object storage); now it makes about one per quarter retention, every
  15 minutes at the default hour. Published snapshots, and the files only they
  hold, live up to a quarter longer than the retention: about an eighth more
  retained snapshots on average. `retire` still expires everything due at once.

### Fixed

- **A small object goes to S3 in one request, not three** (#171). pyarrow's
  S3 stream opens a multipart upload as soon as it opens, so every
  `metadata.json`, manifest list, manifest, `version-hint.text` and small
  data file was `CreateMultipartUpload` + `UploadPart` +
  `CompleteMultipartUpload`: three billed write requests, even for a 5-byte
  hint. The FileIO litelink shares now delays the open, so an object under a
  part is one `PutObject`; a larger one is the multipart upload it was. A
  log whose published writes are mostly small, such as one publishing every
  tick, makes about a third as many write requests. The only exception is a published table's very first
  `metadata.json`, which pyiceberg writes through a FileIO of its own.

## 0.11.0 — 2026-10-07

### Levers, and how they relate to RPO

This release separates three things a log used to decide together: how much
data you can lose (RPO), how fresh the published table is, and what files it
ends up with. Each has its own lever, and in the dedicated-process split
(one maintainer per step) each step can run on its own schedule.

- **RPO, with `wal_replication`:** seconds. Litestream ships the buffer's WAL
  continuously, independent of everything below.
- **RPO without it, and published-table freshness: the seal and publish
  processes' flush interval.**
  - `seal(flush=True)` cuts whatever is buffered into a file;
    `publish(flush=True)` pushes every sealed file. Both are needed: a
    flushed publish pushes only what is sealed. Data on this machine and
    nowhere else is at most about one seal interval plus one publish
    interval old.
  - Without flushing, the published table only receives finished files: up
    to one `target_compact_size` behind the writer, days on a stream of
    about 100 rows a second.
  - Flush more often than a target fills, which at 512 MiB is any realistic
    interval. Slower than that, the seals between flushes merge on their own
    and some finished files land under the target.
  - A flushed publish costs a second upload of what it pushes early (seals,
    later swapped for the finished file) and one published commit.
- **Staging read performance and local compaction cost: the compaction
  process. Leave it unflushed.**
  - Plain `compact()` grows the log's in-progress file a step at a time, so
    staging holds one file plus under a step of seals.
  - `target_compact_step_size` (on disk, an eighth of the target) is the
    knob. A smaller step leaves fewer seals local, for more local writes:
    about 4.5 per row at the default. It never affects RPO or uploads.
  - `compact(flush=True)` only skips the step. On a schedule it rewrites the
    in-progress file every call, so keep it for shutdown and tests.
  - Compaction and publish schedules are independent. An in-progress file
    holding published rows never absorbs an unpublished seal, so no publish
    ever uploads a growing file, whichever ran first.
- **Published file size: `target_compact_size`** (on disk, 512 MiB). Fewer,
  larger files make wide reads over object storage cheaper: 2.5–100× fewer
  requests, measured. Flushing doesn't change it: early copies are swapped
  for files at the target.
- **Compaction memory and row-group pruning: `target_row_group_size`**
  (Arrow bytes, 64 MiB), **and optionally `target_row_group_rows`.**
- **Local disk for hot reads: `staging_max_bytes`** (4 GiB per log by
  default), **and optionally `staging_retention`** to evict by age as well.
  The in-progress region always stays local until it is finished and
  published or swapped, whatever these say.

A typical deployment:
- the seal and publish processes flush on your RPO interval, say every 15
  minutes, and otherwise run unflushed every few seconds;
- compaction runs unflushed;
- `wal_replication` is on if you need seconds rather than minutes.

In a single process, `advance()` every few seconds and `advance(flush=True)`
on the RPO interval do the same: a flushed `advance` seals and publishes
with `flush` and compacts without it.

### Added

- **`restore` brings the published table's tail back into staging** (#166).
  The files after the last one at `target_compact_size` — seals a flushed
  publish pushed early, an in-progress file uploaded unfinished — return as
  recompaction candidates under their published paths, so the restored log
  merges and swaps them as the dead machine would have, rather than leaving
  them small for good. One download of at most about one target per log.

- **A flushed publish no longer leaves small files in the published table
  for good** (#160). What `publish(flush=True)`, `advance(flush=True)` or
  `ingest`'s tail pushes before compaction is done with it stays a
  recompaction candidate: compaction merges it like any other file, and the
  next `publish` swaps the merged file in for the early copies in one commit
  over the same rows, extending the published table when the merged file
  reaches past it. A maintainer can therefore flush every N seconds to bound
  how far the published table trails the writer — the unsealed buffer too,
  since a flushed seal cuts it — and still end up with files at
  `target_compact_size`. The cost is a second upload of every row pushed
  early. Eviction keeps a candidate local until its swap lands; `retire`
  still evicts everything. The replaced copies are deleted by the published
  drain once no live snapshot names them.

### Changed

- **Breaking: the staging table is bounded by size by default, and
  `staging_rows` is gone.** Its two limits are now both ceilings, and a file
  is evicted once either says so:
  - `staging_retention` (age): files written longer ago than this go. `None`,
    still the default, is no age limit.
  - `staging_max_bytes` (new; size on disk, **4 GiB per log by default**):
    the newest files that fit stay, older ones go.

  With both set, the window is honoured up to the size limit, which is the
  hard one. At least one must be set. Neither evicts unpublished files (I4)
  or the in-progress region, so staging can sit above the size limit by
  about one `target_compact_size`, or by a publish backlog.

  `staging_rows`, a floor that kept whichever of it and the window held more,
  is removed; a stored value is ignored.

  **On upgrade, every log gets the 4 GiB limit**, including one that kept
  everything under the old `None`. A log whose window holds more than 4 GiB
  evicts more than before: set `staging_max_bytes` explicitly, or `None` to
  keep the window as the only limit.
- **Upgrading re-cuts what staging holds, once.** Files compacted by an
  earlier version were sized in Arrow bytes, so they are under the new
  on-disk target and are recompaction candidates: compaction grows them into
  512 MiB files and `publish` swaps those in for the published copies.
  Nothing is lost or duplicated; the cost is local rewrites (about 4.5× the
  staged window) and one re-upload of it, and eviction keeps those files
  local until they are re-cut. Only what staging held at upgrade is re-cut:
  your retention window for a log that set one, the whole log for one on the
  old default of keeping everything. Published files no longer in staging are
  left as they are. Raising `target_compact_size` later does the same.

- **Compaction streams, and sizes files on disk: 512 MiB by default** (#158).
  `target_compact_size` is now bytes on disk, defaulting to 512 MiB (Iceberg's
  own default), instead of Arrow bytes defaulting to 8x the seal (64 MiB, often
  10 MB or less on disk). Compaction reads its inputs one at a time and writes
  `target_row_group_size` (new, 64 MiB of Arrow) at a time, each row group
  sorted by `sort_by`, so its memory stays about 2.5x one row group whatever
  the file's size. Measured on synthetic ticks and order-book snapshots: a
  `count(*)` over S3 went from 190-410 requests to 4, full scans from 570-1,230
  to 209-414, with local query times unchanged. `ingest` writes its files the
  same way.
- **Compaction grows one in-progress file per log, and finishes it at the
  target** (#162). Instead of waiting for a run of seals to fill
  `target_compact_size`, it rewrites the in-progress file with the seals that
  follow it every step (an eighth of the target), cutting it on the writer's
  own `tell()` once it is full. A log's staging table holds one in-progress
  file and under a step of seals, instead of hundreds of seals, and finished
  files land at the target rather than a third under it. The cost is local:
  about 4.5 writes per row, set by the new `target_compact_step_size` (on
  disk; an eighth of the target by default). Only a finished file is
  published or swapped, and an in-progress file holding published rows only
  absorbs published seals, so a maintainer that runs `advance()` often and
  `advance(flush=True)` on an interval never uploads a growing file.
  `compact(flush=True)` grows the in-progress file without waiting for a
  step.
- **`retire()` compacts its tail before it goes.** It publishes with
  `flush`, folds every file not at the target into the in-progress file, and
  swaps that in unfinished, so a retired log's published table ends with one
  file under the target instead of the seals a flush pushed early.
- **`advance(flush=True)` no longer flushes compaction**, and `ingest` no
  longer merges the trailing run before its flushed push: the seals go as
  they are and are swapped later (see Added), where merging them would make a
  small, final file on every flush.
- **The published table is rewritten by these swaps**, which replace files
  over rows it already holds; a reader tailing Iceberg snapshots sees
  overwrite snapshots with the same rows.
- **Breaking: a log publishes in 512 MiB steps.** `publish` takes only files
  compaction has finished with, so the published table now trails the writer
  by up to one 512 MiB file per log — days on a stream of 100 rows a second,
  instead of hours. Recovery is unaffected (that is WAL replication's job).
  For a fresher published table, call `publish(flush=True)` (or
  `advance(flush=True)`) on a schedule: what it pushes early is swapped for
  the 512 MiB file later (see Added).
- **Breaking: a stored `target_compact_size` is now read as bytes on disk.**
  A log that set one keeps its number, which now means larger files —
  roughly the data's compression ratio larger. Re-set it to keep the old file
  size.
- **Breaking: `target_compact_rows` is replaced by `target_row_group_rows`.**
  Files are sized by `target_compact_size` alone, as Iceberg sizes them; an
  optional row ceiling applies to row groups instead, beside
  `target_row_group_size`, closing one at whichever it reaches first (None, the
  default, is no limit). A stored `target_compact_rows` is ignored.
  `COMPACT_MULTIPLE` and `LogConfig.compact_rows` are removed, and a
  `target_compact_size` under `target_seal_size` is no longer refused (the two
  are in different units).
- **Bulk-ingested files are named by their first offset alone**
  (`ingested/{start}-{token}.parquet`), since a streamed file's end is not
  known when its name is recorded.

## 0.10.2 — 2026-10-04

### Fixed

- **`retire()` completes on a log whose published table carried thousands of
  snapshots** (#152). It now expires both tables' snapshots past their
  retention before its sweep, as `advance` does, and the sweep reads metadata
  references only. It read every data file's path through pyiceberg's
  `inspect.all_files()` — every entry of every snapshot's manifests, which a
  log that ran under a version with no published expiry (5,069 snapshots)
  grew past an 8 GB machine — leaving the log stuck retiring. Re-running
  `retire()` on such a log finishes it.
- **`retire()` deletes the files its expiry queued at once, instead of after
  the snapshot-retention grace** (#153). A retired log takes no more passes,
  so anything left queued was never deleted — most of a long-lived log's
  metadata. Files a live snapshot still names are kept, as in every drain.
  A scan still reading an already-expired snapshot of a log being retired
  can lose its files.
- **`publish` re-applies the published table's metadata-retention
  properties** (#155), as a writer's `open` already does for the staging
  table: `write.metadata.delete-after-commit.enabled`,
  `write.metadata.previous-versions-max` and manifest merging. A published
  table that lost one (changed by hand, adopted from elsewhere, or older than
  a property) gets it back, and its `metadata.json` files stay bounded.

## 0.10.1 — 2026-10-04

### Added

- **`restore(..., schema=None, sort_by=None, config=None)`.** `config` is
  the policy the restored log runs under, validated before anything is
  created; without it a replica's recorded config is kept and a rebuild uses
  `LogConfig()`. `schema` and `sort_by` must match the shape a replica or a
  stamped published table records exactly.

### Fixed

- **A rebuild from a published table no 0.10+ publish stamped no longer
  guesses the log's shape.** 0.10.0 derived it from the Iceberg schema, which
  narrows `large_binary` and `large_string` and drops Arrow field metadata,
  and succeeded silently with a schema the log never declared. It now
  requires the caller's `schema` and `sort_by`, checked against what Iceberg
  does record: columns, order, types up to `large_*`, nullability and the
  declared sort order.

## 0.10.0 — 2026-10-04

### Added

- **`restore` rebuilds a log from its published table when there is no WAL
  replica** (#144) — a log that ran with `wal_replication` off, or published
  to a local directory. The log comes back at its own name, above every
  offset the old log is known to have issued plus a 2^40 fence, with its
  schema and `sort_by` read from the published table and the default
  `LogConfig` (call `set_config` to restore a deployment's policy). Rows the
  dead machine had not published are not recovered. A replica, when there is
  one, is still used; an unreachable one raises rather than falling back.
- **`publish` stamps the log's Arrow schema and `sort_by` on its published
  table** (`litelink.arrow_schema`, `litelink.sort_by`), once, so such a
  restore rebuilds the log exactly, and records `litelink.issued_through`
  with every push, so it never reissues an offset. A table published only by
  an older version has the shape derived from its Iceberg schema instead,
  without Arrow field metadata.
- **A restore resumes above the freshest record of what the old log issued**,
  by that record's reserve: `restore(..., replica_reserve=2**20,
  published_reserve=2**40)`. A replica whose sidecar stopped shipping is
  behind the last publish's `issued_through`, so the published record decides
  and the larger reserve applies. Delete a log's replica when turning WAL
  replication off: one left behind is still used, and the log comes back with
  the settings it had when replication stopped.

### Changed

- **What the published table holds is recorded as one range, not a row per
  pushed file.** Eviction and compaction read the reconciled
  `published_through` watermark (plus in-flight intents, for compaction)
  instead of `extent` rows naming published copies, so `buffer.db` no longer
  grows with the published history. A writer's `open` folds an existing log's
  rows into the watermark.

## 0.9.0 — 2026-10-04

### Added

- **`litelink.current_metadata(location, *, s3_options=None)`** returns the
  current `metadata.json` of a published table, read from its
  `version-hint.text` outside DuckDB (#141). A `disk_cache=True` reader scans
  that path to see each new publish.

### Fixed

- **A `disk_cache=True` reader no longer silently reads an old snapshot**
  (#141). `cache_httpfs` cached `version-hint.text`, the one file a reader
  touches that changes, so scanning a table by its directory stayed on the
  first snapshot it saw — across restarts, from the disk cache. The hint is now
  excluded from the disk cache. Within one process `cache_httpfs`'s file-handle
  cache still keeps the hint's handle, so such a scan now fails DuckDB's ETag
  check instead of returning old rows; resolve the table with
  `current_metadata`, as the docs now show. That holds for scans only: reading
  the hint itself through such a connection (`read_text('…/version-hint.text')`)
  still returns the old one, silently.

## 0.8.1 — 2026-10-03

### Added

- **Python 3.14 support.** `requires-python` is now `>=3.11,<3.15`; the
  dependencies all install on 3.14 and the full suite passes there. CI tests
  the floor and the top, 3.11 and 3.14.

### Fixed

- **A process no longer builds a new S3 client on every table load and
  commit** (#137). pyiceberg makes a FileIO, with its own `S3FileSystem` and
  connection pool, per `load_table` and per commit, and each sits in a
  reference cycle that only the cycle collector frees. On Python 3.14, whose
  collector is incremental, a reader reloading the published table every few
  milliseconds held over a thousand idle S3 connections, enough to exhaust a
  1,024 open-file limit on either side. litelink now reuses one FileIO per set
  of properties for every load and commit in the process. It was wasted work
  on every Python version; 3.14 made it visible.
- **Reading S3 with credentials from a profile, instance metadata or SSO no
  longer needs the network, or fails offline as "no S3 credentials".** That
  `credential_chain` secret needs DuckDB's `aws` extension, which litelink
  neither bundled nor loaded, so DuckDB downloaded it on first use: silently
  online, and offline a failure blamed on missing credentials. The platform
  wheels now bundle `aws` (about 28 MB more installed) and litelink loads it
  whenever the secret uses the chain; `python -m litelink` checks for it.
  Explicit keys never needed it.
- **pyiceberg is now `>=0.12.0,<0.13`.** It was `>=0.11.1` with no cap, so
  installs had been getting 0.12.0, released after the last lock, untested.
  litelink is now tested on 0.12.0, and the cap keeps the next minor out until
  it is.
- **The preflight clock-check test no longer fails at random on `tsc` hosts.**
  It counted `subprocess`'s own wait as the check reading the clock.

## 0.8.0 — 2026-10-03

### Changed

- **`ingest()` flushes its short last file by default only when the log
  replicates its WAL** (`flush=None`). A loaded range now gets the same
  durability as an appended one. With `wal_replication`, the published table
  is a loaded row's only off-box copy, so the tail is pushed as before.
  Without it, an appended trailing run stays local until it fills, and now so
  does a load's: it merges with what is sealed after it instead of becoming an
  undersized file in the published table. **On a log without
  `wal_replication`, `ingest()` no longer pushes the tail**; pass
  `flush=True` to keep the old behaviour.

## 0.7.0 — 2026-10-02

> **⚠️ `seal()` CHANGED MEANING — CHECK EVERY CALL.** A bare `seal()` used
> to cut and seal *everything* buffered. It now writes only what the size
> trigger has cut, as `seal_due()` did. **Nothing raises**: a call that
> relied on the old meaning silently stops producing files. Replace every bare
> `seal()` meant as "seal everything now" with **`seal(flush=True)`**, and every
> `seal_due()` with `seal()`.
>
> **⚠️ `seal()` and `publish()` no longer delete buffer rows.** `evict("buffer")`
> does, and `advance()` runs it. A loop that calls `seal()` but never
> `evict("buffer")` or `advance()` now grows `buffer.db` without bound.
>
> **Running the steps in separate processes? Adopt the recommended split.**
> API.md's "Process split" names five maintainer processes beside the writer:
> `seal`, `compact`, `publish`, local cleanup (`evict()`, `reclaim("buffer")`,
> `reclaim("staging")`, `sweep("staging")`) and published cleanup
> (`reclaim("published")`, `sweep("published")`). A split from 0.6 that
> leaves out `evict("buffer")` grows `buffer.db` without bound, one without
> `sweep` keeps the metadata a crashed commit stranded, and one that runs
> published cleanup beside local cleanup lets a slow bucket delay freeing
> local disk. `examples/adsb/maintainer.py` runs each role.

### Changed

- **Breaking: `s3=` is now `s3_options=`** on `new`, `open`, `restore`,
  `replication_config_for`, `preflight`, `install_s3_secret` and
  `duckdb_connection`.
- **Breaking: `duckdb_connection(remote=True)` is gone; `s3_options` is what
  makes a connection read S3.** `duckdb_connection()` reads locally and loads
  nothing S3. `duckdb_connection(s3_options=S3Options())` loads `httpfs` and
  creates the secret from the environment and the AWS credential chain, as
  `remote=True` did; pass explicit options to override. `s3_options` is
  keyword-only. `disk_cache=True` without `s3_options` raises `ValueError`
  rather than doing nothing, since the disk cache wraps httpfs.

- **Breaking: `set_sort_by()` is removed; a log's sort order is fixed when
  the log is created** (#118), like its schema and published table. To use
  another order, `retire()` the log and start a new one where it ended:
  `new(root, name, sort_by=…, start_offset=old.end_offset())`. Nothing
  re-clusters existing files any more: staging turns over within its
  retention and the published table keeps the order it was written with, so
  a re-sort only ever sharpened pruning for a while.

- **Breaking: `rewrite_published()` is removed, and `compact()` takes no
  table** (#118). The published table is the log's immutable record and
  nothing rewrites it. It is well-sized by construction, since `publish`
  pushes only files compaction has finished with; the few smaller files —
  a flushed seal or publish, a bulk load's tail, files published before a
  raised `target_compact_size` — stay as written. `compact()` compacts
  staging, as before. To re-cut a log at another size, backfill it into a
  new log created with that target: `ingest` its rows in offset order.

- **Breaking: `set_published()` is removed; a log's published table is fixed
  when the log is created** (#118), like its schema. To publish somewhere
  else, `retire()` the log and start a new one where it ended:
  `new(root, name, published=…, start_offset=old.end_offset())`. Every guard
  re-pointing needed went with it: the re-point checks in `publish`, the
  whole-log claim the setters took, and adopting a table back from its
  `version-hint.text`. **`set_config()` takes no claim** any more. Logs
  written before keep the catalog repair and `drain_published`'s prefix check,
  in case they carry a half-done re-point; `drain_published` also refuses a
  table whose catalog entry names another prefix than the log does.

- **Breaking: `hydrate()` is removed** (#118). It copied a time window of
  published files back into staging whether anyone read them or not; a
  reader on another machine caches what it actually reads instead (above),
  across restarts, without writing to either table. Rows needed readable with no network at all need `staging_retention`
  raised before they are evicted.

- **Breaking: `evict(table)` and `reclaim(table)`, one set of verbs for every
  table** (#122). `seal` and `publish` only move data; every deletion is
  `evict`'s, and every return of disk is `reclaim`'s.
  - `evict(table=None, *, start_offset=None, end_offset=None)` takes
    `"buffer"` (new: rows the next durable copy holds — staging, or the
    published table with `wal_replication`) and `"staging"` (as before). The
    half-open bounds narrow what is eligible; chunking a large eviction is the
    caller's, since an unbounded buffer eviction is one `DELETE` that stalls
    appends while it runs.
  - `reclaim(table=None, *, min_free_ratio=0.0)` replaces `expire(table)` and
    `reclaim_buffer(min_free_ratio)`: `"buffer"` is `VACUUM`, `"staging"` and
    `"published"` expire snapshots and then delete files whose grace period
    has passed. **`reclaim()` with no argument now also vacuums the buffer**,
    which blocks appends; name the tables to avoid it.
  - `advance()` runs: seal, compact, publish, `evict("buffer")`,
    `evict("staging")`, `reclaim("buffer")` (only with `vacuum_free_ratio`),
    `reclaim("staging")`, `sweep("staging")`, `reclaim("published")`,
    `sweep("published")`.
- **Breaking: `seal(*, flush=False)` replaces `seal()` and `seal_due()`**
  (#119). See the warning above.
- **Breaking: `maintain()` is renamed `advance(*, flush=False)`** (#119). It
  advances the log's rows from the buffer to the published table, which
  "maintain" undersold. `advance(flush=True)` passes `flush` to `seal` and
  `publish`, getting everything off this machine in one pass, e.g. at
  shutdown.
- **Breaking: `publish(push_unsettled=…)` is now `publish(flush=…)`** (#119).
  `flush` means the same on `seal`, `publish` and `advance`: push everything
  through this stage now, regardless of thresholds.
- **Breaking: `LogConfig.snapshot_retention` is split in two** (#113).
  `staging_snapshot_retention` (default **15 minutes**, was 1 hour) and
  `published_snapshot_retention` (default 1 hour). Pass the new names; a stored
  config written by an older version fills both from its `snapshot_retention`.
  A scan of the staging table running longer than 15 minutes now needs the
  staging setting raised.
- **Breaking: `advance()` (formerly `maintain()`) now runs the whole
  pipeline, publish included** (#117, #119, #122). Data moves first, then
  cleanup follows behind it, in the order listed under the `evict` and
  `reclaim` entry above.

  #100 made every log publish, and `advance()` should have published from
  then on. A loop calling `advance()` then `publish()` still works, but the
  second call now finds nothing to do and can be dropped. **`advance()` now
  raises** if the publish fails, including when another owner holds the
  lease: it is meant for one process. The buffer and staging steps still run
  first, so a machine cut off from a remote published table keeps reclaiming
  local storage.
- **The published table is now expired** (#113). `reclaim("published")`
  expires published snapshots older than `published_snapshot_retention`
  and deletes the objects that frees once due. Previously the published table
  was expired only after `rewrite_published()`, so one that was only ever
  published kept every snapshot, manifest list and manifest.
- **Breaking: one routine per operation, the table an argument** (#117,
  #122). `evict`, `reclaim` and `sweep` take the table they act on, None
  meaning every table that routine handles; a misspelt table, or one the
  routine does not act on, raises `ValueError`. `expire()` and
  `expire_published()` are gone: `reclaim("staging")` and `reclaim("published")`
  replace them.
- **Breaking: `heartbeat` is removed** from `compact()`, `evict()` and
  what was `expire()`. Each pass takes and renews its own claim on the range it works
  on (§4a), so a caller's callback had nothing left to do: on `evict()` and
  `expire()` it was already ignored, and on `compact()` it could only abort the
  pass. Drop the argument.

- **`drain` takes no claim, and `publish()` claims only the range it pushes**
  (#118). Nothing can make a queued file live again once `hydrate` is gone,
  so deleting due files needs no exclusion; and a publish no longer refuses a
  seal or eviction in another process for the length of an upload. A publish
  that must write the tier row still takes the whole log. API.md lists what
  each routine excludes.

### Added

- **`duckdb_connection` can cache what it reads from S3** (#118), replacing
  `hydrate` for a reader on another machine: `memory_cache=True` (DuckDB's
  external file cache, for the connection's lifetime), `disk_cache=False` (the
  bundled `cache_httpfs` extension on disk, surviving restarts), `cache_key`
  (the directory under `$XDG_CACHE_HOME/litelink`, e.g. a stream id; absolute
  paths used as given; None is `default`) and `disk_cache_volume_limit=0.8`
  (evicts once the cache's VOLUME is that full, counting everything on it). A
  log's own handles never cache to disk. `cache_httpfs` is bundled in the
  platform wheels and installed by `just duckdb-extensions --remote`.
- **`sweep(table=None)`**, a routine of its own (#117). It takes no claim, so
  an orchestrator can run it on its own schedule, in another process, or in a
  daemon thread.
- **A sweep for stranded Iceberg metadata** (#113). A commit that loses its
  pointer swap, or crashes before it, leaves its manifests, manifest list and
  `metadata.json` behind, and pyiceberg does not delete them. `advance()`
  sweeps each table after its last change. A sweep lists `metadata/` at its
  first pass in a process and every four hours after, and deletes files that
  nothing references and that are older than both an hour and the table's
  retention, at most 500 a pass. It takes no claim, so a slow pass through a
  backlog never holds up another process, and a failure is logged, never
  raised. This also clears the manifests orphaned before #112. `retire()`
  sweeps both tables completely, with 32 deletes in flight, before it marks
  the log retired, since a retired log takes no more passes.

### Fixed

- **`duckdb_connection(memory_cache=False)` turns the memory cache off on a
  local connection too.** It was applied only to a remote one, and DuckDB's
  own default is on for every connection.
- **An expiry with nothing to expire no longer commits.** pyiceberg would
  write a new `metadata.json` and swap the catalog pointer on every pass.
- **Expiry now deletes the manifests a commit merges away** (#111). With
  manifest merging on, each seal wrote an `-m0` manifest and folded it into
  the `-m1` its snapshot lists, so no snapshot ever named the `-m0` and
  nothing deleted it. Metadata grew by one file per seal. Files already
  orphaned this way are reclaimed by the sweep above.

## 0.6.1 — 2026-10-01

### Added

- **`litelink.duckdb_connection(s3=None, *, remote=False)`**: a DuckDB
  connection provisioned to read a published table on another machine
  (#108). It loads `avro` and `iceberg` from the extensions litelink bundles;
  `remote=True` also loads `httpfs` and creates the S3 secret. A missing
  extension raises the now-public `litelink.ExtensionMissing`, and a machine
  with no S3 credentials raises an error naming how to supply them rather than
  DuckDB's "Secret Validation Failure". It replaces reaching into
  `litelink._read` for `duckdb_connection`, `load_extension` and `secret_sql`.
- **`litelink.install_s3_secret(connection, s3=None)`**: the S3 half on its
  own, for a connection litelink did not build (one database handing out
  cursors) and for rotated keys.

### Changed

- **A credential-chain S3 secret is created with `REFRESH auto`**, so a
  long-lived connection keeps working past an STS token's expiry. This applies
  to the log's own reader as well.

## 0.6.0 — 2026-10-01

### Changed — breaking

- **The tiers are renamed for their roles: buffer → staging → published**
  (#98). The local Iceberg table is the staging tier, and the archive is the
  log's published table. Every public name follows, with no aliases:

  | Before | After |
  | --- | --- |
  | `archive=` (`new`, `restore`, `replication_config_for`) | `published=` |
  | `log.archive` · `set_archive()` | `log.published` · `set_published()` |
  | `sync()` · `ingest(sync=)` | `publish()` · `ingest(publish=)` |
  | `archived_through()` · `archive_files()` | `published_through()` · `published_files()` |
  | `rewrite_archive()` | `rewrite_published()` |
  | `table_rows()` · `table_files()` · `table_extent()` | `staging_rows()` · `staging_files()` · `staging_extent()` |
  | `LogConfig(local_retention=, local_rows=)` | `LogConfig(staging_retention=, staging_rows=)` |
  | tiers `"local"` · `"archive"` | `"staging"` · `"published"` |
  | `Coverage.archive` · `Coverage.local` | `Coverage.published` · `Coverage.staging` |
  | `scan/sql/coverage(archive=False)` | `…(published=False)` |

  `hydrate()` and the `litelink.retired` property keep their names.

  **Stored names follow, and old logs still open.** A new log stores
  `published` and `published_through` in `meta`, tier rows `staging` and
  `published`, config keys `staging_retention` and `staging_rows`, and its
  catalog as `published.db` with catalogs named `staging` and `published`.
  Every old name is still read. A writer's `open` moves an old log's `meta`
  keys and tier rows to the new names; its catalog files and catalog names
  are kept (they are replicated, and are found by name), and its config keys
  move the next time the config is written. The entries below use the new
  names.

- **litelink reads on the primary only: `snapshot` and `RemoteReadHandle` are
  removed**, in both modes — archive-only and `include_wal=True` (#90). Every
  handle is built from a root on the machine that holds the log, and still
  reads the buffer, the staging table and, when asked, the published table. Another
  machine reads the published table with any Iceberg engine, as it already could
  without litelink installed: `iceberg_scan('<published prefix>/<name>',
  version_name_format = '%s%s.metadata.json')` in DuckDB. Rows newer than the
  last `publish` are readable on the primary alone. The WAL replica stays, for
  `restore`.
- **litelink decides which tiers a query reads; `include_archive` and
  `with_archive()` are removed** (#90). Every query reads the buffer, and
  reads the staging table and the published table only when their statistics could hold
  a matching row: the staging table's from the snapshot the read resolved, the
  published table's — what it holds below the staging table — from a row kept in
  `buffer.db`. Neither is on the network, so a query bounded inside the staging
  window never touches it, and an unbounded one reads the whole log without
  the caller naming a tier. This reverses 0.4.0's tiers-fixed-at-assembly
  rule: a query's latency now follows its predicates rather than its handle.
  Only a single `SELECT … FROM log` with AND-ed column-to-literal comparisons
  is narrowed; anything else reads every tier.
- **`column_statistics(tier="published")` is the published table below the
  staging table**, not the whole published table: the tiers now partition the
  log, and a new `tier="buffer"` completes them, so `"staging"` +
  `"published"` + `"buffer"` is `tier=None`. For the whole log, use
  `tier=None`. A log with nothing in staging (retired, or evicted dry) still
  gets the whole published table from `"published"`.
- **`litelink.log` is now private (`litelink._handle`).** Everything public is
  exported from `litelink` itself, and `litelink.manifest` stays public. The
  one name callers took from `litelink.log`, `OFFSET`, is now `litelink.OFFSET`:
  `from litelink import OFFSET`.
- **Every offset range litelink reports is half-open, `[start, end)`**, the
  convention its stored tier offsets and `litelink.manifest` already used:
  `coverage()`, `staging_extent()` (was `table_extent()`), and
  `recovery().skipped`. **`ingest()` changes silently**: it keeps its name and
  now returns `(start, end)` with `end` one past the last offset it assigned,
  so a caller treating the second value as the last offset is off by one.
  A single offset (`published_through()`) is still the last one held.
- **Logs are immutable: `add_column`, `rename_column` and `drop_column` are
  removed** (#93). A log keeps the schema it was created with; to change it,
  `retire()` the log and `new()` one at `start_offset=old.end_offset()` under
  a new name. A log a 0.5 release widened stays readable. One a 0.5 release
  left mid-`add_column` is refused, naming 0.5.1 as the release to finish it
  with.
- **`coverage()` reports each tier's offset range: `Coverage(published,
  staging, buffer)`**, each a half-open `[start, end)` or None — the
  convention of the stored tier offsets and `litelink.manifest` — partitioning the log like
  `column_statistics`' tiers. `published` is now what only the published table holds,
  below the staging table, rather than the whole published table; `buffered` is renamed
  `buffer`; `gap` and `wal_replication` are removed. It is read from the
  offsets kept in `buffer.db` for routing, so it no longer opens the published table,
  except for a log with no stored published row yet — and
  `coverage(published=False)` skips even that, for a caller that only needs the
  staging floor, `min(staging[0], buffer[0])`.
- **`scan(published=False)` and `sql(..., published=False)`** read the staging table
  and the buffer only, never the published table, whatever the query asks — what
  `include_archive=False` did, per read rather than per handle. Rows only the
  published table holds are left out, not refused.
- **Every log has a published table; with none given it is a local directory** (#98).
  `litelink.new(published=None)` publishes to `<root>/<name>/published`, and
  `published="file:///directory"` names a local published table anywhere. The pipeline
  is the same as on S3: `publish` copies settled files, eviction drops only what the
  published table holds, and `retire`, `rewrite_published` and tier selection work on
  local-only logs. Any Iceberg engine reads the local
  table through `version-hint.text`.
  - **`staging_retention` and `staging_rows` no longer delete.** On a local-only
    log they used to be a deletion policy over the only copy; now nothing
    leaves the staging table until `publish` has published it, so a local-only
    log that relied on retention to bound disk must call `publish()`, and its
    local published table then grows (truncation is a follow-up).
  - **`set_published(None)` points back at the local default** instead of
    detaching, so the refusal to detach under a retention floor is gone, as
    is the refusal of `staging_retention=0` with no published table.
  - **A move opens its new table before recording it** and raises with
    nothing changed if it cannot. Re-stating the current location is a no-op:
    no claim, no write, no network.
  - **`log.published` is always a string** (`s3://…` or `file://…`).
  - `wal_replication`, `replication_config()`, `restore` and `hydrate` need
    an `s3://` published table; a local one is on this disk already.
  - An existing local-only log records the default at its next writer
    `open`; its first `publish()` publishes everything it holds.
- **The 0.1 → 0.2 migration is removed** (`litelink.migrate`). A log still in
  the pre-0.2 layout is refused with the command to run under litelink 0.5.1,
  the last release that carries it.
- **Regenerate the litestream config** (`write_replication_config()`) and
  restart the sidecar: it now enables the control socket `retire()` flushes
  the replica through.

  Existing logs get the published table's row at the writer's next `open` (or the
  first `publish`, if the published table cannot be read then); until then every query
  reads the published table, which is correct and only slower. **Upgrade every
  process on a log together:** a maintainer still on 0.5 would evict without
  widening the published table's row, and a read on the new version could then skip
  rows eviction had just moved there.
- **`WriteHandle.retire()`** ends a log for good: every row to the published table,
  the staging table and buffer emptied, and the retirement recorded in
  the buffer's range (it gets an end) and on the published table
  (`litelink.retired`). Afterwards
  appends, a writer `open`, `ingest` and `restore` raise `RetiredError`,
  naming the offset the next log should start at; read-only opens and
  `hydrate` still work. Appends are refused by a SQLite trigger, so a writer
  opened before `retire()` is refused too. It is resumable after a crash, and
  with `wal_replication` it flushes the replica through the running sidecar.
- **A scan bounded below the buffer skips it.** `litelink_offset` is judged
  against each tier's `[start_offset, end_offset)`, the buffer's included, so
  a history scan no longer converts the buffered rows to Arrow.
- **`litelink.manifest`**: the statistics manifest and its pruning, public, so
  streamcast uses the same implementation for its sealed logs (`Entry`, one
  unit with its offsets and statistics; `build`, `extend`, `prune`, with the
  key column a parameter). A term on
  `litelink_offset` is judged against each unit's `[start_offset, end_offset)`,
  so a unit with no statistics — a live log, the buffer — still prunes by
  offset; an `end_offset` of None marks a range still growing.

## 0.5.1 — 2026-09-29

### Fixed

- **The seal-size estimate undercounted by up to 3×** for sparse, short-string
  and numeric nested schemas, sealing files well past `target_seal_size` and
  telling compaction they held less than they did (#84). It now models the
  Arrow table a seal builds — a slot for every value, null or not, string and
  list offsets, narrow widths, and nested values as Arrow holds them rather than
  their JSON — and stays between 1.00× and 1.11× of Arrow's `nbytes` across
  the issue's row shapes. The per-row work is about 5× cheaper, since only
  string, binary and float columns are visited.

## 0.5.0 — 2026-09-29

### Changed — breaking

- **A log holds only finite floats.** NaN and ±inf are refused on every write
  path — `append`, `extend`, `ingest` and `validate_row`, top-level and nested,
  float32 and float64 — naming the column and the path inside it (#87). A
  top-level NaN was already refused; ±inf was accepted, and so was NaN nested
  in a struct, list or map or loaded through `ingest`. `column_statistics()`
  now reports `nan_count = 0` for every float column, so float bounds are
  prunable. A NaN in a required column used to raise SQLite's bare `NOT NULL
  constraint failed`; it now says what it is.

### Added

- **`LogHandle.column_statistics(tier=None)`**: every column's min, max, null
  and value counts, with record and file counts, from what the Iceberg
  manifests already hold — no data file opened, nothing new written (#85). The
  default is the whole log, each row counted once across the local table, the
  archive and the buffer; `"local"` or `"archive"` asks for one tier. Missing
  information is None rather than a narrower bound; strings, bytes and nested
  columns carry no bounds, and a float's `nan_count` is 0, since no write path
  admits NaN.
- **`binary`, `fixed_size_binary(n)`, `struct`, `map` and `list` columns**, which
  is what an OpenTelemetry log record needs: trace and span ids, the body and
  attributes as `AnyValue` structs, array values (#79). Nested values are
  checked against the declared type at `append` — an unknown struct field is
  refused where Arrow would drop it — and read back exactly from the buffer,
  the local table, the archive and any engine reading it directly. `binary`
  is for small values such as ids — its bytes go through the buffer — and not
  a substitute for §15's blob fields, which are what large payloads need.
- **`litelink.validate_row(schema, row)`** checks a row without appending it,
  raising exactly what `append` would — same exception, same message — with no
  log required (#77).

### Changed

- The temporal Arrow types are refused as a decision rather than pending work:
  how to represent time is the application's choice, and the refusal suggests
  an `int64` epoch or a string (SPEC §13.8, #79).

## 0.4.1 — 2026-09-23

### Fixed

- **`restore(include_archive=True)` was accepted and ignored.** It built its
  handle with a bare `cls.open(...)`, so the argument went nowhere. It matters
  most exactly there: a restored log's local table is EMPTY by construction,
  which is the one case where a local-only read has nothing to serve — `sql`
  refuses rather than answering short, so the dropped argument surfaced as a
  failed read rather than a quiet one.

## 0.4.0 — 2026-09-22

### Changed — breaking

- **`include_archive` is a property of the handle, not an argument to each
  read.** `open(root, name)` reads local files and the buffer;
  `open(root, name, include_archive=True)` reads the archive too;
  `log.with_archive()` derives a read-only view of an open handle without a
  second SQLite connection or catalog load. `scan()` and `sql()` no longer
  take the parameter.

  It used to default to whether the archive was *load-bearing* — True exactly
  when the local table held nothing and the archive held something — so the
  same call read local files before an eviction pass and object storage after
  it, with nothing at the call site saying so. A read that changes tier
  changes its latency, its failure modes and its cost, and it should not do
  that on a retention schedule.

- **`RemoteReadHandle` takes no `include_archive` at all.** A snapshot is
  assembled from an archive and its local table is empty by construction, so
  `False` would name a handle that can read nothing. The request is now
  unrepresentable rather than refused — which is what `Follower` had before
  the two read-only shapes were unified.

- A handle that cannot reach the archive and finds its local table empty still
  **refuses** rather than serving the buffer alone. The message now names the
  assembly argument instead of a read argument.

**Migrating:** `log.scan(include_archive=True)` becomes
`log.with_archive().scan()`, or open the handle with `include_archive=True`
where every read wants the archive. `include_archive=False` was already the
effective default for a log with local files; drop it.

## 0.3.1 — 2026-09-18

### Changed

- **Assembling an archive-only snapshot costs one fewer round trip.** It fetched
  `version-hint.text` three times and parsed `metadata.json` twice for a single
  assembly, because `archive_shape` and `archive_extent` do the identical first
  two steps and the path called both. Now two fetches and one parse.
  `archive_shape` returns the extent it already had open and the archive-only
  path carries it through. On a local endpoint that is noise; against a bucket
  at 60–75 ms RTT it is a round trip plus a redundant `metadata.json` transfer,
  and on an archive with thousands of files that file is not small.

  The remaining fetch is `open_archive`'s own bucket-first check before
  `repair=True` — the guard that stops a reader taking the CREATE branch and
  publishing a lineage into the bucket the primary would then commit onto. It
  is on the write path too and is deliberately left alone.

### Documentation

- **`data/ingested/` appears in the layout.** Bulk ingest has written there
  since 0.2.2 and neither the README's tree nor SPEC §2 said so, so the only way
  to learn the directory existed was to list the bucket — which is how it was
  found. Both now show it beside `compacted/`, and SPEC gives each its own line
  with the pass that writes it, including that `compacted/` also holds
  `rewrite_archive`'s re-cuts.

- **The README says which read to reach for.** A one-shot query is cheaper
  through a raw `iceberg_scan` than through `snapshot`, which assembles a DuckDB
  connection, a scratch buffer and an adopted catalog before it can answer
  anything. Hold a snapshot open and the order reverses: measured on a
  200k-row archive, a bounded scan is 0.02 s against 0.40 s for a fresh DuckDB
  connection. Both facts are now stated rather than left to be discovered.

- The README's DuckDB example is Python rather than bare SQL, and drops
  `INSTALL`/`LOAD` — DuckDB autoloads `iceberg`, `avro` and `httpfs` when a
  query names them.

## 0.3.0 — 2026-09-03

### Changed

- **`litelink.follow` is renamed to `litelink.snapshot`** (breaking), and the
  old name is REMOVED rather than deprecated. The library is days old and this
  release is its introduction, so an alias would have been compatibility for
  nobody at the price of two names for one thing in the first API anyone reads.

  The name promised a subscription it never provided, and its own docstring had
  to open by saying so — "a snapshot, not a subscription". It also promised
  freshness specifically, which is what made the new flag impossible to add
  under it: `snapshot` promises a point-in-time view without promising which
  point, and both modes satisfy that.

### Added

- **`snapshot` reads the archive alone by default**, skipping the litestream
  restore — which is almost the entire cost of assembling a handle, and which
  is also the only mode that works on an ordinary log: `wal_replication` is
  opt-in and needs a sidecar, so most logs have no replica and the merged read
  fails outright on them. Measured on a log with an archive and no replication:
  the merged read raised in 0.10 s, the archive-only read served 3,870 rows.
  Pass `include_wal=True` for the merged view.
  Measured against S3 at 60–75 ms RTT: a 1.9 MB buffer took 7.2 s, of which
  transfer was ~0.2 s; the rest is one LIST plan plus ~20 serial GETs, and the
  chain grows with the log's *age* rather than its size. The same handle
  archive-only assembles in about a quarter of a second.

  It is a different view, not a faster route to the same one. **Staleness is the
  archive frontier**, not the replication lag — `sync` holds back a trailing run
  under `target_compact_size`, so a quiet stream's frontier lags indefinitely
  rather than by the sync interval. And it **refuses a log whose archive has
  published nothing**, naming `include_wal=True`: that is the ordinary state of
  a slow capture and exactly when the buffer holds everything, so an
  archive-only handle would serve zero rows. The refusal distinguishes a slow
  capture from a mistyped prefix or name by whether a WAL replica exists, so
  the first is told to retry and the second is told what its arguments resolved
  to.

  The schema it reports takes the **column set from the archive's Iceberg
  schema and the types from a data file's Parquet footer**. Iceberg's schema is
  versioned and current; a data file's is whatever was declared when it was
  written, and files of two shapes land in one commit whenever rows were
  sealed-but-unsynced as `add_column` ran. The footer is the only place the
  declared Arrow types survive, since Iceberg has one string type. One caveat:
  `coverage()` on an archive-only handle reports `wal_replication=False`
  whatever the writer's setting, because the archive does not record it.

## 0.2.3 — 2026-09-02

### Fixed

- **A log whose buffer holds all of it can be followed.** `litelink.follow`
  refused any archive with no published metadata pointer, which is exactly a
  slow capture: nothing reaches `target_seal_size`, nothing is pushed, and with
  `wal_replication` a seal RETAINS its rows — so the buffer holds the whole log
  and the WAL carries every row there is. It was the one case where a follower
  is the only way to read a log off-box, and the one case that did not work. On
  the deployment this came from, a stream whose buffer held offsets 1..7,763
  with an archive holding nothing.

  A follower now serves the buffer alone when it can prove the buffer IS the
  log, which takes two independent facts because rows go missing two ways.
  Rows that LEFT — `finish_seal(discard=True)`, `release_archived` — delete a
  prefix, so the buffer's first offset rises above the log's (`start_offset` in
  `meta`, absent meaning 1). Rows that NEVER ENTERED — `ingest` writes straight
  to Parquet — raise nothing and leave a hole inside the buffered range, so
  `ingest` records `ingested_through` at RESERVATION time, before the file
  exists, where no later crash or compaction can lose it.

  Three earlier predicates were tried and broken by review, each on the last
  one's fix: keyed on what was pushed to the prefix, then on the first offset
  alone, then on `extent` rows naming local files. The last failed because
  `extent` is a copy of what the Iceberg manifest owns and the code tolerates
  its absence — a crash between the register and the record writes no row, and
  an ordinary compaction can union a loaded range with held rows either side.
  The marker depends on none of that. `orphaned_local_ranges` survives only as
  a fallback for logs written before the key existed, where it can add refusals
  and never remove one.

  Adoption is skipped rather than attempted in the new path, which keeps the
  guarantee the old refusal really protected: `repair=True` against a prefix
  with no hint takes the CREATE branch, a reader publishing a lineage the
  primary would commit onto.

- **A mistyped archive prefix is refused where it is typed**, instead of
  surfacing as a YAML parse error from the litestream subprocess. Every
  consumer of the prefix parses it positionally, so a malformed one does not
  fail — it means something else. `s3:/bucket/prefix`, with one slash, kept its
  scheme, split at the first slash it found, and produced a bucket named `s3:`,
  which the generated config wrote as `bucket: s3:` — a plain scalar ending in
  a colon. What reached the caller was
  `litestream restore failed: Error: yaml: line 5: mapping values are not
  allowed in this context`, naming a temporary file they never see and a line
  number in it. `new`, `set_archive`, `restore` and `follow` now all raise
  `ValueError` naming the prefix, and the one-slash case suggests the corrected
  string. `open` is unaffected and still opens a log whose stored prefix is
  malformed — it takes no archive argument, and refusing to open the log would
  remove the `set_archive` call that repairs it.

  `python -m litelink <archive-uri>` reports it too, as a failed check rather
  than a traceback out of argv — it is the command an operator reaches for to
  find out what is wrong, and the prefix arrives there from a shell, where a
  missing slash survives every layer that would otherwise catch it. It
  previously answered `ArrowInvalid: Not a valid bucket name: ''`.

- **"There is no replica here" reaches the caller again.** Both `restore` and
  `follow` carried an explanatory
  `FileNotFoundError` for an archive holding no replica of the log — and
  neither could ever raise it. `restore_buffer` ran litestream without
  `-if-replica-exists`, so an absent replica exited non-zero and became
  `litestream restore failed: Error: no matching backup files available` one
  frame below, leaving both messages unreachable for the life of the callers.

  The message now states both readings, because nothing in the arguments
  separates them: the WAL was never replicated, or `name` and `archive` do not
  together name a log that exists. Reproduced against a real bucket by passing
  a log's own name as the last segment of the prefix. Genuine failures are
  unaffected — measured against litestream 0.5.16, a missing bucket still exits
  1 with `NoSuchBucket` and a bad key with `InvalidAccessKeyId`; only absence
  is quiet.

- **`just rustfs` creates its bucket again.** Both recipes still ran
  `uv run --extra s3`, and that extra was deliberately deleted when s3fs moved
  to the dev group — so the endpoint came up and the bucket did not, and the
  ~91 tests in the S3 tier skipped on a fresh checkout.

- **A bulk load now second-copies itself.** `ingest` writes Arrow straight to
  Parquet, so its rows never enter the buffer and WAL replication cannot carry
  them — the archive is their only other copy. But an ordinary `sync` held a
  load's short last file back: `stable_prefix` keeps a trailing run under the
  compaction budget, because a run with room in it may yet take files that have
  not been written. On a stream that then goes quiet the run never settles.
  Measured on a live deployment: **113,399 loaded rows on one disk**, with
  `coverage()` reporting no gap, across nine streams and ~698,000 rows.

  `ingest` now compacts and then pushes with `sync(push_unsettled=True)` when an
  archive is configured; `sync=False` opts out. The push is a PREFIX — the
  watermark it records has to stay contiguous for eviction to trust it (I4) — so
  it takes everything unarchived, undersized seals beneath the load included.
  That is why the compaction runs first: it collapses accumulated small seals so
  only what a run genuinely cannot fill reaches the archive. Measured on five
  small seals, six undersized objects pushed without it against one with it.

  A push that fails leaves the load durable and raises saying so, because
  retrying the LOAD would reserve a fresh range and duplicate it.

### Added

- **`WriteHandle.reclaim_buffer()` and `LogConfig.vacuum_free_ratio`**, for the
  dead space SQLite never returns. Pages freed by a delete go on a free list and
  the file never shrinks, so a buffer that seals and archives for months keeps
  every page it has ever needed. That is invisible locally — the free list is
  reused — and it is the READERS who pay, because litestream replicates the
  file: every `follow` and every `restore` downloads and applies it. Measured on
  a 1-day-old capture, 457 MB holding 20,658 live rows with 92% of its pages
  free, restoring in 12.5 s against 0.8 s for the same content vacuumed.

  **Off by default and manual, because the cost lands on the write path.**
  `VACUUM` takes an exclusive lock and rebuilds the file, so appends stall for as
  long as the live data takes to copy — 0.3 s at 35 MB. Only the deployment knows
  whether its arrival rate can absorb that. Call `reclaim_buffer()` when it can,
  or set `vacuum_free_ratio` to have `maintain` do it once the free list reaches
  that share of the file. A writer with no off-box readers can decline for ever
  and lose nothing but disk.

  The obvious objection — that rewriting the file must cost more in shipped WAL
  than it saves — was measured and is wrong: two sidecars on the same workload
  shipped 3.1 MB without and 0.3 MB with, because litestream ships LTX deltas of
  a smaller database.

  `litelink_offset` is untouched (I9): values keep their gaps, and the
  `AUTOINCREMENT` counter survives a rewrite of a buffer the archive has fully
  drained — which is the case that would otherwise restart at 1 and reissue
  offsets the archive already holds.

## 0.2.2 — 2026-09-01

**0.2.1 was yanked and 0.2.2 is what it should have been.** Its artifacts reached
PyPI from a tag that was cut before two fixes below had landed, and PyPI files
cannot be replaced. 0.2.1 refuses `ingest` while `wal_replication` is on — which
pushes an operator into turning replication off to load, the exact sequence that
makes a replica stale enough to hit the restore defect — and it does not carry
the fix for that defect. Everything else in it is identical to this release.


### Added

- **`WriteHandle.ingest`** — a bulk load path that takes a `pa.Table` or a
  `pa.RecordBatchReader` and writes Parquet without the rows ever entering
  SQLite. The buffer exists to make a row durable before it is in Parquet, and
  a bulk load's source is already durable, so every row through it pays a
  second time for a guarantee it has. Measured on 400k rows on local disk,
  where fsync is cheap and the gap is therefore understated: 182,801 rows/s
  through the buffer against 5,103,266 rows/s straight out.

  Files come out sorted and sized at `target_compact_size`, so maintenance
  never has to touch them. It refuses concurrency rather than surviving it —
  the whole log is claimed for the whole load and every acknowledged row must
  already be in a file. WAL shipping does not carry a loaded range, because
  these rows never enter the buffer — stated rather than enforced, since
  turning replication off to load would drop the buffer's copy of everything
  already captured.
  The archive is a loaded range's only second copy: compare `archived_through()`
  against the `hi` it returns.

  Bulk-loading history into a `start_offset` reserve *under live capture* is
  not this, is still deferred, and needs a range-aware coverage predicate
  `register` does not have.

- **`LogConfig.compression`** — the Parquet codec every data file is written
  with, across seals, compactions, archive rewrites and bulk ingest. A setting
  rather than a constant because the right answer is a property of the payload:
  §15.5 requires `none` for blob columns, where a codec spends CPU proving
  already-compressed bytes are incompressible.


### Fixed

- **A restore no longer reissues offsets the archive already holds.** The
  resume fence was measured `RESTORE_RESERVE` above the sequence the *replica*
  carried, which is the right floor only while the replica's sequence is the
  highest offset anyone issued — and the reconcile beside it exists precisely
  because the bucket routinely holds ranges the replicated rows have never
  heard of. Reproduced: a replica stalled at offset 301 against an archive
  holding through 2,864,714 resumed at 1,048,877, inside the archive's range.
  The reissued rows sealed into the rebuilt table, `sync` reported success
  while pushing nothing for ever, and `scan(include_archive=True)` returned
  1,048,881 rows of 3,000,600 acknowledged. The recovery report's own `skipped`
  range came back inverted, which is now asserted rather than merely computed.

  It needs the archive more than `RESTORE_RESERVE` ahead of the replica, which
  took a million rows through the buffer during a sidecar outage before bulk
  ingest and takes one reservation after it.

### Changed

- **Data files are written with zstd rather than Snappy** (default change). No
  write site specified a codec at all, so every file took pyarrow's Snappy
  default. Measured end to end through `ingest` on a 400k-row JSON payload
  column: 28.5 MB against 15.2 MB, 71 bytes/row against 38. On a real 177M-row
  archive that is 34.8 GB against roughly 15 GB.

  It is not a size-for-speed trade, which is why this is a default change and
  not a note in the docs: zstd measured a full-scan read at 0.65x Snappy's,
  because there is less to read and decompressing it is cheap, and the load
  itself ran no slower. The cost is write CPU, against a write path that is
  fsync-bound and an archive push that is network-bound.

  **Nothing is rewritten and no action is required.** Parquet records the codec
  per column chunk, so a table holding both reads correctly through `scan` and
  `sql`; existing files are untouched and stay readable. `rewrite_archive`
  re-cuts history into the new codec for anyone who wants the space back.

## 0.2.0 — 2026-08-31

### Changed

- **One directory per stream, in both tiers** (breaking). `catalog.db` and
  `archive.db` move from `<root>` into `<root>/<name>`, Iceberg metadata moves
  from `<root>/litelink/<name>/metadata` to `<root>/<name>/metadata`, the WAL
  replica moves from `<prefix>/_wal` to `<prefix>/<name>/_wal`, and
  `litestream.yml` from `<root>` to `<root>/<name>`. Data files do not move —
  they were already at `<root>/<name>/data`.

  The old shape had metadata describing data that lived outside the location
  the table claimed, held together only by absolute paths in its manifests, and
  shared catalogs that bought nothing: every query against them is keyed by
  `(catalog, namespace, table)` and nothing has ever read across streams. What
  the sharing cost was replication — one sidecar per *root*, with a
  multi-stream config that had to be written by hand — and `follow`'s `root`
  parameter, and a blast radius of every stream under the root. It was never
  contention: two streams sealing against one shared catalog measured 57.3 ms
  median against 66.1 ms for separate roots.

- **One sidecar per stream**, following from the above.
  `write_replication_config()` writes a config that is complete on its own for
  the stream its handle is open on — call it once per stream — where a
  multi-stream root previously needed a single config written by hand.

- An external engine reads the archive at `s3://bucket/prefix/<name>` rather
  than `s3://bucket/prefix/litelink/<name>`.

### Added

- **`python -m litelink.migrate`** — move a 0.1 log to the new layout. A dry
  run by default; `--apply` to act, `--archive` to move the archive's metadata
  too. It rewrites metadata pointers and re-encodes manifest lists rather than
  recreating the table, because retention derives a file's age from the
  snapshot that added it and a fresh commit would silently reset the retention
  clock on both tiers. Data is neither moved nor rewritten. It verifies row
  counts before deleting anything. A root holding several streams migrates one
  at a time: `catalog.db`, `archive.db`, `litestream.yml` and `<prefix>/_wal`
  are shared, so each is kept until the last stream has moved.
  `--drop-legacy-wal` is a separate pass, run once per stream, and refuses
  until the root has fully migrated and a fresh replica has landed — the old
  one holds the only off-box copy of unsealed rows.

- `open()` on a log still in the 0.1 layout now says so and names the migration
  command, rather than reporting an absent log — which would invite creating an
  empty one beside data that is still there.

## 0.1.0 — 2026-08-30

First release.

### Added

- **`litelink.follow`** — read a log running on another machine: the archive
  merged with a WAL-replicated copy of the writer's buffer, so a reader sees
  data down to the replication lag rather than to the seal cadence. A snapshot
  rather than a subscription; `coverage()` reports what it can and cannot serve
  rather than adjudicating.
- **`litelink.preflight` / `python -m litelink`** — check that a machine can
  actually run a log: the litestream binary, the DuckDB read path, and whether
  a configured archive is reachable. Non-zero exit when it is not. Run it as
  the user and from the process manager that will own the log — a systemd user
  unit does not inherit a login shell's `PATH`.
- **Platform wheels that carry what the library shells out to**: a
  checksum-verified litestream and the DuckDB `iceberg`, `avro` and `httpfs`
  extensions. A box with no egress, nothing on `PATH` and no extension cache
  reads, writes and restores. About 124 MB per wheel, and CI asserts the cold
  case rather than assuming it.

### Changed

- **The public classes are handles, not logs.** `Log` is now `WriteHandle`, and
  the read-only surface is a `LogHandle` hierarchy — `LocalReadHandle` for a
  reader beside a live writer, `RemoteReadHandle` for a followed log. Every
  subclass only *adds*; nothing inherits a method it has to refuse.
- **`Log.open(read_only=True)` is `litelink.open(root, name, read_only=True)`**,
  overloaded on the literal so the type is static: `.append` on a read-only
  handle is a type error rather than a runtime one.
- Constructors moved to module level — `litelink.new/open/restore/follow` — so
  the returned type is not implied by a receiver that does not match it.
- Provisioning failures name remedies an installed user can act on, instead of
  `just` recipes from a repository they may not have.

### Fixed

- A read of a fully evicted log served only its buffer — measured at 476 of
  1,500 rows, with no error.
- `coverage()` reported every offset sealed-but-not-yet-synced as an unservable
  gap, on essentially every archived log.
- `buffered_rows()` counted rows another process had already sealed, so
  `table_rows() + buffered_rows()` double-counted across the tier boundary.
- A handle that touched an archive once while it was empty answered "the
  archive holds nothing" for the rest of its life, and served the buffer alone.
- `examples/adsb/replicate.py` took both whole-log claims and could finish
  another process's in-flight seal.

### Removed

- The `s3` extra. It declared `pyiceberg[s3fs]` and was never load-bearing:
  nothing imports s3fs, pyiceberg resolves `PyArrowFileIO` first, and arrow
  speaks S3 natively.
- `follow`'s `root` argument, which had no use case and made two latent bugs
  reachable. The root is always a scratch directory; `scratch_dir` chooses
  where it lives.
