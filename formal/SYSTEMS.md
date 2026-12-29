# Strata's systems and their invariants

What each of Strata's stateful systems is, the properties it must keep, and
what checks each property. A property is only as good as its check, so every
one names a checker, or says plainly that it has none.

**Checked by** takes one of these forms:

- **model**: a TLA+ configuration under `tla/` that TLC checks exhaustively
  within its bounds (`formal/run_models.py`, in CI).
- **property**: a Hypothesis test under `formal/` that runs the real code
  against an oracle that does not share its logic (in CI).
- **test**: a regression test under `tests/`, usually the replay of a model's
  counterexample, inverted when the fix landed.
- **construction**: true by the structure of the code, with the reason given.
- **none**: unchecked. A **lead** is a suspicion from reading the code, with
  the interleaving or input that would break the property; it is not a
  confirmed bug until a replay against the real code shows it.

Findings 1–12 are in [`FINDINGS.md`](FINDINGS.md). The ledger's own systems
(artifact lifecycle, build leases, releases) are specified and modelled in
the `bearing-research/vestigo` repository, under `formal/`; section 7 says
which of their properties Strata relies on.

Reviewed against `main` on 2026-11-22. On 2026-12-28 the changes since were read against
sections 1, 2, 8 and 10, whose models mirror code, and sections 13 to 15 were added for
systems new since. The others stand as their own pull requests left them.

## 1. Stream admission (QoS)

**What it is.** Every `GET /v1/streams/{id}` is admitted before it streams:
first a per-client semaphore, then the tenant's limiter for the request's
tier (interactive or bulk). A limiter is a `ResizableLimiter`
(`adaptive_concurrency.py`): an `asyncio.Condition` over `(capacity,
in_use)`. Tenants' limiters live in `TenantRegistry` (`tenancy/registry.py`),
an LRU of at most 1000 tenants; per-client semaphores live in
`QoSAdmission` (`streaming/qos.py`), an LRU of 10,000 per tier.

**Actors.** Concurrent requests, each of which can time out in the queue or
be cancelled (client disconnect, shutdown); release on every exit path;
registry eviction under tenant pressure; graceful shutdown, which drains on
`active_scan_count()`.

| ID | Property | Checked by |
| --- | --- | --- |
| ADM-1 | Whenever a slot is free and a request is queued, some queued request has been woken. | model `Admission_Patched` (finding 8; `Admission_Py312` shows the bug) |
| ADM-2 | A tenant never holds more slots than its quota. | model `Admission_Patched` (finding 9) |
| ADM-3 | The shutdown drain counts every live stream. | model `Admission_Patched` (finding 10) |
| ADM-4 | Bulk requests never starve interactive ones. | construction: the tiers have separate limiters and never wait on each other |
| ADM-5 | A client never holds more than its `per_client_*` slots. | test `test_qos_admission.py::test_a_held_client_cap_outlives_other_callers` (finding 18: the LRU evicted a held semaphore, and the caller's next request got a fresh one at full count; now only idle callers are evicted) |
| ADM-6 | Each admission is released exactly once. | construction: `_release` sets `_released` before awaiting `limiter.release()`, so a cancel inside it would leak the slot, but none can land there: nothing holds the limiter's lock across an await, so the lock is always free and `release()` never suspends. Pinned by `test_adaptive_concurrency.py::TestResizableLimiter::test_release_never_suspends` |

## 2. Stream lifecycle

**What it is.** `POST /v1/materialize` on a miss registers a stream (its id is
the artifact id unless it is a refresh), registers the scan, starts the
prefetch and schedules a cleanup after the stream TTL. `GET
/v1/streams/{id}` cancels the cleanup, admits (section 1), serves (plan
passthrough, or a background build into the store followed by the blob), and
re-arms the cleanup on exit. Expiry discards the prefetch, pops the scan and
the stream, releases ownership and, if no build ran, fails the placeholder
artifact (`streaming/registry.py`, `api/routers/streams.py`).

**Actors.** Any number of GETs for one stream (a retried GET is allowed:
there is no consumed guard), the cleanup timer, a second materialize miss for
the same artifact id.

| ID | Property | Checked by |
| --- | --- | --- |
| STR-1 | A GET admitted to a stream serves its artifact: the stream is not expired, and its placeholder failed, while a GET waits for admission. | model `Streams_Patched` (finding 17: a retry's 429 re-armed the cleanup under a GET still queued; `Streams_Retry` shows it). Expiry under a GET already admitted is harmless: the build has started, and the passthrough holds its plan |
| STR-2 | Every registered stream is expired once nothing is in flight, and its unbuilt placeholder failed. | model `Streams_Patched` (`NeverStranded`: every exit re-arms the cleanup), and construction for a second miss: each registers a fresh uuid stream id (a plain miss mints its artifact id, a refresh a new stream id), so no cleanup replaces another stream's |
| STR-3 | Only one background build runs per stream. | construction: the build is created check-then-set with no await between |
| STR-4 | A passthrough GET (no artifact store) releases its admission and re-arms the cleanup on every exit, and an expiry under it is harmless. | construction: `ClosingStreamingResponse` runs `on_close` however the response ends, a client gone before the first chunk included; the passthrough reads only its plan's tasks through the fetcher, not the scan registry or the prefetch an expiry drops. Test `tests/test_semaphore_leak.py::test_a_pass_through_never_read_frees_the_admission_slot` |
| STR-5 | In a multi-node deployment a GET for a live stream that lands on another node is redirected to its owner. | test `tests/test_stream_ownership.py::TestRegistryHooks::test_a_live_stream_stays_claimed_past_its_first_ttl` (finding 33: a claim lapsed a TTL after the stream was created while the stream lived on, re-armed by its GETs; each node now renews its live streams' claims three times per TTL and sweeps expired rows; a stream that ends while its renewal writes is released again, `::test_a_stream_ended_during_its_renewal_is_left_unclaimed`). The lifespan's start of the loop is not tested, as for the server's other loops |

## 3. Row-group cache

**What it is.** A scan's Parquet row groups are cached as Arrow IPC on disk
(`cache/disk.py`, over a `recondo.Cache`), keyed by `CacheKey` (`types.py`). Since #1214 the key has
no snapshot id: it names what a snapshot can change about a row group's rows
instead, `hash(tenant | table_identity | table_uuid | file_path | file_size |
row_group_id | projection | schema_id | deletes | reading | added)`. `deletes`
is a digest of the row group's deleted positions and the paths of the equality
delete files that may apply; `reading` is the format version and name
mapping; `added` is the snapshot that added the data file, which a file
registered again at its path changes and an append keeps (`planner.py`). The
planner's footer cache (memory and SQLite), its column layouts and the
fetcher's footers are keyed on the same `(path, size, added)`.

**Actors.** Concurrent scans in one process, other processes sharing the
cache directory, eviction to the size limit, `clear()`.

| ID | Property | Checked by |
| --- | --- | --- |
| CK-1 | Equal keys mean equal cached content: every input that decides a cached row group's bytes is in its key. | property `test_cache_soundness_properties.py` (finding 16): one long-lived planner and fetcher, with restarts on the same cache, under appends, positional and equality deletes, files registered and replaced at a fixed path (omitting their partition column), schema evolution and drop-and-recreate, against a model of the live rows; tests `tests/test_row_group_cache_key.py`. Lead (a), a file registered again under another partition value, was finding 16 and is fixed. Lead (b) rests on an assumption about writers: the delete-row caches (`DeletedRows`, `EqualityDeleteSets`) and the equality part of `deletes` name a delete file by its path alone, which is safe while writers never reuse a delete file's path (they name them by uuid; `add_files` registers data files only). |
| CK-2 | The projection fingerprint is injective. | test `tests/test_smoke.py::TestCacheKey` (finding 4) |
| CK-3 | A reader never sees a partial or torn entry. | construction, in the `recondo` package, whose own suite kills writers at each step and runs on Windows: `put` writes a temp file and `os.replace`s it. On Linux and macOS it does not fsync, and the first open after a power loss or kernel crash drops what was put in the last minute before it. Windows has no boot id to notice one by, so there the file is fsynced before the rename. |
| CK-4 | A cache failure is a miss, never a failed scan. | test `tests/test_cache_optimized.py::TestAFailedCacheWriteIsAMiss` (finding 25: a `clear()` during a put; a write the disk refuses). |

## 4. Planning metadata

**What it is.** Two caches make planning cheap and survive an object-store
outage: the metadata FileIO (`iceberg/metadata_files.py`) keeps
`*.metadata.json` and `*.avro` files on disk on the claim that Iceberg writes
each once under a name with its own uuid (any other name is read through), and the planner caches manifest
plans by `(catalog, identity, snapshot_id, filter)`.

| ID | Property | Checked by |
| --- | --- | --- |
| MD-1 | A cached metadata file holds the bytes its location holds. | test `tests/test_iceberg_metadata_files.py` for the write and read path (finding 31: a Hadoop-style table recreated at its location wrote `v1.metadata.json` again, and the cache served the old table; only uuid-named files are cached now, so such a table no longer plans from the cache while the store is down). A short read was a lead too; it does not hold: pyarrow's and fsspec's S3 readers both raise on a body shorter than its `Content-Length` (replayed against a server that closed early), so nothing is cached. Rests on writers never reusing a uuid name; metadata copied from another table into a location is outside it. |
| MD-2 | A cached plan belongs to the table it is served for. | property `test_cache_soundness_properties.py` exercises time travel across recreates and restarts. The manifest-plan key has no table uuid, so the property rests on snapshot ids being random 63-bit numbers (as Iceberg writers make them): a recreated table would have to reuse one. |

## 5. Pruning

**What it is.** Filters skip data in two places: Iceberg manifest bounds skip
files, Parquet row-group statistics skip row groups
(`planner._should_prune_row_group`, `Filter.matches_stats`). Pruning must be
conservative: when safety cannot be proved, read the data.

| ID | Property | Checked by |
| --- | --- | --- |
| PR-1 | A pruned row group holds no row the filter keeps. | property `test_pruning_properties.py` (float64, int64, string, timestamp, decimal, with nulls; finding 3) |
| PR-2 | A pruned data file holds no row the filter keeps. | property `test_cache_soundness_properties.py`, for integer columns under schema evolution (filtered scans return every live row that matches); property `test_bounds_pruning_properties.py` for string bounds truncated to 16 characters (multi-byte, and an upper bound that cannot be incremented) and doubles with NaN and infinities, through pyiceberg's manifest evaluator (files written by pyiceberg, with no NaN counts, and as a JVM writer does, with `nan_value_counts`), row-group statistics, and equality delete files skipped by their bounds (`may_apply`; deletes keyed on the string only, since `may_apply` decodes no double bound). A filtered plan reuses a cached unfiltered resolution, so a filter prunes files only on a cold manifest cache; the property scans filtered first. A NaN filter value builds no file-level expression (FINDINGS 27). |

## 6. Access control

**What it is.** `AclEvaluator.authorize` (`auth/principal.py`) evaluates deny
rules, then allow rules, then the default, against a table's ACL name, which
comes from the form of the URI it was requested under.

| ID | Property | Checked by |
| --- | --- | --- |
| ACL-1 | An explicit deny is never overridden by an allow. | construction: denies are evaluated first and return |
| ACL-2 | A deny that matches one name of a table refuses every URI form that loads it. | property `test_encoding_properties.py`: a SQL catalog shared by every warehouse URI (finding 12) and every spelling of a name (finding 22), against an oracle of which URIs load one table; tests `tests/test_auth.py::TestADenyOnOneAddressCoversTheTable`, `TestADenyCoversEverySpellingOfTheName`. Not checked: a named catalog over the same data, which Strata cannot detect; the docs say to write deny rules with a `*:` prefix. |
| ACL-3 | Cache contents are shared across principals; admission and retrieval are gated. | construction: the cache key has no principal; the gates are on the routes |

## 7. The ledger, as Strata uses it

The `vestigo` package specifies and model-checks the artifact lifecycle
(`ArtifactLifecycle.tla`) and builds with their leases, attempts and releases
(`BuildLease.tla`). Strata relies on these of its properties:

- At most one ready row per provenance; a ready row's bytes never change; an
  id's current value stays resolvable through a rebuild and through a
  provenance held by another id (findings 1, 2, 5, 7).
- Only the attempt holding a build's lease can complete, fail or release it,
  and a lapsed lease is never renewed (findings 5, 6).
- A version whose bytes another version of its tenant already stores reads
  that one's blob, checked by hashing both, and keeps its own lineage and
  retention; the bytes go with the last version reading them. Test
  `tests/notebook/test_cli.py::TestExecutionFlow::test_a_forced_rerun_stores_equal_bytes_once`
  (#1831).

Strata-side properties of how it drives the ledger are section 10.

## 8. Notebook staleness

**What it is.** After every edit and run, the session's walk
(`NotebookSession._compute_staleness_locked`) decides each cell's status.
A cell is ready when every consumed variable's latest stored version has the
provenance its current key derives (`derive_subkey(K, var)`), where `K` is
cellgraph's `parts_digest` over its definition, environment (empty for a
language that does not run in it: SQL, prompt, widget), upstream
outputs and inputs (mounts, tables, fetches, datasets). A leaf, or a SQL,
prompt or per-variant cell, keeps a ready status it already had while its key
is unchanged. After a run, `preserve_ready_cell_id` marks the cell ready
unless a direct upstream is not ready (then stale, reason upstream) or the walk
finds the cell itself stale (then the walk's verdict). An edit of the cell
being executed or requested is refused on every path (`cell_busy`), and every
edit's recompute leaves the running cell's status alone.

**Actors.** One execution per notebook (`NotebookExecutionState`, shared by
the WebSocket, REST and MCP), but one execution runs several cells: a target
runs its stale upstreams inline, and Run All batches cells. In a batch the next
cell's code starts while the outputs of the one before it are made final, so two
cells run at once (`NotebookExecutionState.in_flight`). Edits arrive from
the WebSocket, REST (`PUT /cells/{id}`) and MCP (`ops.edit_cell`, which
reloads the session, as adding, moving and configuring cells does). An edit's walk
runs in a thread, and so do those after a mount is hashed, a secret is fetched and
the periodic look at declared inputs: runs start and end under it.

| ID | Property | Checked by |
| --- | --- | --- |
| NB-1 | A cell shown ready holds the result its current key names. | model `Staleness_Patched` (findings 11 and 14; `Staleness_BatchEdit` shows 14); test `tests/notebook/test_batch_running_status.py::test_a_batched_cell_edited_while_it_waits_is_not_shown_ready` |
| NB-2 | Every executing cell is shown running, and no edit changes the source its run has. | model `Staleness_Patched` (findings 11, 15, 37 and 38; `Staleness_ApiEdit` shows 15, `Staleness_EditWalk` 37, `Staleness_ReloadOverlap` 38); tests `tests/notebook/test_batch_running_status.py::test_a_cell_that_starts_during_a_walk_stays_running`, `::test_a_reload_leaves_every_batched_cell_running`, `tests/notebook/test_e2e_staleness.py::TestAnEditDuringARun` (WebSocket), `::TestARestEditDuringARun` (REST), `tests/notebook/test_mcp_server.py::test_an_agent_edit_of_the_running_cell_is_refused` (MCP) |
| NB-3 | Sequential edits and runs keep statuses and values consistent. | property `test_staleness_properties.py` (diamond of plain Python cells, through the real WebSocket) |

**What `Staleness.tla` leaves out.** It models the three edit paths, the walk
off the loop, single runs that start on a ready upstream, and Run All with its
frozen sources and overlapping cells, over a chain of three cells. The thread
writes all its verdicts in one step there; in the code it asks which cells run,
then writes, one cell at a time, so a run that starts between the two (a few
instructions) is still shown its old status until it ends. The frames are not
modelled: `_broadcast_staleness_updates` drops a verdict its cell no longer has
(test `test_a_verdict_is_not_sent_once_its_cell_runs`). It also leaves out: upstreams run inline (and "run this
only" on stale ones); readiness by content key, under which an edit back to
an old source is ready again once that result is latest (the model's source
versions only grow); uncached leaves, which the walk calls idle after a run
and the code keeps ready; and the ERROR and blocked-by-failure statuses.

## 9. Run All batching

**What it is.** `notebook_run_all` groups cells into batches that share one
harness process and one Python namespace (`CellExecutor.execute_batch`,
`cell_paths/batch.py`); the store is where their outputs spill for later
single-cell runs. This is the one deliberate exception to "the artifact store
is the sole source of truth".

| ID | Property | Checked by |
| --- | --- | --- |
| BAT-1 | Run All leaves the same stored values and statuses as running each cell in order. | property `test_run_all_properties.py` (findings 19 and 20: the cascade a single-cell run takes marked every step after a failure stale, and a cell blocked behind a failure was called idle by the next run's staleness walk; finding 21: a batched cell read an input the cell before it changed in place, which a single run never sees, and its result was cached under the unchanged input's key; findings 28, 29 and 30: a batched cell changed an upstream value it never names, through a function's globals or a container, a stored function loaded in a batch lacked the upstream values it reads, and kept a call's change to them in its own module). Covers in-place mutation of an upstream list, failing cells and a consumer above its producer (a reference to a variable defined below is unresolved in both paths). Also functions (one appending to an upstream list through its globals) and their calls, an imported module and its use, `@nocache` cells, `@loop` cells seeded by their upstream, and cells under `@timeout`, which Run All runs on their own between batches as it does a worker's. Not covered: a real remote worker (`@timeout` takes the same single-run path, locally). |
| BAT-2 | A `@nocache` cell runs at most once per run. | tests `tests/notebook/test_fresh_values.py` (single-cell drivers; `test_run_all_executes_a_batched_fresh_producer_once` for a batch then a single-cell consumer, finding 24). Property `test_run_all_properties.py`: a counted `@nocache` cell (one template of the generator's) runs once per Run All, whatever batch or single run reads it (finding 24 pinned as an example; a pass cell by cell runs it again for each consumer's cascade, by design, so only Run All is counted). |

## 10. Local cell runs and the ledger

**What it is.** Every Python run, local or on an HTTP worker, is a ledger build
found again by its computation key, with an attempt whose lease the server renews
every 20 s (`notebook/local_runs.py`). A worker's run is held by the server that
dispatches it; a signed worker sends its cell's events there, in order, and none is
applied once the dispatch ended (`notebook/remote_channel.py`).
`strata.checkpoint` is an accepted checkpoint release, the stored outputs are the final release, `strata.head` advances a
reference (`notebook/run_channel.py`). `LocalRuns.open` resumes an
interrupted build from its newest accepted checkpoint, or fails it and starts
fresh for a rerun. A run's token (`auth/run_tokens.py`) stands in for the
proxy token on the ambient client's routes until the run ends.

**Actors.** The run's harness (cold, over a pipe; warm, over the worker's
stdout; on a signed worker, over its signed URL), the renewal task, cancel, another process or session opening the
same key, server restart, and the wall clock: the lease is wall-clock time,
read on the ledger's clock (the database's on Postgres, so hosts' skew does
not count; `TestTheLedgersClock`, also on Postgres), so it lapses whenever
the process cannot renew for a minute (a laptop asleep, an event loop
blocked while outputs are stored). Every ledger call is
its own transaction; `LocalRuns.open` is several, with thread hops between.

**Holding the lease** (`LocalRuns._hold`, before every release and on every
renewal): renew it, or, when it lapsed and no other process took the build,
go on in a new attempt of the same build. A lapsed lease stays lapsed, and
`open_attempt` refuses while another attempt's lease is live, so a process
that took the build keeps it. The lease owner names the attempt (finding 32),
so a renewal or a close by an attempt no longer current is refused. Holds are
still serialized per run: between one thread opening an attempt and assigning
it, the other's renewal names the old attempt and fails.

| ID | Property | Checked by |
| --- | --- | --- |
| LR-1 | A run interrupted after a checkpoint resumes from its newest accepted checkpoint; a rerun starts fresh. | test `tests/notebook/test_local_runs.py` (and on Postgres); `TestARunOnAWorker` for a run whose worker is lost, `tests/notebook/test_remote_checkpoints.py` for one whose cell published the checkpoint from the worker |
| LR-2 | A live run of a key refuses a second. | test `tests/notebook/test_local_runs.py`, sequentially; `TestAnotherProcessBetweenTheReadAndTheWrite` for a second process that resumes or fails the lapsed build between `open`'s read and its write (finding 26); `TestTwoProcessesThatBothFindNoOpenBuild` for two that both read nothing open (finding 35), both on SQLite and Postgres. Model `LocalOpen_Patched` (`OneOpenBuild`: the `open` loop of two processes, with lapses, resumes and reruns; `LocalOpen_Split` shows finding 35). The open is vestigo's `BuildStore.open_build`, one transaction under the computation's lock. A live lease whose owner is a process of this boot (the owner carries the machine's boot id and, on Linux, its pid namespace; hostnames repeat) that no longer exists is ended at once (`_lapse_if_owner_died`, `BuildStore.lapse_lease`: an early lapse, which the models already allow); test `TestARunWhoseProcessDied` (#1724). Without a boot id (Windows) nothing is taken over. |
| LR-3 | Only the attempt that holds the lease releases, renews or ends its build. | the ledger's fence for releases (section 7); model `LocalRun_Patched` (`RunAttemptIsOwn`, `OneLiveHolder`, `CloseLeavesOthers`, with the rival sharing the run's `hostname:pid`); test `tests/notebook/test_local_runs.py::TestTwoProcessesWithOneHostAndPid`. Finding 32: the lease owner was the process, and the close (`renew_lease(…, 0)`) of a lapsed run dropped the lease of the process that had resumed its build when the two shared a hostname and pid; `LocalRun_SharedOwner` shows it. Within one process the WebSocket, REST and MCP drivers take one reservation per notebook (`_reserve_execution_request`), and a live lease refuses a second run of a computation. The close takes the run's hold lock, so it names the attempt a hold in flight opens (`test_a_close_during_a_hold_names_the_attempt_the_hold_opened`). |
| LR-6 | A lease that lapses while no other process wants the build never costs the run. | model `LocalRun_Patched` (`NoNeedlessFence`; `LocalRun_Lapse` shows finding 13, `LocalRun_Race` the fix without its lock); test `tests/notebook/test_local_runs.py::TestALapsedLeaseWithNoRival`, also on Postgres. Assumes a hold and its release take far less than the 60 s lease. |
| LR-4 | A resumed attempt can always release its next checkpoint. | test `tests/notebook/test_local_runs.py::TestAResumeAfterAnUnfinishedCheckpoint` (finding 23). |
| LR-5 | A cell executes at most once per request. | construction: a fenced, timed-out or failed warm run is never run again cold; only a worker that never got the manifest is a miss. Test `tests/notebook/test_subprocess_line_limits.py::test_an_event_that_fails_is_the_run_s_error_not_a_pool_miss` (#1613). |
| TOK-1 | A run's token is refused once its run ends, and never carries `admin:` scopes. | test `tests/test_run_tokens.py`, `tests/notebook/test_run_token_cells.py` |

## 11. `@each` cells

**What it is.** An `@each` cell runs one instance per file or row, each keyed
on its own content and stored at `@variant=each-<sha16>`. When every instance
succeeds, one manifest per output names each instance's version and requires
it (`notebook/each.py`, `cell_paths/fanout.py`).

| ID | Property | Checked by |
| --- | --- | --- |
| EACH-1 | A manifest exists only when every instance succeeded; on a partial failure the cell's previous outputs stand. | test `tests/notebook/test_each.py` |
| EACH-2 | An instance a kept manifest names is never collected, nor one a run has stored and its manifest will name. | test `tests/notebook/test_each.py`, `test_each_postgres.py`; `TestASweepInAnotherProcess` for a sweep in a second process while a run's instances are past the idle floor (finding 36). The guard is a lock file per assembling run under the store's `assembling/` (`output_dirs.assembling`); a sweep that finds one held skips the instance and folder-file passes, and one a crash left goes (`test_a_lock_a_crash_left_holds_nothing_off_and_goes`; `test_output_dir.py::TestTheFileSweep::test_a_sweep_in_another_process_waits_for_the_runs_manifest` for folder files). The lock covers the processes of one machine, which is where a notebook's ledger lives (SQLite in its `.strata/`). A run that starts between a sweep's check and its delete and reuses an old unnamed version is left to the idle floor: a cache hit marks the version used. |

## 12. Core provenance encodings

| ID | Property | Checked by |
| --- | --- | --- |
| PROV-1 | `derive_subkey` labels cannot collide. | construction: variable names cannot contain `:` or `=` and `_` names are never stored; other labels carry their own prefixes |
| PROV-2 | `CacheKey.to_hex`'s `\|` separator cannot be forged. | construction: a collision needs a file path starting with digits and `\|` |
| PROV-3 | Equal transform specs serialize to the same bytes, and different ones differ; so do `scan@v1` scans. | property `test_encoding_properties.py`: the canonical JSON reads back as the spec, with each value's type, whatever order `params` was built in; and two scans share an identity hash only when they are one scan (the oracle compares fields with their types and filters as a multiset). Finding 34: the `scan@v1` identity hash joined labelled fields with no separator, so one field's text could run into the next's, and the filter fingerprint encoded a value only as its wire spelling, so a string spelling a date was that date; both pinned as examples. The identity is now canonical JSON over named fields; the filter fingerprint carries each value's type, and it, the projection and the reading fingerprints are full SHA-256 digests (were 64-bit prefixes). |
| PROV-4 | Signed URLs sign a canonical encoding. | construction: `json.dumps(…, sort_keys=True)` |

## 13. What a lost remote run left

**What it is.** A run with `# @output_dir` folders on an HTTP worker is recorded in
`.strata/remote_runs.json` from its dispatch until its result arrives
(`notebook/left_runs.py`). When the result never comes, the worker keeps the run's
directory, and a collection (in a thread after the failure, or when the SSH worker is
added again) stores its files as a failed version, asks the worker to remove them and
drops the record. A run's directory is live while its lock is held (`run_dirs.py`).

| ID | Property | Checked by |
| --- | --- | --- |
| LEFT-1 | A run still going, here or on its worker, is never collected or dropped. | test `tests/notebook/test_left_runs.py::TestTracking::test_a_dispatch_is_underway_before_it_is_recorded`, `::TestCollecting::test_a_run_still_going_stays_recorded`, `::TestWhatTheWorkerKeeps::test_a_live_run_is_running_and_none_of_its_files_is_served` |
| LEFT-2 | A lost run is kept once. | test `tests/notebook/test_left_runs.py::TestCollectingSafely::test_a_collection_waits_for_one_underway`, `::test_a_lost_signed_run_is_kept_once`. Lead: a process that dies after a run is kept and before its record is dropped keeps it a second time, as another failed version of the same files. |

## 14. Cell order keys

**What it is.** Each cell's entry holds a fractional `order` key, and cells sort by it
(`notebook/order_keys.py`), so placing or moving a cell writes that cell's file alone.
A placed key ends in random digits, so two branches that add a cell at one place
merge with distinct keys.

| ID | Property | Checked by |
| --- | --- | --- |
| ORD-1 | Whatever keys the entries hold, new keys leave the cells in the order asked for, and as many keys as can stay do. | property `test_order_key_properties.py`: keys at both ends of the range and beside each other, missing and broken ones, against string order and a brute-force search |
| ORD-2 | Two branches that each place a cell keep each where it was put after a merge. | property `test_order_key_properties.py`. Distinct keys rest on the random digits (about 36 bits). A move on each branch is not checked. |

## 15. A worker's input cache

**What it is.** A signed worker keeps the inputs its runs were sent, by sha256, in a
`recondo.Cache` shared by its processes, each sealed with a key derived from that sha256
(`notebook/worker_inputs.py`). A cell runs as the worker's own user, so it can write any
entry.

| ID | Property | Checked by |
| --- | --- | --- |
| WIN-1 | A cell reads the bytes its manifest names, whatever was done to the cache. | construction: `fetch` hashes what it opened against the manifest's sha256 and downloads on a mismatch; test `tests/notebook/test_worker_inputs.py::test_an_entry_that_was_changed_is_downloaded_again` |
| WIN-2 | A cell cannot read an input it was not sent. | test `tests/notebook/test_worker_inputs.py::test_a_cell_cannot_read_an_input_it_was_not_sent`. Rests on the sha256 staying off the disk. |
