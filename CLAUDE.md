# CLAUDE.md

Guidance for Claude Code working in this repo.

## Working Guidelines

Behavioral guidelines to reduce common LLM coding mistakes (adapted from
[andrej-karpathy-skills](https://github.com/multica-ai/andrej-karpathy-skills/blob/main/CLAUDE.md)).
These bias toward caution over speed; for trivial tasks, use judgment.

1. **Think before coding.** Don't assume, don't hide confusion, surface
   tradeoffs. State assumptions explicitly and ask when uncertain; if
   multiple interpretations exist, present them rather than picking
   silently; if a simpler approach exists, say so and push back when
   warranted.
2. **Simplicity first.** Minimum code that solves the problem, nothing
   speculative: no unrequested features, abstractions for single-use
   code, configurability, or error handling for impossible scenarios. If
   200 lines could be 50, rewrite it.
3. **Surgical changes.** Touch only what you must; match existing style
   even if you'd do it differently; don't refactor what isn't broken.
   Remove only the imports/variables your own changes orphaned; mention
   pre-existing dead code, don't delete it. Every changed line should
   trace directly to the request.
4. **Goal-driven execution.** Turn tasks into verifiable goals ("fix the
   bug" → "write a test that reproduces it, then make it pass"); state a
   brief plan with a verify step per item; loop until verified.

## What is Strata?

Strata is a **materialization and persistence layer** for long-running, iterative,
expensive computations. It exposes a single primitive:

```
materialize(inputs, transform, environment) → artifact
```

Results are immutable + versioned, identical computations are deduplicated via a
provenance hash, and lineage is explicit. Strata sits **below orchestration** and
**outside execution**: it is not a workflow engine, scheduler, or query engine.

```
Orchestration → decides what to run
Executors     → decide how to compute
Strata        → decides whether it already exists, and persists it
```

Strata also provides snapshot-aware Iceberg scanning. Parquet row groups are
cached as Arrow IPC keyed by immutable data files plus what the snapshot deletes
from them (no cache invalidation; an append misses only its new files).
Streaming is bounded-memory; two-tier QoS prevents bulk queries from starving
dashboards. Storage backends:
local, S3, GCS, Azure.

## Build & Development

```bash
uv sync --all-extras                      # install (matches CI)
uv run pytest                             # all Strata tests (tests/)
uv run pytest tests/test_smoke.py -v      # one file
uv run pre-commit run --all-files         # format + lint
uv run ty check                           # type check (Astral); scoped to shipped code (src + strata-client)
uv run python -m strata                   # start server
```

Full inventory of installed binaries (`strata-notebook`, `strata`,
`strata-worker`, `python -m strata`, package vs CLI name) lives at
`docs/getting-started/installation.md#commands-reference`, the
canonical list other pages should link to instead of re-introducing
each command from scratch.

`--all-extras` is what CI runs (`.github/workflows/ci.yml`). Plain
`uv sync` works for users who only want to run the server, but the
test suite's harness fixtures point the per-notebook venv at the
dev interpreter, so the dev env needs the `[notebook]` extra
(orjson, pyarrow, cloudpickle, …) for cell-execution tests to pass.

## Architecture

### Request flow (unified materialize)

1. Client `POST /v1/materialize` with inputs (table URIs) + transform (e.g. `scan@v1`).
2. Server checks artifact cache by provenance hash → return on hit.
3. `planner.py` resolves Iceberg snapshot → `ReadPlan` with row-group `Task`s.
4. `cache/disk.py` checks disk cache, reads Parquet on miss, writes Arrow IPC.
5. Server streams Arrow IPC via `GET /v1/streams/{stream_id}` while persisting.
6. Artifact finalized for future cache hits.

### Cache key & pruning

Cache key: `hash(tenant | table_identity | table_uuid | file_path | file_size | row_group_id | projection_fingerprint | schema_id | deletes | reading | added_snapshot_id)`.
No snapshot: `deletes` fingerprints the row group's deleted positions and the
equality delete files that may meet it (empty for most), and `reading` the
format version and name mapping, which change without a snapshot. `table_uuid`
keeps a recreated table, or another warehouse's table of the same name, apart;
`added_snapshot_id` (the snapshot that added the file) a path registered again,
and it keys the footer and layout caches too.
`TableIdentity` is canonical (`catalog.namespace.table`) to avoid URI-variation duplicates.

Filters apply at two levels: Iceberg manifest stats (skip files) → Parquet
row-group min/max (skip row groups). Pruning is conservative: when safety
cannot be proved, read more data rather than risk dropping rows.

### Deployment modes

`deployment_mode` (env `STRATA_DEPLOYMENT_MODE`, default `personal`). Coherence
enforced at startup by `validate_mode_coherence` in `config.py`.

| Flag                    | personal              | service                        |
| ----------------------- | --------------------- | ------------------------------ |
| `writes_enabled`        | always `True`         | always `False`                 |
| Transform build runner  | always on (embedded `duckdb_sql@v1`) | requires `[tool.strata.transforms] enabled` |
| `auth_mode`             | must be `none`        | typically `trusted_proxy`      |
| `multi_tenant_enabled`  | must be `False`       | `True` or `False`              |
| `artifact_dir` default  | `~/.strata/artifacts` | none (must be explicit)        |
| Non-loopback bind       | only with `allow_remote_clients_in_personal=True` | unrestricted |

Personal mode has exactly one user. A team either runs a personal server per
member (sharing results through a service-mode store) or one service-mode server.

### Multi-tenancy & auth

Multi-tenant: `X-Tenant-ID` header (validated 1–64 alphanumeric+`_-`); tenant
hashed into cache keys + dirs; per-tenant QoS limiters and metrics; tenant
registry is LRU-bounded. See `tenancy/tenant.py`, `tenancy/registry.py`.

Auth: trusted-proxy model. Strata does not authenticate, only the proxy can
reach it (network-layer enforced). Proxy injects `X-Strata-Principal`,
`X-Tenant-ID` (the configurable `tenant_header`), `X-Strata-Scopes`,
`X-Strata-Proxy-Token`. A local cell run's token (`auth/run_tokens.py`, sent on the
harness's stdin) stands in for the proxy token (or the `api_key` bearer) on the
ambient client's routes,
as the run's principal minus `admin:` scopes, until the run ends. ACL evaluation
is **deny-first** (deny rules → allow rules → default). Enforcement points:
`POST /v1/materialize` (table/artifact), `GET /v1/streams/{id}` (stream
ownership), the cache admin routes (`admin:cache` scope: `/v1/cache/clear`,
`stats`, `entries`, `histogram`, `/v1/debug/cache/inspect`,
`/v1/metadata/cleanup`). Table ACL lives in
`auth/principal.py` (`AclEvaluator`); tenant scoping of a concrete record is the
`CurrentTenant` dependency plus `_ensure_artifact_access` in `server.py`.
**Cache stays shared across principals**: ACL gates request admission and
result retrieval, not cache contents.

### Artifact store & transforms

Artifacts deduplicate by provenance hash, chain into DAG pipelines, and carry
human-readable name pointers. SQLite metadata + pluggable blob backends
(`LocalBlobStore`, `S3BlobStore`, `GCSBlobStore`, `AzureBlobStore`). Configure
via `STRATA_ARTIFACT_BLOB_BACKEND` plus backend-specific env vars (see
`vestigo.blob_store` in the installed ledger, `config.py`).

Two executor protocols:
- **v1 push**: Strata POSTs multipart (`metadata` + `inputN`) to executor;
  executor returns Arrow IPC.
- **v2 pull**: Strata sends a `BuildManifest` of signed URLs; executor fetches
  inputs, uploads result, POSTs to `finalize_url`. Avoids bandwidth bottleneck
  at Strata. Not gated by a flag: the routes are live wherever signed URLs can
  be issued (`build_transport_available` in `api/dependencies.py`). See
  `transforms/signed_urls.py`.

### Where to look

HTTP layer: `server.py` (app + lifespan/middleware and the shared artifact
gates); per-domain routers in `api/routers/` (`materialize`, `streams`,
`cache`, `debug`, `registry`, `metrics_health`, `admin`, `artifacts`,
`names`, `builds`, `logs`, `metadata`, `publications`); typed
mode/auth/tenant gates in `api/dependencies.py`;
pure request-shaping logic in `services/` (`artifact`, `registry`, `build`,
`materialize`); the scan streaming runtime in `streaming/` (stream `registry`,
`scan_builds` prefetch, `ownership`, `qos` admission).
Data plane: `types.py`, `planner.py`, `fetcher.py`, `fast_io.py`, `iceberg/` (`catalog`,
`schema` evolution, position `deletes`, `equality` deletes, `lake_files`,
`metadata_files`: the FileIO that keeps immutable Iceberg metadata on disk, so a
planned snapshot plans again while the object store is down).
Caches: `cache/` (`disk` row groups, on the `recondo` package from PyPI, its own repository
`bearing-research/recondo`, which owns the files, eviction and crash safety, `metadata` + `metadata_store` planning
metadata, `warmer`, `metrics` evictions, `stats` hit rates).
Ledger (the `vestigo` package from PyPI, its own repository
`bearing-research/vestigo`, pinned exactly in `pyproject.toml`; ADR 002): `store`,
`build_store`, `sql_backend`, `blob_store`, `provenance` (transform spec, hash,
`derive_subkey`, labelled output keys), `graph` (content-addressed structural
nodes, `CGN1`/`CGD1` encoders, bounded traversal; `definition_id` on a version),
`releases` (a build's checkpoint and final releases, fenced on its attempt's
lease; references, authorities) with `operations` (the typed operations a
release runs in its transaction), `uris`, `file_modes`, `tables`; it imports
nothing of Strata (blob settings, content validators, retention roots and
required edges, node specs are passed in). Its artifact and name URIs carry a
per-process scheme; `strata/__init__.py` sets `strata` before any submodule
parses one (`vestigo.uris.set_uri_scheme`). Gate 2 (ADR 002 §8) lives in
the ledger's own suite (`tests/test_releases.py` there), run on SQLite and Postgres.
Strata's side: `artifact/` (`transfer`, `table_export`, `cli`, `retention` for
what a version requires, `graph` for a cell's node and the reconstruction of
old rows, `upgrades` for the per-store steps run wherever a store is opened),
`fast_io.register_arrow_validator`, `transforms/`, `migrate.py`,
`notebook/worker_store.py` (the worker registry's own tables),
`notebook/worker_inputs.py` (a signed worker's inputs kept by sha256, on `recondo`),
`notebook/worker_packages.py` (private-index packages fetched by a worker, so uv holds no login),
`notebook/local_runs.py` (a cell run's build, attempt and lease, held by the
process that runs or dispatches it; its
checkpoint and head events become releases) with `notebook/run_channel.py`
(the cell side of `strata.checkpoint` / `restore` / `head`, over a pipe fd for
the cold harness or the warm worker's protocol stdout) and
`notebook/remote_channel.py` (that channel between a signed worker and the server that
dispatched it). The ledger's
tests live in its repository (no `strata` imports there); `tests/`
keeps the ones that reach into Strata, Gate 1 (ADR 002 §8) among
them in `tests/notebook/test_local_runs.py` (SQLite) and
`test_local_runs_postgres.py` (the same class on Postgres, integration.yml).
A cell's structural node gets a `strata/table` leaf per table read: the
executor records a run's `@table` and DuckDB catalog reads on the manager
(`record_table_refs`) when it computes provenance, and the SQL cell path
records its lake reads; every output the run stages reads them. Table refs
stay out of `input_versions`.
Auth / tenancy: `auth/` (`principal` context, header parsing and ACL, `api_keys`,
`api_key_cli`, `run_tokens` for a cell run's own token), `tenancy/` (`tenant`
config and context, `registry`).
Observability: `observability/` (`tracing`, `logging`, `log_buffer`, `health`, `metrics`,
`pool_metrics`, `gc_tracker`, `memory_profiler`, `slow_ops`); `rate_limiter.py`.

## Configuration

`StrataConfig` loads from `pyproject.toml` `[tool.strata]` or `STRATA_*` env
vars. See `config.py` for the full surface: host/port, cache dir+size,
S3/GCS/Azure credentials, QoS slots/limits, tracing, logging, timeouts, rate
limiting, multi-tenancy, auth.

## Important invariants

1. **Immutability ⇒ correctness**: Iceberg snapshots and Parquet row groups are
   immutable, so cached results are valid forever for a given key.
2. **Conservative pruning**: when pruning safety is unprovable, read more
   rather than risk dropping rows (see `_should_prune_row_group`).
3. **Bounded streaming**: response memory is O(row group), not O(query result).
4. **Pre-flight 413**: oversized scans rejected before streaming, computed
   from Parquet metadata.
5. **Two-tier QoS**: interactive vs bulk semaphores prevent starvation; in
   multi-tenant mode each tenant gets its own limiter pools.
6. **S3 path normalization**: paths normalized for consistent cache keys
   (`_normalize_s3_path` in `planner.py`).
7. **ACL is deny-first**: explicit denies cannot be bypassed by allows.
8. **Cache is shared across principals**: ACL gates request access, not cache
   contents, which preserves the main perf win.

## Testing

Iceberg test warehouses are built via the `temp_warehouse` fixture, which
wires up a `SqlCatalog` + sample table. The canonical fixture table is
`test_db.events` (`id`, `value`, `name`, `timestamp`). Benchmarks live in
`benchmarks/`.

`formal/SYSTEMS.md` specifies the stateful systems (admission, streams,
caches, staleness, local runs, …) and what checks each property: TLA+ models
(`uv run python formal/run_models.py`), property tests under `formal/`, or
regression tests. A change to code a model lists under `Mirrors:` should
re-read that model.

---

## Strata Notebook

Strata Notebook is a content-addressed compute graph over Python with an
interactive UX. Every cell output is a Strata artifact; every cell execution
is `materialize(inputs, transform, environment) → artifact`. The notebook is an
**orchestration layer** over Strata (cascade planning, staleness tracking);
the cell harness is the **executor**.

### File format

```
notebook_dir/
├── notebook.toml          # committed config (id, name, workers, mounts, env, ai, [catalogs.<name>])
├── pyproject.toml         # uv config
├── uv.lock
├── cells/{cell_id}.py     # cell source (8-char UUID prefix; .sql/.prompt/.md/.r/.widget by language)
├── cells/{cell_id}.toml   # the cell's entry: file, language, order (a fractional key), overrides
├── cells/{cell_id}.test.py  # the cell's pytest tests, if any
├── work/                  # gitignored; cells run here (layout.WORK_DIR)
└── .strata/               # gitignored runtime state
    ├── runtime.json       # display outputs, provenance hashes, env metadata
    ├── runs.json          # each cell's last-run token, minted as its code starts (runs.py)
    ├── console/           # per-cell stdout/stderr ({cell_id}.json)
    ├── fetch/             # bytes each @fetch last read
    ├── tables/index.json  # tables each cell's last good run read (table_index.py)
    ├── reads/index.json   # bytes each cell's last good run moved, per input (reads_index.py)
    ├── writes/index.json  # files each cell's last good run wrote through rw mounts (writes_index.py)
    └── artifacts/         # SQLite + blobs (nb_…@v=N.arrow)
```

`notebook.toml` and `cells/` are **committed config**, `.strata/` is **runtime
state**. Display outputs, console snapshots, per-cell provenance, and `uv sync`
timestamps live in `runtime.json`. Each cell's entry (`cells/<id>.toml`) holds its
language and `order`, a fractional key (`order_keys.py`) so adding or moving a cell
writes that cell's files alone and two branches that each add one merge cleanly.
Nothing stores an edit time (`updated_at` is the files' mtime, `layout.notebook_updated_at`).
Runtime writers never touch committed files.

Legacy notebooks are auto-migrated on first open
(`runtime_state.migrate_from_legacy_notebook_toml`; a `[[cells]]` list moves to entries
in `parser._migrate_cell_list`, the same files on every machine).

Sensitive env values (`KEY|SECRET|TOKEN|PASSWORD|CREDENTIAL`) are blanked
before persisting; `update_notebook_env` skips the `[env]` block entirely if
all entries are empty/blanked, so typing an API key doesn't churn committed
notebooks.

### Cell execution

Python cells:
1. Provenance: `sha256(sorted_input_hashes + source_hash + env_hash)`
2. `artifact_store.find_by_provenance(hash)` → return on hit
3. Resolve inputs from artifact store → temp dir
4. Spawn subprocess running `harness.py` in notebook venv
5. Harness exec's source, serializes new variables
6. Store each consumed variable as `nb_{notebook_id}_cell_{cell_id}_var_{var}`
7. Broadcast `cell_status` / `cell_output` / `cell_console` over WebSocket

Every Python run, local or on an HTTP worker, is an execution of the notebook's
ledger: a build (found again by its `computation_key`, the provenance hash) with an
attempt whose lease the server renews while the cell runs. A signed worker's cell
checkpoints through its build's signed URL; a direct one's cannot, nor a loop cell's.
`strata.checkpoint(**parts)` in the cell
is an accepted `checkpoint` release, the stored outputs are the `final` release
(a run that stores nothing releases an empty final), `strata.head(name, seq)`
advances a reference. A run that dies after a checkpoint resumes from it on the
next normal run (`strata.restore()` hands the parts back); a rerun starts fresh;
`execute_cell(init=<release_id>)` branches from an accepted release under a
derived provenance key.

Prompt cells (`prompt_executor.py`): no harness; render the `{{ var }}` template
(`prompt_template.py`; what it cannot fill in is an error, never text for the model,
and a pickled input's `str()` comes from `object_text_harness.py` in the venv),
dispatch via `llm.chat_completion` (Anthropic native tool-use when
`@output_schema` is set, otherwise OpenAI-compat), validate against schema with
retry, store response as artifact. Provenance includes a schema fingerprint.

`@each` cells (`each.py`): one instance per file or row, listed at run time, each keyed
on its own content (`cg.Item`) with `@variant=each-<sha16>` artifacts. Nothing changed is
one probe of the cell's key. When all succeed, a manifest per output (`each/manifest`,
at the plain id) names the instance versions, relative to its own id, and requires them;
Python consumers load it as
`{key: value}`, and `@write_table sync` writes once over every instance's rows.

Loop cells (`@loop max_iter=N carry=var`): one process per iteration (a warm pool
worker when one is ready, else a cold harness),
`carry` threaded between iterations, `…@iter=k` artifacts per step, final state
becomes the cell's canonical artifact. WebSocket emits `cell_iteration_progress`.

There are three single-cell "run" modes (`executor.py::execute_cell{,_force,_rerun}`):

| Mode    | Target cache | Materialize upstreams | UI                                 |
| ------- | ------------ | --------------------- | ---------------------------------- |
| normal  | on           | on (cascade if stale) | `▶` button, Shift+Enter            |
| force   | off          | **off** (stale ok)    | "Run this only"; no surfaced UI   |
| rerun   | off          | on (cascade if stale) | `↻` button, Cmd+Shift+Enter        |

`notebook_run_all` runs every cell in `execute_cell` (normal) mode;
`notebook_rerun_all` runs every cell in `execute_cell_rerun` mode.
When rerun on a single cell finds stale upstreams, it dispatches through
`_execute_cascade(target_force=True)` so per-step status/output frames still
broadcast; silent in-executor upstream rebuilds would skip those frames.

### Materialize: Core SDK vs notebook

The word "materialize" names *two* distinct pipelines in this codebase. They
deliberately do not share the entry point, only the artifact-store substrate.

| Axis              | Core SDK `client.materialize`          | Notebook `CellExecutor._materialize_cell` |
| ----------------- | -------------------------------------- | ----------------------------------------- |
| Entry point       | HTTP `POST /v1/materialize`            | In-process method call                    |
| Unit of work      | One *transform* (e.g. `scan@v1`)       | One *cell* (ad-hoc Python source)         |
| Provenance key    | `(table_identity, snapshot, columns, filters)` for scan; `transform_spec.canonical_json + sorted input hashes` for others; `transform_spec` itself carries the inputs **in order**, so input order is significant (positional `input0`/`input1` transforms don't dedup under reordering) | cellgraph's `parts_digest`: definition key, `env_hash`, tagged upstream components, inputs (mounts, tables, fetches, datasets) |
| Inputs            | List of table / artifact URIs          | Upstream cell variables (resolved via DAG) |
| Outputs           | Single artifact (Arrow IPC stream)     | Multi-output fan-out, one artifact per consumed variable via `derive_subkey` |
| Execution         | Server dispatches to registered HTTP executors (v1-push / v2-pull) or built-in scan planner | Local subprocess harness in notebook venv, or HTTP executor |
| Shared substrate  | `artifact_store.find_by_provenance` / `put` / `set_name`; `vestigo.provenance.derive_subkey` (used by both for sub-artifact keys) |

Trying to force one through the other warps either core's transform contract
(to encode source + env + multi-output) or imposes HTTP latency on every
keystroke-sensitive cell run. The split is intentional; the sharing happens
one level down at the artifact store.

### Serialization

Content type is selected by value type and stored in
`transform_spec.params.content_type`:

- `arrow/ipc`: Arrow-representable values (pyarrow Table/RecordBatch, pandas
  + polars frames/series, numpy ndarrays + scalars, torch/jax tensors,
  datetime/Decimal/UUID/bytes/complex). Shape encoded in schema metadata
  `strata.arrow.shape` ∈ `table|tensor|scalar`; the originating library is
  tagged in `strata.arrow.source` so the reader reconstructs the exact Python
  type (degrading to pandas/ndarray when that library is absent on read).
  Detection + conversion are driven by one ordered registry
  (`_ARROW_TYPE_RULES` in `serializer.py`): a new arrow-routable type is one
  rule entry. torch/jax are detected via `sys.modules` (a tensor implies its
  library is imported), so they cost nothing in notebooks that never use them.
- `json/object`: dicts, lists, primitive scalars
- `pickle/object`: everything else (cloudpickle by default;
  `STRATA_NOTEBOOK_OBJECT_CODEC` to override; falls back to stdlib pickle)
- `image/png`, `text/markdown`, `text/html`: display-only. `text/html` (from
  `_repr_mimebundle_` or `_repr_html_`) is served sandboxed by
  `GET /cells/{id}/html` and framed by `HtmlOutput.vue`; published, by
  `GET /p/{token}/view` (other hosts only on the reader's click)
- `module/import|cell|cell-instance`: module objects and cell-defined classes

All preview / TOML writes go through `serializer.to_serialization_safe`
(coerces None / datetime / Decimal / numpy scalars to JSON+TOML-safe primitives).

### DAG & variable analysis

Each cell yields `defines` (top-level assignments) and `references` (free
variables anywhere: module scope, decorators, defaults, class bases, type
annotations except under `from __future__ import annotations`, function bodies
via `symtable`). The DAG builder connects references to last-definer producers,
computes a topological order (Kahn), detects cycles, and tracks
`consumed_variables[cell_id]`, the variables this cell produces that
downstream cells reference. Only consumed variables are stored as artifacts.
DAG rebuilds on every source change.

The analysis runs on cellgraph (the `cellgraph` package from PyPI, its own
repository `bearing-research/cellgraph`): `graph.py` calls `cellgraph.analyze`
with Strata's annotation vocabulary (`vocabulary.py`). cellgraph keys Python and R
cells over `parts` (`parts_digest`); a prompt or SQL cell is `HostKeyed`, and
`keys.py` adds its inputs, built with `cellgraph.input_component`, and keys it the
same way. An inactive variant has no key: cellgraph refuses it. What a library's
calls read that their code does not show comes from `notebook/integrations/<lib>`
(`CALL_READERS`, passed to cellgraph's Python analyzer: pandas' `query`/`eval` `@name`s). The traces in
`tests/contract/cellgraph` pin that behavior (re-record with `--update`).

### Source annotations

Comments at the top of a cell, parsed by `annotations.py`: `# @key value`, or
`-- @key value` in a SQL cell (the marker is the language analyzer's `comment`,
cellgraph's `grammar_for`; `parse_annotations` takes the cell's language, with no
default). **Annotations always win over persisted config**: they are the single
per-cell configuration surface.

Python cells: `name`, `worker`, `timeout`, `env KEY=VALUE`,
`mount <name> <uri> [ro|rw]`, `table`, `fetch`, `dataset`,
`write_table <var> <table> append|overwrite|merge|sync`, `output_dir <name>`,
`each <name> in <source> [key=] [glob=]`, `parallel <n>` (on a worker),
`nocache`, `stochastic`, `after`, `reads <name> ...`, `loop max_iter= carry= [start_from=]`,
`loop_until <expr>`.

SQL cells: `sql connection=<name> [write=true]`, `cache <policy>`, `nocache`,
`name`, `after`, `mount` (read-only), `variant`, `stochastic`; `each` and
`per_variant` are errors (Python only), any other key warns (`annotation_not_for_sql`),
and a `# @` line errors (`sql_annotation_hash`), since the driver would get it as SQL.

Prompt cells: `name`, `model`, `temperature`, `max_tokens`, `system`,
`output json`, `output_schema {…}` (JSON Schema; OpenAI strict json_schema,
Anthropic tool-use, others json_object fallback), `validate_retries N`.

Mounts inject `pathlib.Path` variables (schemes: `file|s3|gs|az`); options
carry fsspec storage settings. See `mounts.py::MountResolver`.

Validation (`annotation_validation.py`) runs on open / worker-catalog reload /
WS source flush, **never on keystrokes**, and again before every run.
Diagnostics surface as a header pill; an ERROR one (an annotation that cannot
be read) keeps the cell from running (`blocking_diagnostic`).

### Cascade execution

When a cell's upstream cells aren't ready (idle / stale / error),
`CascadePlanner` BFS-walks backwards, returns cells in topological order with
reasons, and the WebSocket sends `cascade_prompt` → frontend auto-accepts →
sequential execution. Cell status is tracked on `session.notebook_state.cells`
(checked by the planner to avoid spurious cascades).

### API surface

REST `/v1/notebooks`: `POST /create`, `POST /open`, `GET /{id}/cells`,
`PUT|POST|DELETE /{id}/cells[...]`, `POST /{id}/cells/{cell_id}/execute`,
`GET /{id}/dag`. **`{id}` in routes is the session ID, not the
`notebook.toml` id.**

WebSocket `/v1/notebooks/ws/{notebook_id}`. Frame-type strings are owned by the `MessageType` StrEnum in
`src/strata/notebook/protocol.py`. The full client-author reference
(bootstrap, auth model, reconnect grace, cold-start payload) is
`docs/reference/notebook-protocol.md`, and every message type is in
`docs/reference/websocket.md`; keep both in sync when adding routes / frames.

### Frontend (`frontend/`)

Vue 3 + TS + Vite, talks to `http://localhost:8765` (override with
`VITE_STRATA_URL`).

Source updates are **local-only on keystroke**: `updateSource()` updates the
buffer and marks the cell dirty. Dirty cells flush via WS `cell_source_update`
after 2s idle, on editor blur, or immediately before Shift+Enter execution.
The backend re-analyzes async and broadcasts `dag_update` + `cell_status`.
Other mutations (add/remove/reorder) still go via REST.

### Running

```bash
uv run uvicorn strata.server:app --host 0.0.0.0 --port 8765
cd frontend && npm run dev   # hot reload
```

### Notebook invariants

1. **Artifact store is the sole source of truth** for inter-cell variables
   in **single-cell** execution: no in-memory cache, every read goes through
   the store. The run-all batching path (`CellExecutor.execute_batch`,
   issue #26) is the deliberate exception: cells in a batch pass values in
   memory within one harness subprocess, each cell seeing only the names wired
   to it, as a single run loads only its inputs (#1732), and the store is the
   *spill target* for later out-of-order single-cell re-runs. Single-cell
   execution is unchanged.
2. **Cell IDs are backend-generated** (8-char UUID prefix); the frontend
   never invents IDs.
3. **DAG is authoritative on the backend**. Source updates are debounced and
   fire-and-forget; the backend broadcasts authoritative defines / references /
   upstream / downstream / staleness asynchronously. Frontend never blocks on
   a round-trip during typing.
4. **Cell status lives on the session**. After execution
   `session.notebook_state.cells[i].status` becomes `ready` or `error`; the
   cascade planner checks this to decide whether upstream cells need re-running.
5. **Annotations beat persisted config** (no UI editor for per-cell overrides).
6. **`notebook.toml` + `cells/` = committed, `.strata/` = runtime**. Runtime
   writers never touch committed files.
7. **Prompt-cell console is a separate `CellState` field**, not folded into
   the output, so `@output_schema` cells keep a clean structured display value.
