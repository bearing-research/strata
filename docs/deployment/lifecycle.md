# Operations

This page covers the operational disk-and-state story: where notebook data lives, how big it gets, how to back it up, how to move it, and how to clean up.

If you're configuring caps and tuning, see [Configuration](../reference/configuration.md). If you're shipping to production, see [Deployment modes](modes.md).

## Where everything lives

A Strata deployment has three persistent locations:

| Location | Default | Contents | When to back up |
| --- | --- | --- | --- |
| **Notebook storage** | `~/.strata/notebooks/` | One subdirectory per notebook: `notebook.toml`, `cells/` (one source file per cell), `pyproject.toml`, `uv.lock`, `work/` (where cells write files), `.strata/` (per-notebook runtime), `.venv/` (per-notebook venv) | Always - this is your work |
| **Iceberg row-group cache** | `~/.strata/cache/` | Arrow-IPC files keyed by Parquet row-group, and the Parquet/Iceberg metadata cache in `metadata.sqlite` inside it (a cache clear keeps it) | Optional - purely a perf cache, safe to delete |
| **Server-side artifact store** | `~/.strata/artifacts/` (or `STRATA_ARTIFACT_DIR`) | The Core SDK's artifact blobs + metadata SQLite (the metadata moves to Postgres with `STRATA_ARTIFACT_METADATA_DSN`, and `strata migrate` copies an existing SQLite store across). **Distinct from the per-notebook `.strata/artifacts/`** below. | If you use `StrataClient.materialize`, named artifact pointers, publications or pins you care about, API keys, or the service-mode worker registry (they live in the same database) |

A personal server that reads an object-store warehouse with no catalog `uri` keeps
that warehouse's Iceberg catalog in SQLite at `~/.strata/meta.sqlite` (or
`STRATA_METADATA_DB`). It holds those tables' definitions, not a cache: back it
up if you write tables that way.

Read-only remote mounts are kept once per machine in the mount cache,
`STRATA_NOTEBOOK_MOUNT_CACHE_DIR` (by default `mount_cache` beside the notebook
storage directory, so `~/.strata/mount_cache/`). It is a cache, safe to delete
while the server is stopped. See [Configuration](../reference/configuration.md#notebook).

Inside each notebook directory:

```
mynotebook/
├── notebook.toml             # committed config - schema: notebook-toml.md
├── pyproject.toml            # uv-managed deps for this notebook
├── uv.lock                   # pinned versions
├── cells/                    # one .py per cell - committed source
├── work/                     # where cells run and write files - gitignored
└── .strata/                  # runtime state - gitignored
    ├── runtime.json          # display outputs, provenance hashes, env metadata
    ├── console/              # per-cell stdout/stderr (one JSON per cell)
    ├── fetch/                # the bytes each @fetch last read
    ├── tables/index.json     # the tables each cell's last good run read
    ├── reads/index.json      # the bytes each cell's last good run moved, per input
    ├── writes/index.json     # the files each cell's last good run wrote through rw mounts
    └── artifacts/            # SQLite + blobs (cached cell outputs)
└── .venv/                    # uv-materialized venv - gitignored, host-specific
```

The `.strata/artifacts/` directory is the **per-notebook** artifact store. It grows as cells produce outputs and is the thing that makes "re-run an unchanged cell" instant.

## Backup

A notebook is its committed files. To back one up, archive everything **except** `.strata/` and `.venv/`:

```bash
cd ~/.strata/notebooks
tar --exclude='.strata' --exclude='.venv' -czf mynotebook.tar.gz mynotebook/
```

The excluded directories are runtime state (regenerable) and a host-specific venv (rebuildable with `uv sync`). Skipping them keeps the backup small (typical: tens of KB instead of hundreds of MB).

If you'd rather not exclude `.strata/`, you can include it for a "warm restore" - cached cell outputs survive the trip and downstream cells stay green on the destination. Just expect the archive to be larger.

Copying `.strata/` while a cell is finishing can capture the new `runtime.json` with the old artifacts. To copy a notebook the server has open, hold it still first:

```bash
curl -X POST 'http://localhost:8765/v1/notebooks/<session_id>/quiesce'
# ...copy the directory...
curl -X POST 'http://localhost:8765/v1/notebooks/<session_id>/release'
```

Quiesce waits for running cells (cancelling any still running after `timeout_seconds`, default 30), then refuses runs and edits with a 409 until release or `max_hold_seconds` (default 600). `POST /v1/projects/{path}/quiesce` and `.../release` do the same for every notebook under a directory, open or not. Under principal auth both need the `admin:notebooks` scope.

## Backing up a server

Back up a server before every upgrade: a new release migrates the artifact store's metadata on its first start, one way, and the backup is the only way back. Stop every server that shares the store first, so the metadata and the blobs agree.

The commands that only read a store (`strata artifact list`, `show`, `lineage`, `verify`, `audit`, `pending` and `archive`) never migrate it. Run against a store an older release wrote, such as a backup or a database older nodes still serve, they refuse and say so; start the new release's server on it to migrate it. Commands that write to a store (`promote`, `publish`, `pull`, `gc`, `migrate`, …) migrate it the way the server does.

- **SQLite store (the default):** copy the whole artifact directory (`STRATA_ARTIFACT_DIR`, `~/.strata/artifacts` by default). It holds `artifacts.sqlite` and the blobs.
- **Postgres and an object store:** `pg_dump` the database `STRATA_ARTIFACT_METADATA_DSN` names, and copy the blob bucket (`aws s3 sync s3://<bucket> <backup-dir>`, or your provider's equivalent).
- **Either way:** archive the notebook storage directory without `.venv` (as in [Backup](#backup)). The workers registered through `/v1/admin/notebook-workers` are in the metadata store, so the steps above cover them; a server from before 0.9.0 kept them in `notebook_workers.json` in the artifact directory, so copy that file too when backing one up before the upgrade.

To go back, stop every server, restore all of it and start the release that
wrote it. Restore the metadata into an empty database or directory, never over
the migrated one: a restore merged into it fails on rows and tables the new
release added and leaves a half-restored store the old release starts on
without complaint.

```bash
# SQLite: replace the whole artifact directory
mv ~/.strata/artifacts ~/.strata/artifacts.after-upgrade
cp -a /backups/strata-artifacts ~/.strata/artifacts

# Postgres: recreate the database STRATA_ARTIFACT_METADATA_DSN names, then load the dump
dropdb strata && createdb strata
psql -d strata -f /backups/strata.sql            # a plain pg_dump
pg_restore -d strata /backups/strata.dump        # or a pg_dump -Fc archive
```

`pg_restore --clean` alone is not enough: it drops only the tables the dump
holds, so the tables a newer release added stay behind.

Do not start the older release on the migrated store instead. 0.8.0 starts on
a store 0.9.0 migrated without a warning, but every publication link handed out
before the upgrade answers 404 there, each publication answers at its stored id
instead (an id `GET /v1/publications` lists), links 0.8.0 mints there answer
404 once 0.9.0 serves the store again, and the latest version of each result it
writes is never collected.

## Moving between machines

Same idea: copy the notebook directory minus `.venv/`. Optionally minus `.strata/` if you want a clean cache.

```bash
# On source
tar --exclude='.venv' -czf mynotebook.tar.gz ~/.strata/notebooks/mynotebook/

# On destination
mkdir -p ~/.strata/notebooks
tar xzf mynotebook.tar.gz -C ~/.strata/notebooks/
cd ~/.strata/notebooks/mynotebook
uv sync       # rebuilds .venv from pyproject.toml + uv.lock
```

The `uv.lock` ensures the rebuilt venv pins identical versions to the source machine.

`strata export <dir> --to snapshot --include all --out <file>.zip` packs the committed files, runtime state, every artifact and the bytes each `@fetch` read into one zip, and `strata import <file>.zip` unpacks it on the other side. See [Snapshots](../notebook/export.md#snapshots).

**What doesn't transfer.** Mounted external storage (`s3://`, `gs://`) is referenced by URI, so cells that use mounts work on any machine with the right credentials. Mounts with `file://` URIs pointing at machine-local paths don't.

## Deleting a notebook

Three options, depending on the surface:

| From | How | Effect |
| --- | --- | --- |
| **UI** | "Delete notebook" in the notebook menu | Removes the directory and closes the open session. Confirm prompt. |
| **REST** | `DELETE /v1/notebooks/{session_id}` for an open session, or `POST /v1/notebooks/delete-by-path` for a path-based delete. Both are personal mode only. | Same as the UI |
| **Filesystem** | `rm -rf ~/.strata/notebooks/mynotebook` while the server isn't running | Same outcome, no graceful session close |

Deleting a notebook also deletes its local store, `.strata/artifacts/`. Copies that already left it stay where they went: results you [published](../notebook/publishing.md) live in the server's store, and results promoted or offered to a [team store](../guides/share/team-store.md#the-team-cache-sharing-results-nobody-named) live there.

## Cleaning up the Core artifact store

The **server-side** artifact store (driven by `StrataClient.materialize`) keeps
every distinct result it computes, so it grows with every new query. In
personal mode it looks after itself: every hour the server collects what
nothing needs, least recently used first:

- anything unused for 30 days;
- and, when the store is over 20 GiB, the least recently used until it is down
  to 80% of that.

Service mode does this only when an operator sets
`STRATA_ARTIFACT_GC_INTERVAL_SECONDS`. Every limit is a setting; see
[Configuration](../reference/configuration.md#artifact-storage).

A version is collected only when nothing holds it:

- nothing named, aliased, pinned, published, awaiting alias approval or still
  building is, or was built from, it. A named result keeps its whole chain, so
  its lineage stays walkable and a refresh can re-read its inputs;
- it is not the current value of an id somebody chose, nor something one was
  built from. A notebook stores each cell output under its own id and reads the
  latest version back, so that version stays. An id the store made up for one
  `materialize` has no such value;
- it has not been used in the last hour: finishing its build, a cache hit, a
  read of its data, or a request that names it as an input all count;
- it is not a file an `# @output_dir` folder manifest of its tenant names, unless
  that manifest goes in the same sweep. Under the byte cap a folder goes whole,
  its manifest with the files no other folder names, once its most recently
  used member is among the least recently used.

So **an unnamed result is a cache entry**. Its URI keeps working while it is
used, and once it is collected the same request computes it again. To keep a
result regardless, name it (`name=` on `materialize`) or pin it.

Run a sweep yourself, or preview one, from the command line (no server
needed) or over HTTP:

```bash
strata artifact gc --dry-run              # what the configured retention would take
strata artifact gc --max-bytes 5G         # bring the store under 5 GiB now
curl -X POST 'http://localhost:8765/v1/artifacts/gc?dry_run=true'
```

Or from Python:

```python
from strata_client import StrataClient

client = StrataClient(base_url="http://localhost:8765")
client.garbage_collect(max_idle_days=7)
# {"deleted_count": 14, "deleted_bytes": 8429283, "store_bytes": 51239012,
#  "current_bytes": 30112840, "recent_bytes": 4096011, "dry_run": false}
```

Each limit you leave out takes the configured one. On the command line and the
route a limit of `0` means "everything past the recent-use floor", unlike the
settings, where `0` turns the limit off. `min_idle_seconds`
(`--min-idle-seconds`) overrides that floor for one sweep: nothing used more
recently than it is collected. `collect_latest=true`
(`--collect-latest`) also collects the current value of caller-chosen ids,
which deletes live notebook state; use it only on a store you are deliberately
reclaiming.

In service mode the route needs the `artifacts:gc` scope, and a caller holding
it sweeps only its own tenant, named by the tenant header, which the route then
requires. That sweep leaves the tenantless rows every tenant shares alone, and
`max_bytes` and `store_bytes` measure the tenant's own versions, so a platform
can call it once per tenant with that tenant's `max_idle_days`.

`admin:*` is unscoped, as on every artifact route: its sweep covers every
tenant's results and the tenantless ones, whatever tenant header it carries.
It alone may name a tenant with `tenant=` (then only that tenant is swept) and
add the tenantless rows to that sweep with `include_tenantless=true`. Another
caller naming a tenant not its own, or sending `include_tenantless=true`, is
refused with `403`. Whatever a sweep covers, a version
another tenant's name, pin, publication or build still reaches is kept. The
scheduled sweep (`STRATA_ARTIFACT_GC_INTERVAL_SECONDS`) always covers the whole
store.

A publication (withdrawn ones included) or a pin protects its whole lineage, not
only the version. A page or a snapshot needs every step behind the result.

### Deleting what a notebook stored

A sweep keeps every named result. When data must be destroyed, such as at the end
of a data-use agreement, delete everything one notebook stored in a shared store:

```bash
curl -X DELETE 'http://localhost:8765/v1/artifacts/notebooks/0b8f2b8e-6f0e-4c53-9d0c-2f6b9c1d7a11'
# {"deleted": ["nb_0b8f2b8e-..._cell_c1_var_rows@v=1"], "kept": ["nb_0b8f2b8e-..._cell_c1_var_table@v=3"]}
```

Every version its cells wrote or shared through the team cache goes, with the
names, aliases and pending alias changes that point at it. This overrides a
protected alias: whoever holds the scope decides alone. A version stays, listed
under `kept` with its names, while a publication (a withdrawn one included) or a
pin needs it. Ask again once those are released.

- Another notebook's result computed from a deleted version keeps its own bytes,
  and its lineage shows the gap.
- A result two notebooks shared belongs to the one that shared it first.
- It does not find what a cell stored under an id of its own (`strata.put`), or
  what a notebook shared before 0.12.0. The sweep collects those once they are idle.
- If the blob backend refuses a delete, the row is gone and the server logs the
  bytes it could not delete.

In service mode the route needs the `artifacts:delete` scope and the tenant header,
and deletes that tenant's versions alone.

### Pins

A pin holds a version and its chain for a reason the store has no other way to
know, such as a snapshot that must stay restorable or a review that's still
open:

```bash
curl -X POST 'http://localhost:8765/v1/artifacts/figure/v/3/pin' \
  -H 'Content-Type: application/json' -d '{"reason": "snapshot:s1"}'
curl -X DELETE 'http://localhost:8765/v1/artifacts/figure/v/3/pin?reason=snapshot:s1'
```

There is one pin per reason: two holders use two reasons and release them
independently, and pinning again under the same reason only refreshes it. In
service mode pins need the `artifacts:pin` scope (or `admin:*`) and are scoped to
the caller's tenant.

A **notebook's own** artifact store (`.strata/artifacts/`) keeps each cell
output's current value plus its three most recent earlier values, so reverting
a recent edit is still a cache hit. Older values are pruned each time the server
opens the notebook (in the background, a reopen of an open notebook included),
every `STRATA_ARTIFACT_GC_INTERVAL_SECONDS` while it stays open (skipped while one
of its cells is running), and at the end of each `strata run`, and of each local `strata cell run` or
`strata cell add --run`. The same sweep marks failed a value a crash
left half-written over an hour ago. A value used within
`STRATA_ARTIFACT_GC_MIN_IDLE_SECONDS` (an hour) waits for a later sweep. The values of a cell that is no longer in the notebook,
its current one included, go in the same sweep once unused for 30 days, unless
a name, pin or publication holds them or a cell's current value was built from them; the
wait is for a branch that lacks the cell, so checking it out does not cost the
cell's results. Set `STRATA_NOTEBOOK_KEEP_SUPERSEDED_VERSIONS`
to keep more, or to `0` to keep every earlier value. The same sweep holds the
store to `STRATA_ARTIFACT_GC_MAX_BYTES` (20 GiB in personal mode, each notebook's
store on its own), least recently used first; each output's current value stays
whatever the cap, and a run that leaves the store over it says what holds it there:
the values it must keep, earlier ones used within the idle floor, or values no sweep
takes yet. Equal bytes are stored once, so a forced rerun that writes the same value,
or two variables holding one object, costs no more disk. A run's output equal to the bytes its cell
holds is matched as it is stored and keeps no copy, so even while it runs a forced rerun
needs room for one cell's outputs at most. `strata gc
<notebook_dir>` runs the sweep now, with `--keep N` and `--max-bytes SIZE` to
override the two limits. Deleting the notebook deletes its store.

A failed run's `# @output_dir` folder version is not pruned until a later run
of the cell stores a new successful version, and it goes no sooner than the
successful version it follows: once that one is pruned, the failed one goes in
the next pass. A run that is a cache hit stores no new version, so it does not
release a failed one. A folder's files are stored one per digest and outlive the
values that named them, so the same pass then removes each file no kept folder
version (current, earlier, failed or pinned) still names, once it has gone
unused for `STRATA_ARTIFACT_GC_MIN_IDLE_SECONDS`. A file a run is still
assembling is never taken: while any folder or `@each` cell is running on the
notebook, in this process or another (a CLI run beside the server), the file
pass waits for the next open.

Every sweep, of either store, also removes the temporary files of blob writes
that died part way (a killed process), once they have gone untouched for an
hour.

## Cleaning up the Iceberg row-group cache

```bash
curl -X POST 'http://localhost:8765/v1/cache/clear'
```

Clears the in-memory + on-disk Iceberg cache. Personal mode is unrestricted; service mode requires the `admin:cache` scope. Safe to run at any time - the worst case is the next read repopulates from Parquet.

## Disk-usage budgeting

These caps bound what Strata stores, and they don't cover everything.

| Knob | Default | What it caps | What it doesn't cap |
| --- | --- | --- | --- |
| `STRATA_MAX_CACHE_SIZE_BYTES` | 10 GB | The Iceberg row-group cache (`~/.strata/cache/`) - LRU-evicted to stay under the cap | Anything else |
| `STRATA_ICEBERG_METADATA_CACHE_SIZE_BYTES` | 1 GiB | The Iceberg metadata files kept under `iceberg-metadata/` in the cache directory, least recently read first | The row-group cache beside it |
| `STRATA_NOTEBOOK_SCRATCH_GC_SOFT_LIMIT_BYTES` | 5 GiB | A project scratchpad's store, swept by its daemon at start and hourly, least recently used first | Values live cells still use, which stay whatever the limit |
| `STRATA_ARTIFACT_GC_MAX_BYTES` | 20 GiB in personal mode, off in service mode | The Core artifact store (`~/.strata/artifacts/`), least recently used first, on the hourly sweep; each notebook's own store (`.strata/artifacts/`) to the same size again, when the notebook is opened or run, so N notebooks can hold N times it | A notebook's current cell values, and anything named, pinned or published |
| `STRATA_NOTEBOOK_MOUNT_CACHE_MAX_BYTES` | 20 GiB | The mount cache (`~/.strata/mount_cache/`), least recently used views first; views unused for `STRATA_NOTEBOOK_MOUNT_CACHE_MAX_IDLE_DAYS` (30) go too | Read-write mounts, which are not cached |
| `STRATA_WORKER_INPUT_CACHE_MAX_BYTES` | 10 GiB, or a tenth of the disk if that is less | On a worker, the inputs it keeps between runs (`~/.strata/worker_inputs/`), longest unused first | A run's own directory |

Things with **no built-in size limit**:

- `~/.strata/notebooks/*/work/` - what cells write by a relative path, kept between runs. Delete files there once you no longer need them.
- `~/.strata/notebooks/*/​.venv/` - per-notebook venvs. Grow with each `uv add`; the heaviest notebooks (torch + cuda) can run to several GB each. Use shared system packages or smaller deps if disk is tight.

Practical guidance:

- In personal mode the Core store is capped out of the box; lower `STRATA_ARTIFACT_GC_MAX_BYTES` if 20 GiB is too much for the disk. In service mode set `STRATA_ARTIFACT_GC_INTERVAL_SECONDS` and a limit, or run `POST /v1/artifacts/gc` on a cron.
- The Iceberg cache is self-managing under its byte cap - leave it.
- If a single notebook's `.strata/artifacts/` gets uncomfortably large, `strata gc <notebook_dir> --keep 0` drops every earlier value now, and `--max-bytes 5G` brings it under 5 GiB. Its current values stay; to drop those too, delete the notebook's `.strata/` directory while the server isn't running. Cell source survives; provenance cache resets.
- For `.venv/` sprawl: `du -sh ~/.strata/notebooks/*/.venv` is the quickest audit. Old notebooks you don't open anymore can have their `.venv/` deleted - `uv sync` will recreate it next time. With `STRATA_NOTEBOOK_ENV_BACKEND=shared`, notebooks with the same lockfile share one environment instead; the server removes shared environments nothing links to after `STRATA_NOTEBOOK_SHARED_ENV_TTL_DAYS` (default 7), and `strata env gc` does it on demand. See [Shared environments](../notebook/environment.md#shared-environments).
- `GET /v1/artifacts/usage` reports the Core store's version counts and bytes. In service mode it reports the caller's tenant (`admin:*` can name one with `?tenant=`).

## Notebook storage location

The notebook storage root is controlled by `STRATA_NOTEBOOK_STORAGE_DIR`. The default is `~/.strata/notebooks/` (matches the `~/.strata/` convention for cache + artifacts).

!!! info "Upgrading from a pre-2026-05 install?"
    Earlier Strata versions defaulted to `/tmp/strata-notebooks`, which
    most Linux distros wipe on reboot. If your notebooks are there,
    move them once:

    ```bash
    mkdir -p ~/.strata
    mv /tmp/strata-notebooks ~/.strata/notebooks
    ```

    or set `STRATA_NOTEBOOK_STORAGE_DIR=/tmp/strata-notebooks` if you
    intentionally want the legacy path (e.g. you're already mounting a
    volume at `/tmp/strata-notebooks` in Docker - see the Docker page
    for that pattern).

On a multi-tenant service-mode server, each tenant gets its own subdirectory under the storage root.
