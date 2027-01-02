# Changelog

All notable changes to Strata will be documented in this file.

Entries focus on user-visible changes and release framing rather than
exhaustive commit history.

The authoritative copy of this file lives at [`CHANGELOG.md`](https://github.com/bearing-research/strata/blob/main/CHANGELOG.md) in the repo root; this docs page mirrors it. Maintainers: keep the two in sync when editing.

## 0.12.0 - 2027-01-02

Strata 0.12 is about work that lasts: an agent's throwaway Python is kept and reused, a long
run survives the browser, the network or the machine it runs on, and a large value is stored
without holding several copies of it.

**An agent keeps what it computes.** `strata agent install` wires a scratchpad into Claude Code
or Codex. An agent working on something else runs its Python in cached cells, in the project's
own environment, so a slow load is done once. An edit to a project module runs again only the
cells that read it.

**Long runs survive.** `strata.checkpoint` saves a cell's progress, and the next run can go on
from it, on this machine or on an SSH worker that was lost. A cell of ten seconds or more keeps
every variable it defines, so writing the next cell does not repeat it. A cell shows what it
prints while it runs.

**A sweep caches each item.** `# @each` runs a cell once per file or row, and only what changed
runs again. It can run on a worker, several items at a time with `# @parallel`, and
`@write_table ... sync` keeps a table equal to what the cell produces.

**Large values move less.** `strata run` passes values between cells in memory, as Run All
does. An output is moved into the store and not copied, equal bytes are stored once, and a
table is read from disk as it is needed.

**A new look, and a first tutorial.** The notebook has an outline beside its cells, and color
now means a cell is working or needs you. `strata tutorial caching` opens a short tour.
Strata installs with uv, pipx, pip or conda, and brings the uv it needs.

### Before you upgrade

- **Stop every Strata process and back up first.** The first 0.12.0 process to open a store
  upgrades it one way, and 0.11.0 then refuses it. Opening a notebook also moves its cell list
  from `notebook.toml` to a file per cell, which 0.11.0 does not read. See
  [Backing up a server](https://bearingresearch.com/strata/latest/deployment/lifecycle/#backing-up-a-server).
- **Upgrade workers with their server.** Both must run the same release.
- **Every cell runs once more**, since what identifies a result has changed. Prompt cells call
  their model again. The Iceberg row-group cache also starts empty.
- **Change `# @` to `-- @` in SQL cells.** A SQL cell with a `# @sql` line does not run until
  then.
- **An annotation that cannot be read now stops its cell**, such as `# @timeout soon`. It was
  ignored before. `strata validate` lists them.
- **A hand-written cell in `notebook.toml` needs a `language`.**
- **Infisical users install `strata-notebook[infisical]`.** The SDK is no longer in the base
  install.
- **Servers that keep artifacts in S3 or GCS install `strata-notebook[s3]` or
  `strata-notebook[gcs]`.** The base install reached both before, and now it does not start
  with either.
- **Python code that imports the artifact store** imports it from `vestigo`:
  `strata.artifact.store` is now `vestigo.store`, for example.
- **Servers:** in service mode a mount's options can no longer name credentials or endpoints;
  they go in the server's named credentials. `PUT /v1/admin/notebook-credentials` needs
  `notebook_credential_paths`, `notebook_credential_writers` and
  `notebook_credential_read_cost` in every body. The metric `strata_http_requests_total` now
  has labels, so sum it for the total.

### Added

- **A sweep runs on several machines at once.** `# @parallel 8` sends eight items of an
  `@each` cell to its worker at a time, and the sweep goes on with fewer when the worker
  gives it fewer. The console shows one item at a time. (#1962)
- **A cell on a worker says what went wrong in plain words.** A cell that ran out of memory there
  says so, as it does on the server, with what it had printed; it read "Remote executor returned
  500" or, through a dispatcher, that the machine had failed. A worker that would not take the
  cell or could not be reached says that and why. The strip of transport, build and health labels
  above each such cell is gone: the worker's name is in the header, and a warning only when there
  is one. An R cell killed anywhere says how it ended too (#1961).
- **An `@each` cell runs on a worker.** A sweep over compounds, files or rows can go to a
  GPU or a rented machine with `# @worker`: each item is a job of its own there, and one
  that succeeded stays cached. An item of a bucket is the only file its job downloads, and
  nothing of the bucket passes through the server. A worker that takes neither of two
  items in a row is not asked for the rest. (#1960)
- **A worker that refuses a cell, or is not there, says so.** No credit, no room or no
  machine is "did not take the cell", and a connection that times out is no longer
  reported as a cell that ran too long. (#1960)
- **A bucket with a folder made in a cloud console can be mounted.** The empty object that
  stands for the folder made the whole mount fail. (#1960)
- **A worker reads a mounted file as it is now.** It could look up one file in a listing it
  had made before, and serve its old bytes. (#1960)
- **The package box takes several packages at once.** `pandas scipy>=1.11`, or a pasted
  `pip install` line, is installed in one resolve; it was refused. `POST
  /environment/jobs` takes `packages` for `add`. (#1929)
- **A random seed in another cell is pointed out.** Each cell runs in its own process, so
  `np.random.seed(0)` or `set.seed(1)` in a setup cell never reached the cells after it, and
  their numbers changed on a rerun with nothing said. A cell that draws random numbers
  where only a cell above has the seed now shows a warning. (#1943)
- **Writing the next cell does not repeat a long run.** A cell that ran for ten seconds or
  more keeps every variable it defines, not only those a cell reads already, so the cell
  written next to evaluate a trained model loads it. Before, the model was trained again.
  It keeps up to 100 MB for each second it ran while the disk has room, the smallest
  first, and a warning names what it did not keep. (#1931, #1932)
- **A model as large as half the memory can be stored.** Saving a value held up to three
  copies of it, so a training run that fit in memory was killed at its last step, and
  the model was lost. A value is now written straight to its file, and read back into the
  memory it then uses: a 1.1 GB PyTorch model takes nothing beside itself to save and 1.1 GB
  to load, where it took 2.4 and 3.6 GB. (#1932)
- **A cell that ran out of memory is not run a second time.** A warm worker that died with
  a cell was taken for one that never had it, so the training ran again from its start and
  was killed again. The cell now says at once that its process was killed, and no longer
  offers to install a package that a library's warning named. (#1932)
- **"Run this only" reads the run the cell above shows.** After an edit was undone it could
  read the later run's value, a larger model beside a cell that says otherwise. It now
  refuses where the last run did not keep the value, instead of reading an older one. (#1932)
- **A notebook opens after its older values were cleaned up.** A cell reopened while out of
  date pointed at everything its last run had kept, and once `strata gc` had dropped one of
  those the notebook answered with an error. Its readers no longer turn stale on the next
  open either. (#1932)
- **Promoting a result sends its whole chain.** From a notebook or an agent it stopped ten steps
  back, and the team store held a step without what it was made from. (#1932)
- **"Run this only" in the cell's gutter.** Adding a package marks every Python cell stale, and
  the next cell then trained the model again before it ran. While a cell above is out of
  date, this runs the cell on what the ones above last stored. (#1931)
- **A sweep's runs are named by their settings.** An `@each` cell over a list of settings
  calls the run of `{"noise": 0.1, "seed": 1}` `noise=0.1, seed=1`, in its progress, its
  console and the dict the next cell reads, where it showed a hash. An existing sweep keeps
  its names until something it reads changes. (#1931)
- **A cell on this machine shows what it prints while it runs.** Its output came only with
  its result, so a long cell looked stuck, and one that was killed or timed out showed
  nothing of it. A running cell's folded console is its last lines, and a
  progress bar shows its latest state. (#1925)
- **Loop and R cells show what they print while they run**, as a Python cell does: a
  loop's console goes on from one iteration to the next, and an R cell that quits, is
  stopped or times out keeps what it printed. (#1937)
- **A sweep shows what each run prints while it runs.** The instances of an `@each` or
  `@per_variant` cell print in turn under `[item=…]` or `[variant=…]`, as the finished
  console has them, and one that is killed keeps what it printed. On a signed worker each
  instance's prints took the place of the last one's. (#1939)
- **A published folder can be archived without its files.** `GET /p/<token>/archive.zip?files=listed`
  holds a `# @output_dir` folder's list, with each file's size and SHA-256, and none of the files,
  for a folder too large to pack or kept elsewhere. Asking `/verify` which file of a folder a
  digest is no longer builds the archive. (#1923)
- **A cell can keep running after its browser closes.** With
  `STRATA_NOTEBOOK_RUNS_OUTLIVE_BROWSER=true` a run goes on to its end; by default it is
  still cancelled a minute after the last tab leaves. `GET /health/busy` takes
  `wait_seconds`, so a host that suspends idle servers can hold one that is `working`;
  asked without it, it needs no credential. (#1918)
- **An agent can run a cell longer than its client waits.** MCP `run_cell` and
  `run_snippet` answer `status: running` after `wait_seconds` (50) and the run goes on;
  `get_cell` takes `wait_seconds` too, and shows what a running cell has printed. Many
  clients give up on a tool call after 60 seconds, which stopped the cell. (#1917)
- **An agent's long scratchpad run is not lost.** The scratchpad's `run` also answers
  `status: running` after `wait_seconds` (50), with what the cell printed so far, and the
  cell goes on; `run` with its `cell` and no `source` waits for the result, and `stop=True`
  ends it. `strata scratch run` waits to the end, as before. (#1935)
- **A fetch can name the dataset it reads.** `# @fetch zones <url> doi=10.5061/dryad.8515`
  records the DOI with the result, so its lineage, publication page and RO-Crate lead to
  the published dataset and not only to a download address. Adding one re-runs nothing. (#1922)
- **What a cell reads from a bucket is in its results' lineage.** A read-only `@mount` of
  `s3://`, `gs://` or `az://` is recorded as an input, with a fingerprint of its listing, and
  `# @mount raw s3://noaa-ghcn-pds/csv doi=10.7289/V5D21VHZ` names the dataset its files are
  from. A publication shows both; it leaves the address out unless the mount was read
  anonymously from the provider's own service. Results stored before gain it when their cell runs again. (#1926)
- **A worker can install from a private package index.** `STRATA_WORKER_PACKAGE_LOGINS`
  holds the index's address with its login, and the worker fetches the packages a notebook's
  lock has there itself, so neither uv, a package's build nor a cell is given the login. (#1914)
- **Members of a service-mode server can work in one notebook session.** With
  `STRATA_NOTEBOOK_SHARED_SESSIONS=true`, everyone in a tenant who opens a notebook gets the
  session already open on it, so each sees the others' edits and runs, and the cell lock
  applies between them. Without it each member has their own session over the same files, and
  an edit saved from one replaces the other's. (#1909)
- **A framing platform can say what people are called.** A page that frames the editor posts
  `{type: 'strata:host:people', people: {<principal>: <name>}}`, and the editor shows those
  names instead of principals on who is on a cell, who changed it and whose edit came first.
  (#1910)
- **A refused edit is kept until you choose.** When someone else has just changed the cell you
  are typing in, your text stays in the editor, unsent, with "Take over" and "Use theirs";
  before, the next update could replace it, or a run would use the other person's text. (#1909)
- **`strata import --new-id` gives a snapshot's copy an id of its own.** An import
  replaced the notebook's id only when it was in use under the storage root, so a copy made
  on another machine could share it with the original in a store both publish to. (#1908)
- **A server can fetch a shared environment instead of building it.** With
  `STRATA_NOTEBOOK_SHARED_ENV_REGISTRY_URL` set, a server on the shared environment
  backend asks the registry workers use for an environment it lacks, and runs
  `uv sync` only when the registry has none, does not answer, or sends one that does not
  start there. The fetch now follows redirects, for workers too, so a registry can hand
  out its object store's own URL. (#1905)
- **A SQL driver can live in its own package.** Installing a package with an entry point in
  the `strata.sql_drivers` group adds its driver, so a new database needs no change in
  Strata. The new page "Write a SQL driver" (`docs/reference/sql-drivers.md`) has a
  complete one, and `strata.notebook.sql.testing.check_change_is_seen` checks that a
  driver never lets a stale result be served. (#1896)
- **`benchmarks/w1_taxi.py` times the dogfood taxi notebook.** It builds the ten-cell
  W1 notebook with the CLI and prints, as JSON, the build, edit, all-hits and
  plain-Python times with each cell's duration, on the NYC TLC files or synthetic ones.
  CI runs it small to check the edit reruns three cells and the all-hits run hits ten
  (#1840).
- **Notebook settings has an AI section for prompt cells' provider.** It sets the base
  URL, default model and timeout under `[ai]` in `notebook.toml`
  (`PUT /v1/notebooks/{id}/ai`), so a notebook pointed at a local model such as Ollama
  no longer needs a hand edit on the server. An empty field removes its key and other
  `[ai]` keys stay; keys still go in the Runtime panel's env, and the notebook state says
  only whether `[ai]` holds one. The "LLM not configured" error names the section. A
  prompt cell now keys on its provider's base URL too, since two servers can serve one
  model name, so each prompt cell calls its model once more after the upgrade. (#1844)
- **Each cell's entry is its own file, so two branches that add a cell merge.** A cell's
  language, place and overrides move from `notebook.toml`'s `[[cells]]` list to
  `cells/<id>.toml` beside its source. Its `order` is a key that sorts between any two
  others, so adding or moving a cell writes that cell's files alone, and `updated_at` is
  no longer stored. A notebook with a `[[cells]]` list moves it to entries on open, the
  same files on every machine, keeping `notebook.toml`'s comments. (#1812)
- **A worker downloads an input once.** A worker on the `signed` transport, which SSH
  workers use, fetched every input again on every run of a cell. It now keeps them by their
  sha256, which the manifest gives, and downloads only bytes it does not have, from
  whichever notebook they came. On a 100 Mbit/s link a cell with a 50 MiB input took 0.6 s
  to run again instead of 4.8 s. The copies stay on the worker's disk after the run, in
  `~/.strata/worker_inputs/`, up to 10 GiB or a tenth of the disk, and give way when the
  disk has less than that free, the longest unused first
  (`STRATA_WORKER_INPUT_CACHE_DIR`, `STRATA_WORKER_INPUT_CACHE_MAX_BYTES`; `0` keeps none).
  They are encrypted, so a cell cannot read what another was sent. (#1901, #1906)
- **`strata.checkpoint` works on a remote worker, and a run survives losing its box.** A
  Python cell on a worker with the `signed` transport, which SSH workers use, can call
  `strata.checkpoint`, `restore`, `head`, `checkpoint_files` and `restore_files`. Each
  checkpoint is sent to the server while the cell goes on, so after a preemption or a
  dropped box the next run continues from the last one that arrived. Branching from a
  checkpoint works there too. A `direct` worker still has no way to send one, and its
  error now names the signed transport. (#1894, part of #1779)
- **A lost remote run's folder files are kept.** A run on a worker whose result never
  comes back (a dropped SSH tunnel, a timeout, a killed worker) leaves its
  `# @output_dir` files on the worker, which serves them at `GET /v1/left-runs` until
  7 days after its last write. The server keeps them as the run's failed version in the background right after
  the failure, or when `add-ssh` connects the worker again, which reports each run it
  recovered. Before, a `direct` worker deleted them, and a timed-out run on one kept
  none. A worker's runs now live in its user's own directory under the temp directory
  (`STRATA_WORKER_RUNS_DIR` to move it) (#1796).
- **SSH workers run on the signed transport.** The tunnel's `ssh` also forwards a socket
  on the box back to a second listener on the server's machine that serves only the
  signed build routes, so a cell on an SSH worker shows its console as it prints and
  stores each `# @output_dir` file once it settles: a box lost mid-run keeps every file
  that arrived. A box that refuses the forward, or an older `strata-worker`, is connected
  on `direct` as before, and `add-ssh` says why (#1798).
- **Cell keys as in Jupyter.** Shift+Enter runs a cell and moves to the next one,
  adding a Python cell after the last, and Alt+Enter runs it and inserts one below. The
  arrow keys leave a cell from its first or last line, and Esc selects the cell: then
  A / B insert a cell above or below, the arrows (or K / J) move between cells and
  Enter edits. All are listed in the shortcuts dialog (`?`). Adding a cell over REST takes
  a `before_cell_id`, so a cell goes first in one call. (#1790)
- **A notebook's own store is capped, and `strata gc` prunes it now.** The sweep that
  keeps each cell output's newest few values (on a server's open, at the end of
  `strata run` and of a local `strata cell run`) now also holds `.strata/artifacts` to
  `STRATA_ARTIFACT_GC_MAX_BYTES`, the cap the server's own store has (20 GiB in personal
  mode, each notebook's store on its own), least recently used first; every output's
  current value stays, and the cap holds with `STRATA_NOTEBOOK_KEEP_SUPERSEDED_VERSIONS=0`
  too. A notebook run
  again and again with large outputs reached 12 GB before. `strata gc <notebook_dir>`
  runs the same sweep on demand, with `--keep N` and `--max-bytes SIZE` to override the
  two limits; `strata artifact gc` skips the notebook's `@each` and `@output_dir`
  bookkeeping, so it is not the tool for a notebook's store. (#1766)
- **`plt.style.use("strata")`.** A matplotlib style that ships with Strata: a
  transparent background, grey text and the notebook's accents, so a chart reads on the
  light and the dark theme instead of sitting in a white box. A cell gets it by name once
  it imports pyplot; nothing is applied unless the cell asks. The examples that plot use
  it. A cached figure keeps the look it was drawn with, since the style is not part of a
  cell's key.
- **A new sample: the Keeling curve, with a receipt.** NOAA's monthly CO₂ record from
  Mauna Loa, read with `# @fetch`, its yearly cycle and growth by decade, and a figure
  published with `strata artifact publish` whose page lists the code of every step and
  NOAA's file with its digest. `strata tutorial keeling_curve` opens a copy; it is also
  in the README, and second in the docs gallery's walkthroughs, after `caching`.
- **Artifacts in a notebook lists that notebook's store.** The link opened the server's
  store, which holds none of a notebook's results; its page now lists them by cell and
  output, through `GET /v1/notebooks/{session_id}/store/artifacts` and `.../store/stats`.
  The server's own list, linked from home and Logs, is called Server store. (#1418)
- **A DAG you navigate.** Clicking a node (or Enter) highlights its ancestors and
  descendants, dims the rest and scrolls to the cell; a toggle docks the graph in a
  right-side panel, where it holds an 80% minimum scale and pans. (#1419, #1428)
- **The app view says when each output was computed:** the run's time, what it took or
  what the cache saved, and a link to its lineage, through
  `GET /v1/notebooks/{id}/artifacts/{artifact_id}/v/{version}/lineage`. A
  `strata export --app-view` snapshot carries the same line. (#1422)
- **One vocabulary for a cell's state.** Cell headers, DAG nodes and the terminal viewer
  show each state with a color, an icon and a label (`frontend/DESIGN.md`), never color
  alone: cached has its own look, running is blue, a run at a worker reads dispatching,
  and an annotation error reads blocked. (#1423)
- **`strata agent install` wires the project scratchpad into Claude Code or Codex.** It
  writes the user-scope MCP entry (through `claude mcp add-json`, with `alwaysLoad`), the
  `mcp__strata__*` permission and a short block in `CLAUDE.md`, or Codex's
  `[mcp_servers.strata]` and the block in `AGENTS.md`, and moves a hand-copied
  `strata-scratchpad` skill aside. `strata agent uninstall` removes exactly that, from the
  directories it went into: a file left as it was written gets its original bytes back, an
  edited one loses only Strata's part, and the skill comes back. A `strata` MCP server
  of your own is refused, never replaced. `strata mcp` rewrites the pieces
  another Strata version wrote as it starts. `strata scratch run -c CODE` and
  `strata scratch show [NAME]` are the `run` and `scratchpad` tools for an agent with only
  a shell. (#1594)
- **The scratchpad tells Claude Code what it holds, checked, before the agent asks.**
  `strata agent install` also adds a SessionStart and a UserPromptSubmit hook. They read a
  digest the daemon keeps (`.strata-scratch/.strata/digest.json`: each cell, what it
  defines, what it read, what it took to build) and say each cell as `cached`, `stale`
  (with the file that changed, or `upstream`) or `failed`, after looking at the cell's
  recorded reads and the environment's watched paths again; the prompt hook says only the
  cells the prompt names. A file edited while the daemon was stopped is stale, never
  cached, and what the hook's budget leaves unchecked is said `as of` the digest's time.
  The hook runs on the standard library alone, and says nothing where there is no
  scratchpad. (#1595)
- **The Claude Code plugin is the scratchpad's MCP server and hooks; the skill is
  retired.** `plugins/strata-scratchpad` now bundles the `strata` MCP server
  (`strata mcp`, loaded up front) and the session-start and prompt hooks, which name
  the plugin's own `run` tool and run `strata-agent-hook`, a new console script
  beside `strata` that imports nothing of the notebook. The `strata-scratchpad`
  skill and the `/strata-scratchpad:scratch` command are gone from the plugin and
  the package: the MCP instructions and the hooks replace them, and
  `strata agent install` also writes the `CLAUDE.md` block and the permission,
  which a plugin cannot. The eval's arm B keeps the skill as it shipped. The Agent
  scratchpad guide is rewritten around `strata agent install`. (#1596)
- **A cell's checkpoints are listed in the notebook, and a branch starts from one there.**
  A Python cell's header has a Checkpoints button. Its panel lists the checkpoints the
  store still holds, by run (running, interrupted, finished or failed, and which
  checkpoint a branch started from), with each one's parts or files, size, time and the
  heads pointing at it, and **Branch from here** runs the cell from that checkpoint.
  `GET /v1/notebooks/{id}/cells/{cell_id}/checkpoints` returns the same listing, release
  ids included, for `--init` and `?init=`. The WebSocket `cell_execute` frame takes an
  optional `init`; such a run sends no cascade prompt and asks before a large read even
  when the cell is ready. (#1555)
- **A server can stop itself when nothing uses it.** With `STRATA_IDLE_EXIT_MINUTES` set,
  the server shuts down, as on Ctrl-C, after that many minutes with no HTTP request or
  response in progress (MCP included), no open notebook tab, and no run, build or cache
  warm job in flight. Off by default. (#1556)
- **A scratchpad's storage has a soft limit, and every scratchpad is listed.** Its daemon
  sweeps it at start and hourly: results unused for 14 days go, then the least recently
  used while it is over 5 GiB (`STRATA_NOTEBOOK_SCRATCH_GC_SOFT_LIMIT_BYTES`,
  `STRATA_NOTEBOOK_SCRATCH_GC_MAX_IDLE_DAYS`). Live cells' values stay, and an overage
  is shown by `scratchpad` with the cells holding the most. `~/.strata/scratchpads.json`
  lists every scratchpad for `strata scratch ls`; `strata scratch gc` sweeps now and
  `strata scratch rm` deletes one. A leaf cell with no `# @name` unused for 14 days
  (`STRATA_NOTEBOOK_SCRATCH_RETIRE_DAYS`) is retired: its source and tests go to
  `retired.jsonl`, the sweep frees its values, and a run needing its variable, a `run`
  naming its id, or `scratchpad` asking for its variable gets the source back in its
  `fix`; `strata scratch retire` retires one by hand. With a daemon running,
  `strata scratch gc` sweeps but leaves retirement to the daemon, which retires only
  when nothing runs. `0` turns the size limit, the idle sweep or retirement off. Each run
  sample in `runtime.json` now records when it ran. (#1574)
- **The notebook CLI drives a directory through the daemon serving it.** A project's
  `.strata-scratch/` is served by its daemon, whose `.strata/server.json` names it. On
  such a directory, `strata cell`, `status`, `dag` and `dep` go through the daemon's
  session without `--server/--session`. With no daemon they run offline as before.
  `strata cell cancel` takes such a directory too.
  - Commands that would edit the files themselves (`worker add|rm|default`,
    `cell pin-fetch`) or run the notebook in a session of their own (`strata run`)
    refuse, and say to stop the daemon first. `worker ls` only reads, and goes ahead.
  - A daemon that is alive but not answering is an error, not a reason to edit behind
    it.
  - A copy of the directory, which brings the record along, is not taken as served.

  (#1564)
- **`strata mcp` serves a project's scratchpad to an agent over stdio.** It lists the
  scratchpad's two tools without starting anything; the first tool call finds or starts
  the project's daemon, reporting each setup step as MCP progress, and its result
  carries `setup_ms`. Every call is forwarded to the daemon; a call that cannot reach
  it (stopped while idle) finds or starts it again and is sent once more, and a call
  the agent cancels is cancelled on the daemon too. (#1560)
- **A project's scratchpad has a daemon of its own.** `strata scratch start` creates
  `<project>/.strata-scratch/` (ignored by the project's git through its own
  `.gitignore`) and starts a server for it with the scratchpad MCP profile, which stops
  itself after 30 idle minutes. `server.json` and a file lock let every later client in
  the project find that one daemon instead of starting another, and one another
  version started is replaced; `strata scratch status` and `stop` show and stop it. Its
  log is `.strata-scratch/.strata/server.log`; its remote-mount copies and shared
  environments stay under `~/.strata`. `create_notebook` takes the directory's name
  apart from the notebook's. (#1558)
- **A scratchpad profile for the MCP server.** `STRATA_MCP_PROFILE=scratchpad` lists
  two tools, `run` (add or replace a cell and run it) and `scratchpad` (what the
  session already holds), over the server's one open session, with no `session_id`,
  server instructions, and each tool marked to stay loaded. A failure an agent can act
  on returns a `fix` line; `STRATA_MCP_TOOLS=all` lists the full set again. The advice
  agents get now comes from one file in the package, `strata/agent_guidance/scratchpad.md`.
  (#1529, #1532, #1534)
- **A cell knows which cell it is.** While a Python cell runs, `STRATA_CELL_ID` holds its
  id, in the cell's process and any process it starts, on the cold, warm and run-all
  paths alike. A run with no cell id unsets one the process inherited.
  (#1527, #1532, #1534)
- **A first-run path: `strata tutorial`, bundled samples and a tutorial on caching.**
  The wheel now ships two sample notebooks, so there is nothing to clone. `strata
  tutorial` lists them and `strata tutorial caching` opens a copy under a fresh name and
  prints its URL, starting a server if none is running. The home page gains **Open a
  sample** and lists the notebooks in the storage directory as well as browser recents.
  (#1402, #1407)
- **`@write_table ... sync` keeps a table equal to what a cell produces.**
  `# @write_table <var> <table> sync on=<col>,...` upserts on the key columns
  and deletes the rows whose key the variable no longer holds. The table ends up
  as an `overwrite` would leave it, but data files with no changed row stay, so
  readers' cached row groups stay valid. Nothing is committed when nothing
  differs. (#1371)
- **`@each` runs a cell once per file or row, and caches each item on its own.**
  `# @each <name> in <source> [key=<col>] [glob=<pattern>]` takes a mount, or a
  dict, list or table from another cell. A changed item runs alone, a removed
  one leaves, and a later cell reads `{item: value}`. With `@write_table ... sync`
  the table is written once per run over every item's rows, so a removed file's
  rows are deleted. A remote mount downloads only what `glob=` names, and is
  weighed by that before a large read is asked about. The `each_pipeline` example
  runs this over 287 real files into a REST catalog. (#1372, #1374, #1378, #1379)
- **A notebook can keep a warehouse in its own folder.** `@table` and `@write_table`
  take `./warehouse#<namespace>.<table>`, resolved from the notebook's directory
  wherever the server was started, so a committed notebook names no absolute path.
  (#1381)
- **A cell says when its result depends on a file it does not declare.** Each run
  records what it opens, lists, imports and starts. A file outside every mount, a module
  from outside the environment, a package `uv.lock` does not hold, or a file another run
  left in `work/` shows in the cell's header pill and in the run report (`strata run`,
  `strata cell run`, MCP `run_cell`), each with its fix: the mount to add, written
  relative to the notebook when the folder is beside it, or the `uv add`. A cache hit says
  it again. It never changes a key, a status or what is cached. Mutation warnings show in
  the same pill, for the first time in the UI, and `strata run --format json` reports
  both as `run_diagnostics`, in place of its `mutation_warnings`. (#1504, #1509)
- **A ready cell says when a file its result read undeclared has changed.**
  A local run notes each file it read without declaring it. When one changes, the
  cell stays ready (a plain run still hits the cache) and says its result may be out
  of date: a badge in the UI, `changed_reads` in `strata status`, `strata cell show`
  and MCP, each naming the rerun or the mount that fixes it. (#1512, #1514)
- **A cell says what pyarrow, polars and DuckDB read for it.** They open files in
  native code, where the read audit saw nothing, so a parquet file read with
  `pq.read_table`, `pd.read_parquet`, `pl.scan_parquet` or `duckdb.read_csv` went
  unreported. Their readers that take a path are now wrapped in the cell's process and
  report it like any other read, with its mount and the stale hint. A file their
  writers make is the run's own, so reading it back is not reported. A folder's listing
  leaves out its `.` names, so a `.DS_Store` a tool drops is no stale hint. A file named
  in DuckDB SQL is still not seen. (#1516)
- **A scratchpad cell is keyed on what its run read.** Editing a module a scratchpad cell
  imported, or a file it opened through the pinned `project` mount, left it returning
  what the old file gave. Each run now records the files it opened or listed, the code it
  imported from outside its environment (native readers' files included), and where an
  import looked and found nothing;
  the cell's result is stored under its key and that record, so a changed file makes it
  stale with reason `code` (`changed_code` names the file in `status`, the MCP
  `scratchpad` tool and the cell payload), its readers' keys move with it, and putting
  the file back hits again. A module runs from the bytes it was hashed by, never a stale
  `.pyc`. A run that wrote a file it had read, whose file changed while it ran, or that
  installed an import hook keeps its outputs for that run only, as does a loop or
  `@each` cell that read files; Run All runs a scratchpad's cells one at a time, and a
  run does not resume a dead run's checkpoint. A cell on a remote worker, an R, SQL or
  prompt cell, and a loop or fan-out keep the notebook's key. Plain notebooks are
  unchanged. (#1585)
- **A scratchpad runs in its project's environment.** Its cells run where `uv run
  python` would in the project: a uv project (a `uv.lock` at its workspace root, or a
  `[tool.uv]` table) is synced first, inexactly, when uv says it is missing or behind,
  and again when its `pyproject.toml` files, lock or installed packages change; a sync
  that fails is returned by `run` with uv's error, and no cell runs. A pip or poetry
  project's `VIRTUAL_ENV` or `.venv` is used as it is, never synced; anything else gets
  an environment of its own as before. Cells run through `.strata-scratch/.venv-overlay`,
  which adds only the runtime packages the project lacks, so its versions win (one older
  than Strata needs is refused, named), and are keyed on what the environment has
  installed and its interpreter, so the read audit does not warn about it. `scratchpad` reports the `environment`, `--python PATH` (or `STRATA_SCRATCH_PYTHON`) on `strata mcp` and `strata scratch start`
  names the interpreter instead, `add_dependency` is refused there with the project's
  command, and a scratchpad cell's `# @env` may no longer set `PYTHONPATH` or the other
  variables that move imports (`env_moves_imports`). (#1586)
- **A scratchpad's cells run with the project first on `sys.path`, and its cache follows
  where imports resolve.** As under `python -c` in the project, a module beside the
  cells imports, and editing it misses. A scratchpad is also keyed on the search path,
  the import hooks, each editable's target, `PYTHONPATH` and the other import variables,
  and on any project file that would shadow a module loaded before the cell; all of it
  is re-checked before every lookup with a few hundred stats, so an install, a
  repointed editable or a new `orjson.py` in the project misses rather than replays.
  (#1587)
- **A scratchpad's cell starts with the same modules loaded on a warm worker and a cold
  run, and none of them is the project's code.** What the project and the scratchpad
  declare is imported first on both paths, less any dependency that loads code a run
  records (an editable sibling, or a package importing one), which the cell imports
  itself. A warm worker built before the environment changed, or before a project file
  began to shadow a module it loaded, is replaced when claimed. (#1588)
- **A scratchpad's run compiles a project module once per source, not on every run.**
  The code compiled from what a run read is kept under the source's hash and checked
  before it is loaded, so a 1.8 MB package imports in about 40 ms instead of 0.7 s, and
  a damaged entry is compiled again, never run. (#1589)
- **A scratchpad runs on this machine only.** A `# @worker` other than `local` in a
  scratchpad cell, or a default worker, is an error that keeps the cell from running,
  and registering a worker or connecting one over SSH is refused: a run elsewhere
  records nothing of what it read, so its key would miss an edited project file or
  module and could replay a stale result. (#1589)
- **A PyTorch cell saves through vestigo.torch.** `strata.checkpoint_files(step,
  write)` publishes what `write` leaves in an empty folder as one checkpoint of
  the run, each file its own version in vestigo's checkpoint layout, and
  `strata.restore_files()` returns the folder the checkpoint a run continues
  from (a resume or a branch) was written out to. `vestigo.torch.HostedRun(strata)`
  saves and restores the model and optimizer through them, so
  `vestigo.torch.Ledger.load` reads a cell's checkpoint outside Strata and a
  cell restores one `Ledger.run` wrote. The taxi dogfood's train cell uses it;
  run live, resume and branch end on the uninterrupted weights. Investigation
  09's T3. (#1327)
- **The ledger's URI scheme is a setting.** `vestigo` artifact and name
  URIs carry a per-process scheme (`vestigo.uris.set_uri_scheme`, default
  `vestigo`); Strata sets `strata` in its package init, so every persisted
  URI is unchanged. The package, released from its own repository, names
  nothing of Strata in messages, temp-file prefixes or test
  gates. (#1301)
- **Gate 1 on both backends, with the table leaf (ADR 002 E5).** Gate 1
  runs on PostgreSQL too (`tests/notebook/test_local_runs_postgres.py`, the
  integration workflow's Postgres step), and `NotebookSession` takes the
  ledger's SQL dialect at construction. A cell's structural node gets a
  `strata/table` leaf per table it read: the executor records a run's
  `# @table` and DuckDB catalog reads when it computes provenance, SQL cells
  record their lake reads, and every output the run stages carries them, so
  the graph answers which cells read a table and at which snapshot. (#1300)
- **A local cell run is an execution with checkpoints (ADR 002 E4b).** Every
  locally run Python cell now gets a build and an attempt in the notebook's
  ledger, its lease renewed by the server while the cell runs, and the
  provenance hash as the build's `computation_key` so the computation finds
  its build again. From the cell, `strata.checkpoint(**parts)` publishes an
  accepted checkpoint release without blocking the cell, `strata.restore()`
  returns the parts of the release the run continues from, and
  `strata.head(name, sequence)` points a named head at a checkpoint; the
  cell's stored outputs are the build's `final` release. A run that dies
  after a checkpoint (a crash, a cancel, a server restart) resumes from its
  latest checkpoint on the next normal run; a rerun starts fresh; `--init
  RELEASE` on `strata cell run` (`?init=` on the execute route) branches a
  new run from an accepted release under its own provenance key. The new
  `# @stochastic` annotation keeps every run's outputs beside the cache and
  never serves them. Prune collects checkpoint rows unless a head holds them
  or they are the newest of an open build. Gate 1 (ADR 002 §8) runs in
  `tests/notebook/test_local_runs.py` against the real harness and the warm
  worker. (#1299)
- **The ledger has releases (ADR 002 E4a).** A build is an execution, its
  attempts the tries that may write its bytes, and a release the event that
  makes a set of staged outputs current together: `vestigo.releases` adds
  `build_releases`, `release_references` and `release_authorities` (schema
  migration 14) with `release_id` and `computation_key` on versions and
  `occurrence` and `attempt` on builds. A `building` build accepts any number
  of `checkpoint` releases and stays building; its `final` release completes
  it. Acceptance is fenced on the attempt's lease and write window, ordered by
  sequence, and refused until every output's bytes are stored at the declared
  size, which on object storage is the only commit point. A resume opens a new
  attempt, fences the old one and abandons what it left unsettled; a retried
  acceptance returns the original release. The typed operations of the E0
  contract (`vestigo.operations`: `CheckBuildLease`, `AssertReferenceRevision`,
  `AssignAuthority`, `AdvanceReference`, `InsertAuditEvent`) run inside the
  acceptance transaction, in order, or not at all; a reference holds its
  release's outputs as a retention root. `checkpoint_output_key` and
  `run_output_key` derive the labelled output keys of §7.1. Gate 2 (ADR 002 §8)
  runs in the package suite on SQLite and PostgreSQL, and `BuildLease.tla`
  checks that only the lease holder's checkpoints are accepted. (#1298)
- **The ledger holds a structural graph (ADR 002 E3).** `vestigo.graph` stores
  content-addressed nodes (`nodes`, `node_inputs`, schema migration 13) under an
  identity scope derived from the tenant, with the `CGN1`/`CGD1` encoders the
  contract fixtures pin: `put_batch` writes a structure in one transaction,
  batch entries may name earlier ones by index, and `ancestors`, `dependents`
  and `topological_order` walk it with depth and size bounds on both backends.
  A version names the node that produced it (`definition_id`, `definition=` on
  `create_artifact`). Every cell output a notebook run stores now carries its
  cell's definition: one `strata/cell` node per run, its payload the executor and the
  defining params (what a run recorded about itself, such as its duration, is
  left out), one edge per upstream variable under the variable's name, fetches
  and datasets as leaves. Versions from before the graph get a
  `strata/cell-reconstructed` node with positional `input` roles when the
  upgraded store is first opened (`artifact/graph.py`; the per-store upgrade
  steps now live in `artifact/upgrades.py`). (#1296)
- **The ledger stands alone (ADR 002 E2).** `vestigo` imports nothing of
  Strata: blob credentials arrive as `BlobSettings`, the Arrow validator
  `verify_artifacts` runs is registered by Strata (`register_validator`), and
  what a version holds or requires is recorded in two new tables.
  `retention_roots` replaces `artifact_pins` (existing pins are converted by
  schema migration 12 and the old table dropped; the pin routes are unchanged),
  and `retention_edges` records what a version requires: an output folder's
  manifest requires its files, declared when the manifest is stored and, for
  folders stored before this release, when the upgraded store is first opened.
  Garbage collection protects the closure of the roots over those edges
  instead of reading manifests, and a folder whose files are gone reads as
  missing (`requirements_met`). The package suite runs in CI in a venv with
  only the ledger installed, and `ArtifactLifecycle.tla` models the roots and
  edges (`Artifact_Retention.cfg`). (#1295)
- **A strata-pool job names how long its machine stays warm.** `submit` and
  `POST /v1/jobs` take `hold_seconds`; the machine that runs the job keeps it
  as its cool-down until its next job, so a host can hold each tenant's
  machines for as long as that tenant's next job is worth waiting for. (#1257)
- **Read costs change with the credentials, while the server runs.**
  `PUT /v1/admin/notebook-credentials` takes `notebook_credential_read_cost`
  as a sixth setting, replaced with the others, and `GET` returns it, so a
  source a host connects mid-session brings its egress rate and a costly first
  read through it asks without a restart. The setting is required in every
  body, as paths and writers are, so a body that leaves it out is refused with
  `422` rather than clearing the rates. A rate that is not a number, or is
  negative, NaN or infinite, is refused with `422`, and at startup.
  (#1275, #1280)
- **`.strata/writes/index.json`: the files each cell wrote through its `rw`
  mounts.** For each cell, its last successful run's writes, one entry per
  mount with each file's path, size and sha256, plus when it ran and the
  principal it ran for, so a host lists what a source was written by without
  reading each cell's `__mount__<name>` record. A failed run or sync-back
  leaves the entry; a run that writes nothing, or deleting the cell, drops it.
  (#1276)
- **A cell's output folder over HTTP.**
  `GET /v1/notebooks/{session_id}/cells/{cell_id}/folders/{name}` lists every
  version of a `# @output_dir` folder, newest first, a failed run's marked
  `failed`, each with its files' paths, sizes and sha256 digests;
  `.../folders/{name}/v/{version}/files/{path}` streams one file with a
  `Content-Digest`. A crash's checkpoints can be downloaded, and with
  `STRATA_NOTEBOOK_KEEP_SUPERSEDED_VERSIONS` set, prune keeps a failed
  folder version until a later run stores a new successful version, and at
  least as long as the successful version it follows; it goes in the pass
  after that one does. A cache hit stores no new version, so it does not
  release a failed one. (#1277, #1285)
- **A DuckDB SQL cell reads a REST catalog that vends no credentials.** When a
  catalog's properties set `header.X-Iceberg-Access-Delegation` to something
  other than `vended-credentials` (empty, for a store without STS), DuckDB no
  longer asks the catalog to vend, and reads the tables with the catalog's
  `s3.*` keys (`s3.endpoint`, `s3.region` and `s3.path-style-access` too)
  whatever form the warehouse takes. Without an `s3://` warehouse those keys
  reach only the locations of the tables the query reads. (#1278)
- **A promoted output folder reads back as a folder.** `# @dataset` naming a
  `# @output_dir` folder in the registry binds the folder's `Path`, its files
  copied into the notebook's store, rather than a path to its manifest; and a
  published folder's `/p/{token}/archive.zip` holds its files under `folder/`,
  each with its own digest that `/p/{token}/verify` recognises. (#1279)
- **Each manifest input carries its size.** Every entry of a worker
  manifest's `inputs`, on the notebook's signed transport and from
  `GET /v1/builds/{build_id}/manifest`, carries `size_bytes`, the stored size
  of that artifact version, so a dispatcher can weigh a cell's inputs before
  it places the cell. An input whose size the store does not know, a version
  still being written, leaves the field out. (#1287)
- **One tenant's artifacts can be collected on that tenant's period.** A new
  `artifacts:gc` scope opens `POST /v1/artifacts/gc` to a caller that is not
  `admin:*`, and its sweep covers only its own tenant (the tenant header is
  required): `max_bytes`, `deleted_count`, `deleted_bytes` and `store_bytes`
  are measured over that tenant, and the tenantless rows every tenant shares
  are left alone. `admin:*` still sweeps the whole store, and may name one
  tenant with `tenant=` and add the tenantless rows with
  `include_tenantless=true`, which anyone else is refused (`403`). A version
  another tenant's name, pin, publication or build reaches is kept as before,
  and the scheduled sweep still covers the whole store. (#1288)
- **Request status, latency and storage errors in `/metrics/prometheus`.**
  `strata_http_request_duration_seconds{route}` is a histogram of each
  request's duration by route template, up to the response's last byte, so
  a stream is timed to its end. `strata_object_store_errors_total{operation}`
  counts the artifact store's S3, GCS and Azure calls that failed, by
  `put`, `get`, `head`, `list` or `delete`, including the ones a caller
  reports as absent or unknown; an object that is not there is not an
  error. (#1289)
- **strata-client reads an output folder from a server.**
  `client.download_folder(artifact_id, version, dest)` rebuilds a promoted
  `# @output_dir` folder's files in a new or empty directory over HTTP,
  checking each file's size and sha256, and leaves nothing there when one
  fails. `GET /v1/artifacts/{id}/v/{n}/files` lists a folder's files with the
  artifact holding each, gated as `/data` is; a file the folder's tenant does
  not hold is a `404`. `fetch` of a folder says to call `download_folder`
  instead of failing to read Arrow. (#1291)
- **`# @reads` for a name a cell reads where Strata cannot see it.** A name used only
  inside a string, as in `df.query("a > @mu")` or `eval("mu")`, is not a reference, so
  a run did not load it and the cell failed. `# @reads mu sig` makes the names
  references: the cell gets them from the cells that define them, and is stale when they
  change. A run that fails on such a name (`NameError`, or pandas'
  `UndefinedVariableError`) now says to add the line. (#1733)
- **A pandas `query` or `eval` expression's names are the cell's inputs.** In
  `df.query("a > @mu")` or `df.eval(...)` with the expression written in the call,
  each `@name` is read as if the cell named it in code, as are the names of a top-level
  `pd.eval("x + 1")`: the cell gets `mu` from the cell that defines it, its key
  includes it, and it is stale when `mu` changes. A function that queries, shared with
  a later cell, gets the name too. `# @reads` is left for an expression built as the
  cell runs. A cell with such a query runs once more after the upgrade, since its key
  now holds those names. This is the first entry of `strata.notebook.integrations`,
  one package per library. (#1742)
- **plotly, altair and other HTML outputs.** A value with `_repr_html_` or
  `_repr_mimebundle_` (plotly, altair, great_tables, a pandas Styler, an xarray
  Dataset, a scikit-learn pipeline) now shows its page, interactive, where it used to
  show `<Figure object>`. The page runs in a sandboxed frame with an opaque origin, so
  its script reaches nothing of the notebook, and the server refuses its writes. An
  HTML export frames it the same way; the TUI and a markdown export say where to see
  it. (#1735)
- **HTML results on a published page.** A published plotly, altair or great_tables
  output shows in a sandboxed frame on its page and in its archive, where it used to be
  a download. One that loads from other hosts (plotly's and altair's CDNs) names them
  and waits for the reader to load it, so opening the link still contacts no one else.
  (#1736)
- **Lineage links a fetch or a mount to the dataset its cell names.** (#1927)
- **An `@each` or `@per_variant` cell says how many of its runs are done.** "3 of 10 done"
  and the ones that failed, also on a page opened mid-run, in place of a chip for each. A
  cell's header no longer repeats its annotations, and a long line of code no longer slides
  over the line numbers. (#1927)

### Changed

- **The notebook UI has a new look, and an outline beside the cells.** The outline has a
  layer for each cell, as tall as its share of the run time and filled by its state; click
  one to go to the cell, or fold it to a strip. A healthy cell no longer has a colored
  border: color now means a cell is working or needs you. A cell's name is its title, prose
  sits on the page, and a table is as wide as its columns need. The home page leads with
  your notebooks, and with the samples when there are none. The fonts ship with the app, so
  opening it no longer asks Google Fonts for them. (#1911)
- **The Iceberg row-group cache runs on the `recondo` package.** Storing a row group is
  about 2 to 5 times faster on Linux and macOS, since a put no longer waits for the disk
  to flush. After a power loss the cache drops what it stored in the last minute before it
  instead. Windows gives it no way to notice one, so there a put still flushes. The cache
  directory's layout is new (`v8`), so the first server start after the upgrade removes
  the old entries and scans read from storage once. `STRATA_MAX_CACHE_SIZE_BYTES` now
  counts the disk blocks that entries and their metadata files take. (#1899)
- **The row-group cache evicts the row groups read longest ago**, not the ones stored
  first, so one that is read all day no longer goes before one read once. A read is
  recorded at most once a minute. (#1902)
- **A Python cell's run on an HTTP worker holds a build in the notebook's ledger, as a
  local run does.** Its outputs are that build's final release, and while it runs, a
  second run of the same computation is refused as "already running" instead of being
  sent to the worker too. A run whose worker is lost after an accepted checkpoint stays
  resumable. (#1892, part of #1779)
- **A scratchpad's earlier attempt retires after a day.** An unnamed cell nothing reads,
  every variable of which a later cell that ran defines again, now retires after one day
  unused instead of 14 (`STRATA_NOTEBOOK_SCRATCH_RETIRE_DAYS`, if fewer). Variants are
  never taken for attempts. (#1856)
- **`strata run` no longer loads the server app to word a message.** Each cell's spec
  carries why its ambient `strata` client may find no server, and working that out
  imported `strata.server`, building the whole app, in a process that serves nothing.
  It now looks only when this process has loaded the server, which takes about 0.45 s
  off a `strata run` whose cells are all cached. (#1849)
- **A `strata run` or `strata cell run` process starts and ends faster.** The CLI no
  longer loads FastAPI: the two worker-protocol constants it needed moved out of the
  worker's HTTP app to `strata.notebook.executor_protocol`, and a session asks whether a
  run is active without importing the WebSocket module where nothing loaded it. Once a
  run is done, the process does what a normal exit does (threading's exit hooks and a
  wait for working threads, every exit handler, a flush of its output, exit 120 if that
  fails), then exits without finalizing the interpreter, which took about 0.24 s of a
  cached run. Other `strata` commands, and `strata.cli.main` called in-process, exit as
  they did. (#1850)
- **The scratchpad never syncs a project's environment.** A scratchpad attached to a
  uv project ran `uv sync --inexact` there whenever uv said the environment was behind,
  which in a pandas checkout reinstalled the editable pandas in a build environment uv
  then deleted, breaking every later import. Now an environment that is behind runs as
  it is, and `run`'s result says to run `uv sync` in the project (`environment_note`);
  one that does not exist yet is refused with that command, and nothing is created.
  (#1824)
- **With a harness user, a run's outputs are copied out once, off the event loop, and
  each input is one shared copy.** With `STRATA_NOTEBOOK_HARNESS_USER` set, every output
  was read back whole into the server's memory, then written to the store and hashed on
  the event loop, and every cell got its own copy of every input: 2.9 s and 2.8 GB of
  memory for the producer of #1717's frame, and 2.5 s plus a copy on disk per consumer.
  The server now copies each output out of the run directory in a worker thread,
  hashing it in the same pass, and renames that copy into the store; a value a cell
  hands back unchanged is copied from the stored version it was given. Each upstream
  value is written once per session into the notebook's `.strata/shared_inputs/`,
  readable by the harness user's group and by nobody else, never writable (`0440`), and
  every run's input is a link to it, so a cell still cannot change a value after its
  digest is recorded; the copies go when the session closes, or after a crash in the next
  sweep of dead run directories. Python and R cells, loops, cell tests, the inspect REPL
  and Run All read upstream values this way, off the event loop; a run's other inputs
  (`@dataset` files, an upstream's output folder, a loop's carry, an `@each` item) are
  still its own copies. An R cell run as the server's own user now renames its outputs
  into the store, as a Python cell does. A stored output is flushed to disk once, when
  it is made current. (#1846)
- **A single cell run hashes, syncs and finalizes its outputs off the event loop.** A
  run's outputs were hashed, synced to disk and made current on the server's event loop,
  so every session's frames and requests waited on one cell's output: about 2.5 s of
  hashing plus the sync for a 2.8 GB frame in #1717's measurement. That work now runs in
  a worker thread, as Run All's does; the cell still shows ready only once its outputs
  are current and on disk, and a cancel meanwhile waits for them. (#1823)

- **A batch keys a cell with no `@table` without importing the Iceberg catalog.** Every
  batched cell, cache hits included, imported it to build an empty table list: about
  1.3 s of a five-cell all-hits `strata run` in #1816's measurement. (#1822)

- **Run All's batch stores each output once, and makes it final while the next cell
  runs.** A batched cell's outputs were read back, written to the store again with an
  fsync, and hashed before the next cell could start: 11.6 s for a 2.8 GB frame in
  #1717's measurement. Run as the server's own user, the batch now keeps its files
  beside the store's, renames each output in, and hashes it, syncs it and makes it
  current in the background, in the order the cells ran, while the cells after it run
  on the value in memory. A cell shows ready once its outputs are current. When one's
  outputs cannot be kept, it fails, and the cells that read it keep nothing and are
  blocked; the others keep theirs, as they ran once. A `# @nocache` cell's outputs are
  hashed as they are stored, since the next cell keys on their digest. Strata pins
  vestigo 0.9.1, whose adopt can defer its fsync. (#1799)

- **A loop cell stores each iteration's carry once.** Each iteration read its carry file
  whole, wrote it to the store again and hashed it twice, then the loop read the final
  carry back and wrote a second copy for the cell. Run as the server's own user, the
  iteration's files now sit beside the store's, each carry is renamed in and hashed
  once, and the cell's copy is a clone of the last iteration's blob (a copy where the
  filesystem cannot clone). A harness user's files are copied out and hashed in one
  pass, never held in memory. The loop's other outputs are taken from the final
  iteration only: one that iteration left unsaved no longer keeps an earlier
  iteration's value. (#1815)

- **A loop cell's iterations start in warm processes.** Each iteration started a cold
  harness, which loaded the interpreter, the harness and the notebook's dependencies
  again every time. An iteration now runs on a warm pool worker when one is ready, a
  fresh process as before with its imports already loaded, and falls back to a cold
  start when none is. The worker evaluates `@loop_until` where the cold harness does, in
  the body's window. A warm worker no longer gives a run a checkpoint channel its host
  does not read: `strata.checkpoint` in a loop iteration refuses, warm or cold, where a
  warm run dropped it. (#1795)

- **A single cell run's files sit beside the notebook's store, so a stored output is
  renamed in, not copied.** A Python cell run as the server's own user kept its files in
  the system temp directory, often another filesystem (tmpfs on Linux), where the rename
  into the store falls back to a copy. They are now in the store's `runs/` directory, each
  held by a lock while its run lasts; opening the notebook under a server, and `prune`,
  remove those whose lock a crashed process let go. Batched runs (Run All, `strata run`)
  still copy: a later cell in the batch can restore an input from its file. (#1770)
- **`strata run` serves a cell's ambient `strata` client.** A cell that scans a
  `# @table` with `strata.materialize` or reads an artifact through `strata` failed
  under `strata run` with no server to reach. In a notebook where a cell uses `strata`,
  `strata run` (and a local `strata cell run` or `strata cell test`) now starts a
  server before its cells run, a child process on a loopback port of its own that ends
  with the run, unless the configured one answers, so the notebook runs headless as it
  does in `strata-notebook`. Personal mode only; under a service-mode config, or when
  that server cannot start or ends, the cell fails saying why.
  (#1775)
- **The server prunes the stores of the notebooks it has open on its GC interval.** A
  notebook left open for days was pruned only when opened again; now every
  `STRATA_ARTIFACT_GC_INTERVAL_SECONDS` (hourly in personal mode) each open notebook's
  store gets the prune an open runs, once per notebook and one notebook after another,
  not started while a cell runs on it. No prune, an open's included, starts on a store
  whose last one is still going. (#1773)
- **A local cell's input is the store's file, not a copy of it.** Where cells run as the
  server's own user (no harness user), a run's directory beside the store holds a hard
  link to each input's file, so staging it moves no bytes. A prune meanwhile cannot take
  it from the cell; its space comes back when the run ends. A harness user's run, and
  Windows, still copy. (#1772)
- **A cell's Arrow input is memory-mapped, not read.** A single-batch table's buffers
  are the input file's pages, so it loads without a second copy in memory (a multi-batch
  one is still combined onto the heap). An input's file is now `<name>.in<ext>`, never the
  file an output of the same name is written to: a cell that reassigns its input
  (`t = t.append_column(...)`, a loop's carry) would truncate the file under the table it
  is reading. A worker names its inputs so whatever server asks, and a value rebound to
  itself (`model = model.eval()`) is stored from its input. (#1771)
- **A cell's output is moved into the store, not read back and written again.** After a
  local Python cell runs, each output file it wrote was read whole into memory and
  written to the store with a second copy and fsync, which for a 19.6M-row frame cost
  about 9 s before the next cell could start. When the cell ran as the server's own user
  (every `strata run`, and a personal server without `STRATA_NOTEBOOK_HARNESS_USER`),
  the file is now renamed into the store and hashed as it is read once. It is checked as
  before (no link, one hard link). A cell run as a separate harness user, a batched
  cell, a `@write_table` value and a value the cell also displays still copy. (#1768)
- **`strata run` batches cells as the UI's Run All does.** Consecutive cells that can
  share a process run in one harness and pass values in memory, instead of each cell
  starting its own and loading its inputs from the store; a notebook whose cells hand a
  19.6M-row frame down took 70.8 s against Jupyter's 6.8 s, most of it reloading the
  frame per cell. The order, the report, `--force` and the exit codes are as before. In
  the UI too, a batch is bounded by its cells' timeouts together rather than a flat ten
  minutes, a cell that cannot be prepared (a provenance error as well as a mount) fails
  alone instead of the whole batch, and a cell reading it is blocked rather than run on
  its last value. (#1767)
- **A cell's Arrow input is no longer decoded as text first.** The reader checked for
  the JSON table fallback by reading the whole file as UTF-8 before it read the stream.
  It now looks at the first byte, and a 160 MB pandas input loads in about a third of
  the time. Part of #1718. (#1756)

- **The home page's animation shows a coding agent at work.** Asked to plot CO₂ at Mauna
  Loa, the agent writes and runs cells through the `strata` CLI, reads a `KeyError`,
  fixes the one line and reruns only that cell, plots, and sums up from the numbers the
  cells printed, while a browser on the same notebook follows. Its words are scripted in
  the capture; its commands, their output and the browser are real.
  `scripts/capture_web_agent_drive.py` records it, and needs the network for NOAA's data.

- **An example's docs page is the notebook as it ran.** It opens with the README's
  first lines, then shows every cell with its outputs (tables, charts, printed text), then
  the README's notes under "About this example". The outputs come from a run that
  `scripts/capture_docs_shots.py --only examples` records in `docs/assets/examples/runs/`,
  so the docs build runs nothing; a page whose example changed since, or that needs an API
  key, R or Docker to run, shows the code only and says so. The export's
  `ExportOptions` gains `include_readme` and `max_table_rows` for this.

- **The docs have an Examples tab.** It opens on the gallery and lists every example's
  page in its sidebar, grouped as the gallery is; it was one entry under Get started, and
  the example pages were in no menu. Each example's README is titled with its notebook's
  name, so the page, the menu and the app say the same thing; `markdown_showcase` has a
  README for the first time.

- **Example notebooks are named for what they make.** "Hill Climb Loop" is now
  "Hill-climb Himmelblau's function, one cached step at a time", "Pandas Basics" is
  "Filter, group, merge and pivot a sales table", and so on for every example; the folder
  names stay.

- **Open a sample is a gallery.** Each bundled sample is a card with what it makes (the
  docs gallery's picture, which ships in the wheel), a line on what it shows and how long
  its first Run All takes. `GET /v1/notebooks/samples/{name}/thumbnail/{theme}` serves
  the picture, and `GET /v1/notebooks/samples` adds `first_run_seconds`.

- **The gallery's cards show each example's result, not its editor.** A card's picture
  is the example's chart, table or report on the docs theme, over a band in the
  example's own color; an example with no output shows its main cell's source.
  `scripts/capture_docs_shots.py --only examples` draws them.

- **Strata installs and runs from pipx, pip and conda, not only `uv tool install`.**
  `strata-notebook` depends on uv (0.12 or 0.13) and runs that uv for every notebook
  environment, whatever is on `PATH`; `STRATA_UV` names another. The startup guard no
  longer asks for an environment uv made, only for a uv it can find. A project the
  scratchpad attaches to runs the uv on `PATH` first, since that uv wrote its lock. Any
  environment that installs Strata now holds a `uv` binary beside it. The Infisical SDK
  moved to the `infisical` extra: install `strata-notebook[infisical]` to keep the
  provider. (#1618)

- **A removed cell's values are collected after 30 days unused.** Removing a cell
  released nothing, so its outputs survived every sweep. The sweep run when a notebook
  opens now takes every output of a cell no longer in `notebook.toml` once it has gone
  unused for 30 days, values orphaned before the upgrade included; a name, alias, pin,
  publication, running build, or a current value built from it still keeps it. (#1478)
- **The ledger is vestigo 0.7.0, from PyPI.** It includes the vestigo entries
  below. On SQLite a store keeps its connections open between
  calls and reuses them, where every call opened one: a lookup on a store nobody else
  had open took 0.7 ms and takes 5 µs. Finding a computation's open build reads an index
  on its key and state (9.6 ms with 50000 open builds, now 0.006 ms), and checking which
  checkpoints a build can drop is no longer quadratic in its checkpoints. Its migration
  20 replaces an index: the first 0.12.0 process to open a store builds it, and an
  earlier Strata then refuses the store, so every process on it upgrades together.
  (#1602)
- **The ledger is vestigo 0.9.0.** A version number is never handed out twice, a
  deleted one included, and a version is finalized ready only once its bytes are
  stored. Lease decisions read the database's clock, not each host's, and a delete,
  a promotion, a cleanup and an alias change each take the locks their checks need.
  Its migrations 21 and 22 key a staged import's bytes by their own staging and add
  the table that remembers each id's highest deleted version: the first process on
  this release upgrades the store, and an earlier Strata then refuses it. Stop every
  writer for the upgrade. (#1737)
- **The ledger is vestigo 0.10.0, which stores equal bytes once.** A cell value whose
  bytes another value of the notebook already stores, a forced rerun's or a second
  variable holding the same object's, reads those bytes instead of keeping a copy,
  checked by hashing both. Each keeps its own lineage and retention, and the bytes go
  with the last value reading them. A remote cell handed object-store URLs
  (`artifact_presigned_urls`) reads such an input, and a duplicate build's, under the key
  its bytes are stored at; it was signed its own, which holds none. A lapsed lease
  stays lapsed when a host's clock steps back. Its migration 23 records which values
  share bytes, and its locks moved to new keys, so stop every process running an
  earlier Strata on a store before the first process on this release opens it. (#1852)
- **A scratchpad's daemon starts as the session opens.** In a project that already has a
  scratchpad, `strata mcp` starts its daemon in the background when the agent's session
  lists its tools, so the first `run` no longer waits about 4 s for it; a call made
  meanwhile waits for that start. A project with no scratchpad, or a client that only
  connects, still starts nothing until a tool call. (#1600)
- **A scratchpad's first call takes half the time.** Its daemon no longer
  loads the scan plane (Iceberg, Parquet, pandas) at start: a server started for a
  scratchpad builds its planner and cache on its first scan, and skips the warm-up and
  cache warm jobs only a scan server needs. Other servers start as before. The
  scratchpad's environment links its files from uv's cache (`UV_LINK_MODE=hardlink`, a
  setting of your own winning), as uv does off macOS: there uv clones them, and macOS
  checks each new binary on its first load, 2 s of the first cell. On a Mac, a first
  call's median went from 4.3 s to 2.3 s. (#1583)
- **A scratchpad belongs to the project a command runs in, not to its directory.** `strata
  mcp` and the `strata scratch` commands serve the scratchpad of the nearest directory at
  or above where they run that holds a `pyproject.toml`, searched no higher than the git
  root or the home directory, whichever is nearer, so an agent started in `src/` uses the
  project's scratchpad. With none found, the repository is the project (never the home
  directory), or outside one the directory itself; a notebook directory is never one.
  `--root DIR`, or `STRATA_SCRATCH_ROOT`, names it instead. (#1584)
- **A scratchpad keeps every variable its cells define.** A notebook stores a variable
  only once a cell downstream reads it, so an agent that loaded data in one cell and asked
  about it in the next ran the load twice: the first reader reran the cell that made it.
  A notebook whose `notebook.toml` says `scratchpad = true`, as `strata scratch`'s does,
  keeps them all, best-effort, in single runs and Run All alike: a def or class as its
  module export, never as a pickle, and one that cannot be exported is left for its first
  reader to rerun. A stochastic run, an `@each` instance or a variant keeps only what is
  read, since no later key finds the rest. Plain notebooks are unchanged. (#1579)
- **A scratchpad daemon another Strata version started is replaced only when idle.** One
  with a request open, a socket open, or a run, build or warm job in flight serves the
  call as it is, and the call's result has a `note` saying so; `strata scratch start`
  prints it. The bridge asks again on each call until it is idle, then replaces it.
  `GET /health/busy` says whether a server has work besides that request. (#1575)
- **A notebook with many cells does less work per edit and run, and the CLI starts
  faster.** A staleness pass reads `uv.lock` once rather than once per cell, and parses
  it only when its content changed; on Python 3.13 and later `runtime.json` is written
  about 4 times faster; `strata` no longer imports the notebook server on start.
  `strata.notebook` re-exports nothing: import from its submodules (`display`, `models`,
  `parser`, `routes`, `session`, `writer`). (#1557, #1559)
- **A SQL cell on a SQLite or DuckDB file reopens ready when the database is unchanged.**
  Under the default `fingerprint` policy a reopened cell read idle, and the cells reading
  its result stale, until it ran. The staleness pass now makes the probe a run makes, on
  a local file with no lake, and the cell reads ready when the database is as its run
  left it and stale (external) when it changed, after which it is not probed again until
  it runs. Other drivers still open idle: their probe is a query over the network.
  (#1548)
- **A relative local mount path is under the notebook's directory.** `# @mount shared
  ../shared ro` resolved against the server's working directory, so it named a different
  folder depending on where the server started, and a SQL cell's DuckDB view read it from
  there too. Now it is the folder beside the notebook, for Python, R and SQL cells, and
  the key holds the path as written, so two checkouts of a notebook key the cell alike.
  `strata new --project-mount` writes its mount as `..` for the same reason. A mount
  holding a notebook is not keyed by that notebook's `.strata/`, `.venv/` or `work/`,
  which every run writes, and a bare path no longer warns of an unsupported scheme.
  A relative mount sent to a remote executor is refused before it is sent, as a
  `file://` one was. (#1502)
- **A local package installed from a path is part of every cell's key.** `uv.lock`
  records a path dependency (`uv add --editable ../mylib`) by its path alone, so an edit
  to the library served each cell the result computed from the old code. Now an editable
  package's import roots enter by content, through `.strata/hashes.sqlite`, and editing
  the library makes every cell stale with no sync needed; an edit while a cell runs
  keeps that run's outputs for that run only. One installed without `--editable` counts
  by what the last sync installed. Notebooks with such a package run
  each cell once after the upgrade. (#1499)
- **A read-only local mount, and each `@each` item over one, is keyed by its files'
  content.** Before, it was keyed by each file's size and modification time, so a
  rewrite that kept both (`rsync -t`, `cp -p`, an archive extracted again) served the
  old result, and a `touch` or a `git checkout` of an unchanged file ran the cell
  again. A file's digest is kept in `.strata/hashes.sqlite` while its stat holds, so an
  unchanged mount is not read again. The staleness check reads at most 64 MiB of files
  it holds no digest for. The key changes, so each such cell runs once after the upgrade. (#1481)
- **A local mount too large to hash during the staleness check is hashed in the
  background.** The cell shows stale with "Checking mount `raw`" until the hash is done,
  then ready again if its files did not change, without a run. A run in the meantime
  waits for that hash rather than reading the files a second time. (#1482)
- **A local mount's hash shows its progress.** A cell whose local mount is being hashed,
  by a run or by the background check, shows "hashing raw · 3.2 GB of 50.0 GB" until it
  is done. Over the WebSocket this is the new `cell_mount_progress` frame. (#1483)
- **A SQL cell's database or mount that changed while the query ran is not cached.**
  The key is taken from the probes before the query, so a commit or a new file during
  the query was cached under the old key and served once the database was put back.
  Now the probes run again after the query, and a DuckDB lake connection's mounts are
  fingerprinted again; if one moved, the result is keyed on its rows, as for a table
  named at run time, and the console says what changed. A DuckDB database's token no
  longer holds the process's memory use, which another connection to the file moved, so
  each DuckDB cell runs once after the upgrade. (#1498)
- **A SQLite database is keyed by its content.** A SQL cell over one was keyed by the
  file's size, modification time and header change counter, so a database replaced by
  one of the same size with the old mtime kept (a restore, `cp` then `touch -r`) served
  the old result, and a `touch` ran the cell again. Now it is the sha256 of the file and
  its `-wal`, kept in `.strata/hashes.sqlite` while their stat holds (on Windows a
  rewrite in place that restores the mtime is still not seen). A file past 64 MiB is
  keyed by its stat instead, ctime included, so a database written all the time is not
  read before every run. The key changes, so each such cell runs once after the
  upgrade. (#1494, #1497)
- **A run whose local mount changed while it ran is kept for that run only.** The cell
  reads the live folder, so a file written during the run gave outputs its key did not
  describe, and putting the file back later served them as a cache hit. Now each
  read-only local mount (and an `@each` instance's item) is hashed again after a good
  run. If a file moved, the outputs are kept as a `@stochastic` run's are, the cell
  stays stale and says that mount changed, and its console names the file. A batched
  `@stochastic` cell in Run All now keeps every run too, as a single run does. (#1495)
- **A new SQL cell is saved as `.sql`, a new prompt cell as `.prompt`.** Both
  used to get `.py`, so linters and editors read SQL and prompt text as broken
  Python. The language still comes from `notebook.toml`, so existing cells keep
  their files and their cached results. The examples' cells are renamed. (#1474)
- **Breaking: every `[[cells]]` entry in `notebook.toml` needs a `language`.**
  It used to default to `python`, so a hand-written `.sql` entry that left it out
  ran as Python and failed with a syntax error. A notebook with a cell that has no
  `language` now does not open, and the error names the cell. Strata has always
  written the key, so only hand-written entries are affected. (#1474)
- **Breaking: a SQL cell's annotations are SQL comments, `-- @key value`.** `#` is no
  comment in any SQL driver, so a `# @sql` line left the file invalid SQL, a `-- note`
  above it turned every annotation off, and a `#` comment in the query failed at the
  database. A SQL cell now reads its leading `--` block, and a `# @key` line in one is
  an error that names the line. Changing `#` to `--` in an existing cell does not run
  it again: its key covers the query and what the annotations say, not how they
  are written. SQL cells act on `@sql`, `@cache`,
  `@nocache`, `@name`, `@after` and `@mount`, listed in the SQL annotation reference;
  any other annotation on one is a warning. (#1474)
- **A prompt cell no longer sends text it could not fill in.** Before, anything
  the template could not evaluate (`{{ x | upper }}`, `{% if x %}`, `{{ x['k'] }}`,
  a name no cell defines) went to the model as written, and the paid answer was
  stored as a success. These are now errors that keep the cell from running
  (`prompt_template_invalid`, `prompt_input_undefined`), or that stop it before
  the call when only a run can tell (`{{ x.y }}`). `\{{` and `\{%` write the
  characters themselves. (#1461)
- **A prompt cell reads a Python object as its `str()`.** It used to see a
  placeholder. The value is loaded in the notebook's environment, never in the
  server, and an object with no text of its own (a default repr holding an
  address) or no text form at all (an R object, a folder) fails the cell before
  the call. (#1461)
- **cellgraph 0.5: a fan-out cell's imports reach a plain cell as themselves.** Strata
  now needs `cellgraph>=0.5,<0.6`. A name a `# @per_variant` cell binds only by an
  import at its head (`import math`) reaches a plain downstream cell as the module,
  where it was a `{variant: module}` dict that failed when called (#1705). The graph
  fixes that come with it: every member of a sweep group that reads the group's own
  name (`x = x + 1`) reads it from before the group, where only the first did; a
  reader between two sweep groups that make the same name reads the earlier one,
  where a spurious cycle blocked it; a seeded `@per_variant` cell chains; the DAG
  lists one edge per wired name. A cell's key changes only where these fixes change
  what it reads (a fan-out upstream read from another cell is keyed by its
  instances), so other cells stay cached. (#1741)
- **cellgraph 0.4: every cell runs once more after the upgrade.** Strata now needs
  `cellgraph>=0.4,<0.5`. Its keys hash exactly what they cover, with each upstream
  output tagged by kind, so every cell's key changes once and each cell runs again
  on its next run; after that it is cached as before. The fixes that come with it:
  a sweep reader's key no longer changes when a later cell defines one of the
  members' names, and a sweep instance's key leaves out the other variants'
  outputs. An R cell is keyed as a Python cell is, so changing only `@timeout`,
  `@name` or another annotation that is not in its key no longer reruns it. On
  Python 3.14, a cell with a top-level `await` no longer loses every name its
  functions read. Running an inactive variant fails, saying to make it active:
  what it reads depends on which member is active. (#1475)
- **`notebook_state` and `environment_job_finished` have typed payloads.** With them every
  frame the server sends has a model, and the generated TypeScript describes the cell view a
  client receives. The frames carry the same keys and values as before. (#1472)
- **`cell_output` and `cell_error` have typed payloads.** Both are validated where they are
  sent, and `frontend/src/types/ws-payloads.generated.ts` describes them. An entry of `outputs`
  or `displays` keeps fields the server does not know, since the harness that wrote it may be a
  worker on another version. (#1471)
- **A cell's input is cloned from the store where the filesystem allows it.** A local blob
  reaches the harness as a copy-on-write clone (APFS, btrfs, XFS with reflinks), which takes
  no time and almost no disk until something writes to it, and a write never reaches the
  store. An output folder's files, a loop's carry and a resumed run's files clone too, and a
  loop digests its carry when storing it instead of reading it back each iteration. Anything
  else, another filesystem or an object store, is copied in chunks as before. (#1443)
- **A cell's header names its worker only when that says something.** A code cell on the
  local default and every markdown cell lose the `worker: local` badge. A cell that names a
  worker keeps it, and so does every code cell when the notebook's default is remote.
  (#1445)
- **The figure in a cell's header says what it measures:** `ran in 3.7s` for a run and
  `loaded in 36ms` for a cache hit. (#1446)
- **The notes panel shows plain text.** A note's title and preview drop their markdown, so
  `Press **Run All** again` reads `Press Run All again`. (#1447)
- **The `pandas_basics` sample opens without a warning.** Its computed columns go in a new
  frame, `orders`, instead of redefining and mutating `sales`. (#1448)
- **A table's toolbar fits a phone.** Below about 600px, Stats, Filter, CSV and Parquet
  collapse into one menu, so the search box keeps its width. (#1450)
- **The home page's cards fit their labels.** The column is wider, so each label and hint
  takes one line; on a narrower page the cards wrap instead. (#1451)
- **The docs read more consistently.** `strata tutorial caching` is step 1 of Your first
  notebook, every nav title matches its page's heading, headings use sentence case, and the
  landing page's title is styled. (#1449)
- **A wrapped line in a markdown cell no longer breaks.** Markdown cells and `Markdown(...)`
  outputs now join wrapped source lines into one paragraph, as CommonMark, GitHub files and
  Jupyter do. A notebook that relied on a single newline for a line break renders differently:
  end the line with two spaces or a backslash to keep the break. (#1442)
- **The docs are reorganized into five tabs: Get started, Guides, Concepts, Reference and
  Deploy.** The home page is now a landing page, and its highlights moved to a Features
  page. The two longest pages are split, one per cell kind, and annotations gain a
  one-screen index. Old URLs, with their anchors, still arrive at the same heading. (#1411)
- **The docs look like the app, and publish themselves for agents.** The theme uses the
  app's blue, diamond and JetBrains Mono. Installation now comes first under "Start here".
  Each page is published as Markdown beside its HTML, with a **Copy page as Markdown**
  button, and `llms.txt` and `llms-full.txt` are built with the docs. Links now use
  `bearingresearch.com/strata`. (#1408, #1409)
- **README, repo metadata and `CONTRIBUTING.md`.** The README leads with coding agents and
  drops the long feature list, which stays in the docs. Package URLs use
  `bearingresearch.com/strata/`, and there is now a `CONTRIBUTING.md`. (#1403)
- **A quieter notebook chrome.** Artifacts, Logs and Delete Notebook move to a `⋯`
  menu, and below 1280px wide Rerun All, App and shortcuts join them, so the top bar
  stays on one row. The personal-mode chip is gone, and a dot with a tooltip replaces
  "Live". The DAG drawer opens collapsed unless you left it open. The sidebar panels
  sit under a collapsed "Notebook settings", and a mount, a remote worker or an
  environment job in progress or failed brings its panel out. With neither, the sidebar
  shrinks to a thin rail and the cells take its width. A typical cell header is
  one row, with `leaf` and the execution method in the status dot's tooltip. DAG edge
  labels no longer overlap. (#1395)
- **An edited cell reads stale, and undoing the edit brings it back.** A cell
  that ran and was then edited read `idle` while it went on showing that run's
  output. It now reads `stale · source changed`, and reverting the edit returns
  it and the cells below it to `ready`, shown as cached. (#1397)
- **One icon set.** The UI's icons are SVGs from Lucide, not emoji and Unicode glyphs
  that render differently per OS, and every icon-only button has an accessible name.
  (#1398)
- **A cell's inputs no longer pass through server memory.** An upstream value streams
  from the store into the run in 1 MiB chunks, so a 1 GB frame adds about 1 MB to the
  server's memory instead of 1 GB, per consuming cell per run. (#1383)
- **DuckDB 2.0.** Strata now needs `duckdb>=2.0`. DuckDB 2.0 also applies its
  file-access lockdown to a catalog's HTTP requests, so a confined SQL cell in
  service mode may now reach its catalog's endpoint, and no other URL. SQL cells,
  `duckdb_sql@v1` and the client's DuckDB integration fetch Arrow through
  `sql()`, which holds the rows once. With 2.0, `register_strata_scan` refuses a
  connection with an unfinished result, as DuckDB does. (#1373)
- **A cell's keys come from cellgraph.** A cell's provenance hash is now
  computed by cellgraph, over the same inputs as before, so a cell that was
  ready stays ready. One exception: a cell whose `@table` lines name the same
  table twice counts it once, so it runs once more after the upgrade. (#1360)
- **The notebook's analysis runs on cellgraph.** Annotations, the names each
  cell defines and reads, the DAG and annotation validation now come from
  [cellgraph](https://github.com/bearing-research/cellgraph), a new runtime
  dependency (`cellgraph>=0.4,<0.5`). The diagnostics and the DAG are the same as
  before; with cellgraph 0.4 every cell's key changes once (above). (#1358)
- **Staleness is faster outside the server.** The CLI, the TUI and the MCP
  server read the config from disk, and a staleness pass read it twice for
  every cell. It is now read only for a cell with a mount, a table or SQL, so
  a pass over a 300-cell notebook takes milliseconds instead of seconds. (#1356)
- **Annotation validation is faster on large notebooks.** The module-export
  check scanned every other cell for each name a cell reads and rebuilt every
  cell's export plan on each pass. It now reads each unchanged cell once, so a
  pass over a 300-cell notebook takes about a quarter of the time. The
  diagnostics do not change. (#1355)
- **`@stochastic` with `@nocache off` stops its cell.** `# @stochastic`
  implies `# @nocache`, and an explicit `# @nocache off` in the same cell, in
  either order, is now the error `stochastic_nocache_conflict` on the
  `@nocache off` line, so the cell does not run and its dependents are
  skipped. Before, a later `@nocache off` turned caching back on for a cell
  whose runs are samples. No annotation keys change. (#1350)
- **A markdown cell reads only `@app`.** A markdown heading is a `#` line,
  so `# @after <id>`, `# @variant <group> <name>` or `# @per_variant` at the
  top of a markdown cell was applied: it added an ordering edge or put the
  cell in a variant group. Every `# @` line there other than `# @app` is now
  prose, with no effect and no diagnostic. `# @app hide` still keeps the cell
  out of the app view. No annotation keys change. (#1349)
- **A `start_from` seed is the only input for a loop's carry.** A loop cell
  with `# @loop start_from=<cell>@iter=<k>` whose body also reads the carry
  was wired to the carry's latest ordinary producer as well as the seed, so
  editing that unrelated cell reran the fork and its hash was in the fork's
  key. The seed is now the carry's only edge, with no fallback when the seed
  is invalid: a seed that is not an active cell defining the carry is
  `loop_start_from_unknown`, which stops the cell. Such forks lose an input,
  so their keys change once and they rerun once. (#1345)
- **An `@after` that names no cell stops its cell.** `# @after <id>` where
  the id names no cell (`after_unknown_cell`) or a variant that is not
  active (`after_inactive_variant`) is an error, so the cell does not run;
  before, the id was dropped and the cell ran without the ordering it asked
  for. An inactive variant no longer gets the edge. An id that names the
  cell itself is a warning (`after_self`) and still adds no edge. No cache
  keys change. (#1344)
- **An annotation that cannot be read stops its cell.** A known directive
  whose value does not parse (`# @timeout soon`, `# @mount data` with no URI,
  an empty `# @worker` or `# @after`, `# @nocache maybe`, `# @per_variant a b`,
  `# @temperature hot`, an unknown `# @loop` or `# @sql` parameter, ...) is an
  error diagnostic, and a cell with any error diagnostic no longer runs: it
  fails with the first one's code and message before anything is staged, on
  every path (single run, cascade, Run All, `strata run`, the API and MCP),
  and the cells that depend on it are skipped. Before, the directive was
  dropped and the cell ran, and was cached, as a computation other than the
  one its source declares. The `*_unreadable`, `timeout_not_numeric`,
  `env_malformed`, `variant_malformed`, `cache_policy_unknown`,
  `cache_ttl_invalid` and `prompt_output_schema_invalid` warnings are now
  errors. `@mount` and `@table` refuse an unknown extra token instead of
  skipping it. Run All also skips a failed cell's dependents that would have
  run together in one batch, which before ran on the failed cell's last
  artifacts. No cache keys change. (#1343)
- **Included from vestigo 0.6.0.** A run's final release is refused, and stores nothing,
  when another writer made a newer value of one of its outputs current first, so a
  cell's outputs never come from two runs. It adds `ArtifactStore.stage_promotion`,
  which a cell's revert to earlier values now calls. Its migrations 18 and 19 add
  indexes: the first 0.12.0 process to open a store builds them, and every process on
  that store upgrades together. (#1551)
- **Included from vestigo 0.5.0.** A sweep no longer deletes a cell value that a kept
  checkpoint was built from: before, a checkpoint the idle floor kept could lose its
  inputs in the same pass. Two processes opening one new SQLite store at once no
  longer fail. It adds `vestigo.digests.FileDigests`, which a mount's digest cache now uses.
  No migration. (#1480)
- **Included from vestigo 0.4.0.** It adds `exclude_id_prefix` to `list_artifacts`
  and `stats`, and every store gets `build_attempts.fenced_at` on open. (#1476)
- **Included from vestigo 0.3.1:** it adds `vestigo.torch.HostedRun` and
  `vestigo.checkpoint_files`. No migration. (#1327)
- **Included from vestigo 0.3.0.** It adds the `vestigo.torch` adapter
  (behind vestigo's `torch` extra, which Strata does not install) and a
  migration every store gets on open: `build_attempts.opened_at` and two
  indexes. (#1325)
- **Included from vestigo 0.2.1.** A build's dispatch is a column of the
  ledger (`create_build(dispatch="external")` for the notebook's worker
  builds and local cell runs, which nothing in the transform runner picks
  up) instead of the `_dispatch_mode` mark in the build's params; an
  existing store backfills the column from the mark on open. Gate 1 reads
  a build's checkpoints with `bundles_of`. A local run's attempt records
  the caller as its principal; a rerun of a cell whose earlier version had
  a reconstructed node links its complete node to it (`reconstructed_from`,
  ADR 002 §6.3); the contract fixture lists the ledger's `node_links`
  table. The ledger's audit fixes reach Strata too: a tenant's failed
  build, stream or upload names the tenant when it fails or retires the
  artifact, as does the note that an input was used, since the ledger
  refuses a tenantless write to a tenant's row. The import route answers 409
  without remap advice for a version still building there, and 400 for a
  byteless retry onto a computation whose bytes are gone. Retention roots
  are keyed by tenant. (#1323)
- **A table read is an input the record names.** A cell output's
  `input_versions` now carries each table it read, by URI, at the snapshot
  it resolved (a table with no snapshot yet is not recorded), for both the
  `@table` and the SQL lake paths; the graph's table leaves are built from
  those keys. Lineage, the publication page and the CLI's `lineage` show the
  tables; a name's status compares a recorded snapshot with the server's
  version of the same table by its snapshot. (#1321)
- **A table leaf names where the read found its table.** A cell's
  `strata/table` node carried the table URI alone, so a bare `db.events`
  read under two notebooks' default catalogs was one leaf; the leaf now
  adds the table's location, as the catalog loaded it, on a second line
  (a pinned read, never loaded, keeps the URI alone). Both the `@table`
  and the SQL lake paths record it; the next rerun of such a cell gets a
  new leaf, old nodes stay. (#1320)
- **The ledger installs from PyPI.** `vestigo` is released from its
  own repository, [bearing-research/vestigo](https://github.com/bearing-research/vestigo),
  and Strata pins it exactly from there; `packages/vestigo` leaves the tree
  with its CI job, its Postgres suite in the integration run and the release
  workflow's vestigo wheel. (#1319)
- **The ledger's S3 and GCS backends run on their clouds' SDKs.** In the
  `vestigo` package the S3 backend runs
  on boto3 and the GCS backend on google-cloud-storage in place of PyArrow's
  filesystems, so the package has no required dependency and each extra
  brings its backend's SDK. One client per backend reads, writes and signs;
  GCS credentials of any kind `GOOGLE_APPLICATION_CREDENTIALS` accepts reach
  the client directly; a failed upload keeps the previous object; a missing
  object is still absent and any other error is the SDK's. Strata's `s3`
  extra brings boto3, which the S3 artifact backend now needs for plain
  reads and writes; `STRATA_GCS_DEFAULT_BUCKET_LOCATION` reaches only
  PyIceberg's catalog, as it always did; the package's suite runs every
  object-store backend against its emulator through Docker. (#1314)
- **The ledger is its own package, vestigo.** The artifact store, build store,
  SQL dialects, blob backends, provenance and artifact URIs now ship as
  `vestigo`, which `strata-notebook` pins exactly and installs with it.
  Imports of `strata.artifact.store`, `strata.artifact.blob_store`,
  `strata.artifact.provenance`, `strata.artifact.uris`,
  `strata.transforms.build_store`, `strata.sql_backend` and
  `strata.file_modes` become `vestigo.<module>`, and
  `strata.notebook.provenance.derive_subkey` is
  `vestigo.provenance.derive_subkey`. The notebook worker registry's tables are
  created by Strata (`strata.notebook.worker_store`) rather than by the store;
  an existing database needs no action. (#1294)
- **The team cache shares an output folder.** A cell's `# @output_dir` folder
  was neither offered to nor served from the team cache, so a teammate always
  ran it. A publish now offers each file the folder names, then its manifest
  naming where each landed; a file the store already holds is not sent again.
  A pull fetches every file, checks its sha256 and size against the manifest,
  and lands the files under the notebook's own ids before the manifest, so the
  folder rebuilds and downstream cells read it; a missing or altered file lands
  nothing and the cell runs locally. (#1281)
- **Upgrading from 0.10 or earlier: artifacts over a table rebuild once.**
  Since 0.11 a table input's recorded version carries its reading fingerprint
  (format version and name mapping) as well as its snapshot and schema, so
  after the upgrade every named artifact over a table reports stale once, and
  materializing a transform or scan over a table builds a new artifact rather
  than reusing the old one. (#1220, #1260)
- **`PUT /v1/admin/notebook-credentials` requires `notebook_credential_paths`,
  `notebook_credential_writers` and `notebook_credential_read_cost` in every body.** Leaving one out used to
  reset it, which lifted a restriction without anyone saying so; it is now
  refused with `422` naming the field. Send `{}` for no path restrictions or
  rates and `null` for writers unset. (#1265)
- **`strata_http_requests_total` is labelled by `method`, `route` and
  `status`.** It was one number. `route` is the matched route's template
  (`/v1/artifacts/{artifact_id}/v/{version}`), or `unmatched` for a request
  answered before routing (a refused Host, auth, the rate limiter) or
  matching no route; `status` is the class (`2xx`, `4xx`, `5xx`), and a
  request that raised before answering counts as `5xx`. There is no tenant
  label.
  A query for the total sums the series: `sum(strata_http_requests_total)`.
  (#1289)

### Fixed

- **A cell on a remote worker outlives a restart of its dispatcher.** One request about it that
  went unanswered failed the cell and stopped its machine. Strata now keeps asking for a
  minute. (#1965)
- **`strata migrate` takes a target Strata was started on.** The steps in the docs start the
  server on the new database first, which left a mark there, and the migration then refused
  the database as already holding rows. (#1963)
- **One row of a mixed table keeps its column names.** When a cell kept `df.loc[i]` from a table
  with text and numbers, `df.dtypes`, or a table with two kinds of values in one column, the
  cells after it got it numbered from 0, and dates as text. It is now read back as it was made.
  Run the cell that makes it again. (#1958)
- **A shared function keeps what the cell registers on it.** With `describe.register(int,
  number)` or `flow.defvjp(forward, back)` on a line of its own, a cell that used the function
  got it without the addition: an error at best, and the general answer with nothing said for
  `functools.singledispatch`. Work such as `job.delay(3)` still runs in its own cell only.
  (#1959)
- **Two functions compiled by JAX no longer "share" a constant.** A cell with two of them, and
  any cell with two results that hold the same member of an enum, warned that they would become
  copies of each other. There is only one of a member, whoever reads it. (#1957)
- **A random key of JAX is stored without a warning.** A cell that kept one, such as
  `key = jax.random.key(0)`, said that it could not be stored as a table and that later cells
  would break. Nothing broke. (#1956)
- **A named tuple goes on to the cells after the next.** When one cell defined the class of a
  named tuple, an enum, a set or an exception, another made one of it, and a third read that
  one on its own, the third failed or got it empty: what it holds was not stored. Run the cell
  that makes it again. (#1955)
- **A class that a cell shares is one class.** When a cell defined a class and a function that
  checks for it with `isinstance` or `except`, a cell that ran on its own got two copies of the
  class, and the check silently said no. A result stored that way stays until its cell runs
  again. Run All also puts back what a cell changes in another cell's code, such as an
  attribute of its class, so the cells after it get what they would alone. (#1954)
- **`strata run` gives each cell the value from above it.** When two cells define the same
  name, `strata run` could run the second one before a cell between them that reads the
  first. That cell then got the second value, and a wrong result was stored with nothing
  said, or it failed with a `NameError`. Run All in the app was not affected. To replace what
  an earlier `strata run` stored for such a notebook, run it once with `--force`. (#1953)
- **A function uses its own cell's value, not a later cell's.** When a function that other
  cells call used a value, and a cell further down defined the same name, the callers got
  the later cell's value if that cell had run, and a wrong result with nothing said.
  Otherwise the run was refused at its end, and its results were lost. (#1952)
- **A compiled function is not taken for shared data.** A cell that defined functions with
  Numba's `njit`, one of them also in a list or a dictionary, made the cells
  that read both warn that they share a mutable object. (#1952)
- **A SQL cell shows what it just read.** When the rows in the database had changed, the cell
  ran again and handed the new table to the cells after it, but went on showing the old one,
  also after a reopen and in an export. (#1951)
- **A prompt cell's answer is there after a reopen.** The cell opened as ready and empty. An
  answer of one line was not shown at all once it had arrived. An export still leaves
  answers out. (#1951)
- **An input that cannot be loaded says so.** When a cell read a value whose package is not
  installed, for one, the cell failed with `NameError` on the value's name, and a cell that
  compares a sweep's variants went on without the one that failed to load. The cell now does
  not run, its error names the input and the reason, and the page offers to install the
  missing package. (#1951)
- **An export shows what the page shows.** After a cell failed, or its code was edited and
  put back, its next run could come from the cache. The page showed the right table or
  figure, but the notebook's files kept what the run in between left, so `strata export`
  wrote nothing or the other version's output. A cell that failed in Run All kept its old
  output there too. (#1950)
- **A value may hold another cell's functions and objects.** A list of a dataclass that a
  cell above defines, or a dict or a scikit-learn pipeline with a function from there, was
  stored with a mere reference to that code. A cell that read the value but not the code
  itself failed with `NameError` on the value's name. The value now brings the code, with
  the upstream values it uses, and `isinstance` holds for a cell that reads both. A function from another cell can
  also be sent to other processes, by joblib for one. A value stored before
  this needs its cell rerun. (#1949)
- **A dict or list the cell fills reaches the next cell filled.** In a cell that also defined
  a function or class another cell uses, `models = {}` followed by a loop that filled it was
  kept as written, so the next cell, and the shared function, got the empty dict with
  nothing said. A list, dict or set that the cell changes after it is written down is now
  stored as the cell left it. A result kept from before is replaced when the cell is
  rerun. (#1948)
- **Run All does not read a value the last run did not keep.** When a cell was deleted or
  edited in the middle of Run All, a later cell could be left to read a variable from a
  cell that had run already, while nothing read it. It got the value of an earlier run,
  and showed a result made from it, or failed with `NameError`. It now says so and does
  not run; running it again runs the other cell first. (#1947)
- **A shared function can call a function of another cell.** When the function called reads
  a name of a third cell, such as `np` or a constant, that name was missing, and a cell
  that used the first function failed with `NameError`, on the server or on a worker. The
  functions of an `@each` cell lost such names too. (#1945)
- **An R cell's error is R's own.** It showed Strata's internals where the error should
  be. It now names the line and the calls, and for a function it could not find, the
  installed package that has it: `library()` in one cell attaches nothing in another. A
  warning shows when it is raised, and a visible data frame is a table with search,
  sorting and download instead of its rows as text. (#1941)
- **An R cell hands the next cell its values as they are.** A number was rounded to four
  decimals on the way, so a p-value of 0.00001 was 0 in the next cell, R or Python. A
  vector arrived in R as a list, whose `mean()` is `NA`, and without its names; dates and
  factors arrived as text, and `NA` as the text "NA" or nothing. A list of numbers or
  strings from Python is a vector in R too, and a named R vector is a dict in Python. A value stored before keeps
  its rounding until its cell runs again. (#1940)
- **A running cell keeps its running mark while you edit the notebook.** During Run All, an
  edit of another cell, or adding or moving one, could show the running cell as idle or
  stale, without its stop button, until it finished. (#1936)
- **What an `@each` cell saves and imports reaches the rest of the notebook.** Its
  displays, an `@output_dir` listing among them, left the page once another cell ran.
  Listing its folders over REST failed. A module it imports was read by the next cell as
  a dict of modules, one per item. (#1931)
- **A snapshot leaves out a run's checkpoints.** Sharing a training notebook listed, and on a
  shared store copied, the model and optimizer of every epoch. (#1931)
- **`@fetch` waits for a busy host.** A cell that reads many files from one site could fail
  because the site limits how often it is asked. A run now asks again up to three times
  after an HTTP 429 or 503, when the site says to, for at most a minute in all, and the
  error says when to try again.
- **Importing h5py no longer asks you to declare what `uname` reads.** Python's `platform`
  module starts `uname` for the processor's name, and the cell was told that a program's
  reads were not seen. It reads no file. (#1944)
- **A dict of numpy numbers no longer costs Run All its batch.** After a cell such as
  `scores = {"auc": np.float64(0.9)}`, the shared process ended, the cell ran a second time
  on its own, and the cells after it started over in a new process. The log now also
  carries the last words of a process that ends that way.
- **Run All does not keep a result made from a deleted input.** When a cell was deleted, or
  renamed what it gives, while Run All went on, a later cell that read it still ran on the
  old value, showed as ready, and was served from the cache afterwards. It now says that
  what it reads changed, and does not run. (#1942)
- **A new scratchpad's first run waits for a slow install.** When the first install took
  more than 45 seconds, the run could be refused with "Environment update in progress", as
  the environment reads ready a moment before the install is over. (#1942)
- **Sharing several results sends what they share once.** Each promoted result uploaded every
  step behind it again, a trained model among them, and an `@each` result did so for every
  item. Bytes the other store holds are not sent, and the promote route answers where each
  step landed (`landed`). (#1931)
- **A training cell is not refused over a number beside its loop.** A cell that reassigned a
  constant (`epoch = 0` before `for epoch in ...`) could share neither its functions and classes
  nor a plain `noise = 0.2`: once a cell below read one, it ran to its end and then failed. The
  number is stored as a value, and code that uses a reassigned constant has the value the cell
  ended with. Run All also shares a function over a value of its own cell (`def predict(x):
  return model(x)`), as a single run does, and a cell whose code cannot be shared is refused
  before it runs, not after. (#1928)
- **`import strata` in a cell says that the client is already there.** It failed with an offer
  to install PyPI's `strata`, which is another project's package. (#1928)
- **A running cell's clock survives a reload.** It started again from zero for whoever
  opened the notebook mid-run, and a cell that had failed kept its old traceback under the
  new run. (#1925)
- **A package name that is refused no longer locks the package box.** It stayed disabled
  until the page was reloaded. (#1925)
- **A large package has time to install.** Adding one was stopped after two minutes, and
  building a notebook's environment after one, which PyTorch on an empty cache, or any
  package on a slow line, can pass. Each has half an hour now; its output shows meanwhile. Opening
  a notebook waits 45 seconds for its environment, then opens while it installs. (#1930)
- **A first install that fails says why.** The notebook showed as ready and each cell asked for
  `orjson`, a package of Strata's own; now cells are held back with the installer's error until
  a sync succeeds. (#1933)
- **A running cell can no longer be deleted.** It is refused until the cell is cancelled, as
  over MCP. Deleted while it ran, its run went on with nothing left to stop it by. (#1924)
- **A cell whose agent stopped waiting can run again at once.** When an MCP client gave up
  on a `run_cell`, the cell stopped but was refused as already running for up to a
  minute. (#1917)
- **Saving the Mounts panel keeps what it does not edit.** A mount's `options` and
  `credential` were removed from `notebook.toml` by saving any mount there. (#1926)
- **A table shows the labels its rows have.** What `describe()`, `corr()` or a frame indexed
  by dates or names gives was shown without its unnamed index, so its rows could not be told
  apart. Such an index now leads as `index`, the name `reset_index` gives it, and can be
  searched, sorted and filtered. The positions a filter leaves behind stay hidden. (#1916)
- **Cells that run as a separate user have a home folder.** With
  `STRATA_NOTEBOOK_HARNESS_USER` naming a user whose home does not exist, `HOME` named a
  folder no cell could make, so matplotlib warned under every figure and a library that
  keeps settings or downloads there failed. Each notebook now has its own in
  `.strata/home`, which other notebooks' cells are never pointed at. (#1915)
- **Someone with only `notebook:read` can read a notebook.** Opening one needed
  `notebook:write`, and a notebook is read through its session, so a viewer on a shared
  server could see nothing. Opening now needs `notebook:read`, and the editor is read-only
  for them: no edit, run or add buttons, where each was offered and then refused, and no
  settings. Their open changes nothing on the server: no environment sync, no secret
  fetched, no process started, no older layout migrated; the next open by someone who may
  write does those. The open payload says so as `read_only`. (#1910)
- **A result promoted after the team cache had it keeps its code.** With
  `STRATA_NOTEBOOK_TEAM_CACHE_PUBLISH=all`, a run offers its results to the team store
  without their source, and a promotion of the same result landed on that copy, so a figure
  published from it showed every step's code but its own. A promotion of the same bytes, or
  of a folder of the same files, now takes the key over with its source; the cache's copy
  stays readable by its id. (#1910)
- **A figure's display keeps what reaches past its edge.** A matplotlib figure a cell shows
  is saved with a tight bounding box, as Jupyter does; a long axis label or a legend beside
  the axes was cut off. The image's size follows its content. (#1910)
- **The Install button for a missing package is there after a reload.** The error came back
  without it. (#1910)
- **A package that cannot be added says why.** Typing `scipy matplotlib` in the Environment
  panel answered "Failed to add dependency: 422" and cleared the box; it now says to add
  them one at a time, and keeps what was typed. (#1910)
- **A notebook opened again while its environment finishes runs its cells.** An open
  that found an environment job in its last phase marked the environment pending with
  nothing left to make it ready, and every cell was refused with "Notebook environment
  is being created in the background" until the next sync. A second tab, or an app that
  opens a notebook more than once, could meet it. Inspect now waits for a running
  environment job too, as a cell does. (#1903)
- **A DuckDB, Snowflake or BigQuery cell no longer serves a result its source has moved
  past.** DuckDB was keyed on its block counts, which a small insert, update or delete
  can leave as they were; it is now keyed on the contents of the database file and its
  WAL, as SQLite is, so each DuckDB cell runs once more after the upgrade. A view that
  reads outside the file (`read_csv`, a quoted path, an attached database) runs every
  time. So does a Snowflake or BigQuery query on a view, an external table or a table
  the role cannot see, whose modification time does not follow the data. The console
  says so, and `-- @cache session` or `-- @cache ttl=<seconds>` reuses the result. (#1895)
- **A Postgres SQL cell sees changes under a view or a partitioned table.** Neither has
  change counters of its own, so under the default cache a query through one kept its
  first result after the tables under it changed. The probe now follows a view, nested or
  redefined, to its tables, and a table to its partitions and inheriting tables. What
  has no counters at all (a foreign table, a sequence, a system catalog, a view over
  functions alone) runs every time, and the console says so. (#1893)
- **Each cell shows its own figures, and a figure without `plt.show()` shows.** As
  Jupyter's inline backend does, a figure the cell made and did not show now shows when
  the cell ends: one never shown (an `@each` item's `monthly.plot(ax=ax)`) showed
  nothing, in the cell or in `strata export --to html`. In Run All's batch, `plt.show()`
  also showed every figure earlier cells had left open; now each cell's figures close
  once its outputs are stored, and a later cell that reads one gets it back open, as it
  would run alone. (#1881)
- **`fig, ax = plt.subplots()` no longer warns that they share a Figure.** As in a
  scratchpad (#1854), two outputs sharing an object now warn the cell that reads both,
  with a `shared_input` diagnostic, the one place their copies differ, and not the cell
  that made them. Under `strata run` and Run All, which store a leaf's outputs, nearly
  every plotting cell warned `mutated_input`; a single rerun did not. (#1881)
- **A rerun on a signed worker returns what it computed.** `↻` on a cell whose worker uses
  the `signed` transport, as SSH workers do, ran the cell there and then handed back the
  first run's result, since both runs' bundles were stored under one key. Each run's
  bundle now has its own. (#1894)
- **`breakpoint()` fails at once instead of hanging the cell.** A cell has no
  terminal: in the UI they waited on the warm worker's stdin until Stop or the timeout,
  and `strata run` failed with a bare `BdbQuit`. Now `breakpoint()` fails the cell with a
  sentence pointing at Inspect inputs, and a cell's stdin is `/dev/null`, so `input()`
  or `pdb.set_trace()` fails at once too. (#1882)
- **Jupyter debugging habits get a pointer.** A `%magic` or `!shell` line is an error
  before the run (`jupyter_magic`), and `%debug`/`%pdb` point at Inspect inputs, which a
  failed cell now offers under its traceback. A function loaded from a cached module
  cell names its frames `<cell 6a9f0777>` again, not an internal module id. (#1882)
- **A forced rerun needs no disk for a second copy of an unchanged output.** As a
  cell's outputs are stored, each file the size of the bytes the cell holds is hashed;
  an equal one is removed and the new version keeps the stored bytes (a link on local
  disk). So while it runs, a rerun of unchanged cells holds one cell's outputs extra at
  most, not a copy of every output. Stored bytes no longer what their version recorded
  are not kept again: the run's file is. The ledger is now vestigo 0.11.0, for its
  `ArtifactStore.copy_blob`. (#1876, #1885)
- **A scratchpad shares a lambda by value, and keeps a value it cannot save.** Code
  the module export refuses (a lambda, a def over a value set at run time) is pickled
  by value instead of failing its reader. A value that cannot be serialized (a
  connection) no longer fails the cell that made it: a cell that reads it fails, saying
  to create it there, and the cell's other values still hit the cache. (#1855)
- **A scratchpad warns of two values sharing an object where a cell reads both.** A
  scratchpad keeps every variable, so outputs sharing an object (`r` from `for r in
  recs`) warned `mutated_input` on nearly every run of the cell that made them. That
  cell now records the pair, and a cell reading both gets a `shared_input` diagnostic:
  it holds two copies. A batch reader, which gets the values themselves, is not warned;
  a notebook warns as before. (#1854)
- **A slow first connect no longer blanks the notebook.** When the live connection took
  over 5 s (a slow proxy, a paused tab, a laptop waking), "Server not reachable" replaced
  every cell until a reload. The cells now stay, read-only, under a banner that says the
  page is retrying, offers Retry now, and goes away once it connects. (#1880)
- **New Notebook waits for the server's default folder.** A Create clicked before the
  server's config arrived asked for `/tmp/strata-notebooks`, outside the notebook
  storage, and was refused. The Parent directory field stays empty and Create disabled
  until the default arrives, and the refusal now names the rejected path and the
  storage root. (#1880)
- **A repeated scratchpad snippet runs its cell again instead of adding a copy.** `run`
  added a cell per call, and a new cell never hits the cache, so an agent repeating a
  snippet ran it cold and left a duplicate. Now `run` reruns the cell with exactly that
  source when a new cell would compute the same thing: it still defines its names last
  and reads the definitions a new cell would. A cell other cells read is not rerun for a
  new value (`fresh`, `# @nocache`). (#1853)
- **Initialize renv shows why an install failed, without escape codes, and installs
  binaries on Linux.** The panel kept the first 12,000 characters of a command's output,
  so a failed install ended mid-way with the reason cut off; it now keeps the start and
  the end. R runs with `NO_COLOR` and escape sequences are stripped, and a character split
  across two reads is no longer garbled. On Linux, in place of the stock CRAN mirror,
  renv installs from Posit Package Manager, which serves binaries for the distributions
  renv recognizes, so there `arrow` needs neither a long compile nor `-dev` system
  libraries. The panel no longer says the compile takes "5–10 minutes on macOS". (#1843)
- **A cell whose process fails at startup shows its error once.** When the harness
  exits before writing its result (R's `library(jsonlite)` without the package, a
  Python import error), what it printed is the cell's error and no longer its console
  too. (#1883)
- **A prompt cell's cache hit says what the answer it serves saved.** A hit carried no
  run time of its own, so the badge showed the latest run's (an edit since undone). A
  prompt's stored answer now keeps its `run_ms`. (#1883)
- **An `@each` item is labelled an item.** Its console prefixes `[item=<key>]` and its
  displays sit under `item <key>`, not `variant`, which is `@per_variant`'s. (#1883)
- **An R cell's data frame output reaches the UI.** The R harness reported a frame's
  `columns` as a count, which the `cell_output` frame refuses, so the cell showed a
  validation error in place of its plots, and a Python cell that read the frame stayed
  stale. It now reports the column names, as a Python frame does (#1838).

- **An R package install no longer makes every Python cell stale, nor a `uv add` every
  R cell.** Both languages' cells keyed on one hash of `uv.lock` and `renv.lock`
  together. A Python cell now keys on `uv.lock` (or its scratchpad's environment) and an
  R cell on `renv.lock`. A run restores an `renv.lock` that moved (a pull, a hand edit)
  before it starts, as it syncs a moved `uv.lock`. A notebook with an `renv.lock` syncs
  once after the upgrade, since its recorded `uv.lock` hash took `renv.lock` in. (#1841)
- **A remote run that is lost keeps the console it streamed.** When the worker died or
  the connection dropped before the result came back, the lines the cell had shown
  vanished once the failure arrived, and nothing was saved. The failed result now
  carries the last 64 KiB of each stream it received, saved as the cell's console. (#1884)
- **A running remote cell's console has no missing lines after a reconnect.** The page
  ignored the console in the state it syncs when its connection opens, so lines printed
  while it was down, or while a page opened mid-run was still connecting, showed up only
  when the run finished. (#1778)
- **Run All loads a cached cell's outputs only for a cell that runs and reads them.** A
  batch read, copied and loaded every hit's outputs into its process, so a fully cached
  notebook could run out of memory doing nothing. A hit now loads nothing; when a cell
  misses, the outputs it reads from hits (and from cells before the batch) are staged
  then, once each, linked to the store's file as a single run's are. A cell whose batch
  process died under it (a "Broken pipe") runs again alone, even without
  continue-on-error, and a single run killed by a signal says so ("killed (SIGKILL),
  probably for running out of memory") above the last of what it printed. A cell
  `@after` one below it runs alone, which runs that one first; a batch ran it before.
  (#1842)
- **A prompt cell's cache hit shows the usage of the answer it serves.** A hit kept the
  console of the last run, so undoing an edit showed the edited prompt's model and
  token counts beside the first answer. A hit now writes the line from the served
  version, whose model the provider reported is stored with it. (#1839)
- **A pixi project's scratchpad runs in its pixi environment.** A project that moved to
  pixi and kept a `uv.lock` or `.venv` from before ran in that stale environment. A
  project with a `pixi.toml` or `[tool.pixi]` table now runs in the environment
  `strata scratch env <name>` chose for this machine, else its `pixi shell`'s, else
  `default`, else the only one installed, and is never installed by the scratchpad. Its
  conda packages are part of what cells are keyed on, and cells get its `bin` on `PATH`
  and `CONDA_PREFIX`, so an editable pandas rebuilding on import finds `cython`. (#1837)
- **An import the environment lacks says which environment and how to add it.** A
  scratchpad cell that failed with `ModuleNotFoundError` returned only its traceback. Now
  `run`'s `fix` line names the environment the cell ran in and the command that adds the
  package there: `uv add` in a uv project, that tool in another's, and
  `uv add --project <scratchpad>` in the scratchpad's own. (#1827)
- **A repository whose Python project is one folder runs in its environment.** At the
  root of a repository whose project is `backend/`, the scratchpad found no project and
  made an environment of its own, so the project's package and its dependencies did not
  import. When the root has no `pyproject.toml` and exactly one folder directly below it
  does (not a notebook), the scratchpad runs in that folder's environment. (#1825)
- **A reopened DuckDB lake cell comes back ready.** A SQL cell over a DuckDB connection
  with `mounts` or a `catalog` was left out of the reopen probe, so after a restart it
  read idle even when nothing it reads had moved, and Run All ran it again. The reopen
  probes the database file alone; the lake's mounts and catalog snapshots are in the
  cell's key already. (#1810)
- **An open notebook notices a mounted file change without a reload.** While a page is
  connected, the session reads its cells' declared inputs (mounts, `@fetch`, `@table`,
  `@dataset`) again as the page connects and every minute, off the event loop, and
  broadcasts the cells whose staleness changed. (#1811)
- **A DuckDB connection's form sets its catalog and mounts, and an unlisted mount is
  named.** The connection form under Notebook settings has a catalog field and a checkbox
  per mount; a Catalogs section edits `[catalogs.<name>]` (`PUT
  /v1/notebooks/{id}/catalogs`), refusing a property that holds a secret. A query that
  names a mount of the cell its connection does not list fails with a line saying so.
  (#1813)
- **An install leaves SQL, prompt and widget cells as they were.** None of them runs in
  the notebook's environment, and none of their own keys folds it, but the key staleness
  compares did: after a dependency install they read "stale: environment changed", and
  Run All planned them, while a run of one was a cache hit. Only Python and R cells key on
  the environment now. A notebook opened after the upgrade shows those cells stale once
  ("environment changed", or "upstream changed" below one), until they run. (#1806)
- **`strata validate` reports a cell that does not parse, and a merge conflict.** A Python
  cell with a syntax error, or a cell file or `notebook.toml` left holding git conflict
  markers, passed as valid. Each is now an error naming the file and line
  (`syntax_error`, `merge_conflict`). (#1807)
- **A batched cell is keyed on its inputs as the cells before it left them.** Run All and
  `strata run` prepared every batched cell's mounts and `@table` snapshots before any of
  them ran. A cell that read a directory or table an earlier cell in the batch wrote to,
  without declaring the write, was keyed on what was there before, and a later run could
  be served the wrong result. Each cell is now keyed at its cache check, and its mounts
  prepared on a miss, as a single run of it would be; the batch's timeout waits out that
  time. A cell whose inputs cannot be prepared ends the batch as a failure, as a
  single run fails, and Run All goes on from it. (#1797)
- **A cell's tests, the inspect REPL and a prompt cell can read a `strata.put` handle.**
  A value a cell kept from `strata.put` failed to load anywhere but a cell run, with
  `No module named '_nb_client'`: its class is the run's client module, which those load
  no copy of. The serializer now loads it when a stored value needs it, and a prompt
  shows the handle as `Artifact(strata://artifact/...)`. Reading its data in a test says
  to read it in an upstream cell, as a test's other `strata` calls do. (#1793)
- **The protocol references say which remote cells stream their console.** The WebSocket
  and notebook-protocol pages said a running remote cell's console streams and is in
  `notebook_state`; that holds on the `signed` transport only. The workers page and SSH
  guide now give the reason (a `direct` worker is given nowhere to send it), and the
  guide says `strata.checkpoint` raises on a remote worker. (#1792)
- **The workers docs say what a direct or SSH worker shows while it runs.** They said a
  remote cell's console streams back as it is printed, which holds only on the `signed`
  transport. On `direct`, and so on every SSH worker, the console arrives with the result
  and a lost run loses it; the SSH guide also says `@output_dir` files come back only with
  the result and a box lost mid-run starts the next run over. (#1788)
- **After the Install button finishes, the cell says so.** A cell that failed on a
  missing package kept its "Missing package" line and an active Install button after
  the install succeeded, until it ran again, so the "Installed X. Re-run the cell to
  continue." hint never showed. A finished install (from the button or the Environment
  panel, by any spelling of the name) now replaces the offer with that hint on every
  cell that asked for the package, in every open tab. A cell that failed this way under
  Run All or `strata run` now gets the offer too; only a cell run alone did. (#1785)
- **A cell's first matplotlib import no longer reports the font cache build as its reads.**
  matplotlib builds its font cache on its first import (and again when a cached font is
  gone), listing the machine's font folders, reading their fonts and starting `fc-list`
  (and `system_profiler` on macOS), and the read audit reported all of it as the cell's,
  advising a mount over `~/.fonts`. That build now runs unrecorded, and a font installed
  in `~/Library/Fonts` or `/usr/local/share/fonts` is no read of the cell's either. (#1786)
- **A widget control moved while its update runs ends at its newest value.** A second
  change made while the widget (or its live cascade) was still running was refused as
  busy, but the control kept the new value, so it showed one value while the outputs
  used another, with nothing stale. Such a change now waits, and the newest value is
  applied when the run ends. A change refused because another cell is running puts the
  control back to the value the notebook kept. (#1787)
- **A publication shows the settings its result was built with.** The page and its
  RO-Crate printed each upstream step's source, which for a widget is its default, so a
  figure made with the slider at 1995 cited a source saying 1990. A widget control's
  value (not a text box's), or a number or true/false from any cell, stored in 256 bytes or less, now
  shows in its step's Value row and as a `PropertyValue` in the crate, and `strata
  artifact publish` lists them; another cell's string never shows. A cell's outputs
  also record only the upstream values it read: a figure reading two of a widget's
  three controls no longer lists the third. (#1789)
- **A short cell's gutter buttons no longer cover the cells below.** The gutter's eleven
  buttons were taller than a short cell and spilled over the next cell's gutter or the
  **+ Add cell** button on hover, so clicking those did nothing. The gutter now shows the
  buttons its cell is tall enough for (its first action and **More actions** on a one-line or folded
  cell) and puts the rest in the **More actions** menu. (#1791)
- **A cell reading a table an earlier cell writes no longer fails under Run All or
  `strata run`.** A batch resolves its cells' `# @table` reads before any of them runs,
  so a read of a table a cell before it in the batch writes (`# @write_table`) found no
  snapshot, and the cell failed with "could not resolve a snapshot". Such a read now
  starts a new batch. (#1774)
- **The team cache shares a cell nothing reads, with what it printed and displayed.**
  The pull and the offer both started from a cell's downstream-consumed variables, so a
  leaf cell, often the last and costliest (the model fit), was never shared: a teammate
  got every upstream cell from the store and then ran it again. A cell now offers what it
  stores, with its console and displays, and a leaf with no record here asks the store
  for its console. A display or console record carries its description and display
  count through `/v1/artifacts/by-provenance`, so a hit, batched or not, shows the run's
  own output. R now offers a cell only after its displays and console are stored. (#1769)
- **A folder a cell deletes with `shutil.rmtree` is no longer a read of it.** rmtree
  opens each folder of the tree by name under its parent's descriptor (Linux, macOS) or
  lists it (Windows), and the `open` audit event leaves the descriptor out, so the read
  audit took a nested delete for a `work_dir_read` of a path that is not there. rmtree
  now runs unrecorded, as the audit's own work does; what the cell read before deleting
  it, and what its `onexc` callback does, is still recorded. A relative `os.open` of a
  name the cwd does not hold (`os.fwalk`'s, under another folder's descriptor, or one
  that fails) marks the record partial, as the audit cannot tell what it read.
  (#1758, #1765)
- **A local `strata cell run` prunes the notebook's earlier results.** So does
  `strata cell add --run`. Like `strata run` since #1721, each keeps every output's
  current value and `STRATA_NOTEBOOK_KEEP_SUPERSEDED_VERSIONS` earlier ones, after the
  result is printed, so a notebook only ever run one cell at a time no longer keeps
  every version. Part of #1712. (#1757)
- **An import whose upload another import of the same bytes used is uploaded again.**
  A digest has one staged upload per tenant, which the first import to land releases,
  so a second `strata artifact publish --to` or `promote` of the same bytes, uploaded
  meanwhile, failed with HTTP 400 ("No bytes uploaded"). That refusal now carries an
  `X-Strata-Nothing-Staged` header, and the client uploads again, up to three times.
  (#1755)
- **A GeoDataFrame comes back as a GeoDataFrame.** Its geometry column fails Arrow
  conversion before the check for a pandas subclass ran, so it was stored as a JSON
  table and read back as a plain DataFrame with the geometry as strings
  (`'DataFrame' object has no attribute 'to_crs'` in the next cell). A subclass is now
  checked first and pickled, whether or not its columns convert. (#1754)
- **Under `strata run`, a cell that uses the ambient `strata` client says why it
  failed.** No server serves the run, and the cell failed with a bare
  `URLError: Connection refused`. It now says that the client needs a running server,
  that `strata run` starts none, and how to run the cell against one. (#1753)
- **A DuckDB SQL cell can read a local SQL catalog, the warehouse `@write_table`
  writes.** A connection's `catalog` attached only REST and Glue catalogs, so a
  `type = "sql"` catalog over the warehouse's `catalog.db` failed at the attach. Each
  table the query names is now a view over its metadata file at the snapshot the
  cell's key took. The warehouse's catalog is named `strata`, so the block is
  `[catalogs.strata]` (the SQL guide says so). Any other catalog type fails naming
  the types DuckDB reads, before a table is loaded. (#1752)
- **Approving a protected-alias change decides the request you read.** A request
  replaced after the reviewer listed it (`live -> model@v=3`, then `v=9`) was applied
  under the reviewer's name. The registry panel and `strata_client`'s
  `approve_alias_change` / `reject_alias_change` (`reviewed=`) now send the listed row,
  and a request that replaced it is a 409. (#1751)
- **Undoing an edit is a cache hit for a prompt or SQL cell too.** Their cache check
  only took the latest version of the output, so after `x = 1` became `x = 2` and back,
  a prompt cell asked the model again (an answer that can change at any temperature
  above 0) and a SQL read cell ran its query again. The kept version under the reverted
  key is now made current again, as a Python cell's is. A SQL write cell, and one under
  `-- @cache snapshot`, still runs again. (#1750)
- **Three papercuts from the dogfood run.** (#1749)
  - `strata artifact list --artifact-dir <nb>/.strata/artifacts` no longer lists a
    "failed" run placeholder for every cell run; the notebook's own store page already
    left them out.
  - A prompt cell whose `[ai] base_url` is on this machine (Ollama, LM Studio) runs
    without a key, outside service mode; it asked for `api_key = "anything"` in
    `notebook.toml`.
  - A failed cell test's message opens with `cell = <cell: features, trips>`, not the
    repr of every value in the cell.
- **`strata status`, `validate`, `cell list` and `dag` no longer import the server.**
  They imported it only to ask whether they were the server, and building its routes
  was most of their time: `strata status` on a small notebook took 2.9 s and now takes
  1.6 s here. A process that has not imported the server is not it
  (`strata.serving.server_config`); the worker health check imports the remote executor
  only when it runs. (#1747)
- **The import report's mounts and `uv add --editable` paths resolve from the notebook.**
  `strata import src/n.ipynb --out strata/n` suggested `# @mount data src/data ro`, a path
  relative to the shell, which the notebook could not find. A folder in or beside the
  notebook is still written relative to it; one further away is now absolute. (#1748)
- **A run after a crash is no longer refused for a minute.** When the process that held
  a cell's run is gone and ran on this machine, in the same container (a killed `strata
  run`, a crashed server; macOS and Linux), the next run takes the build over at once and
  continues from its checkpoint; it was refused as "already running" until the lease
  lapsed. A run held elsewhere is still
  refused, and the message now says which process holds it and when its lease lapses.
  (#1746)
- **A local run's lease is timed by the ledger's clock.** A host whose clock ran
  behind the store's saw a run it shared the store with as lapsed and ran the cell a
  second time; the run's write window, a checkpoint's running or interrupted status and
  the week after which an abandoned run fails now all read the ledger's clock. (#1737)
- **An import upload whose staging another upload dropped is a 503 that says why.** It
  was a 500. A staging is dropped only once it is a day old, so the bytes took longer
  than that to store, and a second upload would likely take as long: the answer carries
  no `Retry-After`, and `strata artifact publish --to` does not send the bytes again.
  (#1737, #1759)
- **An annotation below a cell's code warns that it is not read.** Only the leading
  comment block is read, so `import os` then `# @mount raw ...` ran without the mount and
  failed with `NameError`, and `strata validate` called the notebook valid. Any known
  `# @key` line after the first code line now warns (`annotation_outside_block`, in the
  cell header and `strata validate`), as only `@app` did (`app_outside_annotations`, which
  this replaces). A comment in a string, a commented-out decorator such as `# @cache`, and
  a prompt's body are not read as annotations. (#1713)
- **The app view's Live control no longer claims a change it cannot make.** In the app
  view, ⚡ Live flipped to "Live on" while the viewer connection refused the source edit
  behind it, so moving a control ran nothing and the old outputs stayed up unmarked.
  The app view now shows Live's state without offering it, marks the outputs of a cell
  gone stale **Out of date**, and shows a refused change as the editor does. The
  control reads and edits `# @live` only in the leading comment block, where the
  server reads it, so a line below the code no longer shows as on. (#1715)
- **An SSH worker is installed at the server's version.** `strata worker add-ssh`
  installed the newest stable `strata-notebook` on a fresh box, so a server on 0.12.0rc1
  got a 0.11.0 worker. It installs the server's own release now (a dev build, which PyPI
  does not have, installs unpinned and says so), `--pin <version>` or `--pin none`
  overrides it, and a worker already on the box at another version gets a warning naming
  the `uv tool install --force` that matches it. The probe of that version asked
  `strata-worker --version`, which no worker answers; it reads the worker's own
  interpreter now. (#1716)
- **CLI papercuts.** `strata --version` and `strata-notebook --version` print the
  installed version. `strata import --out` uses the directory as typed instead of
  lowercasing it (the default, named after the file, still is). `strata dep add` takes
  several packages and adds them in one resolve and one sync, also on a server, whose
  `POST /v1/notebooks/{id}/dependencies` takes `packages`. (#1714)
- **An undefined name below an unnamed SQL cell names the fix.** A SQL cell's output
  is `result` unless it has `-- @name`, so a Python cell below that used the name its
  author meant failed with a bare `NameError`, and `strata validate` called the notebook
  valid. Validation now warns (`sql_result_unnamed`) on the Python cell, naming the SQL
  cell above and the `-- @name` to add, and the run's `NameError` says the same.
  (#1720)
- **`strata run` prunes the notebook's earlier results.** A notebook's store keeps each
  output's current value and three earlier ones, but only a server's open pruned the
  rest, so a notebook only ever run with `strata run` kept every version (one reached
  12 GB). The run now prunes at its end with the same settings; a sweep that fails is a
  note, not a failed run. A server sweeping the stores of the notebooks it keeps open
  is still open (#1712). (#1721)
- **An import names the files and modules beside the notebook.** A cell that read
  `data/births.csv` or imported a helper module next to the `.ipynb` imported cleanly,
  then failed at run time: cells run in `work/`, and the `.ipynb`'s folder is not on
  `sys.path`. The import report has a section for them now, each with the `# @mount`
  to add and the path to read through it, or the package to `uv add --editable`, and
  `strata import` and the UI's import summary count them. (#1719)
- **An SSH worker starts on a box whose non-interactive `PATH` lacks uv's bin dir.**
  `strata worker add-ssh` installed `strata-worker` with `uv tool install` and launched
  it by its bare name, which a stock Ubuntu `~/.bashrc` keeps off `PATH` for a
  non-interactive shell, so only a `/health` timeout showed. Detection now also looks in
  `uv tool dir --bin` and `~/.local/bin` (and for uv in `~/.local/bin` and
  `~/.cargo/bin`), the worker is launched by its path, and a `/health` timeout quotes the
  end of the worker's log on the box. (#1697)
- **A value Arrow cannot give back keeps its type.** A `pd.cut` result (interval
  categories) came back from the store as a `pyarrow.Table`, and a pandas subclass such
  as geopandas' `GeoDataFrame` as a plain `DataFrame`, its geometry as WKT and its CRS
  gone, with only a server log line to say so. Both are now stored as `pickle/object`:
  a subclass, and a frame whose Arrow schema `to_pandas()` cannot read back, checked on
  an empty slice so no rows are copied. A display of one is still a table, and one that
  cannot be pickled keeps its Arrow form. As a pickle it is not a table to
  `@write_table`, `@each` or a SQL cell: convert it first, e.g. `pd.DataFrame(gdf.to_wkt())`.
  (#1699)
- **A failed `@each` item no longer refuses the next run.** Each item's local run was
  kept under the cell's id, so the next item's run replaced a failed one before it was
  closed. Its lease went on being renewed while the process ran, and lapsed a minute
  after, so a rerun was answered "already running" all that time. Every item's run now
  ends with the item, as a failed plain cell's does; `@per_variant` instances too.
  (#1700)
- **A function from another cell can use that cell's upstream values on the warm
  worker too.** A def that closes over another cell's import or value (`math`, an `rng`)
  is stored with those values, but only the cold harness put them back, so a cell or
  `@each` item that called it on the warm worker got `NameError`. The warm worker now
  hydrates them as the cold harness does. (#1701)
- **A cell after a writer is stale once the writer's tables land.** A run's
  `@write_table` writes and its read-write mount sync-back land after the token its code
  ends with, so a cell `@after` it keyed meanwhile stayed ready on what was there before.
  One more token now follows them, for Python and R cells, loops, `@each` and
  `@per_variant` cells, however the run ends. A Tests tab click that finds no pytest, and
  cannot install it, no longer counts as a run of the cell. (#1688)
- **An SSH worker tunnel that exits says why.** Its `ssh` wrote to `/dev/null`, so a
  forward that could not start (the local port taken, the key refused, the host key
  changed) showed only as `/health` not answering, after the whole health timeout. A
  connect now fails as soon as `ssh` exits and quotes what it printed; a reopen logs the
  reason, once per reason in an outage. (#1687)
- **A cell after an upstream that ran again is stale and runs again.** An `after` edge
  only ordered a Python or R cell, so a cell after a setup kept its cache when the setup
  ran with a new body, and every cell after one stayed ready; a SQL write after a seed
  that ran again unchanged stayed a cache hit, its rows gone with the rebuilt database.
  Each `after` edge is now part of the cell's key: the upstream's last run, a token its
  code mints as it starts and as it ends, kept in `.strata/runs.json`. A run that fails,
  times out or is stopped counts, as does a run of the upstream's Tests tab or one in
  another process; a cache hit or a refusal does not, nor does a reopen or an imported
  snapshot. A prompt cell's `after` still only orders it. Such a cell is not reused from
  a team store. Cells with `after` miss their cache once after the upgrade. (#1681)
- **A sweep in another process no longer takes a running `@each` cell's results.** An
  `@each` or `@output_dir` run stores its items or files before the manifest that keeps
  them, and the sweep held off only for runs in its own process. A server opening a
  notebook while a CLI run of it was over an hour in removed what the run had stored,
  and the run failed at its last step. A running cell now holds a lock file in the
  notebook's store, which every process's sweep waits for (#1677).
- **Two processes that start one cell at once no longer both run it.** A local run read
  the computation's open build and, finding none, created and opened one in two more
  transactions, so two processes on one store (a CLI run beside the server) that both
  found nothing could each run the cell. The run now opens its build with vestigo
  0.8.0's `BuildStore.open_build`, one transaction under the computation's lock, and the
  second process is refused as when the run was already going (#1674).
- **Two different scans no longer share a cache entry by construction of their key.** The
  `scan@v1` identity hash joined its fields with no separator, so text in one field
  could stand in for the next, and the filter fingerprint could not tell a string that
  spells a date from the date. The identity is now hashed as JSON over named fields, and
  the filter, projection and reading fingerprints are full SHA-256 digests.
  `strata_client.compute_filter_fingerprint` returns 64 hex characters (was 16). Every
  stored scan result is keyed anew once, and the row-group cache moves to format
  version 7, removing the old entries at startup (#1671).
- **In a multi-node deployment, a stream stays reachable from every node while it lives.**
  A node's claim on a stream expired one `STRATA_STREAM_STATE_TTL_SECONDS` after the
  stream was created, while the stream lived on as its GETs re-armed it, so a retry
  routed to another node got `404`. Each node now renews its live streams' claims three
  times per TTL and removes expired ones (#1670).
- **A local run's close no longer ends another process's run of its cell.** A run's
  lease owner was its process (`hostname:pid`), so two processes on one notebook store
  with the same hostname and pid (two containers given one hostname, both pid 1) shared
  it: a run that lapsed and then ended dropped the lease of the process that had resumed
  its build, and that run was fenced and ran again. The lease owner is now the run's
  attempt (`hostname:pid/<attempt>` in the ledger) (#1669).
- **A recreated Hadoop-style table no longer plans as the table it replaced.** The
  Iceberg metadata cache kept every remote `metadata.json` and manifest by location. A
  Hadoop-style table names its metadata `vN.metadata.json` and starts at `v1` again
  when dropped and created at the same location, so the new table loaded the old one's
  schema and snapshots from the cache. Only files named with a uuid, as Iceberg's
  writers name them, are cached now; such a table is read from the store each time and
  no longer plans while the store is down (#1668).
- **Run All gives what running each cell gives when cells share functions.** In a Run
  All batch, a cell that changed an upstream value without naming it (by calling a
  function that appends to it, or through a list holding it) passed the change to later
  cells. A function from a cell run on its own, or from a cached cell, failed with
  `NameError` when called, and two calls to it shared a change. Each cell now sees the
  stored values, as it does run alone. (#1660)
- **A cell imports its own `datasets` and `tables`.** Every process that ran a cell put
  Strata's notebook package first on `sys.path`, so its `datasets.py` and `tables.py`
  shadowed Hugging Face `datasets` and PyTables, and transformers' `Trainer` failed to
  import. They start with `python -P` now; a script a cell test starts imports its
  neighbours again. (#1659)
- **A cell whose file is missing is an error, not an empty cell.** A cell `notebook.toml`
  lists whose `cells/` file was gone ran with no code and passed `strata validate`. It is now
  the error `cell_file_missing` until the file is restored or the cell rewritten, and a REST
  edit refreshes every tab's diagnostics as an editor edit does. (#1667)
- **A seed that ran last session reopens ready.** A SQL write cell with no `-- @cache` was
  keyed on the session, so every reopen of `sql_orders_report` showed the seed, and every
  cell after it, stale, and Run all seeded again. A write cell is now also reused in a
  later session while it is the only write cell on its SQLite file and the file is exactly
  as its run left it. A deleted or changed file, a second write cell on it, and any other
  database run it again in a new session, as before; explicit `session`, `forever` and
  `ttl` keep their meaning. (#1672)
- **A SQL cell after a seed runs again once the seed computes something else.** Its key
  covered only the variables it binds, so a cell `-- @after seed` under `forever`, `session`
  or `ttl` kept its old rows after the seed ran with a new body, or again in a new session
  under `@cache session`. The key now carries each `@after` upstream's last
  run. (#1673)
- **The server reopens an SSH worker tunnel whose `ssh` exited.** Nothing reconciled
  tunnels, so one that dropped (a laptop that slept) stayed down until `add-ssh` ran
  again. The server now checks every 30 s and reopens a dead forward on the same ports.
  A worker is sent cells and its token only while `/health` through the tunnel answers as
  the worker it launched; otherwise a cell run on it is refused, with the reason. (#1675)
- **A SQL `@name` must be a variable name.** One that was not (`top-orders`, `Hottest
  stations`) fell back to `result` without a word, so a cell reading the name found nothing.
  It is now the error `name_unreadable`, as on a prompt cell, and both refuse a keyword such as
  `class`. A notebook whose SQL `@name` is a label needs an identifier there. (#1665)
- **A `@stochastic` R or prompt cell keeps every run.** Each run is meant to be a version of
  its own, as on a Python cell, but R and prompt cells stored under the plain output key, so
  every run superseded the last. (#1666)
- **The shared-object warning names only outputs that are stored.** `fig, ax =
  plt.subplots()` in a cell nobody reads warned that the two share a Figure, though neither
  is kept. A run now checks only what it stores: what other cells read, a scratchpad's
  unread outputs, a leaf's under `strata run`, and a loop's carry. Workers receive the list
  as `stored_vars`. (#1661)
- **SQL annotation validation says what a SQL cell reads.** It warned that `-- @variant`,
  `-- @per_variant` and `-- @stochastic` do nothing there. `@variant` works and no longer
  warns; `@stochastic` now keeps every run's result under its own run, as in Python;
  `@per_variant`, which never fanned out outside Python and left its reader an empty dict, is
  the error `per_variant_not_python` on SQL, R and prompt cells. (#1662)
- **`@app hide` is read from the cell's annotation block, in any language.** The app view and
  export matched `# @app hide` anywhere in the source, a string included, and never saw a SQL
  cell's `-- @app hide`. Both read the parsed annotation now, a live app view follows an edit,
  and an `@app` line after the code warns (`app_outside_annotations`) that it is not read.
  (#1663)
- **`@loop` runs Python cells only.** An R, SQL, prompt or widget cell with `@loop` went
  down the loop path, which runs the source in the Python harness. `@loop` and `@loop_until`
  outside Python are now the error `loop_not_python`, and the cell does not run. (#1664)
- **A scan filtered on a NaN value plans.** A filter such as `value = NaN` failed the
  scan while the planner pruned files, unless an unfiltered scan of the snapshot had run
  first. The filter now prunes row groups only. (#1657)
- **A rerun no longer fails a run another process has just resumed.** With two processes
  on one notebook's store, a rerun of a cell whose interrupted run another process resumed
  a moment earlier failed that build and killed its run. The rerun is now refused, as it
  would be on one process. (#1653)
- **A resumed run keeps its first checkpoint.** A run that died while a checkpoint was
  being written, or whose checkpoint failed to write, numbered its next attempt's
  checkpoints from the one it resumed, so the first collided with the abandoned one and
  was skipped; a run dying there again never got past it. It now numbers past every
  checkpoint the build has. (#1646)
- **Run All runs a `@nocache` cell once.** A cell run on its own after a batch (a worker,
  an explicit timeout) ran a batched `@nocache` cell it reads again, repeating its side
  effects and reading a different value than the batch did. (#1646)
- **A row group the cache cannot keep is still returned.** A full disk, or a cache clear
  during the write, failed the scan that had just read it. A write that fails halfway no
  longer leaves an entry without its metadata, or one the cache's size still counts.
  (#1646)
- **A scratchpad's daemon starts when another process takes its port first.** Its port
  was probed free and closed before the daemon bound it; a server that took it between
  answered the setup's health check, and the setup opened the scratchpad there and failed.
  `/health` now names the server's `pid`. The setup waits for the daemon it started and
  gives up a taken port for another, whether what took it answers HTTP or not, and
  `strata scratch stop` no longer waits 30 seconds on another Strata server that took the
  port of the daemon it stopped. (#1656)
- **A failed change of a notebook's Python puts back the pyproject it had.** When the
  new interpreter could not be installed, the rollback restored `requires-python` only if
  it pinned one minor (`==3.12.*`); a hand-written range such as `>=3.12` was left as the
  failed minor, with the venv already deleted. The spec is now put back as written and
  the environment synced again. (#1648)
- **A stale cell keeps its outputs after a reopen.** A cell whose current key finds
  nothing stored (an input changed, its source was edited, an upstream went stale, it has
  a read-write mount, or a mount's credential is missing) reopened pointing at nothing,
  where the session that ran it still pointed at its last outputs, and a cell reading it
  was keyed as if it had never run. (#1637)
- **A deny rule refuses a table under every spelling of its name.** Rules matched the
  name as requested, so a catalog that resolves names case-insensitively (Glue, Hive)
  served `lake:FINANCE.ledger` past a deny on `*:finance.*`. Deny rules now match in any
  case; allow rules, and principal patterns, match only the spelling they name, on
  Windows too, where every pattern had matched any case. (#1635)
- **Run All no longer lets a cell see another's in-place change of an input.** A cell
  that changed an input in place (`xs.append(...)`) without publishing it changed only
  its own copy when run alone, but in a Run All batch the cells after it read the changed
  value, and cached what they computed from it. The batch now loads the stored value
  back after such a cell, as a single run would see it. (#1634)
- **A cell skipped behind a failure says so, whatever runs after.** When a cascade's step
  failed, every later step was marked stale, so an unrelated cell lost its own error; now
  only the steps that read the failure are marked. And a cell blocked behind a failure
  that had never run was shown stale by Run All but idle once anything else ran; it now
  stays stale while the failure stands. Run All and cell-by-cell runs leave the same
  statuses. (#1634)
- **A stream waiting for a slot is not expired under its GET.** A retried GET that got a
  429 restarted the stream's cleanup while the first GET still waited for admission; with
  a stream TTL shorter than the wait, the stream expired, its artifact was failed, and
  the first GET, once admitted, answered 500. Expiry now waits for the GETs in the
  queue. (#1632)
- **A caller holding a stream slot keeps its per-client cap.** After 10,000 other callers
  its semaphore was evicted while held, and its next request got a fresh one, admitted
  past `per_client_interactive` or `per_client_bulk`. Only idle callers are evicted now.
  (#1632)
- **A file registered again at the same path is read again.** A Hive-layout file
  rewritten in place and registered again (the old entry removed, the new one added) was
  served from the row-group cache when it kept its size, since the cache knew it by
  table, path and size. Its old footer also pruned the new rows by the old statistics,
  filled a partition column the file omits with the old value, and after a rename failed
  the scan. Every cache of a data file (row groups, footers, the column layout) now also
  names the snapshot that added it, which registering a file changes and an append
  keeps. The planning metadata store is discarded once, and the row-group cache misses
  once. (#1627)
- **An edit cannot change a running cell, and a cell edited mid-batch is not shown
  ready.** `PUT /cells/{id}` and the MCP `edit_cell` tool accepted an edit of the running
  cell, which the WebSocket refuses, and the recompute after any of their edits showed
  the running cell idle, then ready on a source it never ran. They now refuse it (REST
  answers 409 `cell_busy`) and leave a running cell running. A Run All cell edited while
  it waited ran the source the batch had planned and was shown ready; it is now stale.
  (#1622)
- **A run whose lease lapsed with nobody else wanting it goes on.** A local cell run
  holds its build's lease, renewed every 20 seconds. A laptop asleep through the cell,
  or a minute of blocked event loop, let it lapse, and every later checkpoint and the
  final store were refused, so a run that finished lost its outputs. The run now renews
  the lease, or goes on in a new attempt of the same build when no other process took
  it. (#1620)
- **A metrics writer thread ends with its collector.** Every metrics collector started a
  thread that only interpreter exit stopped, and both the thread and its exit hook kept the
  collector: each server lifespan, and each row-group cache or fetcher built without one,
  added a thread for good. The thread now starts with the first log (the cache's and the
  fetcher's never log), a server stops its own when it shuts down, and a collector dropped
  without being shut down takes its thread with it (#1624).
- **An OS timeout is the run's error, not its timeout.** Python raises the operating
  system's ETIMEDOUT (a chown on a network filesystem, a store on NFS) as a timeout, which
  a run took for its own deadline, here or on a remote worker: the cell said it timed out
  after its limit, a loop that its iteration had, a cold run that its harness left no
  result, and Run All ended its batch as if the harness had died. It now fails with that
  error. In Run All, an error while serving a batch fails the cell it was on, and the run
  goes on with the cells after it; it used to end Run All with that cell still shown
  running. (#1619)
- **On Windows a server's cells end with it.** A server stopped there (`strata scratch
  stop` terminates it) or one that crashed left a running cell, and what it started,
  running on: Windows has neither the lifeline nor the process groups POSIX ends them
  with. The server now runs in a job of its own, which Windows closes as it exits,
  ending every process left in it. (#1617)
- **A scratchpad's warm worker is not lost when its check fails.** A worker is checked
  against the environment it was built on as it is taken from the pool. When that check
  raised, or the run was cancelled during it, the worker was neither handed out nor
  stopped: it ran on outside the pool, which stayed one short, and a check that raised
  failed the cell. The worker is now stopped and replaced, and the cell runs cold. (#1616)
- **A run no longer holds up the server while it hands its files to the harness user.**
  With a harness user, the sweep for processes earlier cells left running and the change
  of owner of the run's directory ran on the server's event loop, so every notebook and
  socket it served waited for them on each run: the longer, the more processes the host
  ran or files a mount staged. They now run in a thread. (#1614)
- **A warm cell whose head the server could not record runs once.** When applying a
  cell's `strata.head` failed, the warm worker's error was taken for a missing worker, so
  the cell ran again cold, its side effects with it. The run now stops and fails with
  that error, warm or cold. A checkpoint the server cannot begin is skipped, as one it
  cannot stage already was. (#1613)
- **A lock that moved outside Strata is installed before the next run.** A cell's key
  reads `uv.lock` on disk, but the cell ran in the environment as it was last synced.
  After a `git pull`, a branch switch or `uv lock` in a terminal, a result computed
  with the old packages was stored under the new lock's key and came back as a cache
  hit once the environment was synced. A run from the notebook, the REST API, an agent
  or the scratchpad now syncs first when the lock is not the one last installed: the
  same `sync` job as the Environment panel's, which the run waits for. It is tried once
  per lock, so when it fails the run goes ahead in the environment as it was and
  publishing stays refused until a sync succeeds. (#1606)
- **Starting a cell no longer installs into its environment.** A Python cell with no
  warm process started through `uv run`, which syncs the environment first. A
  `pyproject.toml` edited outside Strata (an editor, an agent, a `git pull`) was then
  locked and installed by whichever cell next started cold: with
  `notebook_env_backend = "shared"`, into the environment every notebook with that lock
  links to, and in any notebook outside its lock on `uv.lock` and its environment log.
  The harness now starts on the environment's interpreter, as a warm process, a
  service-mode cell and a scratchpad in its project's environment already did, so such
  an edit waits for the next environment sync, and a cold cell no longer waits on uv or
  needs it on `PATH`. Until that sync, a cold cell runs in the environment as it was
  last synced, as a warm one always has, and publishing stays refused while `uv.lock`
  and the installed environment differ. A cold cell whose environment was deleted says
  to sync it, where `uv run` rebuilt it unasked. (#1603)
- **Every local Python cell runs with its environment active.** `VIRTUAL_ENV` names the
  notebook's environment and its `bin` leads `PATH`, so the `python`, the `uv pip` and
  the console scripts a cell starts are the notebook's. Only a cold cell had that, from
  `uv run`; a warm one and a Run All got the server's `VIRTUAL_ENV` and `PATH`, which
  for a server started with `uv run` are Strata's own. The server's
  `UV_PROJECT_ENVIRONMENT` and `UV_PYTHON` no longer reach a cell. (#1603)
- **On Windows a process that missed the Ctrl-Break is sent it again.** Strata stops a
  cell or warm process there with a console Ctrl-Break, waits two seconds, then kills
  it. A venv's `python.exe` is a launcher that leaves console events to the interpreter
  it starts, so one sent before that interpreter was up reached nothing: a warm worker
  stopped just after it started sat out the grace and was killed. The event is now sent
  again every quarter second while the process lives. (#1607)
- **A stopped process's pipes are closed with it.** Since CPython's gh-119710 (3.13 and
  3.14 patch releases) asyncio's `wait()` returns when the process exits, whoever still
  holds its pipes: a descendant that outlived it, on Windows a venv launcher's
  interpreter for a moment. Strata then left the pipes to close when the other ends did.
  It now closes its own ends once the process is reaped. (#1607)
- **On Windows a scratchpad daemon is killed only as the process it was started as.**
  Windows gives a dead process's pid to the next one, and a kill by pid ends whichever
  holds it. A setup that failed killed its daemon by pid after the daemon had exited,
  which could end an unrelated process. The daemon is now noted with its creation time,
  and the kill checks it on the handle it kills through. (#1608)
- **On Windows a stopped scratchpad daemon has let go of its files.** A venv's
  `python.exe` there is a launcher and the server its child, so the pid Strata kept was
  the launcher's: `strata scratch stop`, `rm` or a restart went on while the server
  still held its stores, and the next opener got `disk I/O error`. The server is now
  started as the process itself. A killed process also reported its exit code some
  milliseconds before its files closed; a stop now waits on the process handle. (#1612)
- **A process named in bytes that are not UTF-8 no longer fails every run as the
  harness user.** Before each such run, the sweep for what earlier cells left running
  decoded every process's `/proc` status strictly. A process can name itself anything,
  so one that a cell left running with such a name made each later run fail before
  it started. (#1605)
- **On Linux before 4.1, or without PID namespaces, runs as the harness user no longer
  all fail.** The same sweep read each process's session from the `NSsid` line of its
  `/proc` status, which those kernels do not print, and raised before every run. It
  now reads the session from `/proc/<pid>/stat` there. (#1605)
- **A cell's test result shows without hovering.** It sat in the hover-only action
  column; `tests 2/2` is now in the header, next to the state, and opens the Tests
  panel. (#1441)
- **A cell's `reads:` line lists what it reads from other cells:** the names on its
  incoming DAG edges, not every free name, so the ambient `strata` client is not listed.
  (#1416)
- **The terminal viewer shows `cached` at any width.** The time column moves next to the
  status glyph, before the label that clips. (#1417)
- **A run that cannot save an output says why:** which output and the reason (it cannot
  be serialized, or the run never set it), where it said to check the server logs, or
  `store_outputs returned False` in Run All. (#1421)
- **A cached badge keeps its saved time across a page reload.** (#1425)
- **A short cell is as tall as its contents.** The hover-only action column took room;
  it now floats over the gutter, and a collapsed cell has all its actions back. (#1429)
- **A markdown cell shows no state.** It was green from the moment a notebook opened, as
  if it had run. (#1430)
- **A shared or worker environment's console scripts run wherever the directory is.**
  `uv sync` made the environment itself, and such a venv writes its own path into every
  console script, so a directory moved or copied elsewhere ran `python` and imported
  but failed each script with "required file not found". Strata now creates the
  directory with `uv venv --relocatable` before the sync, under
  `notebook_env_backend = "shared"` and on a worker building a notebook's lock, so a
  script starts the interpreter beside it. It finds that with `realpath`, which
  coreutils and macOS 13 and later have. Environments already built stay as they are
  until their lock changes. A worker's relative `STRATA_WORKER_ENV_ROOT` is now read
  against the worker's directory, where uv built the environment in another place and
  every cell failed with "has no interpreter". (#1604)
- **Stopping the scratchpad's daemon waits for its process to exit, not only its
  port.** `strata scratch stop`, `strata scratch rm` and a restart went on once the
  port closed, while the process could still hold the scratchpad's store: elsewhere
  its shutdown still closes its sessions, and on Windows, where a stop terminates it,
  its open files made a store opened right after fail with a disk I/O error. A
  process that has not exited within the stop's 30 seconds is now an error, as a port
  still open was; on Linux a zombie nobody reaps counts as exited, read from `/proc`.
  (#1602)
- **A scratchpad whose environment probe failed is still keyed, audited and reported
  as attached.** Its record keeps its cells in the project's overlay, but the lock hash,
  the local packages, the read audit's scope and the runtime metadata decided from the
  probed identity alone, which a failed probe removes, and read the scratchpad's own
  lock and `.venv`. All of them now ask one predicate. (#1601)
- **A pickled value previews as Python prints it, not as its type name.** A list of
  tuples or a dict with int keys previewed as `<list object>`, so the scratchpad's `run`
  showed no answer and the agent ran the cell again to print it. Lists, tuples, dicts,
  sets, the standard library's counters and ordered and default dicts, named tuples and
  plain values (numbers, strings, dates, decimals, UUIDs, paths, numpy numbers) now print
  as Python prints them, cut at 1,000 characters; a counter ranks its counts only when
  they are Python's own numbers. Anything else, a subclass among them, shows as
  `<Name object>`, so building the preview runs none of the cell's code. The web UI, the
  TUI and export show the same text. (#1599)
- **The scratchpad's inventory sees a project file edited under a running daemon.** A
  cell keyed on a module it imported, or a file it read, stayed `ready` in the
  `scratchpad` tool and `strata scratch show` after the file changed, until something
  else made a staleness pass; only a run found it. The tool now looks at those files
  again first and, when one moved, makes the pass, so the cell and its downstream read
  `stale` with the file named. An observation of what a cell read, taken while a run of
  it recorded newer reads, no longer comes back over that record, and a file's fresh stat
  goes only to the record it was taken for, so restoring older content over the same
  paths no longer serves the newer run's result. A scripted run of the
  flagship workflow (load, three questions, a module edit, the daemon stopped, a fourth
  question in a new session) pins the whole path, its counts exact. (#1597)
- **An interrupt during a warm cell no longer runs the cell twice.** A worker that printed
  no whole result read as "pool unavailable", so the cell ran again cold. The worker now
  reports the failure with the cell's print trail, as the cold harness does, on a line of
  its own after any it tore, as is each run event; the pool and the cold relay skip a
  torn line, and a worker that Ctrl-C ended before any result fails the cell instead. The
  warm worker's protocol has its own copy of fd 1, which a cell's child processes do not
  hold: what they print goes nowhere, as on the cold path, where before its first line
  sent the cell to a second, cold run; R's worker, whose children share its stdout, drops
  their lines too. A warm R worker that Ctrl-C ended fails its cell too. A client close
  that raises (an interrupt, or a cell's own `strata.close = sys.exit`) keeps the cell's
  result on the cold and the warm path, and no longer ends a run-all batch; an interrupt
  there still stops it. (#1593)
- **A cell that calls `sys.exit()` fails like one that raises.** Its error says the cell
  exited, with the cell's own traceback, alone, on the cold and the warm path, in a run-all
  batch and in `@loop_until`; `exit()` at the inspect prompt fails that line. Before, the
  cold harness left an empty result file, the warm worker exited without a result, and a
  batch's process exited with no frame for the cell. An interrupt (Ctrl-C in the server's
  terminal) now leaves a result on the cold and the warm path, and a failure whose
  exception cannot be read (a `str()` or an attribute that raises) is still reported as
  itself. (#1591)
- **A scratchpad cell can read a value that needs the project's code.** A project class,
  a module, a cell's function, or what a pickled value imports as it loads resolves with
  the project first on `sys.path`, as an import in the cell does, instead of failing with
  `ModuleNotFoundError`. What that loading reads keys the cell, a native read in a
  `__setstate__` included; what the harness imports itself to rebuild a value does not. (#1590)
- **The scratchpad's guidance no longer tells agents that editing a file a cell read
  leaves it cached.** It re-runs; only what a process the cell started read goes
  unseen, which is when to pass `fresh=True`. (#1587)
- **A scratchpad run keyed on what it read no longer warns about those reads.** Its
  `undeclared_import`, `undeclared_read` and `undeclared_listing` warnings said its
  cached result would not change with the file, which its key does. (#1587)
- **On Windows, a run that read or imported a file on another drive no longer fails.**
  The audit's suggested fix took a path relative to the notebook, which Windows cannot
  do across drives, and the run failed with `path is on mount 'D:'`; such a path is now
  named as it is, and a drive root is never suggested as a mount. (#1586)
- **Showing a cell's value no longer imports matplotlib or PIL.** To tell whether a value
  was a figure or an image, the serializer imported both, so every cold run in an
  environment with matplotlib paid its import, and the first on a machine (or under a new
  HOME) built matplotlib's font list: a scratchpad's first `run` of `pow(3, 100, 1009)`
  took 12.6 s. A figure or image implies its library is loaded, so it is now looked up in
  `sys.modules`, and a PNG's size is read from its header, not through PIL. That first
  run now takes 0.46 s, and later runs 0.18 s where they took 0.4 s. (#1580)
- **A cell whose value Arrow cannot hold, such as `df.dtypes`, no longer breaks its
  notebook.** Its display named an unnamed Series's column `0`, a number, and reading
  that display back failed, so `strata status`, `cell add` and every later run raised
  until the cell was edited. A display's column names are now strings, as Arrow's are,
  and a display stored before this loads too, so a notebook it broke opens again; the
  stored value keeps its labels. Such a value also loads back with its MultiIndex
  columns whole and an unnamed Series unnamed (they came back transposed, and named
  `""`). (#1578)
- **`strata cell rm` without a server removes a cell as a session does.** Removing a
  group's active variant promotes the next one, removing its last member drops the
  group, and the table, read and write indexes forget the cell. Before, the variant
  pointer dangled until the next open warned of it. (#1574)
- **A cell run, test run or dependency change through `--server` no longer fails at 30
  seconds.** The CLI waited 30 seconds for the server's answer and then reported
  `cannot reach`, while the run went on. It now waits for the run or resolve to finish.
  (#1564)
- **MCP tool descriptions read the same on Python 3.12.** Python 3.13 and later strip a
  docstring's indentation when compiling, and 3.12 does not, so on 3.12 every notebook
  MCP tool's description had its lines indented. Each one is now its cleaned docstring.
  (#1560)
- **What opens a notebook's database closes it.** These now close the stores they
  opened:
  - closing a session, through the close and delete routes or the idle and memory
    sweeps; both delete routes now close every session on the directory, and refuse
    while any of them runs a cell or changes its environment;
  - the server's shutdown, for every session still open;
  - a session that fails to open, with its warm pools;
  - `LocalNotebookOps`, through `close`, `aclose` or a `with` block, with the warm
    pools of a session it opened; one wrapping a server's session leaves it alone;
  - an export, which now opens the store once rather than per output;
  - a snapshot import, before it moves the notebook in.

  A reset of the API key or stream ownership store closes the database it opened, and
  `strata apikey --dsn` closes its connection pool. A store given another owner's
  database leaves it open. On vestigo 0.7.0, which keeps a SQLite
  store's connections between calls, closing releases them, so an open database no
  longer stops Windows from deleting or moving the notebook. (#1563)
- **A team-cache pull lands all of its values or none.** A pulled result was written one
  variable at a time, so a write failing partway left some of the teammate's values beside
  the cell's earlier ones. The values are now one release, current together; when the
  release is refused the cell runs. (#1554)
- **A reverted edit's outputs come back together.** Reverting an edit (a cell's source
  changed and changed back) reuses the earlier run's results by copying each value,
  display and console back, one commit each, so a blob gone partway left some from the
  earlier run and some from the later one. The copies are now one release, current
  together or not at all; when one is missing the cell runs. (#1553)
- **A Python run's displays and console are current only with its outputs.** A single
  Python cell run made its variables current, then each display and its console alone, so
  a display that failed to store, or a crash between the two, left the new values beside
  the previous run's displays, and a leaf run whose release the ledger refused still showed
  what it printed. They are now made current in the same release as the variables; a
  refused release keeps none of them and fails the run. Run All's batch is unchanged.
  (#1552)
- **A reopen shows the worker a cell last ran on.** A cell's header names the remote worker
  and transport its last run used; a reopen dropped them until the cell ran again. They
  are now kept in `.strata/runtime.json`, and a local run clears them. (#1547)
- **`run_snippet` needs `notebook:write` as well as `notebook:execute`.** It adds a
  cell before running it, so a caller allowed to run cells but not edit them could add
  one. (#1534)
- **Run All warns about a mutation as a single run does.** A cell that changes an input in
  place and passes it on (`xs[0] = 9`, with a later cell reading `xs`) ran warning-free
  alone or in a warm worker, but Run All's batch warned that downstream would see the
  pre-mutation value, which it does not. The batch now knows which inputs the cell passes
  on, and a test pins cold and batch to the same warnings. (#1535)
- **A run that fails on the server's side stops its harness.** A cell run or a Run All batch
  that ended by an exception other than a cancel or a timeout, such as a callback that
  raised, left the harness running the cell's code, unreaped, and its pipe readers
  pending. Every exit now stops the harness's process tree first, and a batch does so
  before its folder is removed. (#1540)
- **A cell after a loop reads ready after a reopen.** A cell ordered after a `# @loop`
  cell (`# @after lp`) keys on the loop's final state, which a reopen did not point the
  loop at, so the cell read stale (upstream) until it ran again. (#1545)
- **A `# @per_variant` cell and what reads it read ready after a reopen.** A reopen looked
  for the cell's result under its plain id, not its `@variant=` ones, so the next
  `# @per_variant` cell read idle and the cell that reads them stale (upstream). (#1546)
- **Downloads close the stored blob however the client leaves, and dropped catalogs close.**
  An artifact's data, a signed build blob, a publication, an output folder's file and a
  scan stream kept the stored blob open when the client went away before or during the
  body. A named catalog dropped for new credentials and a catalog rebuilt after its
  connection failed kept their connection pools open, and stopping the cache warmer did
  not wait for the plans its cancelled jobs were still running. `strata run` and the
  notebook CLI also leave no R warm worker running when they finish. (#1515)
- **Uploads and table reads close what they open.** An artifact upload, an import, a worker's
  execute request and the reference executor left each form part's spooled temp file open, and
  every `@table` read, `@write_table` write, table export and catalog read in SQL left its
  Iceberg catalog's SQLite connection open; each waited for the collector. The server also
  closes its own catalogs when it stops. (#1513)
- **A warm worker warns about mutations as a cold run does.** A cell run on the warm pool
  warned when it changed an input in place and passed it on, which a cold run rightly does
  not, and never warned when two of its outputs shared one mutable object. (#1507)
- **A Jupyter import survives a cell Python cannot read.** A cell nested past the parser,
  such as a chain of tens of thousands of `+`, made the whole import fail; it now imports
  with a warning, and the notebook refuses to run that cell until the expression is split.
  Half an emoji in a cell's JSON (a lone surrogate) failed the import too; it now imports
  as U+FFFD, with a warning naming the cell. (#1500, #1503)
- **A failed cell keeps its traceback through a reload.** A reload or a reopen showed a red
  cell with no reason, and a later sync could wipe the traceback from an open page. The full
  traceback is saved beside the trimmed one, so its section comes back too. (#1455)
- **A traceback quotes the line that failed,** with Python's marker under the failing
  expression. Each cell now compiles under its own name, so frames read `<cell ba3b7451>`
  rather than `<cell>`, and a function defined in another cell quotes its own line, never
  the running cell's. Remote workers get the cell id over the push route too. (#1456)
- **A cell's header keeps its duration through a reload.** `ran in` and `loaded in` used to
  disappear, leaving the cached badge with no time beside it. (#1457)
- **The notebook header fits a phone.** Below 600px it takes two rows, and its menus span
  the page instead of running off its left edge. (#1454)
- **The Logs and Artifacts pages' header fits a phone.** "strata" no longer wraps under its
  diamond, and the theme button stays on the page: the links share Back's row and the
  breadcrumb takes the row below. (#1463)
- **The Artifacts page loads the store its route names.** Moving from the server store to a
  notebook's, or between two notebooks', kept the last store's name, rows and totals. (#1465)
- **A notebook's store page leaves out its runs' placeholders.** Each run's placeholder
  version is failed once the run ends, so the page counted one failed version per run.
  Placeholders made before this keep their old id and stay listed. (#1476)
- **The CLI and MCP hand back both forms of a traceback.** `strata run` adds
  `traceback_full`; `cell run` and `run_cell` add `traceback` and `traceback_full`;
  `cell show` and `get_cell` add `error_full`. (#1458)
- **A failed cell's traceback starts at the cell.** The frames of Strata's own harness
  before the cell's first frame are gone, library frames after it stay, and the error line
  prints once. **Full traceback** under the error keeps the whole thing for a bug report.
  Cold, warm and Run All failures now read the same: a warm run printed the error line
  twice, a cold one and Run All showed only that line in the browser, and a syntax error
  chained two tracebacks. A loop or `@each` failure says which iteration or item. (#1444)
- **A fresh notebook no longer logs warnings about nothing.** A table an upstream cell has
  yet to write is an ordinary state, so its unresolved fingerprint logs at debug; a catalog
  that cannot answer still warns. A warm worker gets 60 seconds to start, not 10: its first
  start in a fresh environment compiles what it imports, 20 to 24 seconds with `pandas` and
  `pyarrow` measured here, and it was killed for it. (#1439)
- **`[[mounts]]` or `[[workers]]` appended by hand to a new `notebook.toml` is valid.** The
  scaffold wrote `mounts = []` and `workers = []`, and TOML refuses to define a key twice. An
  empty section is now left out. (#1439)
- **Run All stores what happened, in the order it happened.** A cell whose outputs failed
  to save left a stored display behind with no value. A display that failed to store was
  still reported, with no file behind it. Displays now record the source that ran rather
  than an edit made during the batch, and a fan-out instance's output can be staged as an
  input from outside the batch. (#1432)
- **A loop cell that fails reports it like any other cell.** A display that couldn't be
  stored, or an iteration whose carry file was missing, ended the request with an exception
  instead of a failed cell. It's now a failed result that keeps the loop's output and
  mutation warnings, and its `@output_dir` folders if the outputs hadn't saved yet. (#1431)
- **A team store failure no longer fails your cell.** A problem offering finished outputs
  to the team store could fail a cell whose outputs were already saved, and stop a Run All
  partway. It's now logged and the run goes on, and one output that can't be offered no
  longer stops the others. (#1427)
- **A worker is told to stop whenever Strata stops waiting for it.** A remote request that
  times out or drops, and a job status reply Strata cannot read, now cancel the job, so the
  machine isn't left computing for nobody. An unreadable status also reads as a job status
  failure, where before it reported "setup failed" or a raw parse error. Cancelling a
  signed-transport cell before its request went out raised `UnboundLocalError`; it now
  cancels cleanly and leaves the worker alone. (#1426)
- **A run that fails to start leaves no descriptors open.** A missing input file, or a
  harness process that can't start, leaked open files in the server. (#1426)
- **A snapshot planned once plans again while the object store is down.** Every scan read the
  table's `metadata.json`, manifest list and manifests from the store before it could use the
  cache, so with the store down every scan failed, cache hits too. Iceberg never rewrites these
  files, so Strata now keeps each one it reads under `iceberg-metadata/` in the cache directory,
  up to `STRATA_ICEBERG_METADATA_CACHE_SIZE_BYTES` (1 GiB), and plans from those copies. A table
  or file never read still needs the store. (#1470)
- **`strata run` and MCP run cells in warm processes.** Their cells all started cold, though
  the session had warm processes ready: only the UI used them. An `@each` cell over 300 items
  took 60 s through `strata run` and now takes 26 s. (#1468)
- **A DAG label stays off its own edge.** An edge running down and to the left no longer
  passes through its variable name. (#1413)
- **A `@per_variant` cell shows every variant's displays.** A cell that plotted or displayed a
  value per variant showed nothing: each instance stored its displays under the cell's own id,
  so one variant replaced another's, and the fan-out never gathered them. Each variant's are now
  stored under that variant, and the cell shows them all, in the order of the variant tabs,
  after a run, a cache hit or a reopen. Each is named in the web UI and the TUI, and carries
  `variant` in `strata cell show --format json` and MCP's `get_cell`. The variants run and
  print in that order too, where they had run in the order of their names. (#1464, #1466)
- **An `@each` cell shows its items' displays.** A cell that plotted or displayed something per
  item showed nothing. It now shows every item's, in the order the items ran, each under its
  item's key, after a run or a hit that lists no item. The manifest names them, so a prune
  keeps them; a copy to another store carries the values only. (#1467)
- **A cached cell writes its table again if the table is gone.** A cell whose `@write_table` target
  was deleted, or whose warehouse was, stayed a cache hit and wrote nothing, so the table stayed
  missing while the cell read ready. A hit on a writing cell now checks each table it writes, and
  writes its stored output into any that no longer exists, without running the cell; a table
  still there is left alone, so an `append` target never gets its rows twice. If that write
  fails, the cell fails with the reason. This applies on every path: Python, R, `@each`,
  `@per_variant`, loops and Run All. A catalog that can't be reached leaves the hit standing.
  (#1437, #1462)
- **A cell can keep what `strata.put` and `strata.materialize` return.** A later cell
  reading the handle failed with "failed to store output artifacts", because the handle
  pickled the run's checkpoint pipe. It now leaves the run's pipe and token behind, and
  reads through the running cell's client. (#1412)
- **The browser tab shows Strata's diamond.** The app never linked a tab icon, and the
  file it shipped was the Vite template's logo. (#1406)
- **The table viewer no longer shows NaN and infinity as `null`.** JSON cannot carry
  them, so a column holding `inf` read `null` and a range ending there read `1.5 – null`.
  Pages, previews and min/max now send `"NaN"`, `"inf"` and `"-inf"`. A pandas NaN is
  stored as a null, so it still reads `null`. (#1404)
- **A markdown cell no longer reads as a cache hit.** Run All gave markdown cells a
  `cached` badge and counted them in the profiler's hits and rows, so a first run said
  `4 cached`. Nothing runs for one, so it now has no badge and is not counted. (#1402)
- **A result known not to match reads stale, and going back reads cached.** A cell
  whose environment or declared outside input changed read idle while it went on
  showing the old result. It now reads `stale · environment changed` or
  `stale · input changed`, and undoing the change returns it to cached. Idle now means
  no result, or no way to tell, as with an input that cannot be read. (#1401)
- **A cache hit shows the console of the run it stands for.** Edit a cell, run the
  edit and undo the edit, and the cell read `ready` with the edit's value and
  console. It now reads `stale` until it runs, and running it brings back the first
  run's console, displays and variables without executing anything. Hits on cells
  with downstream readers replay their console too, where they used to show nothing
  new, and a hit's saved time is the cost of the run it replays. (#1400)
- **A loop no longer holds its carry in memory between iterations.** The server kept the seed and
  each iteration's carry in memory for the whole loop, so a large checkpoint cost that much for
  every iteration. Each iteration now copies it from the store in bounded chunks, and restoring a
  checkpoint of files does the same. (#1438)
- **A table's columns line up, and a null reads as a null.** A numeric column's
  header, stats and cells now right-align together, a null among them. Nulls reach
  the viewer as nulls, not as empty strings, and the Stats row no longer goes blank
  for a table holding an all-null column. (#1399)
- **Run All records what each cell cost, and a cache hit says what it saved.** Run
  All recorded 0 for every cell, so the profiler read "0ms" and later hits were
  priced at nothing. A hit's badge now reads `cached · saved 2.1s`, with the load
  time in its tooltip, or plain `cached` when no earlier run priced it or the load
  took longer than the run. A team hit in Run All keeps the publisher's cost, as a
  single-cell hit does. (#1393)
- **A stale cell says it is stale.** It keeps no `cached` pill, and its previous
  output stays, dimmed, under "Output from the previous run". (#1394)
- **A pandas index no longer shows as a column.** `__index_level_0__` is hidden in the
  notebook, the app view, exports and CSV downloads, and a named index leads as pandas
  prints it. Parquet downloads keep it so pandas can restore the index. (#1394)
- **An R cell restored to an earlier source is served from cache.** Going back to
  source that already ran finds its variables and displays again instead of running
  the cell, as a Python cell does. (#1384)
- **A `:memory:` database stays in memory.** A DuckDB or SQLite connection with
  `path = ":memory:"` opened a real file of that name in the notebook folder, so
  a cell's tables outlived the run and the file could be committed. If a notebook
  relied on that, name a file in `path`. (#1377)
- **A notebook-level mount reaches only the cells that read it.** Every
  cell used to list it, download all of it, and run again when it changed: a
  rollup cell spent 35 minutes downloading a bucket it never read. Those cells
  run once more after this upgrade, as their keys no longer hold the mount.
  (#1376, #1380)
- **`strata run` says where a long `@each` is.** It reports progress at most every
  5 seconds and prints a line per failed item, and labels a cell by its `@name`. A
  failed cell's error now names the exception: `KeyError: 'MAX'`, not `'MAX'`.
  (#1375)
- **A `@per_variant` cell ending in a displayed value no longer reruns every
  variant.** The cache check looked for its displays where they are not stored,
  so every variant missed. (#1372)
- **A `merge` on two key columns no longer kills the server.** `@write_table
  ... merge on=a,b` with about 2,000 rows or more crashed the process in Arrow.
  A merge now also refuses a null or missing key column before writing. (#1371)
- **A stale cell says what really changed.** Change a file in a mounted folder
  and the cell no longer says its source changed: it says mount `data` changed.
  Each good run now saves the parts its key was built from, and the explanation
  compares them with the same parts now, so mounts, tables, fetches, datasets,
  upstream outputs and a SQL cell's connection or a prompt cell's model are each
  named. An input that can't be read is reported as that. When nothing recorded
  explains the change, including a cell last run before this version, the
  explanation says it is incomplete instead of guessing. (#1369)
- **A cell after a prompt cell reads the answer it just gave.** Under
  `strata run`, the cell was keyed without the prompt's answer, so after the
  notebook's `[ai]` model changed it was a cache hit and printed the old
  model's answer. It now runs again on the new one. (#1363)
- **A request refused for its Host counts as unmatched.** With the frontend
  installed, `/metrics/prometheus` counted a request the Host allowlist
  refused under the frontend's route, `/{full_path}`. It is now
  `route="unmatched"`, as without the frontend. (#1362)
- **A SQL cell's connection problem points at the line in force.** With
  more than one `# @sql` line, the later connection wins, but its
  diagnostics pointed at the first `@sql` line. They now point at the last
  line naming the connection. (#1352)
- **A misspelled annotation is flagged.** A `# @key` no parser reads, such
  as `# @wroker gpu` or `# @timout 30`, was dropped without a word, so the
  cell ran on the default worker with the default timeout and `strata
  validate` passed it. Validation now warns `annotation_unknown` on the
  line and names the annotation it is closest to. (#1340, #1341)
- **A name an annotation binds is not an input.** A cell's `@mount`,
  `@table`, `@fetch` or `@dataset` name wired an edge to any earlier cell
  defining the same name. The run binds the annotation's value over it, so
  nothing flowed over the edge, yet editing that unrelated cell reran this
  one. Those names are now left out of the cell's references, as
  `@output_dir` names already were, including a name that shadows a
  builtin such as `input`. (#1339, #1342)
- **A `# @per_variant` cell that defines nothing fans out.** Fan-out was
  detected through the variables the cell defines, so a cell that only
  printed, plotted or wrote ran once with its group bound as the
  `{variant: value}` dict. It now runs once per variant like any other.
  (#1338)
- **A run is keyed on the mount listing it read.** A cell's key came from
  one listing of each mount and its view from a second, taken later as the run
  prepared it, so a prefix that changed in between filed the result under a
  listing it never read; a loop listed again for every iteration. A run whose
  mounts this server prepares, as a cell, a loop, an R cell, a Run All batch
  or a cell's tests, is now keyed on the listing it read, and a loop prepares
  once. A `file://` folder is still read live, as it always was. (#1337)
- **A `# @per_variant` cell's tests run once per variant.** They ran once
  with the cell's own group bound as a `{variant: value}` dict, which no
  instance of the cell ever reads. Each variant now gets its own session with
  that variant's value, and its cases are named `test_x[<variant>]`. (#1336)
- **Run All keys a `@table` cell on the snapshot it read.** A batched cell
  was pinned to one snapshot, then had its key and recorded reads resolved
  again at its cache check and again at its persist. A table that moved during
  the batch filed outputs computed from the old snapshot as the new one's, so
  the cell read ready with stale rows. A batch now resolves each cell's inputs
  once, and its persist files under the key its cache check looked up. (#1335)
- **A `# @per_variant` cell fans out over the sweep it reads.** Whether a
  cell fans out, and over which group, counted every sweep variable in the
  notebook, so a cell below a plain redefinition (`preds = 0`) still ran once
  per variant, each reading the plain value. The validator had its own copy of
  that rule, which also flagged a chained `# @per_variant` cell as reading no
  sweep. Both now read the producers the cell is wired to. (#1334)
- **A cell reads a sweep defined before it.** A cell that read a sweep-mode
  variable before a later cell redefined it got the variable as plain, the
  last variant's value under the one name, instead of its `{variant:
  value}` dict, and run-all could batch it where the dict never forms.
  (#1332)
- **A staleness pass lists each cell's mounts once.** The "why stale"
  explanation recomputed every cell's key from its upstream outputs and
  mounts alone: it listed each mount a second time, and a ready cell reading
  a table, `@fetch` or `@dataset` never matched its cached result, so a
  reason was sent for a cell that needed none. It now explains exactly the
  cells staleness found out of date, with the key staleness computed. (#1333)
- **A `# @per_variant` cell resolves its inputs once per run.** Its mounts,
  tables, fetches, datasets and env were resolved again for every variant
  (and once more after), so a table snapshot could move between variants.
  Every variant of one run now reads the same snapshot; a mount is listed
  and a large read weighed once. Cancelling a fan-out after a worker
  uploaded files no longer fails with `UnboundLocalError`. (#1330)
- **A `# @per_variant` cell fans out when later cells redefine its
  outputs.** Whether a cell fans out was read from the notebook-wide
  producer of its outputs, so once a later cell redefined all of them the
  cell ran once with its group bound as a `{variant: value}` dict. (#1329)
- **A `# @per_variant` instance keys on its own variant.** Each instance's
  cache key covered every variant of its group (and every instance of an
  upstream fan-out), so adding or editing one variant reran every instance.
  An instance now keys on the variant it binds; a group it reads as a dict
  still covers every variant. Existing fan-out instances miss the cache once
  after upgrading, and an open run of one from before the upgrade is not
  resumed. (#1328)
- **An interrupted run is resumable for a week.** A run that died after a
  checkpoint is resumed only by a run of the same computation, so after an
  edit to the cell or an upstream it stayed open forever and its newest
  checkpoint was never collected. Prune now ends a run not resumed within a
  week of its interruption, and its checkpoints go unless a head points at
  one. (#1331)
- **A torch tensor a cell reads owns its memory.** A tensor rebuilt from Arrow
  wrapped the buffer read-only, which torch cannot enforce: an in-place op
  wrote memory the tensor did not own, and torch warned in the cell's stderr
  (seen restoring a generator's state from a checkpoint). It is copied when
  the buffer is read-only. (#1324)
- **The ledger's audit fixes, and Strata's side of them.** The `vestigo`
  package fixes every finding of
  the 2026-10-26 package audit: a deleted dedup canonical hands its bytes to
  every version reading through it and a rooted version is refused;
  `promote_version` carries retention edges, `minted`, `computation_key` and
  `release_id`; a sweep recomputes reachability under the write lock; two
  fresh SQLite first boots both succeed; a reference assertion guards the
  advance of the same name on Postgres as on SQLite; a reclaimed build's old
  attempt releases nothing and a lapsed lease fences its attempt; input
  ports come in byte order on every collation; only a missing object is
  absent on S3 and GCS, other errors propagate; a Postgres connection
  wrapper releases itself when dropped and refuses a nested acquisition over
  uncommitted writes. Strata passes the run's attempt to `attach` and
  `abandon`, records reconstructed definitions per tenant, and takes over
  the repair of embedded builds that bound inputs out of order from the
  ledger's migration 11 as a per-store upgrade step (#1302)
- **An R cell can call a function from another cell.** `y <- f(2)` did not count as reading `f`, so
  the cell failed with "could not find function", and passing `f` by name failed the defining cell
  with "failed to store output artifacts". Functions are now stored, with only what they name from
  their own cell, and a list holding one keeps it instead of turning it into source text. A read
  through an expression, like `model$predict(x)` or `fs[[1]](x)`, now counts too. A cell calling a
  name another cell defines reruns once, because it now depends on that cell. (#1436)
- **A cell that fails after running keeps what it printed and which worker ran it.** A failure in a
  step after the run, such as storing displays, cleared the console and the mutation warnings. On R,
  a failed store, a failed mount sync or any other failure also lost the worker's name. A timeout or
  unexpected failure on a remote worker now keeps the `@output_dir` files it had uploaded, as a lost
  worker and a cancel already did. A failed store keeps its mutation warnings, an R timeout names
  how to raise the limit, and a linked or unsafe output file reports its own message instead of
  "Execution failed". (#1434)
- **A cell refused before it runs takes its old results down.** A failed `@fetch` check, an
  unresolved `@dataset` or `@table`, a refused `@write_table`, an R cell asking for what R can't do,
  or a second run of a running build returned its error and left the last run's displays on screen,
  and the error was gone after reopening the notebook. These now end as any other failure does: the
  displays and console clear, and the error is kept. (#1433)
- **A pinned DuckDB SQL cell hits its cache without the catalog in service
  mode too.** There a `# @cache snapshot` cell over a catalog still loaded
  each pinned table before the cache check, since the cell's confinement
  needed its location, so its cache hit failed with the catalog unreachable.
  The table is now located only when the query runs, and the query is
  confined to its location then, as strictly as before. (#1292)
- **A DuckDB SQL cell over a catalog that vends nothing reads as the catalog
  is configured.** `s3.path-style-access` takes the booleans pyiceberg reads
  (`0`, `no`, `off` turn it off; `1`, `yes` turn it on without an endpoint),
  and `s3.force-virtual-addressing` turns it off. The catalog's and an S3
  mount's keys no longer reach a sibling prefix (`s3://lake/wh` covered
  `s3://lake/wh2`). Each table is loaded once per run, and a table pinned by
  `# @cache snapshot` is located only when the query runs, so its cache hit
  needs no catalog again. (#1282)
- **`.strata/writes/index.json` follows the cell's last good run.** A
  `# @per_variant` cell's entry kept only its last variant's files, and a
  variant that failed or wrote nothing replaced or dropped it before the
  fan-out had succeeded. It now lists every variant's files, merged per mount
  (a path two variants wrote keeps the later one's), once every variant has
  succeeded. A cache hit or a run-all batch drops a stale entry, as any good
  run that writes nothing does, and failing to write the index no longer
  fails a run whose files were already synced. A cell's reads and tables
  entries, and its last good run, are now recorded only after its `rw` mounts
  are synced back, so a failed sync-back or a failed variant leaves them as
  they were. (#1283)
- **An output folder is read more safely from another store.** A store's
  garbage collection no longer fails for good when it holds a folder manifest
  it cannot read (an import can store any bytes under that type); that
  manifest keeps no files, and a notebook's prune keeps every folder file while
  one is there. Reading a promoted folder as `@dataset` streams each file to
  disk instead of holding it in memory, and refuses a file whose bytes are not
  the ones the manifest names. A folder whose file has a row but lost its bytes
  is refused before any of its files is copied. A folder naming a file another
  tenant holds reads that file as missing, in a rebuild, a copy and a
  publication's archive. A publication's archive of a folder manifest that
  cannot be read is a `404`, as for a missing file, not a `500`.
  `strata artifact pull <id>@v=<n> --to <dir>` rebuilds a folder's files
  instead of writing its manifest. (#1284)
- **A `# @per_variant` cell's output folder is listed per variant.** A failed
  variant's folder was kept under the cell's own id, not the variant's, so the
  folder routes listed only failed versions, without saying which variant, and
  prune never released them. It is now kept under its variant, the listing
  carries each version's `variant`, and the file route takes `?variant=`.
  (#1285)
- **A store's garbage collection no longer splits an output folder.** A shared
  store keeps a folder's files and its manifest as separate unnamed results, and
  idle-days and the byte cap took them independently, so a manifest could
  outlive a file it names and stay the team cache's answer for a folder no one
  could pull. A file now goes only with every manifest of its tenant naming it,
  a file is kept if a manifest naming it is used during the sweep, and the cap
  evicts a folder whole (its manifest with the files no other folder names)
  once its most recently used member is among the least recently used. A
  dry run reports the same. A stored folder whose files are already gone is a
  miss for `GET /v1/artifacts/by-provenance/{hash}`, and the next publish of it
  replaces it rather than getting it back as the first writer's. (#1290)
- **Promoting or publishing an output folder copies its files.** Promote,
  `strata artifact publish` (`--to` too) and the MCP tools copied a
  `# @output_dir` folder's manifest without the files it names, leaving it
  unreadable in the other store. Each file now goes first, a file the store
  already holds is not uploaded again, and a file that lands under another
  version or id is named there. A snapshot carries the file versions a folder
  names rather than only each file's latest, and a folder imported from a
  snapshot is rebuilt again (it read imported bytes from the wrong key). A
  store's garbage collection now keeps every file version a published, named
  or pinned folder names, and `strata artifact publish` refuses a folder
  missing a file with a message instead of a traceback. (#1279)
- **An exported link loses an unsafe target wherever it is defined.** A
  `javascript:`, `vbscript:` or non-image `data:` reference definition inside
  a blockquote or list item, or under a label split across lines, kept its
  target in a Markdown export; it now becomes `#` like the others. (#1259)
- **A transform over 11 or more inputs reads each input under its own name.**
  The built-in runner (`duckdb_sql@v1`, always on in personal mode) bound
  inputs in name order, so `input10` and `input11` came before `input2` and
  every name from `input2` on queried another input's table. The wrong result
  was stored as that computation and served again. When the server first opens
  its store after upgrading, such artifacts, and those built from them, are
  marked failed; they no longer read and the next materialize builds them
  again. A `duckdb_sql@v1` build over 11 or more inputs by an HTTP executor is
  rebuilt too, since an artifact's record does not say which runner built it.
  `parse_arrow_inputs` orders inputs by index the same way. (#1260)
- **A process a cell leaves running is stopped, even under a supervisor that adopts
  orphans.** Under `STRATA_NOTEBOOK_HARNESS_USER` on Linux, a process left by an
  ended run was kept when `systemd --user` or `tini -s` above the server adopted
  it; now only the server's own descendants and running cells' sessions hold one.
  A daemon a running cell starts with `setsid`, such as `ray start`'s, is no longer
  killed when another run starts: the process running the cell adopts it, so it
  lives until its cell ends. Leftovers are all paused before any is killed, so one
  that keeps forking cannot outrun the stop, and a leftover's process id reused by
  another process is never signalled. (#1263)
- **Handing a directory to the harness user no longer re-owns a hard-linked file.**
  A file the harness user had hard-linked into a directory it owns (`renv/`, the
  renv cache) could be handed to it, on a host with `fs.protected_hardlinks=0`, even
  when the other link was a server file. Each entry now changes owner through a
  handle opened on it, never by name; a file with another hard link, and a symlink,
  keep their owner. (#1263)
- **The shortcuts list names the editor's real undo and redo keys.** It said
  Ctrl+Z and Ctrl+Shift+Z everywhere, but redo is Mod+Y off a Mac, and on a
  Mac both use Cmd. (#1256)
- **A function from another cell fails in a frame that names that cell again.**
  cloudpickle 3.1.3 names every function it pickles `<dynamic-code>`, so a function
  made in one cell and called in another failed in a frame that did not say which
  cell. The object codec keeps the cell's own name. (#1808)
- **A store left over its cap says what holds it there.** `strata run`'s note blamed the
  current results whenever the store stayed over `STRATA_ARTIFACT_GC_MAX_BYTES`, even
  when earlier results used within `STRATA_ARTIFACT_GC_MIN_IDLE_SECONDS` held it. It
  now says which: the results it must keep, recently used earlier ones and their size,
  or values no sweep takes yet. The server's log says the same. (#1852)
- **A scan with `columns: []` is a row count, not a full scan.** An
  empty projection, the row-count idiom of pyarrow's `to_table(columns=[])`,
  shared its artifact with the full scan of the same snapshot, so whichever
  ran first answered both: a full scan could come back with no columns, or a
  row count with every column. It now has its own artifact and returns every
  row with no columns, cached or not. (#1261)
- **A table recreated at the same file paths is no longer read with the old
  files' Parquet footers.** Footers were cached by path alone, in memory and
  on disk (where a remote file's was never checked again), so a filtered scan
  could drop the new rows and an unfiltered one could fail reading a page.
  They are now matched on the file size the Iceberg manifest records too.
  (#1261)
- **A cell's table read counts a column whose name holds a dot.** The bytes a
  scan read from storage, in `.strata/reads/index.json`, left out a top-level
  column such as `a.b`, taking it for field `b` of a struct `a`. (#1261)
- **A row-group cache entry that fails to read is kept.** Any error reading a
  cached row group deleted the entry, so running out of file handles, or a
  read racing a write of the same row group, threw away a good entry. Only an
  entry that fails to parse is removed now; a failed read is a miss. (#1261)
- **A Run given to a large read sticks.** A cell beside an unreachable or
  empty `@table`, a mount whose credential could not be resolved, or a mount
  whose listing failed asked again after every Run, since those inputs are
  keyed afresh each time; the yes now counts them by name. (#1262)
- **A large-read yes is kept for the machine and the settings it was given
  under.** Pointing a worker somewhere else, or changing a read threshold or a
  rate, now asks again. (#1262)
- **Running a cell's tests asks before a large read**, as running the cell
  does, and what the tests read is counted in the reads index. (#1262)
- **A ready cell whose stored result was collected is asked about** before a
  run reads its inputs again. (#1262)
- **Weighing remote mounts no longer blocks the server** while it lists an
  object store before a run. (#1262)
- **A cell's read-size badge follows an edit** to its `@mount`, `@table`,
  `@fetch` or `@worker` lines instead of showing the old inputs until the next
  run. (#1262)
- **A `@fetch` from a pre-signed URL is weighed.** Such a URL refuses the
  `HEAD` used to ask its size; the notebook now asks for its first byte
  instead, so the fetch counts toward a large-read question. (#1262)
- **Read sizes are shown in decimal units**, as the read thresholds and per-GB
  rates are, so a 1 GB threshold and a 1.0 GB read agree. (#1262)
- **Run All and loop cells honour a revert as a single run does.** Going back
  to source a cell ran before reused that run's outputs under a single run, but
  Run All and a loop cell ran the cell again, so a `# @write_table ... append`
  cell appended its rows a second time. They now reuse the earlier outputs too,
  and an overwrite or merge cell still runs again. (#1264)
- **A worker that does not answer no longer slows every cell bound to it.**
  Weighing a remote cell's mounts asks the worker how much it already holds; a
  worker that accepted the connection and never replied made each check wait
  20 seconds, cache hits included. The question now gives up after 2 seconds,
  and a worker that failed to answer is not asked again for a minute; its share
  shows as unknown. (#1264)
- **A credential file must be a regular file of at most 64 KiB.** A
  `${file:...}` reference, a keyless `gs` `token` file or an `az`
  `federated_token_file` that named a FIFO or a device could hang or flood the
  read; it now fails naming the file. (#1265)
- **A slow or broken strata-pool `tenant_env` no longer stalls the pool.** It
  had no time limit and a sync one ran on the event loop, so a hung secrets
  lookup held up that tenant's submit and every scaler pass, for every tenant.
  It now runs in a thread and has `tenant_env_timeout_seconds` (default 30) to
  answer. (#1267)
- **A strata-pool `tenant_env` answer that is not string names and values
  starts no machine.** It reached the provider as given. The start now fails,
  logged as a `tenant_env` failure that never quotes the answer rather than as
  a backend failure, and the job stays queued. (#1267)
- **A RunPod or Fly machine type's `provider_options` `env` no longer drops
  the pool's.** It replaced the machine's whole environment, so the machine
  booted without the type's `env` and the tenant's `tenant_env`. It now merges
  beneath them, and where both name a variable the type's and the tenant's
  win. On Fly it also no longer wrote the worker token into the shared machine
  type. (#1267)
- **A cell on a remote worker cannot read the variables a credential names.**
  The worker kept `STRATA_NOTEBOOK_CREDENTIALS` from its cells but not the
  variables its `${VAR}` values name, which hold the keys themselves. It now
  takes those out of its environment too, and still resolves its mounts
  against them. (#1267)
- **The reference executor reads only a build's inputs.** Its `duckdb_sql@v1`
  ran the SQL with the executor host's files, network and extensions in
  reach, so a build could read or write files there and return a result its
  inputs do not determine. It now runs the built-in transform's engine, which
  shuts all three off; its memory limit is unchanged. (#1268)
- **Cancelling a Run All stops its cells.** Cancelling a Run All or Rerun All
  whose cells ran together in one process (by a stop, or by closing the
  notebook's last tab) left that process running the rest of the user's code;
  it is now terminated, as a single cell's is. (#1269)
- **Stopping a cell of a Run All stops the run.** During a batched Run All or
  Rerun All, a stop on the cell then executing did nothing: the run counted as
  that cell's only while it was the first cell asked for or the last one to
  finish. A stop on any cell the run was asked to execute now cancels it,
  whether it comes over the WebSocket, REST, the CLI or MCP. (#1270)
- **Run All shows the cell it is running.** Cells that Run All or Rerun All
  ran together in one process were marked running only when their result
  arrived, so the browser never showed a cell running or offered its stop
  button. Each now shows running from the moment it starts, and a cell left
  unfinished by a stop goes back to idle. (#1271)
- **The reference executor reads every input part.** `create_executor_app`
  read only `input0` to `input4`, so a build over six or more inputs lost the
  rest and its SQL could not query them. It now reads each `inputN` part, in
  index order. (#1272)
- **Restarting the R warm pool no longer orphans a booting R worker.** A pool
  drain that landed while a worker was still being spawned killed only the
  lifeline wrapper, leaving the R process under it running until it exited on
  its own. The pool now finishes the spawn and stops the whole process group.
  (#1266)
- **Run all gives each cell only the names wired to it.** Cells that run all in one
  process shared every name the run had bound, so a cell could read one where the
  analysis cannot see it (inside a string, as in `eval("mu")` or
  `df.query("a > @mu")`), succeed, and be cached under a key that left the name out:
  a later edit to it never made the cell stale. The same cell run alone fails, since
  the name is not loaded. Now a cell in a run-all sees what a run alone would give it.
  (#1734)

### Security

- **A service-mode notebook's mount options can no longer name credentials, key
  files or endpoints.** On a server in service mode a mount's `options` may set
  only a short list of non-secret keys per scheme (`anon`, `requester_pays`,
  `version_aware`, block and cache settings, and `token = "anon"` on `gs`),
  whether or not the mount names a credential. `endpoint_url`, `client_kwargs`,
  `key`, `secret`, `token`, `profile`, `federated_token_file`, `tenant_id`,
  `client_id`, `account_name` and every other key fail the cell naming the key,
  and a mount bound for a remote worker is checked before it is sent. Before,
  a notebook could send a named credential to a host of its choosing, or have
  the server read any file it could and post it to a token service the author
  picked. These settings now come only from the server's named credentials and
  scheme defaults. Personal mode is unchanged. (#1265)
- **A remote worker holds a mount's options to the same list, whatever server
  dispatched it.** A worker's credentials are its operator's, and a personal
  server's notebook could otherwise point them at its own host. A dispatch
  whose mount sets another option is refused with `400` naming the key; put an
  endpoint or a profile in the worker's own `STRATA_NOTEBOOK_CREDENTIALS`.
  (#1265)
- **`GET /v1/admin/notebook-credentials` shows a catalog's value only for keys
  known to hold no secret.** It redacted by a name pattern, which missed keys
  such as `adls.connection-string` and `header.*`. Now `type`, `warehouse`,
  `strata_credential`, the region keys, `glue.id`, `adls.account-name` and
  `gcs.project-id` are shown and every other value reads `<redacted>`. (#1265)
- **`PUT /v1/admin/notebook-credentials` reads files only under
  `STRATA_NOTEBOOK_CREDENTIAL_FILE_ROOTS`.** A caller holding only the route's
  scope could have the server read any environment variable or file it can
  into a credential. A `${VAR}` reference through the route is now refused
  with `400` naming the field. A `${file:...}` reference must resolve, with
  symlinks followed, inside one of the directories in the new
  `STRATA_NOTEBOOK_CREDENTIAL_FILE_ROOTS`, or it is refused with `422` naming
  the path and the setting; the setting is empty by default, which refuses
  every one. Once roots are set, every `${file:...}` reference, startup ones
  included, is checked again at each read, so a file swapped for a link out of
  a root is not read, and a file rewritten in place is still used at the next
  run with no call. (#1265)

## 0.12.0rc1 - 2026-11-25

Release candidate for 0.12.0. Install it with
`uv tool install "strata-notebook[mcp,tui]==0.12.0rc1"`.
The changes are listed under 0.12.0 in CHANGELOG.md.

## 0.11.0 - 2026-10-19

### Added

- **`STRATA_NOTEBOOK_WORKERS_PANEL=hidden`** leaves the Workers panel off the
  notebook page, for a host that offers its own machine choice. A cell's worker
  badge, `# @worker` and the default-worker API are unchanged. (#1194)
- **`STRATA_NOTEBOOK_WORKERS_EDITABLE=false`** keeps a personal server's remote
  cells on its server-managed workers, as service mode does: a notebook's own
  `[[workers]]` are ignored and shown as not allowed, a cell that names one is
  flagged and fails, and the Workers panel offers no editor for them. The mode
  badges now show the deployment mode rather than whether workers are editable.
  (#1195)
- **`STRATA_NOTEBOOK_CREDENTIAL_PATHS`** keeps a named credential to the
  notebooks under some directories, for a server that hosts several projects.
  Elsewhere a mount, connection or catalog that names it fails the cell naming
  the credential, and a remote worker is never sent it. (#1196)
- **What a cell writes through a read-write mount is recorded.** The files a
  successful run created or changed (path, size, sha256) are stored as the
  cell's `__mount__<name>` record, linked to the inputs the run read, so the
  MCP `lineage` tool shows what produced them. A remote worker reports its
  writes back. (#1197)
- **A cell writes a table: `# @write_table <var> <table> append|overwrite|merge`.**
  The server writes the variable into an Iceberg table when the run succeeds,
  before its outputs are kept: a failed write fails the cell and keeps nothing,
  and a cache hit writes nothing. Going back to earlier source runs an
  `overwrite` or `merge` cell again rather than hitting the cache, so the table
  holds what the cell shows. `merge` upserts on `on=<col>,...`. A `@loop` cell
  writes its final value once; a `@per_variant` cell may append or merge, not
  overwrite. Each snapshot names the output's artifact id, version and
  provenance hash; a `@table` reader goes out of date after each write.
  Appending to or merging into a table Strata did not create needs
  `STRATA_NOTEBOOK_TABLE_WRITES_FOREIGN=true`. In service mode a write needs
  what an export needs, `STRATA_SERVICE_WRITES_ENABLED=true` and the
  `artifacts:write` scope, and is refused before the cell runs otherwise. (#1202, #1223)
- **`# @output_dir <name>`: a folder whose contents are an output.** The cell
  gets an empty folder; what is in it when the run ends is stored file by file
  (once per digest) with a manifest output that has the run's provenance, and a
  downstream cell gets the folder back as a local path. A failed run keeps its
  files as a failed version, never a cache hit. The team cache neither offers
  nor serves a cell with a folder: it runs locally. (#1203)
- **`# @output_dir` on a remote worker.** The worker returns the folder with
  the run's result, each file streamed past the bundle's member cap, and a
  failed run on a worker keeps its files. A worker too old to return folders is
  refused before the cell runs; a lost worker still keeps nothing. (#1204)
- **`# @output_dir` files reach the server while the cell runs.** On the
  `signed` transport a worker sends each file once it stops changing, to a new
  signed `output_file_url` in the build manifest, and the server stores it at
  once: a worker that is lost, or a run that times out, leaves every finished
  file, kept as a failed version. The result names those files instead of
  carrying them. `STRATA_WORKER_OUTPUT_DIR_POLL_SECONDS` (5) sets how often the
  worker checks. (#1205)
- **Streaming `# @output_dir` files, hardened.** A file renamed or removed while
  the worker polls no longer fails the run; a file the server refuses is not
  sent again; a stalled upload times out instead of holding the result; the
  server writes uploads off its event loop and reads each once; only declared
  folders are accepted; a folder the cell emptied is empty, not every file it
  ever sent; and a cancelled run keeps what arrived, like a lost one. (#1206)
- **`.strata/tables/index.json`: the tables each cell read.** For each cell,
  the tables its last successful run read (`@table` and a SQL cell's catalog
  tables alike), as written, with the catalog, the `<namespace>.<table>`
  identifier and the snapshot read, so a tool can list a table's readers
  without parsing cell sources. (#1207)
- **A cell shows its `# @output_dir` folders.** Each folder's file count,
  total size, and a table of its paths and sizes (the first 20) appear ahead of
  the cell's own output, as a markdown display that a cache hit, a reopen and an
  export show too. (#1208)
- **A `# @output_dir` file goes with the last folder version that names it.**
  When the server prunes a notebook's earlier values, it now also removes each
  folder file no kept version (current, earlier, failed or pinned) names, so
  old checkpoints no longer stay forever. A file a run is still assembling is
  never taken. (#1209, #1224)
- **A cell on a remote worker reads another cell's `# @output_dir` folder.**
  The server sends the folder's files as one tar, which the worker unpacks to a
  local `Path` before the cell runs, on either transport. A worker too old to
  take one is refused before the cell runs. (#1210)
- **A `# @loop` cell keeps a `# @output_dir` folder across iterations.** Each
  iteration sees what the earlier ones wrote and is stored as its `@iter=k`
  folder; the last is the cell's output. A file unchanged since the last
  iteration is not read again, a failed iteration keeps what the folder held,
  and `start_from=<cell>@iter=k` starts from that iteration's folder. (#1211)
- **A cell calls its own server under `trusted_proxy` or `api_key`.** Its
  ambient `strata` client held no credential, so `strata.materialize`, `put`,
  artifact reads and `promote` got 401. Each local run now gets a token over the
  harness's stdin, never a file, argv or the environment. The cell acts as the
  member who started the run, without `admin:` scopes, on the ambient client's
  routes and its own session's promote, until the run ends. Run All shares one
  token. Personal mode is unchanged. (#1215)
- **`STRATA_NOTEBOOK_CREDENTIAL_WRITERS`** says who may write through a named
  credential, as globs over the principal who started the run: an `rw` mount
  (its scheme's default credential included), a `# @sql ... write=true`
  connection, or a `# @write_table` catalog's `strata_credential`. Once it is
  set, even to `{}`, a name not listed is read-only: such a write, from a cell
  or from `notebook.toml`, fails before anything is staged or written, naming
  the credential, and so does a mount sent to a remote worker. An `rw` mount on
  `s3`, `gs` or `az` that names no credential fails too, since it would write
  as the server's own identity; a `file://` mount is outside the setting.
  Unset, nothing changes. (#1217)
- **A running remote cell's badge keeps its dispatcher's sentence.** A job
  that reports `running` with a `detail`, such as where it runs, shows it on the
  badge, as a waiting job's does, and a new one replaces it. (#1230)
- **A framed editor posts the focused cell to its page.** Under `?framed=1`,
  each focus change posts `{type: 'strata:frame:focus', sessionId, cellId}` to
  the parent, so a platform's panel beside the frame can follow the member's
  cell. (#1231)
- **`Pool(tenant_env=...)`** in `strata-pool` boots each machine with its
  tenant's own variables, such as `STRATA_NOTEBOOK_CREDENTIALS`, from a
  callable asked at each start, over the machine type's `env`. They are never
  stored or logged, and a callable that raises fails the start, leaving the
  job queued. (#1232)
- **Keyless `gs` and `az` mounts.** A named credential whose `token` names a
  workload identity federation file (`external_account`) reads GCS through it,
  and one with `tenant_id`, `client_id` and `federated_token_file` reads Azure
  through an Entra ID app, each with no stored key. Both read the token file
  again at every exchange, so a rewritten token needs no restart. (#1237)
- **`PUT /v1/admin/notebook-credentials`** replaces a running server's named
  credentials, their paths, writers and scheme defaults, and `STRATA_CATALOGS`
  together, used from the next run in every open session; a changed catalog is
  rebuilt. `GET` shows them with literal secrets redacted. It needs the
  `admin:notebook-credentials` scope. A credential value can now be
  `${file:/path}`, the file's contents at each use, so rewriting the file
  rotates the secret. (#1244)
- **A cell says how much it reads, and what its run moved.** A badge shows what
  its read-only remote mounts, `@table` inputs and `@fetch` URLs weigh, and while
  it runs, how much moves onto the machine after what its mount cache already
  holds, with each input on hover; a table's size makes a total an upper bound.
  The new `cell_inputs` WebSocket frame carries the estimate, kept on the cell
  as `inputs`, and
  `.strata/reads/index.json` records the bytes each input of a cell's last good
  run moved and where. (#1245)
- **A remote worker says what its cache holds, and what a run downloaded.** A
  cell bound to a worker shows the worker's own cached share of each read-only
  mount, which a worker advertising `mount_cache_probe` answers on the new
  `POST /v1/mount-cache/cached`, and the worker's result carries `mount_bytes`,
  what each mount downloaded, for the reads index. A pool is not asked, since
  its machine is not known before dispatch. (#1246)
- **A cell's table scans count what they read from storage.** The reads index
  records, for each `@table`, the compressed Parquet bytes the cell's scans
  through the ambient `strata` client read from storage: 0 when the row-group
  cache or a stored scan answered, `null` when the cell read the table some
  other way. Every local run now gets a run token, sent with the cell's id; on a
  server that does not authenticate callers it only counts. (#1247)
- **A notebook asks before a large read.** With
  `STRATA_NOTEBOOK_CONFIRM_READ_BYTES` or `STRATA_NOTEBOOK_CONFIRM_READ_COST`
  set (the cost at `STRATA_NOTEBOOK_CREDENTIAL_READ_COST`'s rate per GB for each
  credential), a run whose cells would move more than that onto their machine
  shows them, their sizes and cost, and `STRATA_NOTEBOOK_CONFIRM_READ_MESSAGE`,
  and starts on Run. A yes is kept per cell, machine and inputs. A `@fetch` is
  weighed with a `HEAD`. New WebSocket frames `read_confirm_prompt` and
  `read_confirm`; REST execute and MCP `run_cell` take `confirm_reads`
  (answering `large_read` with the estimate) and `approve_reads`. A run that
  cannot ask goes ahead, and the reads index records each run's
  `confirmation`. (#1248)

### Changed

- **A worker cell that uses `strata` says why it can't.** A cell on a remote
  worker has no ambient client; it now fails with a sentence saying to scan or
  read artifacts in a cell on the server, not a bare `NameError`. (#1216)
- **An append no longer empties a table's row-group cache.** The cache key named
  the snapshot, so a snapshot that only added files missed every row group the
  table had cached. Data files never change, so the key now names the table
  (its UUID, so a dropped and recreated table is another), the file (and its
  size) and what the snapshot does to the row group's rows instead: the
  positions it deletes and the equality delete files that may meet it, the
  schema, and the table's format version and name mapping. A row group stays
  cached across every snapshot that reads it the same way, and a delete misses
  only the row groups it deletes from. A name-mapping change or a format upgrade,
  which make no snapshot, are no longer served from the cache, nor from a
  `scan@v1` or transform artifact built before it. The cache starts empty after
  the upgrade, and an artifact built from a table is built again once. (#1214)
- **A row-group cache miss no longer walks the whole cache.** Each write used to
  list and stat every cached file to check the size cap, so on a cache of a few
  hundred thousand row groups that walk was most of a miss. The cache now counts
  its bytes as it writes, from one walk at startup, and walks only to evict
  once the count passes `STRATA_MAX_CACHE_SIZE_BYTES`. (#1213)
- **A cell runs in its notebook's `work/`, not beside `notebook.toml`.** Python
  and R cells, Run All, the warm pool, the inspect REPL and a cell's tests all
  start there, so a relative path a cell writes lands in `work/` and a file
  beside the notebook is `../<path>`; a Python cell that misses one gets a hint
  naming it. Under
  `STRATA_NOTEBOOK_HARNESS_USER`, where a relative write failed with
  `PermissionError` in the server's directory, `work/` is handed to the cell's
  user and the notebook's own files stay the server's. A worker cell gets a
  `work/` of its own for the run. `strata new` gitignores `work/`, and exports
  leave it out. (#1212)
- **A catalog names its Strata credential with `strata_credential`.**
  `credential` is pyiceberg's own key, a REST catalog's OAuth
  `client_id:secret` (Polaris's quickstart sets it), and now reaches the catalog
  untouched; before, Strata read it as a credential name and failed with an
  error that echoed the secret. A `credential` that names a Strata credential is
  refused at startup, naming `strata_credential`. (#1200)
- **Read-only remote mounts share one bounded cache per machine.** Each remote
  file is kept once, by URI and version, and a mount's view of its prefix is
  hard links to those copies: a prefix with one new file downloads that file,
  and two notebooks reading one prefix with the same storage options (the same
  credential values) share one copy; its files are read-only. The least recently used
  views go once the copies pass `STRATA_NOTEBOOK_MOUNT_CACHE_MAX_BYTES` (20 GiB)
  or sit unused for `STRATA_NOTEBOOK_MOUNT_CACHE_MAX_IDLE_DAYS` (30). The cache
  lives in `STRATA_NOTEBOOK_MOUNT_CACHE_DIR`, by default `mount_cache` beside
  the notebook storage directory. Read-only copies left in a notebook's
  `.strata/mount_cache` are no longer read and can be deleted. A worker keeps
  its cache across jobs. (#1198, #1199, #1221, #1229)
- **Observability code lives in the `strata.observability` package.**
  `strata.tracing`, `logging`, `log_buffer`, `health`, `metrics`,
  `pool_metrics`, `gc_tracker`, `memory_profiler` and `slow_ops` are now
  `strata.observability.<name>`; the old module paths are gone. Loggers named
  after their module move with it (`strata.health` is now
  `strata.observability.health`, still under the `strata` logger); the
  `strata.slow_ops` logger keeps its name. (#1192)
- **Auth and tenancy code lives in the `strata.auth` and `strata.tenancy`
  packages.** `strata.auth` (now `strata.auth.principal`), `strata.api_keys`
  (`strata.auth.api_keys`), `strata.api_key_cli` (`strata.auth.api_key_cli`),
  `strata.tenant` (`strata.tenancy.tenant`) and `strata.tenant_registry`
  (`strata.tenancy.registry`) moved; the old module paths are gone. (#1191)
- **Iceberg code lives in the `strata.iceberg` package.** `strata.iceberg`
  (now `strata.iceberg.catalog`), `strata.iceberg_schema`
  (`strata.iceberg.schema`), `strata.iceberg_deletes` (`strata.iceberg.deletes`),
  `strata.iceberg_equality` (`strata.iceberg.equality`) and `strata.lake_files`
  (`strata.iceberg.lake_files`) moved; the old module paths are gone. (#1190)
- **Artifact code lives in the `strata.artifact` package.**
  `strata.artifact_store` (now `strata.artifact.store`), `strata.blob_store`
  (`strata.artifact.blob_store`), `strata.artifact_transfer`
  (`strata.artifact.transfer`), `strata.artifact_uris` (`strata.artifact.uris`),
  `strata.table_export` (`strata.artifact.table_export`) and
  `strata.artifact_cli` (`strata.artifact.cli`) moved; the old module paths are
  gone. (#1189)
- **The scan caches live in the `strata.cache` package.** `strata.cache`
  (now `strata.cache.disk`), `strata.metadata_cache` (`strata.cache.metadata`),
  `strata.metadata_store` (`strata.cache.metadata_store`), `strata.cache_warmer`
  (`strata.cache.warmer`), `strata.cache_metrics` (`strata.cache.metrics`) and
  `strata.cache_stats` (`strata.cache.stats`) moved; the old module paths are
  gone. (#1188)
- **`inspect_result` and `agent_note` frames have typed payloads.** Both are
  validated against a model at the emit site and appear in the generated
  TypeScript, so the inspect panel reads a typed payload instead of an untyped
  dict. (#1182)

### Removed

- **Per-snapshot cache counts.** `/v1/cache/stats` no longer returns
  `entries_by_snapshot`, and a `/v1/cache/entries` entry no longer has
  `snapshot_id`: a cached row group belongs to no one snapshot. (#1214)
- **Names exported from the `strata` package root.** `strata.Filter`,
  `FilterOp`, `FilterValue`, `StrataConfig`, `CacheKey`, `ReadPlan` and `Task`
  were left over from when the HTTP client lived in this package; import them
  from `strata.filters`, `strata.config` and `strata.types`. Importing any
  `strata` submodule no longer loads the filter module first. (#1185)
- **The `dependency_changed` WebSocket frame.** It repeated, for package
  add and remove, what `environment_job_finished` already sends; a client
  reads the job's action, package and status from that frame's
  `environment_job`. (#1183)
- **The Rust extension: Strata is pure Python.** One wheel now serves every
  platform, and building from source needs no Rust toolchain. The extension's
  IPC concat had no caller since 0.3.0, when artifact builds started writing
  each merged row group straight to the blob; its mmap cache read measured no
  faster than a plain read on Linux and slower above 32 MB, so cache entries
  are read with `Path.read_bytes()`. `STRATA_FAST_CONCAT` and
  `STRATA_MMAP_MIN_BYTES` are gone with it. (#1173, #1174)

### Security

- **`GET /v1/cache/stats` needs `admin:cache`.** Its counts per table cover
  every tenant's cached data, like `/v1/cache/entries`, which
  already needed the scope; under principal auth any caller could read them.
  It also no longer walks the cache directory on the event loop. Personal mode
  is unchanged. (#1167)

- **A process a cell leaves running as the harness user is stopped.** Before a
  run is handed a directory, a Linux server kills every process of
  `STRATA_NOTEBOOK_HARNESS_USER` that no run holds: one that left its cell's
  session with `setsid`, or outlived its cell. It could otherwise watch and
  change what later runs of any notebook were handed. The harness user must now
  serve one server's cells alone, and a server running as PID 1 stops nothing
  and says so. (#1249)

### Fixed

- **Keywords are readable in the dark editor.** The light theme's syntax
  colors stayed active in dark mode and outranked the dark theme's, so
  `import`, `from`, `as` and `True` were dark purple on a dark background.
  Each theme now brings its own. (#1253)
- **An exported link with an unsafe target loses all of it.** A `javascript:`,
  `vbscript:` or `data:` link whose target held a space kept what followed the
  space, which a renderer that allows spaces read as the link. The whole target
  now becomes `#`. (#1251)
- **A tenant's scans are cached as its own.** In multi-tenant mode, a
  `scan@v1` through `/v1/materialize`, a `/v1/cache/warm` request and a
  transform build reading a table planned without the tenant, so their row
  groups were cached under the default tenant: shared with every other tenant,
  and missed by the tenant's own background warm jobs. (#1220)
- **A `scan@v1` returns its columns in the order requested.** Its artifact
  was keyed by the columns sorted, so the same columns in another order were
  served the first request's artifact, in the first request's order. (#1220)
- **Handing a run directory to the harness user never follows a link.** The
  root server gave a cell's per-run directories to `STRATA_NOTEBOOK_HARNESS_USER`
  by walking their paths, so a process a cell left running could swap a
  directory it owned for a symlink mid-walk and be given whatever the link
  named, such as `/etc`. The walk now holds each directory open and changes
  the run directory's own owner last. (#1219)
- **Concurrent cache writes over the size cap no longer fail scans.** Each
  row-group write that found the cache over `STRATA_MAX_CACHE_SIZE_BYTES`
  started its own eviction walk, and one walk deleting files another was
  measuring made the write raise, failing the scan that read the row group.
  One walk runs at a time now, a file gone mid-walk is skipped, an eviction
  error is logged rather than failing the write, and bytes written during a
  walk stay counted. (#1222)
- **Cache warming plans its tables off the event loop.** An async warming job
  read each table's catalog entry and manifests on the server's event loop, so
  a slow object store stalled every other request while it planned. (#1222)
- **`GET /v1/cache/entries` and `POST /v1/cache/clear` run off the event
  loop.** Listing read every entry's sidecar, and clearing deleted every cached
  file, on the event loop, stalling other requests on a large cache. (#1222)
- **A `# @loop` cell gets its `# @table` names.** Each iteration failed with a
  `NameError` on `<name>_snapshot`, though the table's snapshot was in the
  cell's provenance. Every iteration now gets `<name>` and `<name>_snapshot`,
  at the snapshot the provenance records. An R cell, whose harness binds no
  table names, now refuses `# @table` rather than run without them. (#1225)
- **A `# @loop` cell sent to a remote worker says where loops run.** It
  failed with "Remote-worker loops are not in the Phase 1 scope"; it now says
  that a loop cell runs on the notebook's own server and to add
  `# @worker local` or move the work that needs the worker into an ordinary
  cell. (#1225)
- **A read-write mount works under the harness user.** A remote `rw` mount's
  staging copy is handed to `STRATA_NOTEBOOK_HARNESS_USER`, which got
  `PermissionError` writing into the server's directory. The sync back, and the
  record of what the cell wrote, read each file without following links, so a
  link or hard link the cell leaves there is skipped with a warning instead of
  uploading what it points to. (#1201)
- **strata-pool's Docker backend removes a stopped worker's volumes.** It
  removed the container but kept its anonymous volumes, so a worker image that
  declares `VOLUME` directories left one behind per worker until the disk
  filled. Named volumes a deployment mounts are still kept. (#1193)
- **An unreachable object store is a 503, not a 500.** Planning reads a
  table's metadata from the object store on every scan, cached data or not, so
  with the store down a scan failed with a bare 500 (or a dropped connection)
  and a transform over a table blamed the caller with a 400 that showed the
  bucket key. Both now answer 503 with `Retry-After`. Access denied and missing
  files are not reported this way. (#1179)
- **Smaller fixes from the core data-plane review.** A disk-cache read that hits
  an I/O error (such as running out of file handles) is a miss that keeps the
  entry, instead of deleting a valid one. Stopping cache warming waits for the
  jobs it cancels and for the row-group reads they started, which kept writing
  to the cache after shutdown moved on. A legacy SQLite store's tenant
  normalization runs in one
  write transaction, so a failure part way keeps the old uniqueness index and
  two processes upgrading together cannot interleave. (#1172)
- **A failed upload to S3 or GCS no longer leaves a truncated blob.** PyArrow
  completes an object-store upload when its stream closes, even after an error,
  so a copy that failed midway left part of the blob at its final key. An
  import retried after that saw the blob as present and kept it. The partial
  object is now deleted when an upload fails. (#1171)
- **The rate limiter counts the caller, on a clock that cannot go back.** The
  per-client limit was keyed on the first `X-Forwarded-For` entry, which the
  caller writes when a proxy appends, so a new value per request was never
  limited. It now counts the authenticated caller, or else the connecting
  address; behind a proxy, set `FORWARDED_ALLOW_IPS` to the proxy's address.
  The buckets also run on a monotonic clock: a wall clock set back an hour
  refused every request for that hour. (#1170)
- **Streams nobody reads no longer pile up in memory.** A `mode="stream"`
  materialize fetches its first row group ahead of the `GET`, and that chunk
  waited up to the stream's five-minute lifetime, with no limit on how many,
  so a client posting without reading could hold any amount. Prefetched data
  waiting for a `GET` is now held to 256 MiB in all; past it the `GET` reads
  the first row group itself. (#1169)
- **Behind a proxy, each caller gets their own scan slots.** The per-client
  limits (`STRATA_PER_CLIENT_INTERACTIVE`, `STRATA_PER_CLIENT_BULK`) were
  keyed on the connecting address, which behind a proxy is the proxy's for
  every request, so by default the whole service ran 2 interactive and 1 bulk
  scan at a time. Under principal auth they now count per tenant and
  principal. (#1168)
- **One tenant's builds can no longer hold up everyone else's.** The build
  runner read the 50 oldest pending builds, so one tenant's backlog hid every
  other tenant's, and a build waiting for its tenant's turn held a global slot
  meanwhile. It now takes the oldest few of each tenant and waits for the
  tenant slot first. A client can no longer send a transform param key
  starting with `_`, at any depth (now a 400): `_dispatch_mode` set a build
  aside where nothing ran it, filling the runner's window for good. (#1166)
- **A filter no longer drops rows after a restart.** Parquet min/max statistics
  that are not plain JSON (timestamps, dates, Decimals, bytes) were saved as
  text, so once a server had restarted, a filter such as
  `ts = "2024-01-01T12:00:00"` compared them as text and skipped row groups
  that held matching rows. Statistics now keep their types, and footers saved
  the old way are read again. (#1165)
- **Cells longer than 125 seconds run on RunPod workers.** RunPod's proxy ends
  a request that sends nothing for 125 seconds (not 100, as 0.10.0 said), and
  the pool's call to a worker lasts the whole job. strata-pool's RunPod
  backend now sets `STRATA_WORKER_HEARTBEAT_SECONDS=30` on its pods, and
  `strata-worker` keeps a long answer sending, with the status and body at the
  end, which the pool reads as the answer. Docker and Fly workers are
  unchanged. (#1164)
- **CLI commands stay quiet with MCP enabled.** With `STRATA_MCP_ENABLED` set,
  `strata dag`, `strata run` and other commands that open a notebook printed
  the server's `mcp_endpoint_mounted` log line to stderr. The server now logs
  it when it starts serving. (#1163)

## 0.10.0 - 2026-10-13

A hardening release. The server stops doing store and blob work on its event
loop, so one slow database call or object-store read no longer stalls every
other request. Uploads have a size limit, cells stop when the server that
started them dies and can be cancelled from the CLI, REST and MCP, and several
races between concurrent writers are closed in the database itself. The server
image is now published per release.

**One slow call no longer stalls the server.** Route handlers, the embedded
build runner, API-key checks, health probes and notebook cell runs now make
their metadata-store and blob calls on worker threads. Those threads share one
limit of 40, and the Postgres pool is sized to match, so a request waits for a
thread, never 30 seconds for a connection.

**Uploads are bounded.** Every artifact upload route counts the body as it
arrives against `STRATA_MAX_UPLOAD_BYTES` (10 GiB by default) and streams it to
disk instead of holding it in memory. Metadata parts and JSON bodies have a
16 MiB limit of their own.

**Cells stop with the server, and on request.** A cell subprocess, an R cell, a
warm-pool worker and an ssh tunnel now die when the server process that started
them dies, instead of holding CPU, GPU and memory with nobody to read the
result. A running cell can be cancelled through
`POST /v1/notebooks/{id}/cells/{cell_id}/cancel`, `strata cell cancel` and the
MCP `cancel_cell` tool, not only from the WebSocket.

**Concurrent writers agree.** A named upload becomes ready in the same commit
as its name, an alias approval and a rejection of one change cannot both
succeed, a version has at most one live publication, and one tenant holds an
artifact id, checked inside the write. These hold across processes sharing one
store, such as several servers on one Postgres.

**Easier to deploy.** The server image, with the `mcp` extra, is pushed to
`ghcr.io/bearing-research/strata:<version>` with each release. A personal
server's worker registry can now be edited through the admin routes, and the
strata-pool RunPod backend moves to RunPod's REST v2 ahead of v1's retirement.

**Upgrading from 0.9.0:**

- Back up first. The artifact store's metadata migrates on first start (schema
  version 10), one way, and 0.9.0 refuses to open a store this release has
  migrated. A notebook's own store migrates the first time a command opens it.
  The migration keeps the oldest active publication of any version that had
  several and revokes the rest, recording each as a `withdraw` event, so a
  duplicate link handed out before the upgrade answers 410. (#1117)
- Every cached notebook cell runs once more after upgrading, then caches as
  before: a cell's environment hash now always uses the lock's runtime
  packages and their sources, and now includes the lock's `requires-python`.
  (#1097, #1144)
- A SQL cell's result now always reaches downstream cells as a
  `pyarrow.Table`. Before, it arrived as a pandas DataFrame whenever pandas was
  installed. Code that used it as a DataFrame needs `.to_pandas()`. (#1098)
- On Postgres, each server process can open up to 41 connections (was 16).
  Size `max_connections` for that times the number of nodes. (#1119)
- New upload limit, `STRATA_MAX_UPLOAD_BYTES` (10 GiB by default), on
  `PUT /v1/artifacts`, `PUT /v1/artifacts/by-provenance`,
  `POST /v1/artifacts/import`, `PUT /v1/artifacts/import/blobs/{content_sha256}`
  and `POST /v1/artifacts/upload/{artifact_id}/v/{version}`. A larger body,
  including a chunked one with no `Content-Length`, gets a 413. (#1089)
- A form's metadata part, a staged import's JSON body, and the whole JSON body
  of `PUT /v1/artifacts` are held to 16 MiB (or `STRATA_MAX_UPLOAD_BYTES`, if
  lower), with a 413 that names the metadata limit. Send large data to
  `PUT /v1/artifacts` as multipart Arrow, which streams to disk. (#1095, #1145)
- `PUT /v1/artifacts/by-provenance` refuses an `artifact_id` that names a path
  (one containing `/` or `\`, or a `..` segment) with a 400, and the local blob
  store refuses any key whose file would leave its directory. (#1142)
- A named `PUT /v1/artifacts` whose name cannot be written now fails with a 500
  and leaves the version building. Before, it returned success with no name.
  (#1115)
- The Docker docs, the `Dockerfile` example and both compose files publish the
  port on `127.0.0.1` only, since the image runs personal mode, which runs
  cells for anyone who reaches it. To reach your own container from another
  machine, publish it on every interface yourself (`-p 8765:8765`). (#1142)
- The server image is published to `ghcr.io/bearing-research/strata:<version>`
  (linux/amd64) with each release, and `latest` follows stable releases. It now
  includes the `mcp` extra, so `STRATA_MCP_ENABLED=true` mounts `/mcp` in a
  container. (#1113)
- A personal server's worker registry now changes through
  `/v1/admin/notebook-workers`, which no longer answers 409 outside service
  mode. `notebook_workers.json` is still read only on first start. (#1112)
- strata-pool's RunPod backend calls RunPod's REST v2 at
  `https://api.runpod.io/v2` (REST v1 retires on 2026-11-15). A machine type
  with no GPU now gets the `cpu3g` CPU flavor, with its CPU count rounded up to
  a power of two from 2 to 32. A `gpu` or `cpu` block in `provider_options` is
  merged into the one Strata builds instead of replacing it, and an `env` in
  `provider_options` must be a map. RunPod's v2 refuses fields it does not
  know with a 422, so rename v1 fields in `provider_options` (`cloudType` is
  now `cloud`, `imageName` is `image`, `containerDiskInGb` is `disk`, and
  `gpuTypeIds` plus `gpuCount` become `gpu: {id, count}`). (#1137)
- A cell on a RunPod worker must finish within 100 seconds: RunPod's HTTP proxy
  ends the request after that with a 524, whatever `job_timeout_seconds` says.
  Use the Docker or Fly backend for longer cells. (#1141)
- Service mode: a guarded `@fetch` now goes through `HTTPS_PROXY`,
  `HTTP_PROXY` or `ALL_PROXY` when one covers the URL and `NO_PROXY` does not
  exempt the host. The address check still runs first. A proxy value with no
  scheme is treated as an http proxy. (#1138, #1142)
- The web app's pages now send a script policy
  (`script-src 'self'; object-src 'none'; base-uri 'self'`). A proxy or
  extension that injects inline or third-party script into the UI is blocked.
  (#1086)
- Under principal auth, the open `/metrics/prometheus` scrape leaves out the
  `strata_tenant_*` and `strata_build_tenant_*` series and the tenant label on
  `strata_ai_*`, which become per-model totals. Per-tenant numbers are on
  `GET /v1/admin/tenants` (`admin:tenants`). Dashboards built on those series
  go empty. (#1087)
- WebSocket clients: a socket whose API key is revoked or expires is closed
  with code 1008 even if it only listens. `cascade_prompt.cells_to_run` lists
  only the cells that will run, and `cascade_progress.completed` counts only
  finished cells that run, ending at `total` when the cascade succeeds.
  (#1087, #1098)
- A REST or MCP cell run that is cancelled returns a failed result with
  `error_code` `"cancelled"`, instead of a 500 (REST) or a "could not be
  executed" error (MCP). (#1101)
- The TUI's panel resize keys are now `[` and `]` (cell list width), `-` and
  `=` (top detail height) and `\` (reset), in place of ctrl+arrows and ctrl+x,
  which macOS never passes to the terminal. (#1136)
- New minimum: anyio 4.1, now a declared dependency. (#1119)

### Added

- **Cancel a cell's run from the CLI, REST and MCP.**
  `POST /v1/notebooks/{id}/cells/{cell_id}/cancel` (needs `notebook:execute`)
  returns `{cell_id, cancelled, status}`. `strata cell cancel --server URL
  --session ID <cell_id>` exits 0 when a run was cancelled and 1 when the cell
  was not running. The MCP `cancel_cell` tool does the same. (#1101)
- **The server image is published per release** to
  `ghcr.io/bearing-research/strata`, with the `mcp` extra installed. (#1113)
- **A personal server's worker registry can be edited** through the
  `/v1/admin/notebook-workers` routes, so a machine type enabled later reaches
  a running personal server. (#1112)
- **A queued remote cell's badge says where it stands.** A worker or
  dispatcher that answers `{"state": "queued"}` can add `position` and
  `detail`. They reach the `cell_status` frame as `remote_queue_position` and
  `remote_queue_detail`, and the badge shows the detail, else
  "queued #N -> worker". (#1140)
- **A dispatch says whether a person is waiting.** Both executor transports
  send `metadata.origin`: `"notebook"` for a cell run from an open notebook,
  `"run"` for `strata run`. It does not change a cell's provenance. (#1139)
- **A remote worker can start a machine before a cell needs it.** The notebook
  sends `POST {worker url}/v1/hints` with `{worker, runtime_id, notebook_id,
  reason}` when a cell bound to that worker is focused or selected, and before
  a cascade or Run All, at most once a minute per session and worker. A
  worker that does not know the route answers 404, which is ignored. The
  strata-pool dispatcher answers a hint for a machine type by keeping one
  machine of it warm until cool-down reaps it. (#1147, #1148)

### Changed

- **Store and blob calls run off the event loop.** Artifact, build, publication,
  name, alias, registry, materialize, stream, metadata, admin worker and health
  routes, API-key checks over HTTP and WebSocket, the embedded build runner,
  staleness checks and notebook cell runs on signed-transport workers no longer
  make store or blob calls on the event loop, so a SQLite lock wait, a Postgres
  round trip or an S3 read no longer stalls other requests. A table input's
  plan is awaited without holding a server thread. (#1089, #1094, #1109,
  #1119, #1120, #1121, #1122, #1123, #1124, #1125, #1128, #1145, #1146)
- **One thread limit for the server.** Store and blob work shares anyio's
  thread limiter, set to 40, and the Postgres pool holds up to 41 connections
  per process (was 16). (#1119)
- **Cells die with the server.** A cell subprocess (cold, Run All batch, warm
  pool, or started by `strata-worker`), an R cell, an R warm-pool worker and an
  ssh tunnel are killed when the process that spawned them dies. Windows keeps
  the old behavior. (#1088, #1091)
- **Cascade frames count only the cells that run.** `cascade_progress` no
  longer reports counts such as 5/4, and a successful cascade ends with a frame
  where `completed` equals `total`. `cascade_prompt.cells_to_run` leaves out
  ready upstreams that are skipped. (#1098)
- **`/health/ready` bounds its metadata-store check** by the same 5 second
  limit as the artifact-store check, and reports not ready when it runs past
  it. (#1124)
- **`POST /v1/cache/warm` plans tables in the planning pool** under
  `plan_timeout_seconds`. A plan past it is reported in `errors` ("planning
  timed out after Ns"). (#1109, #1129)
- **A remote cell run reads the worker registry once**, so a registry change
  applies from the next run. (#1125)
- **strata-pool's RunPod backend speaks REST v2.** A 422 from RunPod now names
  the field it refused, and the region is the pod's data center. (#1137)

### Security

- **Artifact ids cannot name a path.** On the local blob store,
  `PUT /v1/artifacts/by-provenance` used a caller's id as a blob key, so
  `../blobs/<id>` reached another tenant's bytes and `../../x` wrote outside
  the store. Such an id is now a 400, and the local blob store refuses any key
  that leaves its directory. (#1142)
- **One tenant holds an artifact id.** `PUT /v1/artifacts/by-provenance` and
  `POST /v1/artifacts/import` refuse an id another tenant holds at any
  version, checked inside the store's write transaction, so two tenants racing
  on one id, or an import of a new version under a held id, can no longer add
  a version to the other tenant's id. (#1095, #1118)
- **Upload bodies are capped.** See `STRATA_MAX_UPLOAD_BYTES` and the 16 MiB
  metadata limit above. Before, the artifact write routes had no limit and
  several read the whole body into memory. A build log chunk is trimmed to its
  last 256 KiB as it arrives instead of after the whole body is read.
  (#1089, #1092, #1095, #1145)
- **A revoked API key closes a listening WebSocket.** The key was rechecked
  only on frames that edit or run something, so a socket that never wrote kept
  receiving cell outputs and console after revocation. (#1087)
- **The open Prometheus scrape names no tenant** under principal auth. (#1087)
- **The web app runs only its own scripts.** Pages served by the UI send a
  `script-src 'self'` policy, so script injected through markdown cells or
  Markdown outputs does not run. (#1086)
- **A guarded `@fetch` respects the egress proxy.** In service mode a fetch
  connected straight to the checked address and ignored `HTTPS_PROXY`, so on a
  server whose egress is kept by a proxy it reached any host. (#1138)
- **Proxy credentials stay out of fetch errors.** The proxy's user and
  password are masked in any fetch error, and a socks proxy without httpx's
  socks extra is a fetch error rather than an `ImportError`. (#1142)
- **The RunPod worker credential stays out of the machine catalogue.**
  strata-pool wrote it into the shared machine type, which the admin
  machine-types view lists. (#1142)

### Fixed

- **Warm pools start.** A notebook opened through the server never started its
  Python or R warm pool, so every cell ran cold. An R pool now also starts when
  an R cell is added, and a missing pool starts after a dependency change,
  over REST and MCP alike. (#1096, #1100, #1131)
- **The first dev dependency no longer invalidates every cached cell**
  (for example the pytest that the first `strata cell test` adds), and
  re-pinning a git dependency to another commit still does. (#1097)
- **Moving a notebook to another Python version re-runs its cells.** Results
  computed under 3.12 were served as cache hits under 3.13 when the packages'
  hashes did not change. (#1144)
- **A loop cell keeps its final iteration's display** after reopening, in
  `cell show` and in `strata export`. (#1102)
- **A loop cell's console is its iterations' output as written**, and
  `strata cell run` on a loop cell now records it for `cell show` and
  `strata export`. (#1098)
- **`strata run --format json` gives a failed cell's `traceback`.** (#1098)
- **Clearer errors**: a cell whose `worker` names an undefined worker fails as
  unknown, not "not implemented yet", and a timeout error names the setting
  the limit came from (annotation, `notebook.toml`, or the flag and default).
  (#1098)
- **A notebook's uv commands ignore the server's `UV_PYTHON`**, which made a
  notebook pinned to another Python fail to run any cell. (#1105)
- **A cancel no longer leaves a cell stuck running.** A cancel just as a run
  started left the cell running, and every environment change was refused
  until it ran again. Closing a session also stops a warm worker still
  booting, and a session closed before its environment job finished starts no
  warm pools. (#1143)
- **MCP dependency edits take the environment reservation**, as the REST
  routes do, so they cannot interleave with a sync or another edit. (#1134)
- **A named upload or cache hit names the right version.** A named
  `PUT /v1/artifacts` becomes ready in the same commit as its name, and a named
  PUT or materialize hit racing a refresh names the refreshed version instead
  of returning no name or a 500. (#1115, #1121, #1123)
- **An alias approval and a rejection of one change cannot both succeed**, and
  an approval can no longer apply a stale request while discarding a newer one.
  The loser answers 404. (#1116)
- **Two overlapping moves of one alias** no longer leave the table's Iceberg
  tag on the version the alias left. (#1122)
- **Two publishes of one version** can no longer mint two live links. (#1117)
- **An import that loses a race** answers 409 instead of a 500, and can no
  longer overwrite the winner's bytes. (#1093)
- **A stale pull-model executor cannot fail a newer claim's build.** Its
  finalize answers 409 and leaves the build to the newer holder, and a
  manifest re-fetch after the runner reclaimed the lease answers 409. (#1123)
- **No more `PoolTimeout` under load** on Postgres, where the pool was smaller
  than the threads using it. (#1119)
- **`/mcp` answers to the hosts the server answers to.** A client addressing
  the server by name or IP got 421 even when `STRATA_ALLOWED_HOSTS` named the
  host. (#1114)
- **A table id with an empty namespace or table name** is a 400 on materialize
  and both cache-warm routes, not a 500 or 404. (#1085)
- **Opening an artifact store another process is using** no longer fails with
  `FileNotFoundError`. (#1108)
- **Staged remote-worker inputs are named per tenant**, so two tenants running
  notebooks with the same notebook id no longer stage an input under one id.
  (#1127)
- **A notebook deleted and put back at the same path opens again.** Re-cloning
  or re-importing a notebook under an open session made every later open of
  that path fail with a 500 until a restart; the stale session is now closed
  and a fresh one opened. (#1150)
- **A fan-out cell reports a cache hit** when every variant instance was one,
  instead of always reporting a run. (#1150)

## 0.9.0 - 2026-10-07

Strata becomes something a platform can host for many people. Notebook routes
know their tenant, the server runs under a path behind a proxy, workers reach it
from behind NAT, and lake reads cover more catalogs and more of what other
engines write. The artifact store looks after its own size, and service mode
closes several ways a notebook could reach past its own data.

**A platform can host it.** In service mode every notebook route, the WebSocket
and MCP treat another tenant's session as missing, and with
`multi_tenant_enabled` each tenant keeps its notebooks in its own folder.
`STRATA_PUBLIC_BASE_PATH` serves the UI, API and publication pages under a path,
the editor can be framed without its own chrome, idle sessions close, and a
result can be promoted to a team store without a name. There are two deployment
modes and nothing between them: a personal server has one user, and a team runs
one per member or a service-mode server.

**Workers go where the hardware is.** `strata-worker --connect` dials out to a
relay, so a machine behind NAT serves cells with no open port. Workers restore a
notebook's `renv.lock` as they do its `uv.lock`, fetch prebuilt environments
keyed by what the lock installs, and a remote cell's console streams live,
across nodes and under authentication.

**More of the lake reads correctly.** Scans apply merge-on-read deletes
(positional deletes, deletion vectors and equality deletes) and follow schema
changes by field id, so tables Spark, Flink and DuckDB write are read as Iceberg
defines them. DuckDB cells attach AWS Glue catalogs and read `gs://` and `az://`
mounts, and a `# @dataset` read carries the dataset's lineage, so the registry
shows which cells read each name.

**The store stays bounded.** A personal server now collects results nobody has
used for a while, least recently used first, and never anything named, pinned,
published or still needed by something kept. A notebook keeps each cell's
current value and its last few versions.

**Service mode is tighter, and personal servers are harder to reach from a web
page.** SQL cells are confined to their own database, key files and lake,
package installs are wheels only, outbound requests connect only to the address
the guard checked, R restores run as the harness user, and the log buffer and a
worker's token are out of other tenants' and cells' reach. In either mode the
server's Infisical credentials and AI key go only to the operator's hosts, never
to one a notebook names. Nothing the server stores is unpickled or
served as a page in its process or on its origin. A personal server refuses a
hostname it does not know, which closes DNS rebinding, and no route serves files
from outside the frontend.

**Upgrading from 0.8.0:**

- Back up first: the artifact store's metadata migrates on first start, one
  way, and a backup is the only way back. With the default SQLite store, stop
  the server and copy its artifact directory; on Postgres, `pg_dump` the
  metadata database and copy the blob bucket. Keep the notebook storage
  directory (without `.venv`) and the artifact directory's
  `notebook_workers.json` too.
  [Operations](https://bearingresearch.com/strata/dev/deployment/lifecycle/#backing-up-a-server) has the
  steps. The `strata artifact` commands that only read (`list`, `show`,
  `lineage`, `verify`, `audit`, `pending`, `archive`) never migrate a store: on
  one an older release wrote they refuse and say to start this release's
  server on it, so checking a backup or the live store before upgrading leaves
  it unchanged.
- Stop every node before the first start of this release, and do not run 0.8.0
  and this release against one store, as a rolling upgrade over a shared
  Postgres would. 0.8.0 runs on a migrated store without a warning, and there
  every `/p/` link handed out before the upgrade answers 404, each publication
  answers at its id (the SHA-256 the store now keeps, which
  `GET /v1/publications` lists), so the id works as a public link, links 0.8.0
  mints answer 404 once this release serves the store again, and the latest
  version of each result it writes is never collected. To go back, restore the
  backup into an empty database or directory. From this release on, an older
  Strata refuses to open a store a newer one migrated, naming both versions,
  and the `strata artifact` commands say so instead of printing a traceback.
- A configured SQL catalog whose warehouse is in object storage now needs a
  `uri` (`STRATA_CATALOG_URI`, or the entry's own): the server refuses to start
  rather than keep the catalog in SQLite on its own disk.
- Service mode refuses to start without `STRATA_AUTH_MODE`: set
  `trusted_proxy` (with `STRATA_PROXY_TOKEN`) or `api_key`. Before, such a
  server started with every route open, cell execution and the admin worker
  registry included.
- Behind a trusted proxy, check that the proxy sets `X-Strata-Principal`, the
  tenant header, `X-Strata-Scopes` and `X-Strata-Proxy-Token` on every request,
  with an empty value when the user has none: a header the proxy leaves alone
  reaches Strata from the client. [Service Mode](https://bearingresearch.com/strata/dev/deployment/service-mode/#the-trusted-proxy-contract)
  has an nginx block that does.
- Personal mode refuses a request whose `Host` is not loopback, an IP
  address, the bind host or a name in the new `STRATA_ALLOWED_HOSTS`: a server
  reached by a LAN hostname or a custom domain needs that name listed (the
  400 names the setting). A browser WebSocket from another origin needs
  `STRATA_CORS_ALLOW_ORIGINS`.
- `STRATA_PERSONAL_MODE_USER_HEADER` is gone and ignored if set: a personal
  server has one user, and every caller reaches every notebook. Before
  upgrading a server that used it, give each member a personal server or
  switch to service mode. A notebook's `owner` key is ignored and dropped on
  the next structural edit. The TUI's `--user-header`/`--user` flags are gone.
- Removed settings are ignored without a warning, so look for them before the
  first start: `STRATA_PERSONAL_MODE_USER_HEADER` (`personal_mode_user_header`
  in `[tool.strata]`), `STRATA_ARTIFACT_GC_MAX_AGE_DAYS`
  (`artifact_gc_max_age_days`), and the TUI's `STRATA_TUI_USER_HEADER_NAME`
  and `STRATA_TUI_USER`. A server that relied on the user header to keep
  members apart opens every notebook to every caller, with nothing in the log.
- The first start narrows the server's state to its own account: the artifact
  directory, its database and blobs, and the cache directory become 0700 or
  0600. A notebook's `.strata/` becomes 0711 (its server-only parts 0700 and
  0600) when the notebook is next opened, and a tenant's notebook folder 0711
  when the tenant next calls. Nothing is logged, and every start narrows them
  again. A sidecar, backup agent or group that reads them as another account
  loses access: run it as the server's account.
- New minimums: pyiceberg 0.12, DuckDB 1.5, sqlglot 30.13, filelock 3.24;
  mcp 2.2 with `[mcp]`; textual-image 0.14 and Pillow 12.1 with `[tui]`;
  pydantic 2.13.5 with `strata-pool[server]`.
- Scan caches are rebuilt: the first scan of each table reads from storage,
  and a transform that reads a table directly recomputes once, since a table
  input's version now carries the schema id as well as the snapshot. Until it
  does, a name over such a result reports stale (`is_stale`, the name status
  route). A notebook's own store migrates the first time a command opens it.
  Results stored by 0.8.0 count as used at the upgrade, so none is collected
  for idleness in the first 30 days; the size cap still applies.
- Unnamed `materialize` results can now be collected in personal mode; name or
  pin a result to keep it. `STRATA_ARTIFACT_GC_MAX_AGE_DAYS` is removed and a
  leftover value is ignored (use `STRATA_ARTIFACT_GC_MAX_IDLE_DAYS`);
  `garbage_collect(max_age_days=)` is now `max_idle_days`, and a bare
  `POST /v1/artifacts/gc` applies the configured retention.
- Workers upgrade with the server: run `strata-worker` from this release on
  every worker. The executor protocol's `environment.key` now covers what the
  lock installs rather than the raw `uv.lock`, so an older worker fails every
  cell of a locked notebook, and an environment registry addressed by key
  needs the new keys. An SSH worker that does not report the
  `launch_id` Strata now checks is refused (let Strata install the new one, or
  upgrade it on the box). Console chunks carry a required `seq`, a signed
  manifest's `output` carries `method` (Azure uploads are a PUT), and R cells
  carry an `environment` block: an R notebook with an `renv.lock` is refused
  on a worker that does not advertise `locked_r_environments`. Workers fetch
  prebuilt environments from
  `STRATA_WORKER_ENV_REGISTRY_URL/<key>/<interpreter>/<platform>` and rebuild
  their local environments once; a registry on the old `<url>/<key>` path must
  move (until then every dispatch builds locally).
- A `strata-worker` without `STRATA_WORKER_TOKEN` listens on 127.0.0.1 only:
  set the token (the default bind is then `0.0.0.0`) or pass `--host`.
- The server-managed worker registry moves from `notebook_workers.json` into
  the artifact metadata store. The first start imports the file from the
  artifact directory and renames it `notebook_workers.json.migrated` (or
  `.migrated.1` and so on, never over an earlier copy), without importing it
  when the store already holds a registry (another node imported first). A
  worker the file names twice is imported once, from its last entry. A fleet
  manager that wrote the file under a running server must use the
  `/v1/admin/notebook-workers` routes: the file is no longer read.
- Shared environments are keyed by what the lock installs, not the raw
  `uv.lock` (which carried the project's name): existing shared environments
  are rebuilt once, and an old one stays on disk until it has been unused for
  `STRATA_NOTEBOOK_SHARED_ENV_TTL_DAYS` (7 days; `strata env gc --ttl-days 0`
  removes it sooner).
- `PUT /v1/notebooks/{id}/workers` and `strata worker add` refuse an unknown
  transport; a worker saved as `transport = "http"` should be `"direct"`.
- `duckdb_sql@v1`, in either mode, reads only its inputs: a query that reads a
  file or URL (`read_parquet`, `read_csv`), attaches a database or loads an
  extension now fails. Pass the data as an input, or run the query on an HTTP
  executor.
- Service mode: dependencies without a wheel no longer install; guarded
  outbound connections ignore `HTTPS_PROXY`; R packages are not added from the
  notebook where cells are isolated; `/v1/logs` needs `admin:*`.
- Service mode: a BigQuery connection needs a `credentials_path` key file in
  the notebook's directory. One elsewhere, or none at all (which used the
  server's own Google credentials), is refused; move the key into the notebook.
- Service mode: a DuckDB or SQLite connection's database file must be in the
  notebook's directory, or outside the server's home and state directories; a
  SQLite `uri` is refused; a DuckDB cell reads only its own database, the
  mounts it declares and its catalog tables' locations, and a SQLite write
  cell cannot `ATTACH`, `DETACH` or `VACUUM`. Move such files into the
  notebook or mount their directory.
- Service mode: `name=` on materialize needs `artifacts:write`; under api_key
  the tenant comes from the key, not `X-Tenant-ID`; the cache histogram,
  metadata cleanup, `/metrics/tables*` and `/v1/debug/*` need `admin:cache` or
  `admin:*`.
- Service mode: MCP tools reach only sessions of the caller's tenant; the
  Prometheus scrape leaves out per-table series under principal auth.
- Service mode: a notebook session belongs to the tenant that opened, created
  or imported it; with `multi_tenant_enabled`, each tenant's notebooks live
  under `<notebook_storage_dir>/<tenant>/`, so notebooks at the top of the
  storage root are no longer listed or openable by non-admin callers until
  they are moved into their tenant's folder. Opening one answers 400, "must be
  inside your tenant's own folder in the notebook storage".
- Service mode: a table URI whose warehouse is in object storage needs a
  catalog `uri` (`STRATA_CATALOG_URI`); without one, scans, cache warming and
  export to a table answer 400 instead of using a SQLite catalog on the
  server's disk.
- With `STRATA_NOTEBOOK_HARNESS_ENV_ALLOWLIST` set, a cell that needs a
  credential-named variable under `UV_`, `PYTHON` or `R_`, a uv index URL, or
  anything under `CONDA_`, must name it in the allowlist.
- `s3://` and `gs://` notebook mounts need the `s3` or `gcs` extra where
  Strata is installed (for example `uv tool install "strata-notebook[s3]"`),
  which carry s3fs and gcsfs.
- Adding a dependency from the Environment panel, REST or the WebSocket takes
  exactly one requirement: a value that is several packages or starts with `-`
  is refused, and a bare URL or path needs a package name in front, in
  PEP 508's name-at-URL form.
- A notebook's `[ai] base_url` that is not the server's `STRATA_AI_BASE_URL`
  or a provider's default no longer receives the server's `STRATA_AI_API_KEY`,
  in either mode. Put a key in the notebook (any value works for Ollama), or
  set `STRATA_AI_BASE_URL` on the server.
- A notebook's `[secret_manager] base_url` must match `INFISICAL_HOST`, in
  personal mode too; set `INFISICAL_HOST` for a self-hosted Infisical.
- The address guards on `@fetch`, a notebook's AI `base_url` and signed-worker
  manifest URLs now also refuse `100.64.0.0/10`, the range Tailscale and
  carrier-grade NAT use. A `signed` worker that reaches its server over a
  tailnet needs the server named in `STRATA_WORKER_ALLOWED_HOSTS`; in service
  mode an `@fetch` of a tailnet host needs it in
  `STRATA_NOTEBOOK_FETCH_ALLOWED_HOSTS`. Personal-mode `@fetch` already allows
  private addresses.
- In most notebooks every cell runs once more after upgrading, then caches as
  before: provenance no longer includes the notebook's own project name, which
  changes the cache key of every cell in a notebook whose `uv.lock` has no dev
  group, and every notebook 0.8.0's `strata new` or `/create` made has none.
  In other notebooks these cells run once more: every SQL cell (its cache key
  is now its own query text); a cell that reads a name more than one upstream
  cell defines, which then reads it from the cell the DAG wires; every loop
  and `# @per_variant` cell, since their cache keys now cover the `@loop` and
  `@loop_until` parameters and the sweep group, and the cells that read them;
  prompt cells that read an upstream scalar; and cells whose `[env]` held a
  blanked secret, since that empty value no longer reaches them.
- Leaf cells, ones nothing else reads, are now cache hits on an unchanged run,
  in Run All too. A leaf kept only for its side effect (writing a file, sending
  a message) runs once until its source or inputs change; mark it `# @nocache`
  to run it every time.
- Cell test results recorded by 0.8.0 show stale once: the stale check now
  covers the cell's mounts, fetches, datasets, tables and environment.
- Notebook sessions with no edits, runs or focus for 4 hours are closed even
  with a tab open (`STRATA_NOTEBOOK_SESSION_TTL_SECONDS`); the tab offers to
  reopen.
- Secret env values are no longer sent to clients: REST and WebSocket
  responses carry `"__strata_masked__"` in their place, and sending the marker
  back keeps the value.
- A prompt cell that reads a pickled Python object sees a placeholder, and a
  SQL bind of a pickled value is refused: the server no longer unpickles cell
  data.
- `.mcp.json` and `CLAUDE.md` are ignored in new notebooks and left out of
  exports; an existing notebook's `.gitignore` is not changed.
- Nanosecond timestamps in v1 and v2 tables come back as microseconds.
- WebSocket clients: `cell_error` frames carry the failed run's `stdout` and
  `stderr` and replace the console as `cell_output` does, and while a cell
  runs, `notebook_state` holds only what this run has printed (see the Console
  section of the WebSocket reference). A run refused because another run holds
  the notebook is an `error` frame with `code: "notebook_busy"` and the refused
  `cell_id`. After a source edit, the session's other connections get the
  edited cell's new `source` in `dag_update`; every other entry carries
  `source: null`. A graceful server stop sends `session_closed` with
  `reason: "shutdown"` before the socket closes.
- strata-client: `Artifact.lineage()` no longer takes `direction` (lineage is
  always upstream), and `Artifact.dependents()` takes `limit` (default 100) in
  place of `max_depth`.
- Publications serve only `image/png`, Arrow, JSON and Markdown inline; any
  other stored type downloads as `application/octet-stream`, and `PATCH
  /v1/publications/{token}` refuses `artifact_id` and `version` with a 400.
- A publication's token and link are returned only by the publish that mints
  them: republishing returns `token` and `url` as null, `GET /v1/publications`
  lists publications by `id`, and `PATCH`/`DELETE /v1/publications/{token}` and
  `strata artifact unpublish` take the token or the id. Publish, credit and
  withdraw events carry the id in `value`. Links already handed out keep
  working.
- Notebook stores written before this release recorded an unknown output row
  count as 0, and so did results a notebook published to a team or service
  store, so `strata artifact verify` flags those Arrow outputs. Running a cell
  again does not clear it: the old version is kept as one of the cell's three
  superseded versions, so the flag goes once three newer runs have replaced it
  and the server has pruned it on opening the notebook. A team store's flagged
  results stay flagged.
- `POST /v1/artifacts/import` refuses record fields of the wrong type or shape
  with a 400: counts must be non-negative integers, and `transform_spec` and
  `input_versions` JSON strings. `GET /v1/registry/audit` takes `limit` from 1
  to 1000 and answers 422 outside that range.
- Naming, aliasing or tagging an artifact that does not exist answers 404
  instead of 400, the same as reading it.
- `/health/ready` no longer has a `stuck_scans` field.
- strata-pool: reading a job needs the `X-Strata-Tenant` header that
  submitted it.
- strata-pool: `PUT /v1/machine-types` needs the new `admin_token`;
  `/v1/usage` and `/v1/workers` return only the caller's tenant.
  `GET /v1/machine-types` shows `env` and `provider_options` values as
  `<redacted>` without it.
- strata-pool: the jobs table's state CHECK gains `cancelled`. A pool database
  created before this rejects a cancel until that constraint is updated or the
  database recreated.
- strata-pool: the stored catalogue gains a `version` column; an existing pool
  store needs `ALTER TABLE catalogue ADD COLUMN version INTEGER NOT NULL
  DEFAULT 0` or a fresh store.
- The root `fly.toml` is now `fly.example.toml`; copy it to `fly.toml`
  (gitignored) and fill in the placeholders to deploy on Fly.

### Added

- **The notebook editor can be framed.** Under `?framed=1`
  (`#/notebook/<id>?framed=1`) the editor leaves out what a platform framing
  it already has: Strata's brand and the notebook's name, the links to the
  App, Artifacts and Logs pages (which would navigate the frame away from the
  notebook), the deployment-mode badge, and Delete Notebook, which is the
  platform's to offer so its own records see it. Running, editing, export
  and the rest are unchanged.
- **The artifact store stays bounded on its own.** A personal server sweeps its
  store every hour, collecting results unused for 30 days and, once the store
  is over 20 GiB, the least recently used down to 80% of that. Use is a cache
  hit, a read, or a request that names a result as an input. Nothing named,
  aliased, pinned, published, awaiting alias approval or still building is
  collected, nor anything those were built from, nor anything used in the last
  hour. `strata artifact gc` runs or previews a sweep without a server, and
  `POST /v1/artifacts/gc` and the client's `garbage_collect` take `dry_run`,
  `max_bytes`, `max_idle_days`, `min_idle_seconds` and `collect_latest`. Each
  limit is a setting (`STRATA_ARTIFACT_GC_INTERVAL_SECONDS`, `_MAX_BYTES`,
  `_MAX_IDLE_DAYS`, `_MIN_IDLE_SECONDS`); service mode sweeps only when an
  operator sets the interval, and a sweep covers every tenant against one cap.
  A notebook's store keeps each cell output's current value and its three most
  recent earlier ones (`STRATA_NOTEBOOK_KEEP_SUPERSEDED_VERSIONS`), pruned
  when the server opens the notebook.
- **A result can be promoted without a name.** `POST
  /v1/notebooks/{id}/artifacts/{aid}/v/{n}/promote` without `name` copies the
  result and its chain into the team store and names nothing, so a platform
  can move a chain there to publish it without adding every published result
  to the team's registry. An unnamed copy stamps no promotion tag, and an
  alias without a name is refused with a 400. The CLI and the MCP tool still
  take a name.
- **Scans read Iceberg tables with merge-on-read deletes.** A table that
  Spark, Flink or DuckDB deleted from without rewriting its data files used to
  be refused. The scan now drops the rows its positional delete files (format
  v2) and deletion vectors (format v3) name, and caches each row group without
  them under a key that names the snapshot and the schema.
- **Scans read Iceberg tables with equality deletes**, which Flink's upsert
  sink and CDC pipelines write, and which pyiceberg itself cannot yet plan.
  Every older row whose key a delete names is dropped, null matching null, in
  the delete's partition or across the table for an unpartitioned one. A
  delete file whose key range cannot meet a row group is skipped for it.
  Applying equality deletes holds their keys in memory, so a scan in which a
  row group would need more than `STRATA_MAX_EQUALITY_DELETE_ROWS` (10 million
  by default) is refused while planning, with a message pointing at compaction,
  never read partially. A delete file in ORC or Avro, or keyed on a struct
  column, is refused the same way. Keys compare the values the scan returns:
  on a v1 or v2 table a key a file holds in nanoseconds is truncated to
  microseconds, so a delete a JVM writer (Flink, Spark) wrote with the
  microsecond value matches, and a key a file omits because it is the file's
  identity partition matches on the partition value.
- **Scans read Iceberg tables whose schema changed.** Columns are matched by
  field id, so a table with an added column, which used to be refused, reads
  its older files with the column null, and a widened type comes back wide. A
  scan of the current table reads the current schema; one that names a
  snapshot reads that snapshot's. The same goes for the fields inside a
  struct, list or map column. A column added with a default (format v3) reads
  its default from files that predate it, and an identity-partition column a
  file omits (a Hive-layout file registered with `add_files`) reads the
  file's partition value, as pyiceberg reads it.
- **Notebook sessions have limits.** Idle sessions close after
  `STRATA_NOTEBOOK_SESSION_TTL_SECONDS` (4 hours), at most
  `STRATA_NOTEBOOK_MAX_SESSIONS` (50) stay open, and with
  `STRATA_NOTEBOOK_SESSION_MIN_AVAILABLE_MB` set the least recently used idle
  session closes when available memory drops below it. A sweep applies them
  every minute. Edits, runs, cell focus and MCP calls count as activity; a
  session running a cell or an environment job is never closed.
  `STRATA_NOTEBOOK_WARM_POOL_SIZE` sets the warm pool (0 turns it off). A
  closed session tells its clients with a `session_closed` frame, and the
  browser offers to reopen; the terminal viewer stops, shows why, and `r`
  reopens the notebook by path. A graceful server stop (Ctrl-C, SIGTERM,
  `docker stop`) sends it with reason `shutdown`, and the terminal viewer also
  stops this way when a reconnect is refused. `POST /v1/notebooks/{id}/close`
  closes a session and keeps the notebook.
- **A worker can answer a direct cell with 202.** `POST /v1/execute` may
  return a `job_url`; the server polls it, a machine's boot no longer counts
  against the cell's timeout, and the finished job's URL returns the bundle.
- **strata-pool jobs can be cancelled.** `POST /v1/jobs/{id}/cancel` stops a
  queued job before any machine starts, and a running one on its machine,
  which returns to warm. The job ends `cancelled`.
- **Results record who computed them.** On a server that authenticates its
  callers, every artifact a notebook run stores records the member who started
  the run, so promoted and published results name who computed each step.
- **`strata cell pin-fetch`** writes `sha256=` pins for a cell's fetches from
  the local fetch cache. A pin mismatch carries `error_code:
  fetch_pin_mismatch`, and publication pages and RO-Crates show when fetched
  bytes were retrieved.
- **Named catalogs take a credential.** A `STRATA_CATALOGS` entry accepts
  `credential = "<name>"`, resolved from `STRATA_NOTEBOOK_CREDENTIALS`.
- **Every cell has a digest.** `strata run` stores leaf cells' variables too,
  so `--format json` reports a digest for the final result, and the ZIP
  export's `provenance.json` lists each cell's output digests. A leaf's
  console record is not an output there, nor in the MCP "no stored output"
  error.
- **Archives verify either file.** The RO-Crate lists `artifact.parquet` when
  the archive has one, and `GET /p/{token}/verify?sha256=` names the bundle
  file a digest matches. Each credit edit is a `credit` event on
  `/v1/events`.
- **Snapshots carry fetched bytes.** An `include=all` snapshot carries the
  notebook's fetched files and index, so a pinned or `refetch=never` fetch
  runs from an imported copy without its URL. Import checks every fetched file
  against its digest and the fetch cache's path rules.
- **Presigned URLs for GCS, Azure and S3 roles.** `STRATA_ARTIFACT_PRESIGNED_URLS`
  now presigns for GCS (V4 URLs and a size-limited POST policy, from a
  service-account key or IAM signBlob), Azure (blob SAS from the account key or
  a user delegation key) and S3 stores whose credentials come from an instance
  role. New extras `s3` and `gcs`. A configured `STRATA_AZURE_SAS_TOKEN` is never
  handed to workers.
- **Environment registry by build.** A worker fetches a prebuilt locked
  environment from `<registry>/<key>/<interpreter>/<platform>`, so one registry
  serves every Python build and platform, and builds locally on a 404.
- **R environments on workers.** A `strata-worker` whose R has renv restores the
  notebook's `renv.lock` once per lock and R build and runs R cells against
  that library, advertising `locked_r_environments`; the registry serves R
  libraries at `<registry>/r/<key>/<R version>/<platform>`. The R worker image
  installs renv.
- **Live remote console across nodes.** Worker console chunks carry a `seq` and
  are shown in order and once each; opening a notebook mid-run shows the last
  64 KiB a remote cell printed; with `STRATA_NODE_ADVERTISED_URL` set, chunks
  that land on another node reach the session through the shared build store.
  `cell_console` frames carry `chunk_seq`; chunk 0 starts a stream's console
  for the run.
- **Dataset lineage.** A `# @dataset` read copies the dataset version with its
  inputs and the steps behind it (up to 10 deep), so lineage walks past the
  dataset, and the Registry tab shows which notebook cells read each name
  ("Read by"; `readers` on `/v1/registry/summary` and the notebook artifacts
  route). In the all-tenant summary each row carries its `tenant` and lists
  only that tenant's readers. `GET /v1/artifacts/{id}/v/{n}` returns
  `input_versions`.
- **DuckDB cells reach more lakes.** Connections attach AWS Glue catalogs, read
  `gs://` and `az://` mounts through the mount's own filesystem, and on a
  personal server use catalogs defined in notebook.toml (`[catalogs.<name>]`).
  `# @cache snapshot` works on DuckDB catalog cells, pinning the Iceberg
  snapshots the first run read.
- **The publication page shows the snapshot horizon** for a Snowflake or BigQuery
  `# @cache snapshot` step: the warehouse state's moment and how long it stays
  queryable.
- **strata-pool:** a catalogue set on one pool process reaches every process on
  the same store; `pool.queue` and `pool.boot` spans join the submitter's trace.
- The generic reference executor reports its hardware on `GET /health`.
- `benchmarks/capacity_sweep.py --no-server` takes `--table-uri`.
- **Tenant-aware notebook routes.** In service mode every notebook REST route,
  the WebSocket and MCP treat another tenant's session as missing (a 404, a
  refused upgrade, or a session MCP neither lists nor reaches); `admin:*`
  reaches every session. A
  member the proxy sends without a tenant header is the default tenant there
  too. With
  `multi_tenant_enabled` each tenant gets its own storage folder. This is a
  convenience for small trusted tenants, not an isolation boundary: cells still
  share the host.
- **Serving under a path.** `STRATA_PUBLIC_BASE_PATH` serves Strata behind a
  reverse proxy at a non-root path, whether or not the proxy strips it; the
  UI, its WebSocket, the API docs, signed build URLs and publication pages
  carry the path. The frontend bundle uses relative asset URLs.
- **A worker behind NAT.** `strata-worker --connect wss://...` binds no port: it
  dials out to a relay and serves cells over that WebSocket, reconnecting with
  backoff. The relay protocol is documented in the Worker Relay Protocol
  reference; Strata does not ship a relay.
- `GET /v1/streams/{id}` carries `X-Strata-Artifact-Uri`, the canonical
  artifact of the rows it serves.
- **Superseded versions are counted.** `GET /v1/artifacts?state=superseded`
  lists them, `GET /v1/artifacts/stats` and `/usage` report
  `superseded_versions` beside the ready, building and failed counts, and the
  web UI's Artifacts page filters by that state and shows the count. Their
  `total_bytes` counts every version that still holds bytes, superseded ones
  included: the figure the size cap uses.
- **A cell's test result carries a `stale` flag**, so tests run against older
  source, tests or inputs show stale after a reopen.
- `gs://` and `abfs://` warehouse catalogs read with the server's
  `STRATA_GCS_*` and `STRATA_AZURE_*` settings, including an Azurite or private
  blob endpoint (Strata derives the connection string adlfs needs).
- `strata cell add --language widget` adds a widget cell.

### Changed

- **An unnamed result is a cache entry.** In personal mode a `materialize`
  result nobody has used for 30 days, or the least recently used ones once the
  store is over 20 GiB, is collected, and the same request computes it again.
  Name it or pin it to keep it. `STRATA_ARTIFACT_GC_MAX_AGE_DAYS` is gone:
  `STRATA_ARTIFACT_GC_MAX_IDLE_DAYS` counts from a version's last use, and
  `garbage_collect` (client and route) takes `max_idle_days` in place of
  `max_age_days`; a leftover `STRATA_ARTIFACT_GC_MAX_AGE_DAYS` is ignored, and
  a bare `POST /v1/artifacts/gc` applies the configured retention.
- **Nanosecond timestamps in v1 and v2 tables come back as microseconds.**
  Those formats define timestamps in microseconds, but a file can hold
  nanoseconds (or INT96), which 0.8.0 returned as `timestamp[ns]`. They are now
  read at the table's microsecond unit, truncating, nested ones included.
- **Nothing 0.8.0 cached for a scan is reused.** The row-group cache moves to
  a new version directory, the metadata store is discarded and rebuilt, and a
  scan's provenance now includes the schema, so scan artifacts are built
  afresh. 0.8.0 could have cached rows a merge-on-read delete removed, or a
  column's values under another column's name. The first scan of each table
  after upgrading reads from storage. The old `v3` directory under the cache
  directory is deleted at startup when it holds nothing but cache entries;
  anything else is left in place with a warning.
- **pyiceberg 0.12 or newer is required.** Before 0.12, pyiceberg misread a
  manifest whose entries leave their snapshot id to be inherited, which is how
  DuckDB writes them, and dropped the delete files those manifests listed.
- **The `[mcp]` extra needs mcp 2.2 or newer.** mcp 2 renamed `FastMCP` to
  `MCPServer`, and the notebook's `/mcp` endpoint now uses it. With mcp 1
  still installed, `/mcp` is off after upgrading: the server logs that the
  installed mcp is too old and keeps running without it.
- **sqlglot 30.13 or newer is required**, the first release that writes
  DuckDB's snapshot clause after a table's alias.
- **DuckDB 1.5 or newer is required** (`strata-notebook`, its `sql-duckdb`
  extra, and `strata-client`'s `duckdb` and `all` extras). DuckDB 1.5
  deprecates `fetch_arrow_table()` for `to_arrow_table()`, which a connection
  only has from 1.5, so Strata now calls the new name.
- **The `[tui]` extra needs textual-image 0.14 and Pillow 12.1 or newer.**
  The older floors let the TUI install versions that fail at import or when
  drawing an image.
- **The uv-only guard says what to run.** Started from a conda environment or
  a plain `pip install`, `strata` and `strata-notebook` used to point at a
  `pyvenv.cfg` marker those environments do not have. The message now says
  which case it is and names the two supported ways in: `uv tool install
  strata-notebook` for a release, or `uv sync && uv run strata-notebook` from
  a checkout. `strata --help` prints from any Python; every command is still
  refused outside a uv-managed environment before it does anything.
- **Published bytes are served as data.** Only Strata's own types are shown
  inline (`image/png`, the Arrow stream, `application/json`,
  `text/markdown`), now under their real media types; anything else downloads
  as `application/octet-stream`. Every such response carries
  `X-Content-Type-Options: nosniff` and a `sandbox` policy. `archive.zip` is
  built once per publication and cached on disk (`strata artifact unpublish`
  drops it), and a table over 128 MiB is archived without its Parquet copy.
- **Publications follow the whole chain their page shows.** The archive walks
  the chain as deep as the page (25 steps), and so does `strata artifact
  archive --token`. A core scan or transform result publishes and archives as
  Arrow (`artifact.arrow`).
- **Leaf cells are cached like any other.** A cell nothing downstream reads,
  printing or silent, keeps its console under the cell's provenance, so it
  reads `ready` after a reopen (in the web UI, `strata status` and `cell
  list`) and an unchanged run is a cache hit with its output replayed. This
  holds in Run All, for loop cells, and after a run with the rerun button,
  Rerun All or `strata run --force`, whose console the next plain run or
  reopen shows. Reverting an edit is a cache hit for a leaf too, whether or
  not that run made a display. Before, a silent leaf always ran again, every
  leaf re-ran on every Run All, and a printing leaf read idle after a reopen.
- **`strata run`, `strata cell run` and `strata cell add --run` keep notebook
  INFO logs off stderr**; `STRATA_LOG_LEVEL` brings them back.
- **Notebooks share an environment whatever their names.** In shared mode,
  notebooks with the same resolved dependencies link one environment, and the
  notebook's own project is never installed into it.
- **Exports carry the committed set.** Snapshot and ZIP exports include
  everything under `cells/`, subdirectories too, and the notebook's
  `.gitignore`, and import restores it.
- **`publish --to` streams and remaps.** Uploads go through the staged import
  route instead of memory, and a chain another tenant already holds lands as
  remapped copies instead of a 409. `promote --to` also streams.
- **Service mode reuses only your own session.** Opening a path reuses a live
  session only for the member who opened it.
- `PATCH /v1/publications/{token}` refuses `artifact_id` and `version` with a
  400 instead of ignoring them.
- **Identical cells share results across notebooks.** The provenance env hash
  leaves out the notebook's own project name, so two notebooks with the same
  resolved dependencies get the same provenance and share team-cache hits.
- **MCP errors reach the agent.** A tool call that fails for a reason the agent
  can act on returns that reason instead of a bare "Error executing tool".
- `/metrics/prometheus` leaves out `strata_table_*` series under principal auth.
- In service mode a table URI with an object-store warehouse and no catalog
  `uri` is refused with a 400 naming `STRATA_CATALOG_URI`, on scans, cache
  warming, export and transform inputs (which used to start a build that could
  only fail).
- Under principal auth the AI usage series on `/metrics/prometheus` carry no
  `principal` label: they are per-tenant, per-model totals.
- A named catalog's `credential` resolves against the notebook's environment
  wherever a notebook reads the catalog, not only for the DuckDB attach.
- The `azure` extra installs `adlfs`, which PyIceberg needs to read Azure lake
  tables.
- The materialize and stream handlers moved from `server.py` into routers;
  their routes now carry the "materialize" and "streams" OpenAPI tags.
- **Two modes.** The personal-mode multi-user header is retired: personal
  mode has exactly one user, and a team runs a personal server per member
  sharing results through a service-mode store, or one service-mode server.
  `discover` and the notebook state no longer carry `owner`, and `mcp_enabled`
  is no longer refused in personal mode on its account.
- A transform's table input plans in the planning pool under the plan
  timeout, and answers 504 past it.
- A table an export creates is written under the warehouse the request names,
  and a table URI that names a warehouse is a 400 when the configured catalog
  is REST or Hive.
- Signed-worker URLs last at least the cell's timeout plus the provisioning
  wait plus five minutes; `STRATA_SIGNED_URL_EXPIRY_SECONDS` is a floor for
  notebook cells.
- strata-pool submit routes take `timeout_seconds` and `wait_seconds` only as
  positive finite numbers and `priority` as a 64-bit integer (422 otherwise);
  a job's timeout can shorten its machine type's but not extend it;
  `PUT /v1/machine-types` refuses wrongly typed or out-of-range fields (a
  `max_workers` below 1, a timeout of zero or less) with a 400 naming the
  field.
- **The server-managed worker registry lives in the artifact metadata
  store** (Postgres or the SQLite file) instead of `notebook_workers.json`, so
  every node sharing the store offers the same workers and a change made on
  one applies on the others at their next request.
  `POST /v1/admin/notebook-workers/reload` only refreshes worker health. A
  staleness pass reads the registry once. When the store cannot be read, a
  service-mode server fails worker resolution and
  `PUT /v1/notebooks/{id}/workers` rather than fall back to the notebook's own
  `[[workers]]`.
- A service-mode server whose transforms block is enabled but lists no
  transforms warns at startup; the docs show the `duckdb_sql@v1` entry
  (`executor_url = "embedded://local"`) the built-in SQL transform needs there.
- Notebook outputs record an unknown row count as unknown, shown as `-` in
  `strata artifact list`, instead of 0.
- `strata artifact verify` prints the metadata store and blob backend it
  checks; its JSON output adds `metadata` and `blobs`.
- The REST reference says `POST /v1/notebooks/create` and `/import` return
  before the new environment is synced, and how to wait before running cells.
- `python -m strata` and `strata-notebook` print `Strata cannot start:` and
  the reason, then exit 1, on a refused configuration, instead of a
  traceback.

### Security

- **Service-mode SQL cells are confined to their own database and lake.** SQL
  cells run inside the server process, and a DuckDB cell could read any file
  the server can (on Linux, `/proc/self/environ` holds the server's secrets)
  or `COPY ... TO` and `ATTACH` any path. In service mode a DuckDB connection
  is now locked once its own setup is done: it reaches its database, the
  roots of the mounts it reads and the locations of the catalog tables it
  reads, nothing else, and the cell cannot turn that back on. A catalog table
  whose data files live outside its own location is refused under
  confinement, naming the file. A SQLite write cell is refused `ATTACH`,
  `DETACH` and `VACUUM`. A SQLite or DuckDB database file must be in the
  notebook's directory, or outside the server's state and passing the
  mount-root rule; a SQLite `uri` is refused, and the file is opened by its
  resolved path, checked again just before opening. A BigQuery connection must
  name a `credentials_path` key file in the notebook's directory (the
  `write_credentials_path` one too, when set): without one it would run as the
  server's own Google credentials, and reopening a notebook no longer reads a
  key file the connection may not use. `${VAR}` in a connection's `auth`
  reads the notebook's env, never the server's environment. The cell, the
  connection's schema listing and saving the connection all refuse what breaks
  these rules.
  Personal mode is unchanged.
- **Service-mode notebooks install wheels only.** Building a package from a
  source distribution runs its build backend as the server's user with the
  server's environment, which is what the harness user keeps cell code away
  from. Every uv command a notebook runs in service mode (`sync`, `add`,
  `lock`, the `uv run` that starts a cell) now refuses to build, and a
  dependency with no wheel fails to resolve with uv's message saying so.
  Personal mode still builds, so opening or importing someone else's notebook
  there runs its package build code; the environment docs now say so.
- **Outbound fetches connect only to an address the guard checked.** The URL
  guard on `@fetch` and worker manifest URLs resolved a host and checked every
  address, but the request resolved the name again when it connected, so a
  name could pass with a public address and then connect to `127.0.0.1` or
  the cloud metadata address (DNS rebinding). Each connection now resolves
  the host once, checks every answer and connects only to one of them; TLS
  still verifies the certificate against the hostname. Guarded connections
  go direct and ignore `HTTPS_PROXY`, since through a proxy the proxy would
  resolve the name; personal-mode fetches and
  `STRATA_WORKER_ALLOW_LOCAL_HOSTS` keep the environment's proxy settings.
- **A notebook cannot choose where the server's Infisical credentials go.**
  The secret manager logged in with the server's `INFISICAL_CLIENT_ID` /
  `INFISICAL_CLIENT_SECRET` (or `INFISICAL_TOKEN`) at whatever host the
  notebook's `[secret_manager] base_url` named. The host is now the
  operator's `INFISICAL_HOST` (or the public default), in personal mode too,
  and any other `base_url` is refused before any login, so opening a cloned
  notebook no longer sends your Infisical credentials elsewhere. `project_id`,
  `environment` and `path` still come from the notebook, so scope the machine
  identity to what every notebook author may read.
- **R package restores in service mode run as the harness user.** Restoring a
  notebook's `renv.lock` builds packages from source, which runs their
  configure scripts, and it ran as the server with the server's environment.
  It now runs as `STRATA_NOTEBOOK_HARNESS_USER`, and so does the R package
  listing; with no harness user nothing is restored, and the log says why.
  What the restore writes (the notebook's `renv/`, its library in the shared
  store, the package cache) is handed to that user, and a library link that
  points anywhere but the shared store stops the restore rather than giving
  the harness user that directory. Where cells are isolated, R packages are
  no longer added from the notebook: add them to the committed `renv.lock`.
- **A notebook's `[ai] base_url` is checked like an `@fetch` URL in service
  mode.** A prompt cell posts to it from the server and shows the answer, so
  it could read the cloud metadata address or an internal service. Private,
  loopback and link-local hosts are refused unless listed in
  `STRATA_NOTEBOOK_FETCH_ALLOWED_HOSTS`. The operator's `STRATA_AI_BASE_URL`
  and the providers' own URLs are not checked.
- **The server's AI key goes only to the server's AI hosts.** In either mode
  `STRATA_AI_API_KEY` is sent only to `STRATA_AI_BASE_URL` or a provider's
  default URL, never to a `[ai] base_url` a notebook names.
- **A confined SQL cell refuses a local mount root that exposes the server.**
  Confinement admits everything under a mount's root, so a `file:///` mount
  let a DuckDB cell read the whole disk. In service mode a local root is
  refused if it is `/` or has fewer than two path components, if it holds or
  sits inside the server's artifact, cache, metadata or notebook directories
  or its home (the notebook's own directory excepted), or if it is inside
  `/proc`, `/sys` or `/dev`.
- **Guarded URLs refuse every address that is not globally routable.**
  `@fetch`, a notebook's AI `base_url` and worker manifest URLs checked for
  private, loopback and link-local addresses; they now refuse any address
  that is not global, `100.64.0.0/10` included.
- **Opening a notebook no longer downloads its `@fetch` URLs**; only running
  the cell does.
- **The in-process `duckdb_sql@v1` transform reads only its inputs**: no
  server files, `COPY TO`, `ATTACH` or extension installs.
- **A cell's file must stay inside `cells/`.** A notebook whose
  `notebook.toml` names one outside (an absolute path or `..`) is refused with
  an error naming the cell, so a snapshot import can no longer read, overwrite
  or delete files outside the notebook.
- **Worker secrets stay with the worker.** `GET /v1/notebooks/{id}/workers` no
  longer returns a managed worker's literal token, and a cell on a `signed`
  worker no longer stores its env, secrets included, in the server's build and
  artifact rows: only the names and a digest are kept, and the values travel
  only to the worker. Adding an SSH worker connects only when the worker
  answering on its port reports the one-off `launch_id` that launch gave it,
  instead of sending the token to whatever answered on that port.
- **A withdrawn publication keeps nothing public but its tombstone.**
  `GET /v1/publications/{token}` for a withdrawn publication carries only the
  token, title and the publish and withdraw times, no lineage, sources,
  environments or principals.
- **`@dataset` resolves names in the session's tenant**, and another tenant's
  version is never handed over.
- **A denied table input is denied before it is planned.** A principal denied
  a table used as a transform input got a 422 naming the table and its
  delete-file paths, or a 400 that let materialize build without checking the
  ACL. It now gets a 404 (a 403 with
  `STRATA_HIDE_FORBIDDEN_AS_NOT_FOUND=false`), before anything is planned.
- **A cell cannot read the worker's token from its parent process.** The
  worker took `STRATA_WORKER_TOKEN` and the credential variables out of
  `os.environ`, but `/proc/<pid>/environ` still showed the environment it
  started with, and on the worker image cells run as the worker's user. The
  values are now zeroed there too, also in an app built with
  `create_notebook_executor_app()` (Modal, any ASGI host).
- **The server's log buffer needs `admin:*`.** `GET /v1/logs` and
  `/v1/logs/stream` hold every tenant's records and were open to any
  authenticated principal. Under principal auth they now need `admin:*`;
  personal mode is unchanged.
- **Secrets fetched from Infisical stay out of `notebook.toml`.** Saving the
  Runtime panel sent every row back, and values whose names do not look secret
  (`DATABASE_URL`) were written to the committed file and stopped following
  rotations. An unchanged fetched value is no longer written and keeps its
  source; an edited one is a manual override as before.
- **strata-pool job reads are scoped to their tenant.** `GET /v1/jobs/{id}`
  and its `/result` took no tenant, so any token holder could read another
  tenant's job by id. They now need the submitting tenant's `X-Strata-Tenant`
  and answer 404 for anyone else.
- **The web UI's fallback route no longer serves files outside the
  frontend.** `GET //etc/passwd` or `/%2fetc%2fpasswd` returned the file, in
  both modes, to any caller the server admitted.
- **A web page can no longer drive a personal server by DNS rebinding.** The
  origin guard trusted the request's own `Host`, and the notebook WebSocket
  checked no Origin, so a page whose name was rebound to 127.0.0.1 could
  create and run cells. Unexpected `Host` headers are refused (over HTTP and
  WebSocket), and the WebSocket checks Origin.
- **The server never unpickles cell data.** Prompt cells, SQL binds and cell
  tests loaded pickled values inside the server process, so a cell running as
  the harness user, or an artifact carried in by a snapshot import, could run
  code as the server. Cell-test inputs are now loaded in the test process.
- **A publication cannot serve a page on the server's origin.**
  `/p/{token}/data` used the content type the uploader declared, so
  `text/html` or an SVG ran script there.
- **Exports follow the table ACL and stay in their tenant.** Exporting an
  artifact read from a denied table copied it somewhere readable, and an
  export could overwrite another tenant's table. The ACL now also covers
  results derived from a denied table (an artifact or name input with a dot in
  it is not mistaken for a table there).
- **Secret env values stay on the server**, even for a `notebook:read`
  principal in another tenant.
- **Service-mode authorization gaps closed:** registry names set through
  materialize, the tenant context under api_key, stream ownership across
  tenants, cache warming past a deny rule, warm jobs and operator diagnostics
  visible to every tenant, a write error naming another tenant, and a
  WebSocket that kept working after its API key was revoked.
- **strata-pool's catalogue is the operator's:** any token holder could
  rewrite a machine type's image and read its `env`, and read every tenant's
  usage and workers. Tokens are compared in constant time.
- **Uploads are bounded before they are read:** an `.ipynb` import reads at
  most its cap, and a snapshot whose members would expand past 16 GiB, or
  holding a file the import reads whole over 16 MiB, is refused, as is an
  artifact record of the wrong shape.
- **Markdown export escapes what it did not write.** Raw HTML in a cell is
  shown as text, as the notebook shows it; `javascript:` and similar link
  targets become `#`; cell and notebook names, notes, table text and image
  attributes are escaped; and an image is written only for an inline
  `data:image/` source.
- **Only the publication embed card may be framed by any site**; a lookalike
  path no longer frames the editor.
- **A worker started through `uv run` warns that its parent still holds the
  token**, and the docs start `strata-worker` directly.
- **Service mode needs an auth mode.** A service-mode server without
  `STRATA_AUTH_MODE` started with every route open, cell execution and the
  admin worker registry included. It now refuses to start.
- **The proxy sets every identity header.** The trusted-proxy contract says
  the proxy sets `X-Strata-Principal`, the tenant header, `X-Strata-Scopes`
  and `X-Strata-Proxy-Token` on every request, empty when the user has none; a
  proxy that left `X-Strata-Scopes` alone let a client claim `admin:*`.
- **The server's state is owner-only.** The artifact directory, its database
  and blobs, the cache directory and a notebook's server-only runtime state
  are created 0700 or 0600, and existing ones are narrowed; a notebook's
  `.strata/` and each tenant's storage directory are 0711. One harness user
  serves every tenant and is not a tenant isolation boundary: the service-mode
  docs say what separate tenants need.
- **Publication tokens are stored as their SHA-256**, so a copy of the
  database holds no link this release serves. Existing tokens are hashed on
  upgrade and links already handed out keep working. 0.8.0 does not hash the
  token it is given, so run on a migrated store it serves each publication at
  the stored hash (see Upgrading).
- **An env allowlist keeps credentials out of cells.** With
  `STRATA_NOTEBOOK_HARNESS_ENV_ALLOWLIST` set, credential-looking names under
  `UV_*`, `PYTHON*` and `R_*`, `UV_PUBLISH_*` and `UV_INDEX_*_USERNAME`, and
  the uv index URLs that can embed a login (`UV_INDEX`, `UV_INDEX_URL`,
  `UV_EXTRA_INDEX_URL`, `UV_DEFAULT_INDEX`, `UV_INDEX_<name>_URL`) no longer
  reach cells, and `CONDA_*` is no longer passed; a name listed exactly still
  passes.
- **`strata-worker` listens on loopback without a token.** It bound `0.0.0.0`,
  so a worker started without `STRATA_WORKER_TOKEN` ran whatever anyone who
  reached the port sent. With no token the default is now 127.0.0.1.
- **A cell cannot reach the server's files through its run directory.** Run
  as the harness user, a cell owns the directory it writes its outputs to,
  and a process it leaves running keeps that directory after the cell ends.
  The server read a cell's outputs, displays, harness result and test results
  there by path, so a symlink or hard link made it store a file only the
  server may read, and it wrote a module export, an embedded worker's bundle
  and a cell-test run's files there by path, through any link planted first.
  It now reads and writes there without following links, refuses a file name
  that leaves the directory, and stages a cell-test run before handing its
  directory over.
- **Startup refusals no longer print the configuration.** A refused
  configuration's message ended with the settings it was given, part of the
  S3 secret key included, in the journal or container log. Notebook
  connection and worker validation errors no longer echo their input either.

### Fixed

- **An import no longer hangs a new shared server.** On a service-mode
  server with the shared environment backend, a notebook import followed by
  an open, before the notebook's environment was built, stopped the whole
  server, `/health` included, for up to an hour: the import's environment job
  held the environment's lock while `uv` installed, and the open waited for
  that lock on the event loop, which the job needed to finish. The open now
  waits through the environment job, and a blocking environment sync refuses
  to run on the event loop instead of hanging it.
- **A refused run says why in the notebook.** A frame the server refused for
  want of permission (an `error` frame with code `read_only` or
  `insufficient_scope`: a viewer's Run All, or a cell run behind a gateway
  that admits reads only) was dropped by the notebook, so the click did
  nothing visible. The notebook now shows the server's sentence as an error
  notice, once while it stands.
- **A table Strata refuses to read says why.** `POST /v1/materialize`
  returned a bare 500 for a scan of a table it cannot read (an unreadable
  delete file, now too many pending equality deletes), and accepted the same
  table as the input of another transform only to fail later in the build;
  both now return 422 with the reason.
- **A row group left with no rows is read as empty.** Building its empty
  batch raised a `KeyError`; equality deletes can now remove every row of
  one.
- **A SQL cell reading a catalog table under an alias runs again.** Pinning
  `lake.taxi.trips t` to its snapshot wrote `AT (VERSION => n) AS t`, which
  DuckDB rejects as a syntax error; the pin now comes after the alias. Any read
  of an aliased catalog table failed.
- **A SQL cell over a table named only at run time no longer serves a stale
  result, and neither do the cells below it.** Snowflake's `IDENTIFIER($var)`,
  `TABLE($var)` and a bare `$var`, a table function such as DuckDB's
  `read_parquet(...)` or `query_table(...)` or a Postgres set-returning
  function, DuckDB's `FROM 'file.parquet'` (or `"file.parquet"`, or
  `file.parquet` unquoted), and BigQuery's wildcard tables and
  `INFORMATION_SCHEMA` views name their table only when the query runs, so
  the default cache could not see it change and kept returning the first
  result. Such a cell now runs its query every time, its header
  says why, and its result's content is folded into its provenance, so a
  downstream cell re-runs exactly when the rows changed instead of serving a
  result computed from the old ones. `# @cache session` or `ttl` opts back
  into reuse. `IDENTIFIER('db.schema.table')` and `TABLE('t')` with a literal
  are tracked like any table. The diagnostic for SQL that does not parse now
  says the cell will not run until it does, which is what happens.
- **Snowflake freshness probes find unquoted tables.** The freshness, schema
  and retention probes asked for a table's name as typed, and Snowflake stores
  an unquoted `events` as `EVENTS`, so a change to it was never detected.
  Unquoted identifiers are now looked up uppercased; quoted ones as written.
- **Cell code runs only in the notebook's own environment.** `strata run
  --no-sync` and the `cell` commands' `--no-sync` ran cells with whatever
  `python` was on PATH rather than the notebook's `.venv`, and failed outright
  where no bare `python` exists. They now use `.venv/bin/python`, and refuse
  with exit 2 when it is missing or points nowhere. Wherever the environment
  is not ready, cells, cell tests (the WebSocket path too) and the inspect REPL
  refuse and say so instead of running with PATH `python` and storing results
  the notebook's environment never produced, and reopening a notebook whose
  sync failed syncs again rather than making its cells runnable.
- **Postgres cells notice changes to tables named in mixed case without
  quotes.** Postgres stores `FROM Events` as `events`, but the freshness probe
  asked for `"Events"`, found nothing, and served the cached result however
  the table changed.
- **A required column made optional no longer fails a scan.** Files written
  before the change carried the column as not null and files after it as
  nullable, and the scan refused to stream the two as one schema. Every
  column, and every field inside a struct, list or map, now reads at the
  snapshot's nullability.
- **Notebook uv commands act on the notebook's environment.** A server
  started with `UV_PROJECT_ENVIRONMENT` set passed it to every `uv sync`,
  `add`, `lock` and the `uv run` that starts a cell, which then acted on the
  server's environment instead of the notebook's `.venv`; a server started
  under `uv run` passed its `VIRTUAL_ENV`, which put a uv warning in every
  operation log. Both are dropped now.
- **A transform over a table input rebuilds after a schema change.** A rename
  or a dropped column makes no snapshot, and a table input was versioned by
  its snapshot alone, so `duckdb_sql@v1` over a renamed table returned the
  artifact built before the rename and its name reported itself fresh. Table
  inputs are now versioned by snapshot and schema.
- **A GCS mount on its own endpoint no longer stalls for two minutes.** Since
  2026.6, gcsfs asks Google's Storage Control API over gRPC what kind of
  bucket it is, and an endpoint that is not Google's (the fake-gcs-server
  emulator, a GCS-compatible service) cannot answer, so gcsfs retried for
  about two minutes per bucket in every process that opened the mount. Such
  mounts now use gcsfs's standard filesystem; Google's endpoints keep its
  default.
- **A cell's timeout in Run All counts only its own run.** While Strata
  looked up a cell's cache entry the harness waited, and that time counted
  toward the cell's per-cell timeout, so a slow store (or a busy machine) could
  time out a cell whose code had not started. The parent's work is now off the
  cell's clock.
- **A scan no longer returns rows DuckDB deleted.** 0.8.0 refused a
  merge-on-read table only when pyiceberg reported delete files, and
  pyiceberg before 0.12 lost the ones DuckDB writes, so the scan served the
  deleted rows. Nothing 0.8.0 cached for a scan is reused (see Changed), so
  those rows are not served again.
- **A scan no longer returns a dropped column's values under a new column's
  name.** Strata read columns by name, so dropping a column and adding one of
  the same name, or renaming a column and reusing its old name, returned the
  old column's values where Iceberg has nulls. A renamed column came back
  under its old name, and a projection naming the new one failed partway
  through the stream. A schema change makes no snapshot, so the row-group
  cache and a scan's provenance now name the schema as well as the snapshot.
- **Tag lookups on a server pointed at a team store answer from that store.**
  `GET /v1/registry/artifacts` read the local store; every other registry
  route already forwarded.
- **The metadata store closes its SQLite connections.** Reads left them open
  until garbage collection.
- **`/health/ready` no longer reports `stuck_scans`.** Nothing recorded scan
  progress, so the check could never fail readiness.
- **`AsyncStrataClient.materialize` honors `poll_interval`.** It polled a
  build every 0.5 s whatever was passed.
- **A blanked secret no longer hides the server's value from a cell.**
  `notebook.toml` keeps a secret-looking `[env]` name with an empty value, and
  a cell saw that empty string in place of a value of the same name in the
  server's environment until someone filled it in (and a `${VAR}` in a named
  credential resolved to it too). An empty secret-looking value is no longer
  passed on.
- **`# @nocache` applies to SQL and prompt cells.** Only Python and R cells
  honoured it, so a SQL cell with `# @cache forever` kept serving its stored
  result.
- **`@table` no longer warns on the forms it accepts.** The diagnostic asked
  for `<warehouse>#<namespace>.<table>` even for `<catalog>:<namespace>.<table>`
  and `<namespace>.<table>`, which a cell reads fine.
- **`strata run` runs widget cells.** It reported them as skipped with
  "unsupported language".
- **`environment.yaml` import keeps packages whose names start with
  `python`.** `python-dateutil` and the like were dropped as if they were the
  interpreter pin.
- **A tab closed in the last minute no longer cancels a later run.** The
  grace teardown cancelled whatever was running when it expired, including a
  CLI, agent or REST run started after the tab closed.
- **A full disk no longer empties a cell file.** Cell, test, `pyproject.toml`
  and console writes go through a temp file, as `notebook.toml` does.
- **One slow dependency no longer stalls the server.** `uv sync` and the renv
  restore on open, the secret-manager fetch (now capped at 20 s and no longer
  repeated on every structural edit), `POST /v1/artifacts/gc` and building
  `archive.zip` run off the event loop.
- **A crash between storing two outputs of one run no longer mixes runs**: a
  run's outputs become current together.
- **A `mode="stream"` miss nobody fetches is marked failed** instead of
  staying `building`, and abandoned writes (old `building` rows in a notebook
  store, stale blob `.tmp` files) are reclaimed.
- **Postgres stores no longer log a pool warning on every read.**
- **The PyPI page shows its images and links**, `index.html` is served with
  `Cache-Control: no-cache`, every response carries
  `X-Content-Type-Options: nosniff`, and strata-client and strata-pool ship
  their LICENSE.
- Opening a notebook while its imported environment was still building in
  shared mode could hang the whole server; a blocking shared-environment sync
  now refuses to run on the event loop.
- A personal server read a `gs://` or `abfs://` warehouse with no
  catalog `uri` through a SQLite file at a malformed local path and failed
  with a 500; it now uses the `STRATA_METADATA_DB` catalog, as `s3://` does.
- A remote cell's console streamed to nobody: chunks were addressed to the
  notebook id instead of the session. It now shows as it prints.
- A SQL cell binds datetime, date, time, Decimal, UUID and bytes values (and
  numpy scalars) from an upstream Python cell.
- A secret typed this session survives a session reload (changing the timeout,
  workers, mounts, adding or renaming a cell, reopening), and saving the
  Runtime panel's env keeps the cells that read it ready.
- `strata worker add --transport`, MCP `add_worker` and the REST worker PUT
  refuse an unknown transport; the worker editor keeps `manifest`/`build`
  workers signed instead of saving them as `direct`.
- A malformed table URI is a 400 and a table missing from its catalog a 404,
  instead of 500s; cache warm refuses a malformed URI up front.
- A local warehouse directory that does not exist and an unknown snapshot id
  are 404s, and a projected column the table lacks is a 400 naming it, instead
  of 500s.
- Promote, publish and snapshot import rewrite the version on a
  `strata://name/` input when its artifact lands under another id.
- The hardware probe answers on Windows.
- The embed snippet's resize listener accepts messages from the Strata origin
  only, and several snippets on one page each size their own iframe; re-copy a
  snippet pasted before this.
- `POST /v1/notebooks/recents/validate` answers only for paths under the
  caller's notebook root, so it no longer reveals which other directories on
  the server hold a notebook, and one malformed saved path no longer fails the
  whole check.
- Service mode: a worker's live console chunks are accepted with only the
  signed log URL, so the console streams under trusted-proxy and API-key auth
  instead of arriving only when the cell ends.
- A character split across two reads on a remote worker no longer shows as two
  replacement characters in the live console, and the closing console no
  longer starts a character late after a dropped chunk.
- The web UI and the terminal viewer show only the current run's console, in
  the order it arrived, for local and remote cells alike: a failing cell no
  longer keeps its earlier runs' output, and a cache hit that replays no
  console shows the cell's last console live, as after a reload. The terminal
  viewer shows a run's variables as soon as it finishes.
- A transform over a `gs://`, `abfs://`, schemeless `/wh#ns.t`, named-catalog
  or bare table URI, every form `scan@v1` reads, runs instead of answering
  pending and failing in the runner; an input whose plan fails answers the
  planner's 4xx instead of building a snapshot-less result.
- Two in-flight misses for one scan both serve, and the second artifact reads
  `superseded` instead of `failed`; `/v1/artifacts/usage` counts no failure
  for it, and strata-client returns the canonical artifact, so `set_name` on
  it works. A version a duplicate build overtakes drops its own blob as soon
  as it finalizes and serves the canonical artifact's bytes, so the store
  holds them once instead of until the retention sweep. Notebook readers,
  retention, delete and promotion follow it to those bytes (a duplicated
  prompt cell reads its result on every run), and deleting the canonical
  first gives a published or pinned duplicate its own copy.
- A worker whose `uv sync` or `renv::restore` times out, or whose environment
  registry serves a broken archive, reports a `locked environment:` error
  naming the step instead of a generic executor failure.
- `STRATA_NOTEBOOK_PYTHON_VERSIONS` accepts a comma-separated list, as the
  reference documents.
- Importing a Conda `environment.yaml` works on a base install; PyYAML is a
  core dependency.
- `STRATA_LOG_FORMAT=text` renders metrics events as text instead of JSON
  lines.
- Offline CLI commands that write the notebook log each annotation diagnostic
  once instead of twice.
- The prompt-cell "LLM not configured" error names `[env]` in `notebook.toml`
  and the server's `STRATA_AI_API_KEY`, not only the Runtime panel.
- `python -m strata --help` prints `usage: python -m strata`; `strata cell
  --help` lists `output`.
- A failed persist of planning metadata to SQLite is logged at debug instead
  of silently dropped.
- The Azure artifact blob store reads `STRATA_AZURE_ENDPOINT_URL` as the blob
  host with the account as the first path segment, the way the lake path and
  the docs do; the documented Azurite form with an account name and key now
  works for artifacts and presigned URLs. A URL that already ends in the
  account name is used as given, by the blob store and the lake catalog alike.
- A SQL cell's cache key is its own query text, so edits that change the
  result (for example `REAL` to `NUMERIC`) run again; a `# @cache snapshot`
  SQL cell runs its own query; a DuckDB `:name` bind in the select list
  parses.
- A `:name` inside a string whose quote is escaped with a backslash is no
  longer read as a bind: Postgres `E'it\'s :z'`, and ordinary `'it\'s :z'` on
  Snowflake, BigQuery and MySQL.
- A cell reading a name that more than one upstream cell defines gets it from
  the cell the DAG wires, in single runs, Run All, warm workers, loop seeds,
  SQL binds and prompt templates; before, it could silently read the shadowed
  value. Lineage lists only the cell the name was read from.
- A cell reading a loop cell's output runs again when the loop's result
  changes, and a `start_from=<cell>@iter=k` loop depends on the cell it starts
  from, and fails naming it when that cell's latest run stopped before
  iteration k (failing at the first included), instead of seeding from a step
  an older run left behind.
- Loop cells: editing `max_iter`, `carry`, `start_from` or `@loop_until` runs
  the loop again, where it was a cache hit on the old result; a `@loop_until`
  that raises fails the cell; names the predicate reads from upstream are
  inputs; a carry updated in place works; an extra output first read after the
  loop's last run is stored; a body failure with no message names its
  exception.
- Switching a `# @per_variant` cell to another sweep group runs it again,
  where a group whose variants share names with the old one returned the old
  group's results.
- Prompt cells render an upstream datetime, Decimal or numpy scalar as the
  value, and a provider timeout names the error type.
- The dependency graph handles `import os.path`, a name read before the same
  cell assigns it, PEP 695 generics and `type` aliases, and `match` captures;
  on Python 3.14 a cell with a module-level annotated assignment can share its
  functions and classes.
- An R cell that reads `Sys.getenv("KEY")` goes stale when that variable
  changes, and `df$col <- value` links the cell to the cell that made `df`.
- `@fetch` works when the notebook's path has a space or a non-ASCII
  character, and a mistyped `@fetch` URL or a damaged `.strata/fetch/index.json`
  no longer stops the notebook from opening.
- `@dataset` reads the registry's version even when this clone has its own
  output with the same id.
- A NaN or infinite widget value is refused, and a notebook that already saved
  one opens again; a `None` inside a displayed value is no longer exported as
  an empty string.
- Cell tests get the cell's `@fetch` files, `@mount` paths, env, `@dataset`
  values and `@table` names and snapshot ids (one that cannot be resolved is a
  single errored test naming it), show stale when anything the cell reads
  changes, after reopening too, and are deleted with their cell.
- A leaf cell reads stale, not idle, after a cell it reads is edited and re-run
  or a `# @nocache` cell it reads runs again.
- `strata watch` and `strata-notebook-tui` without the `[tui]` extra print one
  line naming the extra instead of a traceback.
- Opening a notebook outside the server no longer runs `uv python list` on
  every config load.
- Importing a requirements.txt or environment.yaml no longer removes
  `pyarrow`, `orjson` and `cloudpickle`.
- Jupyter import writes only installable dependencies, leaves `%` and `!`
  inside strings and brackets alone, keeps indented blocks valid, and maps
  `google.cloud.<x>` imports to `google-cloud-<x>`, or to the package that
  provides one named differently (`google.cloud.sql.connector` to
  `cloud-sql-python-connector`). Only a `;` ending the last statement hides a
  cell's value, as in IPython, not a comment line ending in one, and an
  R-kernel `.ipynb` imports as R cells.
- MCP edits reload the session once.
- The notebook page no longer goes blank when the browser blocks site data,
  an embedded app view included.
- After a dropped connection the notebook keeps retrying until it reconnects,
  and the header shows "Not connected" while it is down instead of "Live".
- Running a cell while another runs no longer leaves it spinning: the cell
  returns to its previous status and the notebook says another cell is
  running.
- Edits are no longer lost when typed while the cell runs, while the
  connection is down, or while an agent adds or removes a cell, and two tabs on
  one notebook see each other's edits instead of silently overwriting them.
- Snapshot round trips carry SQL identity and loop iterations, accept file
  names with spaces or non-ASCII characters, refuse malformed bundles with a
  400, and export artifacts over 2 GiB.
- Downloading a notebook whose name has non-Latin-1 characters no longer fails
  with a 500; the file keeps its name.
- The RO-Crate description has no dangling or duplicate ids, and the
  publication page links an ORCID given as a URL without doubling it.
- `strata artifact publish` and the MCP publish tool publish into the store
  the server actually serves (Postgres metadata, object-store blobs), and
  publish's withdraw hint names the right store.
- `copy_chain` copies every ancestor before its descendants, so a published
  chain no longer shows phantom steps.
- Registry summary and by-tag reads scope tenants correctly: a tenant sees its
  own notebook stamps, and an `admin:*` summary lists every tenant.
- A transform build reads its inputs at the versions admission recorded, even
  after an append or a name move, and a table empty at admission is read
  empty, with the schema it had then; a pull-model manifest does the same for
  a `strata://name/` input.
- A refused, cancelled or failed stream fetch frees its slots and keeps the
  stream expiring, so overload no longer leaks streams or leaves every later
  fetch answering 429. That covers a store that cannot be opened, a build that
  cannot start, and, with no artifact store, a client gone before the first
  chunk.
- A Parquet footer whose statistics cannot be converted is served from memory
  instead of failing the load.
- `name_prefix` and dependents lookups match underscores literally.
- On Postgres: a `GET /v1/events` follower no longer misses an event that
  commits late; deleting an artifact while one of its names is deleted no
  longer deadlocks; and one skipped row no longer rolls back a whole retention
  sweep whose blobs were already deleted.
- Cleaning up failed artifacts no longer fails on a failed build's record.
- An SSH worker starts on a box whose login shell is bash, dash or sh, and
  removing an SSH worker in service mode answers 403 instead of 500.
- Cancelling a remote cell while its worker is fetching inputs or building the
  locked environment stops it before the cell runs; waiting out another cell's
  environment build is a "locked environment" error, not a 500.
- The Docker pool backend no longer leaves a container running when it cannot
  read its port.
- A generic `STRATA_AI_API_KEY` in a notebook's environment overrides the
  server's key, as documented.
- A failed transform build records the executor's `error_message`.
- A table with no snapshots yet reads as zero rows with its schema (scans,
  transform inputs, cache warm, `@table` inputs) instead of a 500, and nothing
  read from it is reused.
- A personal server always offers the built-in `duckdb_sql@v1`: a
  `[tool.strata.transforms]` block without `enabled = true` (one holding only
  `notebook_workers`, say) turned it off, so it answered 400. An enabled block
  adds its entries to it.
- `strata apikey` writes keys to the store the server is configured with
  (`STRATA_ARTIFACT_DIR`, `[tool.strata]`, the metadata DSN) instead of
  `~/.strata/artifacts`, so a key minted for a service-mode SQLite store no
  longer gets a 401.
- `STRATA_TRANSFORMS_ENABLED` accepts any boolean (`1`, `yes`, `false`) like
  every other setting.
- A catalog `uri` written as `postgresql://` (the form the startup message
  suggested) made every scan a 500 because it needs psycopg2; it now uses
  psycopg 3 from the `postgres` extra when psycopg2 is not installed, and the
  docs show `postgresql+psycopg://`.
- `/health/ready` answers 503 when the artifact store's database does not
  answer within 5 seconds.
- `strata_scans_total`, `strata_rows_returned_total`,
  `strata_row_groups_pruned_total`, the `strata_table_*` series,
  `/metrics/tables` and `strata_tenant_scans_total` move again: every
  completed `scan@v1` is counted, cache hits included.
- The documented MCP URL `http://localhost:8765/mcp` works; before, only
  `/mcp/` reached the MCP endpoint.
- Adding a package with a version range, extras or a marker (`pandas>=2.0`,
  `pandas<3`) works from the Environment panel, REST and the WebSocket as it
  does from the CLI.
- `strata artifact verify` no longer reports a notebook's JSON, image or
  pickled outputs, or its DataFrames, as corrupt; Arrow blobs are still parsed
  and row-counted, and every blob is still checked against its digest.
- A server without the `sql` extra answers 400 naming `strata-notebook[sql]`
  when a notebook with a SQL cell is opened, instead of a bare 500, and refuses
  a new SQL cell (REST, `strata cell add`, MCP) or connection before writing
  it, where the written cell made every later open fail.
- The 403 from a personal-only artifact route and the 409 from the admin
  notebook-worker routes in personal mode name the setting that applies.
- A remote cell on a worker that queues its jobs shows its `starting` badge
  while the job is provisioned, and the badge updates no longer clear the
  console it has streamed.
- `strata cell add --run` reports the cell it ran as `ready`, matching
  `strata status`.
- `strata worker add`, MCP `add_worker` and `PUT /v1/notebooks/{id}/workers`
  refuse a worker named `local`: the built-in worker resolves first, so the
  entry never ran and could not be removed.
- `strata agent` writes the server it starts to `.strata/server.log` instead
  of the terminal; with `--no-tui` it prints the session id straight away when
  its output goes to a file or pipe, and `SIGTERM` stops the server it
  started.
- The starter cell of a new notebook gets an 8-character id like every other
  cell.
- A Codespace starts the server again: `.devcontainer/start.sh` was not
  executable. It installs the `sql`, `sql-duckdb` and `sql-sqlite` extras, so
  SQL cells work there.
- The service-mode demo's `gpu-http-signed` worker runs cells: its executor
  now names the `strata` host in `STRATA_WORKER_ALLOWED_HOSTS`.
- The Docker image's and the compose files' healthchecks follow
  `STRATA_PORT`.
- The arXiv example's `df-cluster` worker image builds again, runs as a
  non-root user and refuses to start without `STRATA_WORKER_TOKEN`.
- The SDK example scripts run against the table `examples/setup_demo.py`
  builds, instead of placeholder URIs.
- `strata migrate` copies publications, pins and the notebook worker registry
  to Postgres. Before, every `/p/` link answered 404 after the move, pins were
  lost and the workers registered through the admin routes disappeared.
  Running `strata migrate --allow-nonempty-target` again from the SQLite store,
  if it is still there, copies what an earlier move left behind and skips the
  rows the target already has.
- A result published to a team store records an unknown row count as unknown
  rather than 0, so `strata artifact verify` no longer flags it. A row count
  that is not a non-negative integer is refused with a 400.
- A worker registry that names a worker twice (a 0.8.0 `notebook_workers.json`
  or a configured table) no longer stops the server starting, and the first
  admin change to such a configured table no longer answers 500.
- The admin worker registry refuses a worker named `local`, as the notebook's
  own list does: the built-in worker resolves first, so the entry never ran.
- `strata artifact archive --token` takes the publication's id as well as its
  token, as `unpublish` does.
- Upgrading a store with many publications no longer scans the registry audit
  once per publication.
- The readiness probe's log line names the reason when the artifact store
  check times out.
- `strata apikey` creates a new store owner-only, as the server does.
- `strata env gc` removes a collected environment's lock file.
- A tenant opening a notebook outside its folder is told the notebook must be
  in its own folder, not "inside configured notebook storage".
- After a server restart, open notebook tabs no longer retry forever showing
  "Not connected": the page sees the session is gone, reopens the notebook as
  a new session and sends the typing the old session never received. Closing
  a tab with unsent typing asks first.
- The Registry tab's audit list updates after a put, promote, tag or
  approval, and the Profiling panel after each run.
- The Connections panel offers DuckDB, no longer labels every connection
  "Preserved from notebook.toml: options, credential", and shows no literal
  backticks.
- The browser no longer logs a warning for each `cascade_progress` frame, and
  the lineage modal closes on Escape.
- In service mode the Artifacts page shows the team's stats without an empty
  table under a "disabled" error.
- A cell that has never run no longer offers "Why stale?".
- Adding, removing or importing packages from the Environment panel records
  the environment as installed, as REST, the CLI and MCP do, so team-store
  publishing is no longer skipped until a reopen, and "Last sync" updates.
- In service mode a `# @worker` naming a worker from the server's catalog no
  longer warns that it is not declared and execution will fail; one naming a
  worker the notebook declares, which service mode refuses, is flagged.
- Jupyter import no longer drops code from a `;`-suppressed cell containing
  U+2028, a form feed or a bare carriage return.
- Loading the configuration (importing `strata.server`, CLI commands,
  notebook runs) no longer creates the `artifacts`, `cache` and `notebooks`
  directories under `~/.strata`; the server creates them when it starts.
- Cells that do not use matplotlib no longer import `matplotlib.pyplot`, so
  its font-cache notice no longer shows up as another cell's stderr.
- A snapshot import's `name` names the notebook, not only its directory.
- `strata artifact publish` prints the link with `STRATA_PUBLIC_BASE_URL` and
  `STRATA_PUBLIC_BASE_PATH`.
- The TUI data viewer's key hint,
  `[n]ext [p]rev  [s]ort col  [e]xport csv`, shows its brackets.

## 0.8.0 - 2026-09-27

A notebook stops being one person's machine. This release is about the three
things that were in the way: the work runs somewhere else, it reads the
organization's data, and several people share the server it runs on.

**Work runs somewhere else.** The worker pool that arrived in 0.7.0 stops being
a single process to lose: several pool processes share one fleet through a
store protocol, a Postgres store and per-worker leases. It boots Fly Machines
on the private network alongside the existing Docker and RunPod backends, hands
out GPUs per cell under a concurrency cap, and a cancelled cell now stops the
machine it was running on. And a remote cell runs in *the notebook's* locked
environment rather than whatever the worker image happens to hold, which is
what makes a result computed there the same result.

**Work reads the organization's data.** A catalog gets a name and credentials
are vended rather than copied, on S3, GCS and Azure alike. A DuckDB cell reads
that catalog and the notebook's mounts together, pinned to the snapshot its
provenance names. Snowflake and BigQuery cells can pin a durable snapshot
through time travel. What a cell reads from outside a store is recorded as an
input too: bytes from a URL with `@fetch`, a registry name with `@dataset`.

**Several people share the server.** Cells run as a separate OS user, so a cell
cannot read the server's secrets out of its own parent process. Presence, cell
focus and soft locks make two people in one notebook visible to each other, and
every cell records who wrote it. Notebook scopes are checked on the REST routes
from the same table the WebSocket uses, and an MCP tool call runs as its caller
within those scopes.

Around the edges: a result travels to the team by promotion rather than by
copying a directory, a notebook's whole state exports as one bundle and imports
back, and an artifact store can be swept, pinned, and reported on per tenant.
A publication carries its authors and a DOI, every version carries a content
digest, and a chain can be copied into a central store over HTTP and archived
from it as a zip that is the same bytes on every fetch.

### Added

- **An import can upload its bytes first.** `PUT
  /v1/artifacts/import/blobs/{content_sha256}` streams a version's bytes to the store
  and checks them against the digest, and `POST /v1/artifacts/import` with a
  JSON record imports the version whose `content_sha256` names them, so a large
  artifact is never held in memory. Uploads are per tenant, and one nothing
  imports is dropped a day later. The multipart form the CLI sends still works.
- **An agent can look at the plot it made.** A plotting cell's output used to
  reach an agent as `image/png` with no preview, which says something was drawn
  and nothing about what. `strata cell output <nb> <cell> --out plot.png`
  writes a display output to a file, and the MCP tool `save_cell_output`
  writes it into the notebook's `.strata/outputs/` and returns the path. The
  cell view now also reports each output's size and artifact URI.
- **An agent can drive a variant group and a widget, and read what they hold.**
  The tab strip could switch a variant group and move a slider; an agent
  holding the same session over MCP could do neither, and after running a sweep
  had no way to find out what it had produced. `set_variant` picks a variant or
  sets the group to `switch` / `sweep`, `set_widget_value` sets a control and
  re-materializes the cell, and both refuse a name the notebook does not
  declare rather than reporting success for a change that did not happen.
  `get_variable` names each instance of a swept variable and the spelling
  `lineage` takes for it; `get_cell` reports a widget's controls with their
  defaults and current values; `add_cell` accepts `widget`, which the HTTP
  route already did. Lineage also records the fan-out instances a consumer
  reads: every instance for a collapse consumer, and for a chained
  `# @per_variant` cell the one it zipped to.
- **The server image can use a Postgres artifact store.** Setting
  `STRATA_ARTIFACT_METADATA_DSN` on the published image previously refused to
  start, because the `postgres` extra was not in it and installing one means
  building your own image. Several servers over one artifact store is the
  deployment the image is for.
- **The worker pool runs as more than one process.** A store protocol, a
  Postgres store and per-worker leases let several pool processes share one
  fleet, so the pool is no longer a single point of loss. **Fly Machines** join
  the Docker and RunPod backends that shipped in 0.7.0, booting on the private
  network. Concurrent executions are capped and GPUs handed out per cell; the
  machine-type catalogue can be replaced without a restart; a dead warm machine
  is found before a job is sent to it; a cancelled cell stops the machine it was
  running on instead of leaving it billing; and a personal server offers the
  machine types it manages, with the server-managed registry surviving a
  restart.
- **Remote cells run in the notebook's locked environment.** A worker that
  advertises it installs the notebook's `uv.lock` and runs the cell there, so
  the result matches what the same cell computes locally. R cells run on remote
  workers too, against the worker's `renv` library.
- **A remote cell's console arrives while it runs.** Output is streamed from the
  worker as it is produced rather than at the end, so a long cell is no longer
  silent for its whole life. The worker also streams manifest inputs to disk as
  they download, reports the machine's hardware in `/health` and in each job's
  bundle, names the hosts a manifest may point at, and accepts an asynchronous
  execute with a provisioning deadline kept apart from the cell's own timeout.
- **Named catalogs, vended credentials, and GCS and Azure on the scan path.** A
  catalog is configured once and referred to by name; a query gets credentials
  vended for the table it reads rather than the warehouse holding them.
- **DuckDB cells over the organization's catalog and mounts.** A SQL cell reads
  catalog tables and the notebook's mounts in one query, with catalog tables
  pinned to the snapshot the cell's provenance records.
- **Durable snapshots for Snowflake and BigQuery.** `# @cache snapshot` pins a
  query to a point in time through the warehouse's own time travel, so a cell
  that reruns reads what it read before.
- **Named credentials for mounts and connections.** A credential is named once
  and referred to by name; the name is part of what a cell's provenance folds,
  the value never is, so rotating a secret does not invalidate a cache.
- **`@fetch`: bytes from a URL are a recorded input.** A cell declares a URL, the
  bytes are content-addressed and checked according to its policy, and the
  digest is part of the cell's provenance. Fetched URLs appear in lineage and
  are listed where the result is read; the bytes are delivered to remote workers
  as inputs like any other.
- **`@dataset`: a registry name is a recorded input.** A cell names a dataset in
  the registry and gets the version it resolved to, recorded as an input.
- **Promote a result to the team, with the work behind it.** `strata artifact promote`
  copies an artifact and the chain that produced it into the team's store, from
  the notebook, from the CLI, or from inside a cell. Any cell output can be
  promoted, and a team cache hit says which promotion it came from.
- **A notebook's state exports as one bundle, and imports back.** Cells, config,
  runtime state and the artifacts behind them travel as a single file.
- **Publications record who wrote them and what cites them**, land in the audit
  trail, and are served as an events feed. An archive bundle is served over
  HTTP, and a tabular bundle carries Parquet beside the archived bytes.
- **Tabular artifacts can be written into Iceberg tables**, with aliases kept as
  tags on the snapshot that version wrote.
- **Cells run as a separate OS user.** The harness runs as its own user and the
  run directory is handed to it, so a cell cannot read the server's environment
  through its parent process. A service host without such a user refuses to run
  cells rather than running them as the server.
- **Presence, cell focus and soft locks.** Two people in one notebook can see
  where each other is working, and every cell records who wrote it, in the
  notebook and on every surface that writes one.
- **Notebook scopes on the REST routes**, read from the same table the WebSocket
  uses, and MCP tool calls that run as their caller within those scopes. An
  agent can read lineage, promote and publish through MCP.
- **Artifact pins, service-mode GC for admins, and a scheduled sweep**, plus a
  tenant's usage reported in service mode and model tokens counted by tenant,
  principal and model.
- **Quiesce a notebook or project** so it can be copied consistently while the
  server is running.
- **A shared environment backend, one environment per lockfile** (and one
  `renv` library per `renv.lock`), so notebooks that declare the same
  dependencies stop each building their own.
- **Trace context is carried** from the server through the pool to the worker,
  and a signed build manifest says who and what it is for. Build manifests can
  carry presigned object-store URLs.
- **A new notebook directory is ready for git**, and a store's schema can be
  evolved after it already holds data.

### Changed

Upgrading changes some behaviour that was previously silent. Each of these was
a case of the server reporting more confidence than it had:

- **Service mode refuses an artifact store without `STRATA_ARTIFACT_DIR`.** The
  store is created only when that directory is set, even when
  `STRATA_ARTIFACT_METADATA_DSN` and an object-store blob backend hold
  everything. A deployment with a DSN, a non-local blob backend or service
  writes and no directory used to boot and then fail every artifact route with
  a 404 or a 500; it now stops at startup and says so.
- **A read SQL cell may only read.** `SET`, `PRAGMA`, `ATTACH`, `CALL`,
  `COPY … TO` and `EXPLAIN ANALYZE` are refused, naming the statement, because
  a read cell's connection is a transaction its body could end. Use
  `# @sql connection=<name> write=true` for a cell that changes a database.
- **A SQL cell on the default `fingerprint` policy opens idle**, not ready. That
  policy is a promise to ask the source before trusting the cache, and opening a
  notebook does not ask. `# @cache forever`, `session` and `ttl` say what they
  depend on and are restored when it still holds.
- **A cell no longer receives the team store's credentials.** Its ambient client
  points at its own server, and so does the same cell inside Run All, which
  used to reach the team store instead with no credential for it.
  `strata.put(name=...)` inside a cell lands in the notebook's own store and
  reaches the team through promotion, which is the path that can copy a chain.
- **`strata artifact export --table` refuses a table Strata did not write**,
  rather than replacing its contents. Export to a table of its own, or append
  outside Strata.
- **Importing a different computation under an id another one holds is
  refused** with a 409 instead of silently keeping the row already there. Retry
  with `remap=true` to land it under a fresh id.
- **A worker that cannot be asked whether it runs locked environments is
  refused** for a notebook that has a lock, instead of running the cell in the
  worker's own environment under provenance that claims the lock. A worker that
  answers and does not have the feature is unaffected.
- **Deny rules match named catalogs and GCS and Azure warehouses** now that a
  table is authorized the same way wherever it lives. Check any deny rules you
  wrote against `file:` URIs.
- **A service host runs no cells of its own until you name a user for them.**
  Set `STRATA_NOTEBOOK_HARNESS_USER` to a second OS account (the server must be
  able to become it) or send the work to remote workers. A service deployment
  upgrading from 0.7.0 that ran cells on the server host runs none until one of
  those is true. The alternative was continuing to run notebook code as the
  server user, which is what the rest of this release is about not doing.
- **Every notebook REST route is scope gated under principal auth.** A
  principal that holds only `notebook:read` can no longer reach the routes that
  write or execute, the same way it already could not over the WebSocket. Issue
  `notebook:write` and `notebook:execute` where a client needs them; a route
  nobody has classified requires `notebook:execute`.
- **An ACL rule refuses a key it does not recognise.** A rule dropped anything
  misspelled, so `tenants = "acme"` (the plural) left `tenant` unset and the
  rule applied to every tenant while still reading correctly in the file. A
  deployment whose ACL carries a key Strata never understood will now fail to
  start, naming it, rather than enforcing something narrower than it looks.
- **A mount's fingerprint covers its uri**, so every `@mount` cell is stale once
  after upgrade and re-runs. Nothing cached is wrong: the key changed, not the
  data. One consequence to know: a mounted cell's provenance now carries an
  absolute path, so the same notebook on two machines no longer shares those
  cache entries.

Dependencies now require higher minimum versions: `websockets>=17.1` and
`pydantic-settings>=2.15.0` for every install, and `azure-identity>=1.25.3` for
the `[azure]` extra. These match the versions the test suite runs against; an
environment pinned below them has to move before it can install 0.8.0.

### Removed

- **The built-in AI assistant.** The notebook's chat and agent panel, the
  `/v1/notebooks/{id}/ai/*` routes, the assistant's WebSocket frames
  (`agent_progress`, `agent_text_delta`, `agent_confirm_request`, `agent_done`,
  `agent_cancel` and `agent_confirm_response`) and `[ai] approval_tools` are
  gone, along with the settings only the assistant read:
  `STRATA_AI_APPROVAL_TOOLS`, `STRATA_AI_GATES_LOCKED`,
  `STRATA_AI_APPROVAL_TIMEOUT_SECONDS`, `STRATA_AI_MAX_CONTEXT_TOKENS`,
  `[ai] approval_timeout_seconds` and `[ai] max_context_tokens`. Prompt cells
  run as before, but the panel was also the only UI for their default model:
  set it with `[ai] model` in `notebook.toml`, or per cell with `# @model`. The
  panel's conversation history, `.strata/agent_history.json`, is no longer
  read; delete it, since it holds whatever was typed into the chat. Drive a
  notebook with an external agent through MCP or the CLI instead.

### Security

- **A cell cannot read the server's secrets.** The worker takes its token and
  credential map out of the process environment at startup and keeps them in
  memory, so a cell cannot recover them from `/proc/<ppid>/environ`; the
  harness runs as its own OS user; and the cell's manifest no longer carries the
  team store's proxy token, which would have let a cell assert any principal.
- **A read SQL cell cannot write files.** `COPY … TO` inside a read cell is
  refused before anything reaches the driver, and so are the `EXPLAIN ANALYZE`
  and `EXPLAIN /*comment*/ ANALYZE` forms that run the statement they describe.
- **A bundle writes only inside the notebook it imports.** Member names, cell
  ids and artifact ids from an uploaded snapshot are all checked before
  anything is written; an artifact id becomes a blob key, so one naming a path
  wrote outside the notebook as the server's user.
- **A citation is linked only if it is a link.** An identifier recorded as a
  `url` is rendered as text unless it is really `http(s)`, so `javascript:`
  cannot become a clickable link on a publication page served to anyone holding
  the token.
- **A table export is authorized and a publication is tenant-scoped.** The
  export route gates on the table ACL wherever the table lives, a published
  artifact cannot be deleted out from under its page, and the chain behind a
  publication is kept out of the garbage collector's sweep.
- **A manifest may only point at named hosts**, and a worker's job URL is
  checked against the manifest's own origin.
- **A deny rule covers every address of a table.** A table pattern names the
  address a table was requested under. With a SQL catalog configured, one S3
  table is `s3:` under its S3 URI and `file:` as a bare name or behind any other
  path, so a deny on `s3:finance.*` left the other two readable under
  `default = "allow"`. With a SQL catalog, a deny is now checked against every
  name the table answers to. Allow rules still match only the name requested.
  The configuration reference says what each prefix names and still recommends
  `*:finance.*` deny patterns, which also cover a named catalog holding the
  same data.

### Fixed

- **The service-mode demo stack starts again.** `docker-compose.service.yml`
  exited at boot: the image defaults `STRATA_DEPLOYMENT_MODE` to personal, and
  the environment beat the mounted `[tool.strata]`, so personal mode refused
  its trusted-proxy settings. Its smoke script also hung on a new notebook's
  environment sync. Both are fixed and the smoke passes end to end.
- **Concurrent scans read each row group from storage once.** Scans that
  missed the cache on the same row group at the same time each read it from
  storage; 16 cold scans of a 37-row-group table read 127 row groups. Misses
  on one row group now share a single read, and the rest are served from it.
- **Parallel reads of one Parquet file no longer share a file handle.** The
  fetch pool read row groups of one file from a single cached `ParquetFile` in
  several threads at once, which pyarrow does not support; pyarrow 25
  segfaults the server on it. The fetcher now caches each file's parsed footer
  instead, and every read opens its own handle with it and closes it after.
- **`strata artifact` opens the store the server serves.** Every artifact
  command opened a SQLite file in the artifact directory and ignored the
  server's settings, so against a service store on Postgres and S3 it saw an
  empty store: `strata artifact archive --token` answered "No such
  publication". Without `--artifact-dir` it now opens the configured store,
  from `[tool.strata]` and `STRATA_*` like the server, metadata DSN and blob
  backend included; with it, exactly that local store and nothing else. A
  store that does not exist is reported, not created.
- **An import without `created_at` is a 400.** It reached the database's NOT
  NULL constraint and came back as a 500.
- **`strata new` on an existing notebook leaves it as it is.** It kept the
  notebook's id and cells but rewrote `notebook.toml` without its env,
  workers, mounts, connections, AI settings or variant groups, and
  `pyproject.toml` without its dependencies. A `notebook.toml` it could not
  parse was replaced outright, under a new id. It now adds only missing
  scaffolding.
- **An agent's edit honours the soft lock.** Edits through MCP skipped the
  check REST and the WebSocket make, so an agent could overwrite a cell someone
  changed moments ago, and its own change held nothing against them. It now
  waits out someone else's recent change and holds the cell in turn.
- **A cell on a remote worker shows every display it made.** Only the last
  one travelled back, because it is also the variable `_`, so a remote cell
  that drew three figures showed one.
- **Shift+Enter runs the cell.** In the cell editor it inserted a newline:
  CodeMirror's default keymap binds Enter with a Shift variant, and it was
  listed ahead of the run binding at the same precedence, so it always won.
  Cmd/Ctrl+Shift+Enter (rerun) was unaffected. The button's tooltip and the
  docs said Shift+Enter all along.
- **A refreshed secret replaces the one it rotated.** The first fetch from a
  secret manager left each value in the notebook's environment, and a refresh
  treated any value already there as one set by hand, so a rotated secret kept
  its old value until the notebook was reopened. A value you set yourself in
  the Runtime panel still wins over the provider.
- **Traces and the OpenAPI document report the installed version.** Both still
  said `0.2.0`, as `/health` did until it was fixed.
- **A chain is walked past a step that was rerun.** Rerunning a cell
  supersedes its earlier version, which a result computed from it still names
  and still reads. The lineage walk treated a superseded step as unknown and
  stopped there, so a publication's page showed the chain ending at it, and
  promoting or publishing to another store left everything upstream of it
  behind.
- **A publication's archive is the same zip every time.** Each member of
  `/p/{token}/archive.zip` carried the modification time of a file written
  moments before, so two fetches of one publication differed in bytes and in
  `Content-Digest` though no file inside did. `strata artifact archive --token`
  builds that zip from the store, with the publication's authors and
  identifiers, and a `--to` ending in `.zip` writes it byte for byte.
- **A displayed value is a cached result like any other.** A leaf cell's
  display output was resolved before the cache decision and returned
  regardless of it, so every way of asking for a fresh run came back with the
  first run's value: `# @nocache`, a read-write mount, "run this only", and
  rerun all. For a cell whose point is what it displays, a clock read, a
  counter, a file it just wrote, the effect those callers exist to re-trigger
  never happened.
- **A cache hit hands back the value its key identifies.** A consumer of a
  `# @per_variant` fan-out had nothing from the fan-out in its cache key, so a
  change to any variant came back as the consumer's old dict. Reverting a cell
  to an earlier value served that value's bytes under the later value's
  preview, and recovering from a failure through a cache hit lost the cell's
  display. Each stored display now records its own description, and a
  fan-out consumer is keyed on every variant it reads.
- **A fresh value reaches the cells that read it.** A cell reading a
  `# @nocache` cell's value kept serving what it had computed from an earlier
  one: its cache key followed the producer's provenance, which is the same on
  every run while the value is not. The key now follows the stored bytes for
  producers like that, narrowed to the variables the consumer actually reads,
  so a steady value beside a changing one still hits. And one run executes
  each cell once, whether it is a whole notebook (headless `strata run`, a
  cascade, Run All) or a single requested cell: a `@nocache` producer read
  through two branches used to execute once per branch and hand them
  different values. Cells whose upstream moved read `stale · upstream
  changed` rather than `idle`, including after a run that failed.
- **A failed cell keeps what it failed with.** The traceback and the prints
  that preceded it went only to whoever started the run. Asking about the cell
  afterwards returned an empty console, no error, and a status of `idle` that
  reads as "never run", so the only way to see what happened was to run the
  failure again. A failure is now recorded against the source that produced it,
  survives a reopen and a snapshot round trip, appears in Markdown and HTML
  exports, and stops being erased when an unrelated edit elsewhere recomputes
  staleness. The curated cell view also carries the `defines` and
  `references` the MCP tool description has always promised.
- **An agent moving a slider gets what a person gets.** `set_widget_value` ran
  the widget and stopped, so a `# @live` notebook that auto-computes for a
  person left an agent looking at stale downstream cells and the previous
  answer. Both callers now run one path. A control nobody has moved also
  reports the declared default as its value rather than `null`: that default is
  what the cell runs at, so reporting nothing described the storage instead of
  the notebook.
- **A widget's selection is state the notebook keeps.** A `widget_update`
  refused because the notebook was busy had already written the new values to
  disk: the reply named the run that owned the notebook, nothing
  re-materialized, and the next materialization quietly computed at the value
  the server had refused. The write now happens under the execution
  reservation. The values also never reached the live session, so every payload
  reported an empty control map and a reconnecting client could not tell a
  selected 0.7 from a declared default of 0.5. And a snapshot carried every
  cell's provenance and outputs but not the selection behind them, so an
  imported copy fell back to each control's default and recomputed a different
  scenario than the bundle was taken from.
- **A failed Run All publishes nothing built on the failure.** Continuing past a
  failed cell ran every cell after it without refreshing what it read, so a
  cell downstream of the failure used the results from before it and reported
  a fresh success; a cell with side effects would have run them. Cells the
  failure reached are now skipped and say they did not run because something
  they read from failed, while cells it did not reach run as normal. A cell
  that reads two broken cells now reports both in one run, rather than naming
  one and leaving the other for the next attempt to find.
- **A cell that recovers stops showing its old error.** Fixing a broken cell and
  running something downstream of it told a client only that the cell was
  ready, and a client kept showing the error it had been sent over a result
  that was no longer wrong. The cell now sends the result that replaces it.
- **Every cell a broken chain passed through says what happened.** A chain
  fails more than once: the cell that breaks, and each consumer that could not
  run without it. Only the last one seen was reported, so a client running the
  end of a chain heard about its middle and never about its start, and the cell
  at fault went on showing the result it produced before the break. The kind of
  cell no longer decides this either: SQL, prompt and loop cells used to let the
  failure escape by a route that reported nothing, so one of them in a chain was
  passed over and one at the end took the whole run with it.
- **Every message the server sends carries its own number.** The protocol
  reference asks clients to deduplicate on it, and several batches shared one:
  an execution's console and its result, every cell a Run All started, every
  cell a failure made stale. A client following that advice dropped the rest of
  each batch, including the message saying a cell had finished.
- **A write cell ending in a comment runs.** Splitting a body into statements
  kept the text after the last semicolon whatever it held, so a script closing
  with `-- done` handed the database a bare comment and was told it had failed,
  after doing its work. A comment is not a statement now, wherever it sits, and
  a statement after one keeps the row count it reported.
- **A failed dependency says what went wrong, not only that something did.** A
  cell that failed while being materialized for another one turned its error
  colour on over the result it produced before the failure, with nothing to
  read. It now sends what that run returned, which is also what carries the
  offer to install a missing package. Reconnecting to a session that is still
  open no longer restarts the message numbering either, which a client
  following the protocol reference reads as messages it has already seen.
- **A watching client is told what every other reader is told.** A SQL cell
  that failed while being materialized for a consumer recorded its error, and
  the MCP view, a sync and an export all reported it; only the live stream said
  `idle`, because the override that makes a standing failure win was applied to
  the cell and not to the state the WebSocket broadcasts from. A viewer
  applying updates kept the table from before the failure until it resynced.
  Presence frames also reused the sequence of whatever was sent before them,
  which a client deduplicating on that number, as the reference tells it to,
  reads as nothing having happened.
- **A write cell runs the statement it declares.** Each statement was
  regenerated from its parse tree before being executed, and that is not always
  the statement the cell contains: a named recursive CTE lost its column list,
  so `counter(n)` reached the database as `counter` and was refused. Statements
  are now taken from the cell's own text.
- **A query holds the database, not the server.** A SQL cell ran its driver
  work on the event loop, so for as long as a query lasted nothing else on the
  server was served and a cancel could not be delivered until the query it
  meant to stop had finished on its own, at which point the run published its
  result anyway. The query, the freshness probes and the write path now run off
  the loop: a cancel lands at once, the run is abandoned without publishing,
  and the next cell can start. The query itself keeps running in the database,
  because ADBC exposes cancellation per driver and several answer
  `NOT_IMPLEMENTED`; the protocol reference now says what a cancel does and
  does not stop. A SQL cell that failed while being materialized for a
  consumer also says so now, rather than staying `idle` with its last
  successful table showing, and a repaired query no longer comes back green
  still carrying the error before it.
- **Every frame the server sends carries its own sequence number.** The
  protocol reference promises one counter that increments on every outbound
  message and tells clients to deduplicate on it, but a batch of staleness
  frames shared one number and both a sync reply and an agent note were fixed
  at 0. A client following that advice dropped legitimate frames, including the
  status saying a cell had finished.
- **A SQL cell's result is a display like any other.** The table was the one
  display in the notebook backed by no artifact, and everything built on that
  record went wrong with it: a SQL cell reached as an upstream sat at `idle`
  showing nothing while its value was current and in use downstream, one whose
  consumer had recomputed at a new parameter went on showing the table from
  before the change, `save_cell_output` refused it, and an export rendered the
  query and dropped its result. The table is now stored and recorded like any
  other display, without loosening the check that keeps a reopened SQL cell
  honest about the connection it read. A query also records the notebook
  variables it bound, so the chain behind a result names the value it was run
  at rather than stopping at the query.
- **A worker that answers has answered.** A worker predating the health
  document replies 404, which says it is older than every feature it would
  list, so the cell runs in the worker's own environment, as documented,
  instead of being refused. Only a transport failure or a 5xx leaves the
  question open. The probe also waits longer than the `/health` it asks:
  reporting a machine's hardware shells out to `nvidia-smi`, so the first cell
  on a freshly started GPU worker used to time out and be refused.
- **Run All takes part in the team cache.** It neither offered what it computed
  nor looked before computing, so a team running notebooks the ordinary way,
  top to bottom, shared nothing and reused nothing, while the same notebook
  run cell by cell did both.
- **`strata status`, `strata cell ls` and `strata cell show` report what they
  found.** Offline they answered `idle`, with no staleness reasons and no
  outputs, for every cell of every notebook: the state a session starts in,
  not one about the notebook. This is the surface agents read.
- **`@fetch` may reach your own machine.** `http://localhost:8000/data.csv` was
  refused in personal mode by a guard meant for a shared server. Service mode
  is unchanged.
- **A `@fetch` or `@dataset` that cannot be read says so.** Both were dropped
  silently when malformed, so a typo became a `NameError` about a variable
  nothing explained the absence of.
- **A cell's console is copied for a reader, or not at all.** Every locally run
  cell's output was also accumulating in the server process for the length of
  the run, for a reader that discards it.
- **Reconstructing a 64-bit jax array says that it changed the process.**
  Enabling `jax_enable_x64` is process-wide and jax has no per-array form, so
  later cells in a reused worker get 64-bit defaults with nothing in their
  provenance recording it. Set `JAX_ENABLE_X64` in the notebook's env to make
  the choice explicit and hashed.
- **Run All sends a cell to the same place a single run does**, and gives it
  somewhere to promote to and the inputs to name. With a team store configured,
  identical cell source used to reach a different store depending on how it was
  run, with no credential for the place it was sent; `strata.promote(...)` in a
  batch reported there was no team store; `# @nocache` was ignored, so a cell
  marked as having an effect the artifact does not capture was served from
  cache; and a mount naming a credential failed to resolve.
- **Deciding whether a cell is stale cannot stall the server.** The check reads
  an `@fetch` URL, an `@table` catalog and a `@dataset` registry, and it now
  does that before taking the lock that serializes it. Held across those, one
  slow host blocked every socket in the process.
- **A cell's in-place mutations and its `@table` inputs reach a worker.** Both
  were dropped on the way to an HTTP worker while the provenance hash claimed
  otherwise, so a cell that changed a value without rebinding it stored nothing
  and downstream cells read the value from before, from cache, indefinitely.
- **The reference worker image can do what it says.** `/health` answered that
  it builds locked environments whether or not `uv` was installed, and the
  image shipped without it, so every Python cell failed. It probes now, and the
  image ships `uv`.
- **An edit made while Run All is working is not mistaken for what ran.** The
  batch executes the source it was given; persisting it read whatever the cell
  held by then, so editing a cell whose turn had not come filed its output
  under a hash of source that never ran.
- **A loop cell checks the cache.** Every other cell kind checked it before
  running; the loop dispatch happened before that check, so running any cell
  downstream of a loop re-ran the whole loop.
- **A reopened cell says ready only about what it checked.** A SQL, prompt or
  widget cell was restored on a hash that never covered its connection, its
  cache policy or its model, so a notebook repointed at another database
  reopened green, showing the first database's rows.
- **A cell's console leaves the process while the cell runs.** The harness
  captured the cell's output for the result manifest and nothing wrote it
  through, so the pipe a worker streams from stayed empty for the cell's whole
  life.
- **A mount's fingerprint covers where it points**, not only what is in it: two
  empty directories, or two paths that do not exist yet, hashed alike.
- **A SQLite cell sees writes** made outside it, through the file's size, mtime,
  header change counter and `-wal` sidecar.
- **A catalog table is pinned however it is written**: qualified, unqualified,
  quoted or in a different case.
- **Two pool processes over one store are two processes**, each with its own
  instance id, so a restart waits out the old leases rather than adopting them.
  A failed stop keeps the row, and a machine is not reaped while it is running a
  cell.
- **Shared environments are not changed, or swept, under a running notebook**,
  and a failed `renv::restore()` no longer destroys the library it was
  replacing.
- **A cell's dtype survives the cell boundary**, and a fetch annotation is
  honoured on R cells and refused on loop cells rather than ignored.
- **Only the runner that holds a build can fail it.** A runner whose lease had
  moved on to another could, when its own attempt then errored, fail the build
  the other runner was about to finish, so a build that would have succeeded
  was reported failed with the stale attempt's error. Shutdown did the same to
  builds it no longer held.
- **A request that gives up its turn in the queue passes it on.** On Python
  3.12, a queued scan cancelled just as a slot was handed to it left that slot
  idle, and the next request in line waited out its whole queue deadline, and
  could then be refused with a 429. Python 3.13 and later were not affected.
- **`!=` keeps rows whose value is NaN.** Parquet leaves NaN out of a float
  column's minimum and maximum, so a row group holding only `5.0` and `NaN` was
  pruned for `value != 5.0` and its NaN rows were missing from the result.
- **Garbage collection keeps a value while it is being rebuilt.** Rerunning a
  cell whose last result was older than the collection cutoff let a sweep
  during the run delete that result, and if the run then failed, the cells
  reading it had nothing to read.
- **Two notebooks with identical cells each keep their own values.** A
  duplicated notebook's cells produce the same provenance under different ids,
  and running one took the other's current value away from the cells reading
  it; running the other took it back.
- **A busy tenant keeps its limiter.** With more than 1,000 tenants active, the
  registry could evict one whose scans were still running. Its next request
  got fresh slots, so it could run over its quota, and graceful shutdown no
  longer counted the scans still streaming.
- **A cell that is running says so when its upstream is edited.** Editing a
  cell's upstream while it ran reported it as stopped, and it then finished as
  ready although it had read the old value, so running a cell downstream
  offered no cascade. It now stays running and finishes stale.
- **A column named `a,b` has its own cache entries.** The projection fingerprint
  joined column names with commas, so projecting that one column and
  projecting `a` and `b` shared cached row groups.
- **A build's output is published once, by the attempt that holds it.** A
  runner whose lease had been taken over still wrote its result over the
  version's bytes and marked it ready, and the runner that took over then
  replaced those bytes under readers, so a ready artifact's content changed and
  no longer matched its digest. Likewise, a pull executor still holding an
  earlier manifest could upload into the slot the current holder then
  finalized. Each attempt now writes under its own key, and publishing the
  artifact and completing the build commit together or not at all. The build
  runner removes what an attempt wrote once its build is over and nothing can
  still write to it, unless that attempt was the one published.

## 0.7.0 - 2026-09-06

A result can now leave the notebook without leaving its history behind. **A
figure gets a URL**: open it and you see the plot, the code that produced it,
and the code and environment of every step behind it, with no account and no install.
Or **a self-contained bundle** to deposit with Zenodo or OSF, because a link
printed in a paper outlives most servers.

What that page claims is deliberately narrow, and it says so in words. It shows
what was recorded when the bytes were produced, and that they have not changed
since. It does not claim the result was reproduced. That needs a re-run, and
random seeds, thread counts, floating-point order and unavailable input data
each break it. A green check
would be read as "someone reproduced this", and a badge that can be wrong is
worse than no badge. There *is* a badge for a README, and it reports the size
of the recorded chain rather than a verdict, and is deliberately not green,
because green is the badge convention for "passing" and a record is not a pass.

The result travels, too: paste the link somewhere that speaks oEmbed and it
unfurls into a card, or let a repository read the chain as RO-Crate JSON-LD
instead of only displaying it.

Three more things arrived alongside it, each about work you no longer have to
do twice. **Service mode runs on Postgres**, so the artifact store is no longer
one node's SQLite file. **A worker pool** starts machines on demand, holds them
for a tenant, and stops paying when the work finishes. And the **team cache**
lets a cell be served by a colleague's earlier run. Not a named artifact
somebody chose to publish, but the expensive middle of a pipeline that nobody
names.

### Added

- **Publishing names where it writes.** `--artifact-dir` says where to read
  from, as in every other subcommand; `--into` says where to publish, and
  defaults to the store your server serves. The destination is printed on every
  publish rather than only when something is copied. Previously it was
  resolved from configuration and never mentioned, so `publish --artifact-dir X`
  wrote somewhere the command line did not name.
- **A provenance badge for a README.** `/p/{token}/badge.svg` reports the size
  of the recorded chain and links to the page. It claims nothing about the
  result and is deliberately not green, since green is the badge convention for
  "passing". A withdrawn publication still renders, reading `withdrawn`, rather
  than leaving a broken image. The page hands over ready-made snippets for the
  badge, the iframe and the RO-Crate URL.
- **The chain is published as RO-Crate JSON-LD.** Inline on the page, at
  `/p/{token}/ro-crate`, and as `ro-crate-metadata.json` in an archived
  bundle, so a repository can index the provenance instead of only displaying
  it. Each step is a `CreateAction` whose instrument is the cell source;
  upstream steps are described but never declared as files the crate does not
  contain.
- **A published artifact embeds elsewhere.** Paste its link into a wiki or CMS
  that speaks oEmbed and it unfurls into a card (the figure, a one-line
  summary of the chain, and a link through to the full provenance), or take the
  `/p/{token}/embed` iframe directly. The card is framable from any origin
  because that is the point of it; the full page keeps its restrictive default.
- **Publish an artifact so anyone with the link can check it.** `strata artifact
  publish` mints a URL that resolves to a page showing the result, the code that
  produced it, and the code and environment of every step behind it. That is what
  a figure in a paper needs to be checkable by a reader with no account and no
  install. The page states what it checked in words rather than showing a badge:
  it can prove the bytes have not changed since publication (a digest is
  recorded then), and it says plainly that it does not claim the result was
  reproduced. Publishing is explicit, per artifact version, and lists the whole
  chain it will expose before you send the link; `strata artifact unpublish`
  withdraws it, and the token is never reissued for other content. See
  [Publishing an artifact](https://bearingresearch.com/strata/dev/notebook/publishing/).
- **Publishing copies the artifact into the store that serves it.** A notebook
  writes to its own `.strata/artifacts` while the server serves
  `~/.strata/artifacts`, so a published link could 404 unless the two happened
  to be the same directory. Publishing now moves the artifact and its whole
  chain across, keeping their ids, versions, authors and timestamps, and says
  how many it copied.
- **Archive an artifact to a bundle that needs no server.** `strata artifact
  archive` writes a directory (the page, the bytes, a machine-readable
  manifest, and a README) that opens in a browser with no server and no
  external requests, for depositing with Zenodo or OSF. A hosted link resolves
  for as long as your server does; a URL printed in a paper outlives most
  servers. The bundle records the digest a reader gets from `sha256sum`, so the
  one check it offers is one they can actually run. Archiving grants nobody
  access to a running server and mints no link.
- **The artifact store runs on Postgres.** `STRATA_ARTIFACT_METADATA_DSN` points
  the store at a real database instead of a node-local SQLite file, which is what
  lets more than one server share it (needs the `postgres` extra). Connections are pooled
  re-entrantly, the build store sits on the same dialect seam, and API keys
  authenticate callers that do not arrive through a trusted proxy. A stream
  request that lands on the wrong node is redirected to the one holding it. See
  [Service mode](https://bearingresearch.com/strata/dev/deployment/service-mode/).
- **Migrate an existing store onto Postgres.** `strata migrate` copies an
  established SQLite store across, per-row and idempotently, so an interrupted
  run can simply be run again. It reports the rows Postgres refuses (a store
  that has been collecting artifacts for months has dangling references SQLite
  never enforced) rather than failing the whole move. Metadata only: blobs are
  configured separately and are not copied.
- **A worker pool, as its own package.** `pip install strata-pool` manages
  machines you own: it starts one when no warm worker of that type is free,
  forwards the job, meters the execution, and stops paying for machines that
  finished. A machine belongs to one tenant for its life and is destroyed rather
  than handed on. Docker and RunPod backends ship; the fleet has a global cap,
  not just a per-tenant one. Optional HTTP service via
  `pip install "strata-pool[server]"`. See
  [Distributed workers](https://bearingresearch.com/strata/dev/notebook/workers/).
- **`strata-worker` is now a worker-pool worker.** The pool dispatches to
  `POST /execute`, which the worker did not serve, so a pool had no image to
  drive, and the one the docs named did not exist. The worker now answers that
  path (delegating to the same handler as `/v1/execute-manifest`, so the two
  cannot validate differently), and `worker.Dockerfile` builds the image
  the pool's examples reference. The payload is a build manifest: the worker
  fetches its own inputs and uploads its own result, so job bytes never flow
  through the pool. See [Worker pool](https://bearingresearch.com/strata/dev/notebook/worker-pool/).
- **The team cache: a cell served by a colleague's run.** With
  `STRATA_NOTEBOOK_TEAM_CACHE_ENABLED=true`, a local cache miss asks the shared
  store whether anyone has already run this exact computation, and a cell that
  does run offers its outputs back. It works because a cell's provenance key
  carries no notebook id and no cell id. The notebook shows what the cache
  actually saved, and lineage now says who computed each step, on which machine,
  and in which environment: the questions you ask first when a result came from
  somewhere else. See
  [Service mode → the team cache](https://bearingresearch.com/strata/dev/guides/share/team-store/#the-team-cache-sharing-results-nobody-named).
- **Artifacts are addressable by provenance hash**, which is what makes the
  lookup above a single request rather than a scan.
- **Unknown libraries are stored as Arrow, not pickle.** A value from a library
  Strata has never heard of (a DuckDB relation, a cuDF frame) is stored as
  Arrow if it exports `__arrow_c_stream__` or `__dlpack__`, so the artifact stays
  readable by other tools and the notebook can show its schema and row count. A
  DuckDB relation could not be stored at all before: it is not picklable.
- **Typed WebSocket payloads, with TypeScript generated from them.** Fifteen
  frames now have a payload model, and `frontend/src/types/ws-payloads.generated.ts`
  is generated from those models, so a second client narrows `payload` instead of
  casting. See [Notebook protocol](https://bearingresearch.com/strata/dev/reference/notebook-protocol/).
- **An empty notebook says what to do next** instead of presenting a blank cell.

### Security

- **The notebook WebSocket is authenticated** and enforces notebook scopes; a
  connection could previously drive a notebook without one.
- **A web page can no longer drive the loopback notebook API.** Any origin could
  reach a personal-mode server on localhost.
- **Build manifests require trusted-proxy auth in service mode**, and a build is
  claimed when its manifest is issued; two executors could otherwise be handed
  capabilities for the same build.
- **Only the lease holder publishes a build's result**, and ownership is checked
  *before* the artifact is committed rather than after. A fence that runs after
  publication keeps the build row consistent; it cannot un-publish bytes.
- **ACL rules that can never match now fail closed**, and `STRATA_ACL_CONFIG` no
  longer silently discards every rule it was given. An API-key caller is
  authorized, not merely authenticated.
- **Transform inputs are tenant-gated**, the table ACL applies to the cache-warm
  endpoints, and lineage reads are gated. Three cache-plane information leaks are
  closed.
- **The environment attestation was forgeable and could be revoked**; a notebook
  no longer publishes from an environment that is not its lockfile.
- **The SSH worker token stays out of `argv` and error messages.**

### Fixed

- **A notebook artifact's lineage now walks past its first hop.** Cell outputs
  recorded their inputs as bare provenance digests, which neither the lineage
  API nor `strata artifact lineage` can resolve, so every upstream showed up
  as an unidentifiable leaf and the walk stopped there. A chain three cells
  deep reported one node. Loop cells were worse: they recorded no inputs at
  all, leaving an empty graph for exactly the artifact a training run produces.
  Cached results are unaffected: what is *hashed* did not change, only what is
  recorded.
- **Cell outputs carry the source that produced them.** An artifact recorded
  only `source_hash`, which explains nothing to a reader who does not already
  have the notebook. The source is now stored with the artifact, captured at
  execution, so editing a cell afterwards cannot pair a cached result with
  code that did not produce it.
- **Reverting a cell edit is a cache hit again.** Running a cell, editing it, and
  reverting recomputed a result the store already held, immutable and valid.
  That is the one loop where content addressing should never let you wait.
- **Iceberg merge-on-read tables are refused rather than silently returning
  deleted rows.** Applying delete files is tracked separately; returning wrong
  rows is not a thing to leave running while it is designed.
- **Foreign keys are enforced.** SQLite ignores `FOREIGN KEY` unless a
  per-connection pragma is set, and nothing set it, so a name or a build row
  could outlive the version it pointed at. Garbage collection now clears the rows
  that reference a version before removing it.
- **Garbage collection stopped deleting current values.** An unnamed artifact's
  latest version is how the store resolves "the current value", and notebook cell
  outputs are never named, so a routine sweep deleted the live state of any
  notebook older than a week.
- **Several ways a machine could keep billing unwatched**: a pool that leaked
  machines it could no longer vouch for, a claimed machine nobody was watching,
  five paths where the RunPod backend could strand a billed pod, and freed fleet
  capacity with no route back to the work waiting on it.
- **The migration no longer reports copying rows it dropped.** Without a per-row
  savepoint, one rejected row rolled back every uncommitted insert in its batch,
  measured at 99 of 100 lost, reported as copied.
- **Resource leaks under load**: a QoS slot the admission actually holds is now
  released, the fetcher's file-handle cache is synchronized and stops closing live
  handles, per-client rate-limit tracking is bounded, the Prometheus scrape no
  longer blocks the event loop, and the v1 push executor protocol is bounded in
  memory.
- **Data-plane correctness**: Iceberg schema evolution is detected while planning
  rather than mid-stream, persisted Parquet stats are keyed by column path rather
  than leaf name, a scan's projection is validated and reflected in the plan
  schema, the pre-flight size estimate uses the projected columns, and a damaged
  cache entry no longer poisons its key forever.
- **Notebook execution**: a loop cell's non-carry consumed variables are stored,
  fan-out cells record their base provenance so they survive a staleness
  recompute, prompt-cell inputs and `max_tokens` are in the cache key, DAG edges
  are wired for variables that shadow builtins, `notebook.toml` is written
  atomically, REST- and MCP-driven runs take the execution reservation, and
  reordering cells no longer deletes the ones it never saw.
- **Each cell value is serialized once**, not once per artifact. A cell ending in
  a bare variable handed the same object to two serialization loops, so a lazy
  query handle ran its query twice and a one-shot stream was already drained by
  the second write.
- **Eviction pressure is measured over the time actually observed**, not a
  constant hour, so a server that has been up for ninety seconds no longer
  reports a fraction of the traffic it is seeing. A burst raises the band instead
  of averaging away.
- **`STRATA_GCS_CREDENTIALS_JSON` accepts inline JSON**, which is what its name
  invites and what a container deployment usually has. `STRATA_GCS_PROJECT_ID` is
  renamed to `STRATA_GCS_DEFAULT_BUCKET_LOCATION` (it never set a project), with
  the old name still accepted.
- Also: an agent's edits reach an open browser tab, the deployment-mode badge
  stops mislabelling a personal server, profiling stats survive a restart,
  deleting a sweep variant's displayed cell no longer hides the whole group, and
  the TUI stops reading cell output as Rich markup.

## 0.6.0 - 2026-08-27

0.6.0 makes the notebook a **coding agent's cached scratchpad** and lets it reach
**remote compute**. The headline is **running cells on a machine you reach over
SSH**: hand a coding agent an SSH target and it provisions a `strata-worker` on
the box, opens a secure tunnel, and routes heavy cells there, cached by
provenance like everything else. Around it the agent story matures: a shipped
**scratchpad skill + Claude Code plugin**, the one-command **`strata agent`**
on-ramp, one-call **add-and-run** with **leaf-cell console caching**, and
**runtime-hydrated module export** for sharing defs that close over runtime
values. No breaking changes.

### Added

- **Run notebook cells on a remote machine over SSH.** Hand a coding agent an SSH
  target (a GPU box, a bigger machine, one closer to the data) and it provisions a
  `strata-worker` there, opens a secure tunnel, and registers it, so heavy cells
  run on that box, cached by provenance, while light ones stay local
  (`# @worker local`). The agent reaches for it through the `connect_ssh_worker`
  MCP tool (it's in the managed working agreement now); `strata agent
  --worker-ssh user@host` wires it up front. Key-based SSH only; the worker binds
  remote-localhost and is reachable only through the tunnel, and its generated
  token never touches `notebook.toml`. See
  [Driving a notebook with a coding agent](https://bearingresearch.com/strata/dev/notebook/agent/).
- **Register a worker without hand-editing `notebook.toml`.** New
  `strata worker add|ls|rm|default` CLI writes notebook-scoped `[[workers]]`
  definitions (e.g. a remote executor's `/v1/execute` endpoint), and matching
  `add_worker` / `set_default_worker` / `list_workers` / `remove_worker` MCP
  tools let a coding agent register a worker and route cells to it in a live
  session, and the session reloads and the change appears in any attached viewer.
  Previously the only way to point a cell at a worker was to edit the TOML by
  hand; the `# @worker <name>` annotation could only reference a pre-declared
  one. Groundwork for the SSH remote-worker path.
- **Add-and-run returns the cell's rendered outputs.** `strata cell add … --run`
  and the `run_snippet` MCP tool now return the **post-run** cell view, so a cell
  ending in a bare expression (`df.describe()`, `total`) hands its value back in
  `outputs`. An agent gets the result without a separate `cell show` or a
  `print()`.
- **Variable-addressed lookup: "do I already have this?" for a scratchpad.**
  `strata cell show <dir> --var NAME` (and the `get_variable` MCP tool) return the
  cell that defines a variable (its source, status, and outputs), or, if it's not
  defined, the list of variables that are. Lets an agent reference a value it
  already computed instead of recomputing it. See [Notebook CLI](https://bearingresearch.com/strata/dev/notebook/cli/#inspecting-a-notebook-cell-dag-status).
- **`strata new --project-mount`: read project files from a scratchpad without
  absolute paths.** Adds a pinned, read-only notebook-level mount of the project
  directory as a `project` Path variable, so a scratchpad living in a
  subdirectory reads project files as `open(project / "file")` even though a cell
  runs in the notebook dir. Pinned → no directory hashing and no staleness churn.
  The `strata-scratchpad` skill now uses it, removing the absolute-path papercut
  the un-primed measurement surfaced. See [Notebook CLI](https://bearingresearch.com/strata/dev/notebook/cli/#strata-new).
- **`strata-scratchpad` Claude Code plugin.** The repo now ships a plugin
  (marketplace `strata`, plugin `plugins/strata-scratchpad/`) bundling the
  scratchpad skill plus a `/strata-scratchpad:scratch` command. Install with
  `/plugin marketplace add bearing-research/strata` then `/plugin install
  strata-scratchpad@strata`, the most reliable way to give any Claude Code
  session the scratchpad behavior. See
  [Driving a notebook with a coding agent](https://bearingresearch.com/strata/dev/notebook/agent/).
- **`strata-scratchpad` agent skill + sharpened working agreement.** The
  `strata-notebook` package now ships a `strata-scratchpad` skill (under
  `<site-packages>/strata/.agents/skills/`) that a coding agent discovers in any
  project, so it reaches for a cached notebook cell for throwaway Python instead
  of `python -c` / temp scripts. The `strata agent` CLAUDE.md working agreement is
  rewritten to lead with a decision rule, the one-call `run_snippet`, and the
  consumed-output caching + edit-and-rerun patterns (including a note that a cell
  runs in the notebook dir, so project files need absolute paths). See
  [Driving a notebook with a coding agent](https://bearingresearch.com/strata/dev/notebook/agent/).
- **One-call add-and-run + `strata watch` - lower-friction agent scratchpad.**
  `strata cell add` gains `-c 'src'` (inline source) and `--run` (execute right
  after adding, folding the run outcome into the JSON), and the notebook MCP
  server gains a `run_snippet` tool that adds and runs a cell in a single call -
  so an exploratory computation costs one call, the same as `python -c`. New
  `strata watch [dir|--session]` attaches the read-only TUI to a live session
  without writing any config (unlike `strata agent`), so a human can watch an
  agent's scratchpad at any moment. See [Notebook CLI](https://bearingresearch.com/strata/dev/notebook/cli/) and
  [Terminal Viewer](https://bearingresearch.com/strata/dev/notebook/tui/).
- **Runtime-hydrated module export - share a cell's `def`/`class` even when it
  closes over a runtime value.** Previously a cell that defined a reusable
  function referencing a runtime global (an upstream artifact, or a value
  computed in its own cell - a loaded model, a `cwd`-derived path) failed to
  share it downstream ("cannot be shared across cells yet"). Now those values
  are stored and hydrated into the synthetic module at load time, so the pattern
  works - locally, in run-all batches, on warm pools, and on remote HTTP
  workers (both the direct and signed/manifest transports). Only genuinely
  unresolvable names (bound nowhere in the notebook), top-level lambdas, and
  star imports still block.
- **Leaf-cell console caching + `# @nocache` - the notebook as an agent
  scratchpad.** A leaf cell (no downstream consumer) that only `print`s now
  caches its stdout/stderr by provenance and replays it on an unchanged re-run,
  instead of re-executing cold every time. This makes the notebook a viable
  cached scratchpad for a coding agent, replacing throwaway `/tmp` scripts.
  Cells that must always run - a side effect, a live API call, a fresh random
  draw - opt out with `# @nocache` (`# @nocache off` re-enables); the gate
  applies to every language. See
  [Cell Annotations](https://bearingresearch.com/strata/dev/reference/annotations/python/#nocache) and
  [Driving a notebook with a coding agent](https://bearingresearch.com/strata/dev/notebook/agent/).

- **`strata agent <notebook-dir>` - one command to drive a notebook with a
  coding agent.** The MCP server, the CLI ops, and the terminal viewer already
  existed, but wiring them together by hand was a fiddly, ordered dance nobody
  did - so a coding agent never reached for the notebook. This command
  collapses it: it creates-or-opens the notebook, starts (or reuses) a server
  with the MCP endpoint enabled, opens a session (the one step an agent can't do
  itself), drops a `.mcp.json` + a managed `CLAUDE.md` working agreement into the
  notebook directory, and attaches the read-only TUI. Then you run `claude` in
  that directory in another pane: it auto-connects, reads the agreement, and
  drives cells that light up **live** in the TUI. Needs the `[mcp]` and `[tui]`
  extras. See [Driving a notebook with a coding agent](https://bearingresearch.com/strata/dev/notebook/agent/).
- **`agent_demo` example - a coding agent's notebook, and the recipe to record
  it.** A small, runnable notebook (`examples/agent_demo/`) that trains a model
  once and reuses it from cache when only the evaluation changes - the
  content-addressed payoff. `examples/agent_demo/RECORDING.md` documents the
  exact `strata agent` flow to capture it as a demo.

### Performance

- **Cache reads skip the Rust mmap path below 4 MB.** `read_file_mmap` routed
  every cache read through the Rust mmap path, but mmap loses to
  `Path.read_bytes()` below ~4-6 MB (syscall + FFI + copy overhead), and a single
  row-group cache entry is often that small. Reads under `STRATA_MMAP_MIN_BYTES`
  (default 4 MB) and any mmap error now fall back to the plain read; larger reads
  still take the faster mmap path.

### Fixed

- **Case-differing variables no longer share one artifact on a case-insensitive
  filesystem.** On macOS/APFS (and Windows), two variables whose names differ
  only in case - the idiomatic `from pkg import Tikhonov` class + `tikhonov =
  Tikhonov(...)` instance, or `Widget`/`widget` - mapped to the same blob
  filename, so the store wrote one over the other and every downstream read of
  either name got the last-written value (a confusing `__call__() got an
  unexpected keyword argument` far from any visible shadowing). Per-variable blob
  filenames (the serializer's write, the executor's input staging and output
  reads, the artifact store's blob key, and the direct-HTTP executor transport)
  now append a short hash of the exact-case name when it contains uppercase, so
  distinct-case names stay on distinct files, and the executor matches output
  files case-sensitively. All-lowercase names are unchanged, so existing caches
  survive.
- **`strata agent` now detects a missing MCP endpoint instead of silently
  proceeding.** The mount check probed `/mcp` (no trailing slash), which falls
  through to the SPA and always returns `200` - so a server without the `[mcp]`
  extra looked "mounted", the agent got no notebook tools, and it fell back to
  driving the REST API by hand. The check now probes `/mcp/` and distinguishes
  the JSON MCP endpoint from the HTML SPA, failing fast with a clear hint.

## 0.5.0 - 2026-07-15

0.5.0 turns the notebook into an **interactive, shareable app**. The headlines
are **interactive widget cells** (declarative control panels whose values
downstream cells consume) with a live-updating **app view** you can **embed** in
another site as an `<iframe>` or export as a frozen, self-contained **snapshot**;
and an **MCP server** that lets a coding agent drive a live notebook session.
Alongside them: an interactive **DataFrame viewer** (page / sort / filter /
search + export), **per-variant fan-out** (`# @per_variant`), and **Logs /
Artifacts** operator pages. No breaking changes.

### Added

- **App view - open a notebook as a read-only interactive app.** Click **App**
  in the notebook header (or visit `/app/<sessionId>`) to render just the widget
  control panels + display outputs - no editor, DAG, or toolbars. The connection
  is read-only (edits and cell runs are rejected server-side); viewers can still
  drive widgets, so with a widget's **⚡ Live** toggle on it's an interactive
  "tweak a parameter, see the result" dashboard. `# @app hide` keeps a cell out
  of the view.
- **Embed the app view in another site.** The read-only app view can be dropped
  into a dashboard/wiki/portal as an `<iframe>` - pick **Embed** from the
  notebook's **Export** menu to copy a ready-to-paste snippet. `?embed=1` strips the standalone chrome
  and the embedded app posts its content height to the parent
  (`strata:embed:resize`) so the host sizes the frame with no inner scrollbar;
  widgets stay live inside the frame. Cross-origin embedding is opt-in and secure
  by default - a notebook is framable only from its own origin
  (`Content-Security-Policy: frame-ancestors 'self'`) until you list host origins
  in `embed_frame_ancestors` (env `STRATA_EMBED_FRAME_ANCESTORS`), which also
  closes the prior gap where no framing header was sent at all. See
  [Cell Types → Embedding the app view](https://bearingresearch.com/strata/dev/guides/share/app-view/).
- **Interactive widget cells.** A new `widget` cell kind is a declarative
  control panel - one control per line (`alpha = slider(0, 1, default=0.5)`,
  plus `number` / `dropdown` / `checkbox` / `text`). Each control defines a
  variable downstream cells consume; dragging a control marks those cells stale
  (run them, or flip the widget's **⚡ Live** toggle to auto-run the cheap
  downstream cells as you drag). Values are content-addressed, so
  returning a slider to a prior value is a cache hit. Add one from the **+**
  menu; see [Widget Cells](https://bearingresearch.com/strata/dev/guides/cells/widget/) and the
  `examples/widget_playground` notebook. (#420–#423) Omit a slider's `step=`
  and a readable increment is derived from its range (`slider(0, 100)` → `1`,
  `slider(0, 1)` → `0.01`); an explicit `step=` always wins. (#431)
- **An interactive data viewer for DataFrame outputs.** Table cell outputs now
  render in a scrollable grid you can page, sort (click a header), search, and
  filter per column - backed by the full cached artifact, not a 20-row preview -
  with CSV / Parquet export. The terminal viewer (TUI) gains the same paging /
  sort / CSV-export over the grid. (#416, #417)
- **An MCP server for driving a live notebook from a coding agent.** Enable
  `mcp_enabled` (personal mode only, behind the `[mcp]` extra) and Strata mounts
  a Model Context Protocol endpoint at `/mcp` - `claude mcp add --transport http
  strata http://localhost:8765/mcp`. An external agent (Claude Code, any MCP
  client) gets the same operations the `strata` CLI drives - read
  (`list_notebooks` / `get_notebook` / `get_cell` / `dag` / `status`), run
  (`run_cell` / `run_tests`), author (`add_cell` / `edit_cell` / `remove_cell` /
  `move_cell`), and dependencies (`add_dependency` / `remove_dependency`) -
  against a **warm session**, not an offline copy. Because the tools reuse
  Strata's broadcasting execution paths, the browser UI and the terminal viewer
  become a live view of the agent at work. (#117)
- **Per-variant fan-out with `# @per_variant`.** A sweep group already runs
  every variant and hands the whole `{variant: value}` dict to one downstream
  cell (sweep mode). Annotate a downstream cell `# @per_variant` and it instead
  **fans out** - running once per variant with the upstream value bound to
  *that* variant's scalar, so each variant is computed independently: its own
  artifact identity, its own cache entry, its own worker dispatch
  (`# @per_variant` + `# @worker gpu` → N independent jobs, and adding a variant
  only runs the new instance). A plain downstream cell collapses the fan-out
  back to a `{variant: value}` dict. Bare `# @per_variant` infers the group when
  the cell reads exactly one sweep group; name it (`# @per_variant model`) to
  choose among several. The web UI and terminal viewer show per-variant progress
  chips as the instances run. See [Annotations](https://bearingresearch.com/strata/dev/reference/annotations/)
  and the `examples/model_variants_sweep` notebook. (#407, #408, #412, #413, #415)
- **Logs and Artifacts pages in the web UI.** Two operator views: **Logs**
  (`/logs`) renders the server-log stream with filters and a live SSE tail
  (`GET /v1/logs`, `GET /v1/logs/stream`); **Artifacts** (`/artifacts`) lists
  stored artifacts - sortable and filterable, with summary stats - over
  `GET /v1/artifacts` (new `since` / sort / order filters) and
  `GET /v1/artifacts/stats`. (#402–#405)
- **App-view snapshot export.** `strata export --app-view` (and **App snapshot**
  in the notebook's Export menu) renders a **frozen, self-contained** picture of
  the app view - widget panels as their current control values, markdown, and
  display outputs, with **no cell sources** - to a single HTML/markdown file with
  images baked in as `data:` URLs. It's the static counterpart to embedding the
  live app view: portable to anywhere the server can't reach (email a report,
  archive a run). `# @app hide` and prompt-response privacy are honored, matching
  the live app view. See [Export](https://bearingresearch.com/strata/dev/notebook/export/#app-view-snapshot-app-view).

### Fixed

- **Widget changes now actually re-run downstream cells.** A widget cell wasn't
  publishing its per-control value artifacts onto the cell, so a downstream cell
  that reads a control resolved *no* upstream input - its provenance never
  reflected the control value and it cache-hit the stale output. Dragging a
  slider (with **⚡ Live** on, or in the app view / an embed) now recomputes the
  cells that depend on it, as intended. (widget cells now populate
  `artifact_uris` like a Python cell's multi-output vars.) The live cascade also
  no longer skips **sibling** cells: with two outputs driven by the same control
  (e.g. a table *and* a plot), both refresh, not just the first - the cascade
  snapshots its target set up front so running one cell can't demote a
  not-yet-run sibling to idle and skip it.
- **Consistent notebook-header buttons.** The **Add cell** and **Export** menus
  referenced CSS variables that don't exist (`--border-color`, `--bg-secondary`),
  so they fell back to hardcoded light colors - an off-theme white island,
  especially wrong in dark mode - and the **Embed** button didn't match its
  sibling nav links. The header controls now share one theme-aware style in both
  light and dark.
- **No more spurious `display` mutation warning.** Any cell whose last line was
  a bare expression (e.g. a trailing `df` to show it) emitted a false
  "'display' was mutated in place" warning - the harness's own injected display
  helper being flagged. Injected/ambient names are now excluded from mutation
  detection. (#418)
- **Downstream cells now read "stale", not "idle", when an upstream changes.**
  When you edit an upstream cell (or its inputs, mount, or environment change),
  a downstream cell that already holds a result is now marked **stale** with an
  "upstream changed" reason, instead of a bare "idle" with no explanation. The
  web UI surfaces this as `stale · upstream changed` and the terminal viewer
  shows the stale glyph. A never-run downstream stays **idle** - there is no
  cached result to invalidate until its upstream produces inputs. (#361)
- **Tidier notebook header + navigable operator pages.** All the ways to get a
  notebook *out* now live in one **Export** menu - Markdown, HTML, the app
  snapshot, and the app **Embed** snippet - instead of a separate header pill, so
  the header carries fewer, more consistent buttons. The **Logs** and
  **Artifacts** pages gained a **← Back** button (they previously only linked to
  the notebook list, stranding you if you'd opened them from a notebook).

## 0.4.0 - 2026-07-01

0.4.0 is a **consolidation and hardening** cycle. The headlines are a new
**read-only terminal viewer** for notebooks and a **full agent-facing notebook
CLI**, alongside an internal restructuring of the server, per-cell unit tests,
broader value serialization with in-place mutation tracking, concurrency-bug
fixes, and CI hardening. No breaking changes.

### Added

- **A terminal viewer for notebooks (`strata-notebook-tui`).** A read-only,
  full-screen spectator that attaches to a running notebook session over the
  WebSocket protocol and renders it live - cells flip status as they run, with
  the detail view following the action. The detail pane splits into a **code**
  group - **Source** (syntax-highlighted with the one-dark theme, matching the
  web UI) and **Tests** (the cell's test source) - and a **runtime** group:
  **Output** (markdown cells and markdown outputs render as markdown, a
  DataFrame/table renders as a real table, images render inline via the
  terminal's graphics protocol - enlarge one full-screen with `i`), **Console**,
  **Agent** (an AI agent's reasoning streams here as it drives the notebook), and
  **Results** (each unit test's outcome + failure diff). Plus a layered ASCII
  **DAG** view (`d`), a per-cell run-time column, cascade / environment-job
  progress in the header, follow mode, per-cell unit-test result badges, a `?`
  keybinding reference, and background auto-resync so the view stays live
  without manual refresh. Ships behind the `[tui]` extra
  (`uv tool install "strata-notebook[tui]"`); it never edits or runs cells -
  purely for watching, e.g. an agent build a notebook in one terminal while you
  watch in another. See [Terminal Viewer](https://bearingresearch.com/strata/dev/notebook/tui/).

- **A full notebook CLI for agents (`strata cell`, `dag`, `status`, `dep`).**
  The `strata` command grew an agent-facing surface over one shared
  `NotebookOps` core: **inspect** (`cell list/show`, `dag`, `status`),
  **execute** one cell at a time (`cell run` in normal / `--rerun` / `--force`
  mode, `cell test`), and **author** (`cell add/edit/rm/mv`, `cell annotate` to
  splice `# @key` annotations, `dep add/rm`) - all with `--format json` and a
  stable exit-code contract (`0` ok / `1` operation failure / `2` invocation
  error), so an agent can drive a notebook as a first-class tool. Every command
  runs **either offline against a notebook directory or against a live session
  on a running server** via `--server/--session` (the same session a human
  watches in the TUI). See [Notebook CLI](https://bearingresearch.com/strata/dev/notebook/cli/) and [Authoring
  Programmatically](https://bearingresearch.com/strata/dev/notebook/agent-authoring/).

- **Per-cell unit tests in the notebook.** Every Python code cell gets a
  **Tests** panel (the `🧪` toggle next to Inspect, which doubles as a health
  badge: `✓ 4/4` green, failing red, errored amber, `· stale` when the cell or
  its tests changed since the last run). Write `pytest`-style tests against the
  functions a cell defines - they run as **real pytest** against a re-executed
  copy of the cell with its upstream inputs injected, so assertion rewriting,
  fixtures, parametrize, and marks all work (`def test_x(cell): assert
cell.featurize(cell.trips)…` - `cell.X` is any def or input after the cell
  ran). Test source is a committed `cells/{id}.test.py`; results persist in
  `.strata/runtime.json` and rehydrate on reopen. Driveable over WebSocket
  (`cell_run_tests` → `cell_test_status` / `cell_test_results`). Python cells
  only; `pytest` must be in the notebook's environment (a missing-pytest run
  surfaces an actionable message). The generated-conftest runner is written to
  be liftable to a standalone plugin for CI/pre-commit later. See the
  `pandas_basics` example for a worked set of cell tests.

- **Cell-test tooling auto-provisions.** Running a cell's tests when `pytest`
  isn't in the notebook environment now installs it on demand (a generic
  dev-tool provisioning path) and retries, instead of failing; a failing test's
  captured stdout/stderr is surfaced in the result message. Dev-group
  dependencies are excluded from the cell-provenance environment hash, so adding
  a test tool doesn't invalidate cached cell outputs.

- **Broader value serialization with in-place mutation tracking.** Cell outputs
  now serialize polars, torch, and jax values through a unified Arrow type
  registry (alongside the existing pandas / numpy / pyarrow support). In-place
  mutations - `df.sort_values(inplace=True)`, or mutating a numpy array / dict /
  list / set / torch tensor received from upstream - are detected (statically
  recaptured into the DAG and verified at runtime via a fingerprint registry),
  so provenance stays correct when a cell mutates a value it didn't define.
- **General mutation detection for stateful (ML) workloads.** Runtime mutation
  detection is no longer limited to a hand-written type registry - it falls back
  to a serializer-based fingerprint, so an in-place mutation of *any* serializable
  object (a `torch.nn.Module` trained via `optimizer.step()`, an sklearn
  estimator, a custom class) is caught with no per-library rule. A cell that
  mutates an input in place **but doesn't export it** now warns (downstream would
  otherwise read the pre-mutation value), and `strata run` surfaces those
  warnings in both human and JSON output. Strata also warns when two of a cell's
  outputs **share a mutable object** (the optimizer-over-a-model footgun: stored
  as separate artifacts they decouple downstream). New
  [Stateful objects & value semantics](https://bearingresearch.com/strata/latest/notebook/concepts/)
  docs cover the one-cell training pattern.

- **Variant sweep mode.** A variant group can now run in **sweep mode**
  (`mode = "sweep"` in `notebook.toml`): instead of only the active variant
  executing, *every* variant of the group runs on each execution and the
  downstream cell receives the group's variable as a `{variant_name: value}`
  dict - for comparing alternatives (models, hyperparameters, prompts) side by
  side in one downstream cell. The default stays **switch mode** (one active
  variant, single value). Per-variant input hashes are grouped into the
  provenance key so caching stays correct across the fan-out. In the UI the
  group renders as a tab strip with a **sweep** badge, a run-all button, and a
  readiness rollup; clicking a tab shows that variant's source while all still
  run. The CLI and WebSocket protocol expose the mode toggle. See the
  `model_variants_sweep` example.

- **Live-mirror: REST/CLI notebook edits stream to spectators.** Cell edits and
  runs driven over REST - e.g. by the agent CLI - are now broadcast to connected
  WebSocket clients, so a human watching in the TUI or the web UI sees an agent's
  changes appear live without a manual refresh.

### Changed

- **Server internals decomposed (gates-first).** `server.py` went from a
  ~6,950-line module - where all ~76 routes hand-wired their own
  mode/auth/tenant/QoS gates, the shape behind the service-mode gate bug the
  0.3.0 registry review caught - to ~3,210 lines, in three layers:
  **typed dependencies** (`strata/api/dependencies.py`: distinct
  `ReadStore`/`WriteStore`/`PersonalModeStore` types + principal/scope/tenant
  gates, so a route can't wire the wrong gate), **services**
  (`strata/services/`: pure, HTTP-free, unit-testable artifact/registry/build
  logic), and **per-domain routers** (`strata/api/routers/`: cache, debug,
  registry, metrics/health, admin, artifacts, names, builds, metadata - nine
  domains). A route-table snapshot test freezes the full HTTP surface
  (path, methods, gate count) so the move is provably behavior-preserving. No
  API changes. The materialize + streaming data plane stays in `server.py` for
  a later cycle (its QoS/ACL coupling needs the same gate extraction first).

- **WebSocket frame payloads are now typed.** Notebook WS payloads were inline
  dicts; the execution/test, cascade, cell-status, environment-job, dag-update,
  impact-preview and profiling-summary frames (`cell_status`, `cell_console`,
  `cell_output_delta`, `cell_iteration_progress`, `cell_test_status`,
  `cell_test_results`, `cascade_prompt`, `cascade_progress`, `environment_job_*`,
  `dag_update`, `impact_preview`, `profiling_summary`) are now `pydantic` models
  validated at the emit boundary, so the protocol is self-describing for non-Vue
  clients. A few low-traffic frames remain inline and follow in later cycles.
  Wire shapes are unchanged (one stale doc field, `cascade_prompt.steps` →
  `cells_to_run`, was corrected to match what's actually sent).

- **Runs on CPython 3.14; notebook server uses the sans-I/O WebSocket backend.**
  The server now drives uvicorn with `ws="websockets-sansio"` and raises the
  uvicorn floor to `>=0.35.0` (the first release with `WebSocketsSansIOProtocol`).
  This replaces uvicorn's deprecated legacy-asyncio WebSocket protocol, whose
  `_drain_helper` trips an `AssertionError` on CPython 3.14 the first time the
  server sends a frame - which broke the notebook WebSocket entirely on 3.14. No
  new dependency (`websockets` was already required); 3.14 is now in the tested
  and classified matrix.

### Fixed

- **QoS slots no longer leak when a request is cancelled.** Two admission paths
  caught `except Exception`, which misses `asyncio.CancelledError` (a
  `BaseException`) - a client disconnect mid-acquire would leak the interactive
  slot, and enough of them could wedge the limiter. Both now release on
  cancellation.

- **QoS admission limiters reconcile with config + adaptive sizing** (#185): the
  interactive/bulk limiter pools now track the configured and adaptively-tuned
  slot counts instead of drifting from them.

- **No more error-level log spam for re-importable module inputs.** A cell that
  uses an `import numpy as np` from an upstream cell would log an error-level
  "artifact still missing" line per module when that binding wasn't materialised
  (e.g. a producer running on a remote `@worker` that doesn't ship module blobs
  back). Module bindings are re-importable by name, so the consuming cell just
  re-imports them - that case now logs at debug; a genuinely missing *data*
  artifact still logs at error.

- **Actionable error when `uv` isn't on PATH.** A headless `strata run` (ssh,
  cron) where uv's install dir (`~/.local/bin`) isn't on PATH failed *every*
  Python cell with a bare `[Errno 2] No such file or directory: 'uv'`. uv is now
  resolved via `shutil.which` with a fallback probe of the standard installer
  dirs (`~/.local/bin`, `~/.cargo/bin`), and if it still can't be found, cells
  fail with an actionable message ("uv not found on PATH. Install uv … or add it
  to PATH …") - matching the existing `Rscript not found` guard.

- **Terminal viewer no longer storms on image-heavy notebooks.** The TUI's
  WebSocket client used the `websockets` default 1 MiB frame cap; a
  `notebook_state` frame carrying base64 plot/image outputs exceeds that, so the
  client rejected the first frame and wedged in a fast reconnect loop
  (`ConnectionClosedError` in the status pill). It now connects with no
  frame-size cap, matching the browser client. The `[tui]` extra also declares
  `Pillow` explicitly, so `uv tool install "strata-notebook[tui]"` launches
  instead of failing with `ModuleNotFoundError: No module named 'PIL'`.

- **GC tracker no longer self-deadlocks.** The GC callback took a non-reentrant
  lock that a GC pause triggered during the callback could re-enter; it's now
  non-blocking, removing a rare hang.

- **Filter values serialize correctly through the client integrations** (#193):
  the filter-value serializer is now wired through the duckdb/pandas/polars
  adapters and the server, so typed filter literals round-trip consistently.

### Internal

- CI hardening: a per-test `pytest-timeout` plus a job backstop convert
  multi-hour hangs into named 3-minute failures; process-global server state
  (including the rate limiter) is reset between tests so the parallel (`xdist`)
  unit-test runs are isolated; flaky wall-clock timing assertions were replaced
  with structural checks; `ty` is scoped to shipped code and the type-check is
  clean including warnings; the notebook WebSocket tests no longer drive
  `TestClient`'s portal (a py3.12/macOS hang).

## 0.3.0 - 2026-06-17

### Security

- **Table ACL is enforced on transform inputs** (service-mode hardening): under
  trusted-proxy auth, `AclEvaluator` previously gated only the direct `scan@v1`
  path, so a principal denied a table could still read it by passing it as an
  input to a transform (`/v1/artifacts/materialize`, `explain-materialize`,
  name-status). The scan path and every table-input resolution now share one
  `_authorize_table_access` gate, so a transform input can't bypass the ACL.
  Personal mode (no auth) is unaffected.

- **Registry authorization hardening** (pre-release security review): the
  registry audit read is now tenant-scoped - a principal sees only its own
  tenant's history (`admin:*` sees the whole store), matching every other
  registry route. Deciding protected-alias changes (approve/reject)
  requires the `admin:registry` scope under trusted-proxy auth, and
  approval enforces separation of duty (the requester cannot self-approve
  without `admin:*`). These close latent cross-tenant-disclosure and
  self-approval gaps before the registry is exposed in multi-tenant
  service mode; personal mode (single operator) is unaffected.

### Added

- **`strata-client`: a slim, independent client distribution.** Using Strata as
  a library no longer means installing the whole server. The new `strata-client`
  package depends only on **httpx + pyarrow** (no pyiceberg / fastapi / duckdb /
  pydantic, no Rust extension) and ships the full client -
  `materialize`/`put`/`fetch`/scan, the registry surface (aliases, tags, names,
  audit), the `Filter` helpers, and the duckdb/pandas/polars/datafusion
  integrations (as extras, e.g. `strata-client[duckdb]`): `pip install
strata-client`, then `from strata_client import StrataClient`. It resolves its
  server URL from `STRATA_SERVER_URL` / `STRATA_HOST` / `STRATA_PORT` /
  `pyproject.toml` with no pydantic. The client and the server (`strata-notebook`)
  are **independent** - they share only the JSON wire protocol, neither depends
  on the other.

  **Breaking (import paths):** the client moved out of the `strata` namespace.
  `from strata.client import StrataClient` → `from strata_client import
StrataClient`; the integrations moved from `strata.integration.*` /
  `strata.duckdb_ext` / `strata.polars_ext` to `strata_client.integration.*`.
  The server keeps `from strata.types import Filter` working (it owns its own
  copy of the dependency-free `Filter` wire types).

- **Registry dashboard in the notebook** (#147–#150): the registry is now a
  first-class UI surface, so promotion and approvals don't have to be code. A
  cell that publishes with a name (`strata.put(model, name="taxi/tip-model")`)
  is stamped with its cell and shows a **promote strip** right below it; the
  bottom drawer gains a **Registry tab** with the pending-approval queue
  (Approve / Reject - the human gate, in the UI), a names table (alias chips,
  latest version, tags, and a `[Promote▾]` champion/candidate menu), and a
  collapsible audit timeline; and a **lineage view** renders
  `model ← features ← scan ← table @ snapshot`. Promote toasts the result
  (`✓ applied` or `⏳ pending` for a protected alias). New reads:
  `GET /v1/notebooks/{sid}/artifacts` and `GET /v1/registry/summary`.
  Personal-mode only - the dashboard hides itself in service mode.

- **Ambient `strata` client in notebook cells** (#146): every locally-executed
  Python cell gets a ready `strata` client in its namespace - no
  `from strata.client import StrataClient` / `StrataClient(base_url=…)` /
  `close()`. It covers the common operations (`materialize`, `put`, `set_alias`,
  `set_tag`, `resolve_alias`, …) over a lightweight stdlib client path-loaded
  into the notebook venv (no new dependency), is created fresh per run and
  closed automatically, and - like a mount or `@table` variable - is an injected
  tool, not a cell input, so it never affects provenance. Local execution only;
  remote-executor cells import a client explicitly.

- **Warm Rscript pool** (#81): notebooks with R cells pre-spawn R workers
  that have already paid interpreter startup, renv activation, and
  `jsonlite`/`arrow` loads - an R cell run skips the ~1–2s cold-start tax
  and reports `execution_method: "warm"`. Single-shot workers preserve
  per-cell isolation; `renv.lock` edits drain and respawn the pool;
  pure-Python notebooks and machines without `Rscript` never start one.
  The pool machinery is the existing Python warm pool with a
  parameterized worker command - the stdin/stdout frame protocol is
  language-agnostic.

- **Live-provider LLM tests** (opt-in): `STRATA_TEST_LIVE_LLM=1` runs
  integration tests against the real Anthropic and OpenAI APIs - unary
  completions, schema enforcement (native tool-use / strict
  `json_schema`), and streaming with usage accounting - catching
  provider contract drift the mocked tests cannot. Each provider class
  skips unless its API key is present; models are overridable via
  `STRATA_TEST_LIVE_{ANTHROPIC,OPENAI}_MODEL`.

- **Structured output degrades gracefully on minimal providers**: some
  OpenAI-compatible servers reject `response_format` or `stream_options`
  with a 400 - schema-constrained prompt cells used to die on the raw
  provider error. Strata now retries once without the extensions,
  steering the model with a schema-guidance system turn and marking the
  result degraded; the client-side validate-and-retry loop carries full
  enforcement. Validation is also lenient about packaging: JSON wrapped
  in code fences or prose is extracted before validating instead of
  burning a retry on the wrapper.

- **Notebook cells can target a remote shared store** (`notebook_remote_store_url`,
  shared research store): the ambient `strata` client injected into cells can now
  point at a central deployment instead of the local notebook server, so a team
  of researchers publishes/consumes datasets against one store.
  `notebook_remote_store_headers` carries the auth the remote store needs (e.g.
  trusted-proxy identity/token) - set via env so secrets stay out of committed
  config. Unset → the ambient client targets the local server as before.

- **Authenticated write-back in service mode** (`service_writes_enabled`, shared
  research store) - **preview**: an opt-in capability letting authenticated clients _publish_
  to a service-mode store - `put`, `set_name`, `set_alias`, tags - so a team can
  share processed datasets through one central deployment. Each write requires
  trusted-proxy auth and the `artifacts:write` scope, lands in the caller's
  tenant (team = tenant; can't target another team), and is attributed to the
  publishing principal in the registry audit. Default is **off** - service mode
  stays read-only unless you enable it, and it requires `auth_mode='trusted_proxy'`
  (enforced at startup) so every write is attributable. Pairs with the
  now-resolvable registry names (above) to make a published dataset "always
  available to the team."

- **Configurable pull-model signing secret** (`STRATA_TRANSFORM_SIGNING_SECRET`):
  the HMAC secret that signs v2-pull build URLs can now be pinned via config
  instead of being a random per-process value. Without it, the secret was
  regenerated on every restart - so in-flight signed download/upload/finalize
  URLs broke on restart and never matched across replicas. Set a stable value for
  any multi-replica or restart-surviving deployment; if `pull_model_enabled` is on
  without it, the server logs a warning at startup.

- **Approval gates on protected aliases**: set
  `STRATA_REGISTRY_PROTECTED_ALIASES=champion,production` and moves or
  deletes of those aliases queue for approval (HTTP 202) instead of
  applying - `POST /v1/registry/pending/approve` applies the change with
  the approver as the audit actor, `…/reject` discards it, and every step
  (request, approval/rejection, the applied move) lands in the registry
  audit. Unprotected aliases are unaffected; the default is no gating.
  SDK: `list_pending_changes` / `approve_alias_change` /
  `reject_alias_change`; CLI: `strata artifact pending`.

- **Registry layer: aliases, tags, and an append-only audit log** (#129):
  promotion is no longer a silent pointer swap. A registry name can hold
  many **aliases** (`taxi/tip-model @ champion`, `@ candidate`) following
  the post-stages industry model; artifact versions carry queryable
  **tags** (`auc=0.91`, `validated_by=…`); and every name/alias/tag
  mutation lands in an immutable **audit** written in the same transaction
  (`who, what, from → to, when`) - including names set by `materialize`
  itself. New SDK methods (`set_alias`, `resolve_alias`, `set_tag`,
  `get_registry_audit`, …), REST routes under `/v1/names/{name}/aliases`
  and `/v1/artifacts/{id}/v/{n}/tags`, and `strata artifact audit [name]`
  which renders the history (`old-id@v1 -> new-id@v1`). Alias refs
  (`name@alias`) are accepted anywhere the artifact CLI takes a reference.

- **Prompt cells stream live** (#111): LLM output renders token-by-token
  on the cell card as the model generates, instead of appearing all at
  once on completion. Schema-validation retries surface as a badge on
  the stream. New `cell_output_delta` WebSocket frame (ephemeral - not
  persisted or replayed; external WS clients that ignore unknown frame
  types are unaffected).
- **Structured streams render as partial JSON** (#113): prompt cells
  with an `@output_schema` show fields popping in as the model finishes
  them - a lenient partial-JSON parser pretty-prints the valid prefix,
  with a character ticker and raw-tail fallback while a field is still
  in flight.
- **`strata validate`** (#115): static notebook checks without executing
  anything - TOML parse (with line numbers), DAG cycle detection, and
  the same per-cell annotation diagnostics the server runs on open.
  `--format json` carries per-cell defines/references. Exit codes mirror
  `strata run`.
- **`strata new`** (#115): scaffold a notebook directory from the CLI
  without the server. Idempotent on existing notebooks - re-running
  never orphans artifacts.
- **Programmatic authoring guide** (#115): `docs/notebook/agent-authoring.md`
  is the contract for scripts and coding agents writing notebooks as
  plain files - the worked example is pinned by the test suite.
- **Per-cell `stdout` / `stderr` in `strata run --format json`** (#116):
  read computed values back from the run payload (truncated at 10k
  chars) instead of screen-scraping.
- **Agent conversation memory survives restarts** (#119): per-notebook
  agent history now persists to `.strata/agent_history.json` (atomic
  writes, 12-turn window, tool traces never persisted) so a server
  restart no longer wipes the conversation. Destructive-tool approval
  prompts also get a configurable timeout
  (`STRATA_AI_APPROVAL_TIMEOUT_SECONDS` / `[ai] approval_timeout_seconds`,
  default 120s; expiry counts as a decline).
- **Lake-aware cells: `@table` annotation**: declare an Iceberg table input
  on a cell (`# @table trips file:///wh#nyc.trips`) and the table's snapshot
  id joins the cell's provenance - new data landing in the lake makes the
  cell stale and the normal cascade re-runs it, with `<name>` (URI) and
  `<name>_snapshot` injected so the cell scans exactly the snapshot its
  provenance recorded. `snapshot=<id>` pins a cell to one snapshot forever.
- **Artifact inspection CLI**: `strata artifact list / show / lineage /
pull` work directly against a local store, no server needed. `lineage`
  renders the provenance chain down to the lake - `model ← features ←
scan ← table @ snapshot` - answering "which snapshot trained this
  model?" in one command. References accept a name, `id@v=N`, or a bare
  artifact id; name resolution is tenant-agnostic so legacy stores
  inspect cleanly.
- **Personal mode executes transforms**: the embedded build runner now runs
  in personal mode, so `materialize` with `duckdb_sql@v1` executes
  server-side out of the box - previously the request was accepted and then
  sat in `building` forever (no mode could run the full
  scan → transform → train → put workflow). Unknown transforms fail fast
  with a 400 listing what's available, and a `name=` on an async
  materialize is now set when the build completes.
- **Artifact store integrity hardening** (#123): artifacts are validated at
  finalize time (the blob must be exactly one readable Arrow IPC stream
  matching the recorded row count - a mismatch becomes a `failed` artifact,
  never a serveable one); `refresh=True` now rebuilds the _same_ artifact as
  a new version and supersedes the old one instead of forking a parallel
  identity the cache never returns; builds stuck in `building` are swept to
  `failed` at startup; and `strata artifact verify` checks a whole store's
  blobs against metadata after the fact.

- **`strata-notebook --notebook-dir`**: control where new notebooks are
  created. They default to `~/.strata/notebooks` - not the directory you
  launched from - so pass `--notebook-dir .` to use the current directory, or
  any path (equivalently, set `STRATA_NOTEBOOK_STORAGE_DIR`). The server now
  also prints the active notebook location on startup.

### Changed

- **Registry name resolution works in service mode** (shared-store groundwork):
  resolving a published dataset by name - `GET /v1/names/{name}`, alias
  resolution, name-status, and tag reads - used to 403 in service mode (gated as
  a write). These are reads, so they're now enabled and tenant-scoped (a team
  resolves its own namespace; cross-team is not found). Registry _writes_
  (`set_name`/`set_alias`/tags) and _listing_ all names stay blocked - those are
  the next step (authenticated write-back).

- **Service-mode config coherence is checked at startup** (hardening): three
  misconfigurations now fail fast instead of silently misbehaving at runtime -
  `multi_tenant_enabled` with `auth_mode='none'` (the tenant header would be
  unauthenticated and spoofable, and reads aren't tenant-filtered without auth, so
  multi-tenancy now requires `auth_mode='trusted_proxy'`), ACL rules with
  `auth_mode='none'` (ACL is only enforced under trusted-proxy auth, so the rules
  would never run), and transforms enabled without an `artifact_dir` (builds
  persist artifacts and need a store).

- **Artifact-mode scan builds are bounded-memory**: the background build for
  `materialize(mode="artifact")` now writes each row-group chunk straight to the
  blob store (write-through) instead of accumulating the whole result in memory
  before persisting. A multi-GB scan no longer holds the full result resident on
  the server. (Part of decoupling the scan build from the client - see _A client
  never poisons a scan artifact_ under Fixed.)

- **Default cell timeout raised from 30 s to 300 s**: the previous default
  was an easy footgun for I/O-bound cells (network pulls, slow APIs), which
  timed out at exactly 30 s unless a `# @timeout` annotation was added. The
  new default matches the core scan timeout; a genuinely hung cell is still
  killed at the wall, and per-cell / per-notebook overrides are unchanged.

### Fixed

- **`materialize(mode="artifact")` without a store fails fast** (service-mode
  hardening): requesting artifact (persisted) mode in a deployment with no
  `artifact_dir` used to return a `build_id` that never resolved - the background
  build silently no-ops with no store to write to, so the client polled forever.
  It now returns `400` up front, pointing at `mode="stream"` (scan without
  persistence) or configuring `artifact_dir`.

- **Materialized results are readable in service mode** (service-mode
  hardening): `GET /v1/artifacts/{id}/v/{n}/data` and the artifact metadata GET
  were gated as writes, so they returned 403 in service mode - an identity-scan
  **cache hit returned a `/data` URL the client couldn't fetch**, and a build
  service couldn't serve its results. Reads are now allowed in service mode,
  gated by tenant (`_ensure_artifact_access`) and the table ACL of the
  artifact's inputs (so a principal denied a table can't read it back via a
  cached scan result - "result retrieval is ACL-gated"). Personal mode is
  unchanged.

- **Ambient cell `strata` client survives large materialize streams** (ML
  dogfood): a cell scanning a big lake table via the injected `strata` client
  could fail with `IncompleteRead` - and leave the artifact `failed` - on a
  _fresh_ multi-row-group scan. The client read the stream in one blocking
  `resp.read()`, which let the server's send buffer fill and tripped its
  `is_disconnected()` check, aborting the stream. The client now drains the
  response in chunks (as httpx does), so large scans complete. Cell execution
  and warm/cached scans were unaffected.

- **A client never poisons a scan artifact** (server-side root fix for the
  above): the `/v1/streams` GET no longer scans-and-persists inside the response
  generator. The build now runs as a decoupled, bounded-memory background task
  and finalizes the artifact on its own merits; the GET waits for it and then
  streams the persisted blob. A slow or dropped reader can no longer abort the
  build or mark the artifact `failed` - a mid-stream disconnect leaves it
  `ready`. The QoS scan slot is released the moment the build completes.

- **Headless `strata run` no longer drops console output on cache hits**
  (ML dogfood): a re-run whose cells hit cache carried no fresh stdout, and
  the empty-console write then _unlinked_ the file the producing run had
  persisted - so `.strata/console/` ended up holding only the cell that
  actually re-executed. Cache hits now leave the persisted console
  untouched, so `print()` output stays recoverable across runs.

- **Registry hardening (pre-release review)**: garbage collection and
  `delete_artifact` now respect **alias** pointers - a champion alias
  pinning an old (even superseded) version protects it from collection,
  and deleting an artifact cleans its aliases (audited) and tags.
  `approve_alias_change` is fully transactional: the pending-consumption,
  approval audit, and the alias move itself commit together, and a
  pending change whose target vanished fails cleanly with the entry
  intact for an explicit reject. Concurrent refresh rebuilds of one
  artifact no longer race version allocation. Alias writes targeting the
  version already pointed at are idempotent no-ops (`status:
"unchanged"`) - re-running a promote cell doesn't refile approvals or
  spam the audit.

- **Namespaced artifact names are no longer write-only** (friction from the
  ML dogfood): names containing `/` (`team/dataset/raw`) could be created
  but every read route 404'd on them. The name routes now use path
  converters, so slash-namespaced names - the natural registry convention -
  resolve, report status, and delete normally.
- **Legacy `_default`-tenant artifacts stay nameable**: artifacts written by
  pre-fix `PUT /v1/artifacts` carry tenant `_default`; single-tenant name
  requests (no tenant) may now point names at them instead of being
  rejected with a tenant mismatch. Real cross-tenant mismatches are still
  rejected.
- **Put-created artifacts can be named after the fact**: `PUT /v1/artifacts`
  stamped artifacts with tenant `_default` while the name routes resolve
  no-header requests to no tenant - so `set_name` on an artifact you had
  just created was rejected with a tenant mismatch. The put route now
  resolves the tenant the same way materialize does.
- **Multi-input transforms bind inputs in caller order**: the stored
  transform spec sorted its inputs "for deterministic hashing", so the
  build runner bound `input0` / `input1` by lexicographic artifact id -
  joins could silently swap their operands depending on generated UUIDs,
  and `f(a, b)` deduplicated against `f(b, a)`. Input order is part of the
  computation now (and of provenance). Existing caches of multi-input
  transforms whose caller order differed from sorted order will rebuild
  once.
- **Multi-row-group scans no longer silently truncate** (#121): scanning
  a table whose plan spans multiple Parquet row groups or files produced
  an Arrow IPC body that standard readers stopped reading after the
  first row group - `materialize` + `fetch` returned ~1M rows from a
  2.9M-row table with no error. Both the streamed response and the
  persisted artifact blob are now a single valid IPC stream, with
  regression tests over a multi-file warehouse.
- **Cross-process lock around renv mutations** (#109): concurrent
  `strata run` invocations and the server no longer race on the same
  notebook's R environment - renv init/install/restore now take a file
  lock on `.strata/renv-process.lock`, and a held lock surfaces as a
  structured failure instead of corrupted state.

## 0.2.0 - 2026-06-03

Second release. Headline: **R cells** alongside Python in the same
notebook with cross-language Arrow handoff - first-class in the UI, with
an R environment panel (one-click renv bootstrap + package install),
automatic `renv::restore()` on open, and inline plot output (ggplot2 /
base graphics render to PNG). Plus run-all batching that amortises
subprocess cost across consecutive Python cells, a 60-second WS reconnect
grace so a flaky network doesn't kill a running execution, real-emulator
integration tests for the S3 / Azure / GCS mount schemes, and versioned
docs via `mike`.

Upgrading from 0.1.0 is non-breaking. The artifact cache stays valid -
`compute_lockfile_hash` was extended to fold `renv.lock` content but
yields byte-identical output for notebooks without one (every existing
Python-only notebook). The WS protocol gained reconnect + MessageType
frames; external WS clients that ignore unknown frame types are
unaffected. No Python API surface removed.

### Added

#### R cells

R is a first-class notebook language alongside Python: cells execute
end-to-end, cross-language Arrow exchange works, provenance/caching is
language-agnostic, and the full UX layer ships in this release - R cells
in the Add-cell menu, an R environment panel with one-click renv
bootstrap + package install, and automatic `renv::restore()` on open.
The example notebook below shows the shape.

- `LanguageExecutor` + `LanguageAnalyzer` protocols + registries under
  `src/strata/notebook/languages/` - generalises the cell-language story
  beyond Python.
- R DAG analyzer (`languages/r/analyze_cell.R`) - defines/references via
  Rscript walking the parsed expression tree; source-hash cache keeps
  re-analysis cheap.
- R harness (`languages/r/harness.R`) - manifest-driven cell-execution
  subprocess. Reads inputs via `arrow::read_ipc_stream`, runs the cell
  body, writes outputs as Arrow IPC (for `data.frame` / tibble), JSON
  (for atomic scalars / lists), or RDS (everything else, tagged
  `r_only=true`).
- `ContentType.RDS_OBJECT = "application/x-r-rds"` + the
  `StrataRArtifactError` exception - Python cells consuming an R-only
  RDS artifact fail with a structured "re-export as `data.frame`" hint
  instead of a `NameError`. Same gating in the batch harness and the
  warm-pool worker.
- `renv.lock` content participates in the env hash via
  `compute_lockfile_hash`, so editing the lockfile invalidates R cells'
  cache the same way `uv.lock` invalidates Python cells'. Backward-
  compatible: notebooks without `renv.lock` see byte-identical hashes.
- `_renv_sync` helper + `[r]` block schema in `notebook.toml`, wired into
  session open: opening a notebook with an `renv.lock` restores the
  project library automatically (the `uv sync` analogue for R).
- R cells in the Add-cell menu with the correct `.R` file extension -
  no more hand-editing `notebook.toml` to add one.
- R environment panel at parity with Python: a stacked R card shows the
  current renv state (System R vs in-sync vs lockfile-edited), a one-click
  **Initialize renv** bootstrap (install renv → bare project library →
  `jsonlite` + `arrow` → snapshot) with live streamed progress, and a
  per-package **Install** action driven off the missing-package hint. R
  environment jobs stream stdout/stderr over the WS and persist a synced
  R runtime (lock hash + timestamp + R version) on success.
- A missing-package error in an R cell surfaces a structured install hint;
  an erroring R cell now marks its READY downstream cells stale instead of
  leaving them green.
- Inline plot output for R cells: base graphics and grid-based plots
  (ggplot2 / lattice) render to PNG and display in the cell like a Python
  matplotlib figure. A bare trailing plot object auto-renders (REPL-style);
  multiple plots in one cell produce ordered displays.
- `# @mount`, `# @env KEY=VAL`, and `# @name` annotations work on R
  cells with no R-specific parser changes - the annotation parser is
  language-agnostic.
- Headless `strata run` executes R cells (previously skipped as an
  unsupported language) and restores the notebook's `renv.lock` into a
  project library first - so R and mixed notebooks run end-to-end from
  the CLI for CI / scheduled jobs, not only through the server.
- New `examples/r_lm_vs_sklearn/` notebook - Python cell builds a
  housing DataFrame, R cell fits `lm(price ~ sqft + bedrooms + age +
location)`, Python cell fits the same model with sklearn and prints
  a side-by-side comparison.
- New `examples/r_mtcars_analysis/` notebook - a pure-R analysis (every
  cell R): `lm()` + `aggregate()` + inline ggplot2 and base-graphics
  plots, showing the R DAG, `data.frame` Arrow handoff, and R-only (RDS)
  object handoff between R cells.
- CI `r-tests` job runs on Ubuntu + macOS via `r-lib/actions/setup-r`
  with the `arrow` + `jsonlite` packages installed from posit/RSPM
  binaries, against both R `release` and `oldrel-1`. The cross-language
  suite (`tests/notebook/test_r_cells.py`) exercises Py→R→Py Arrow
  round-trip, R-only RDS refusal, mount injection, error shapes, cache
  hit/miss, `renv.lock` change invalidation, inline plot capture, real
  `renv::restore`, and env-annotation injection; a separate `r-examples`
  job runs the R example notebooks end-to-end via `strata run`.

#### Run-all batching

Consecutive Python cells share a single harness subprocess on
`run all` / `rerun all`, amortising the ~150ms cold-start across the
batch. R cells are still single-cell (Phase 2). Mixed notebooks
partition into per-language runs automatically.

- `harness.execute_batch` library entry point + `--batch` CLI flag -
  one subprocess executes a sequence of cells against a shared
  namespace, communicating cache-check / persist requests with the
  parent over JSON-line pipes.
- `CellExecutor.execute_batch` orchestration with per-cell timeout
  watchdog inside the batch subprocess (a hung cell can't take down
  the whole run).
- `is_cell_batchable` gate keeps the partitioner conservative -
  prompts, SQL, R cells, and any cell with `# @worker` / `# @mount
rw` opt out automatically.

#### Reconnect resilience

- 60-second WS reconnect grace before the server tears down a session's
  execution state - a Wi-Fi blip mid-cell no longer kills the run.
- `MessageType` StrEnum extracted to `protocol.py` - single canonical
  source for every C↔S frame name, removes string-literal drift across
  the codebase + the docs.
- New `docs/reference/notebook-protocol.md` - the full client-author
  reference (bootstrap, auth model, reconnect grace, cold-start payload,
  every message type) so external clients can target the WS protocol
  without reading server code.
- `notebook.toml` write path preserves TOML datetime values and the
  `array-of-tables` shape, so a saved-and-reopened notebook produces a
  byte-identical TOML for unchanged sections.

#### Mount integration tests

- S3 mount tests against MinIO via `testcontainers`.
- Azure mount tests against the Azurite emulator.
- GCS mount tests against `fake-gcs-server`.
- The notebook-side mount-credentials hook (`MountResolver`) gets
  exercised against all three, so credential resolution + path
  normalisation regressions surface in CI rather than at first remote
  upload.

#### Rerun cells

- `↻` button + Cmd+Shift+Enter rerun a single cell bypassing its cache
  (and rerunning stale upstreams).
- `notebook_rerun_all` WS message + UI "Rerun all" entry - cascade with
  cache disabled, useful when you've changed something the provenance
  hash can't see (a non-deterministic data source, an outside-the-
  notebook file the cell reads, etc.).

#### Versioned docs

- Documentation site is now version-aware via `mike`. Visit
  `https://bearingresearch.com/strata/` - the version dropdown
  in the header lets readers pick `latest` (always the current
  release) or a pinned version (`0.2.0`, `0.1.0`, ...). Pre-release
  preview lives under `dev`.

### Changed

- Docs site builds + deploys via `mike` instead of `mkdocs gh-deploy`.
  PRs that touch `docs/` still validate `--strict` without touching
  `gh-pages`; main pushes update the `dev` alias; release tags pin
  a versioned snapshot + the `latest` alias.
- `create_notebook`'s `pyproject.toml` shape is built from metadata
  rather than templated as a string - adding a default dep is now a
  one-line list edit instead of a multi-place template change.
- `MountResolver` derives its TOML on-disk shape from
  `MountSpec.model_dump()` rather than a hand-rolled mapping, so
  schema changes only touch one place.
- `test_routes.py` + `test_ws.py` boilerplate collapses into shared
  helpers / fixtures - net subtraction in the test suite, fewer places
  to drift on protocol changes.
- README's Highlights section calls out R cells, DAG view, loop cells,
  prompt-cell variable resolution, and auto-install hints. The buried
  feature list under "Quick Start" is gone.

### Fixed

- `strata run` without `--no-sync` no longer fails at environment sync
  with "env sync finished without a status snapshot". The headless runner
  read the session's currently-running-job slot (reset to `None` on
  completion) instead of the returned job's terminal status, so the
  default invocation aborted on every notebook before running a cell.
- `notebook.toml` TOML datetime values and `array-of-tables` rows no
  longer churn on a round-trip save (#45). Pre-fix, saving a notebook
  with no edits would rewrite datetime fields as strings + collapse
  array-of-tables into inline tables, polluting git diffs.
- `/{session_id}/...` routes are now owner-gated in personal mode with
  `STRATA_PERSONAL_MODE_USER_HEADER` set (#41). Pre-fix, a request
  with the proxy-supplied user header could read another user's session
  state via `GET /v1/notebooks/{id}/cells`.
- Three correctness gaps in the run-all dispatcher and three in the
  batch dispatcher, caught by review (#34, #35, #36).
- The 1-element identifier collapse in the R analyzer's JSON emit
  (`auto_unbox = TRUE` was eating single-name vectors). Wrapped
  `defines` / `references` in `jsonlite::I()`.
- The R analyzer walker mis-attributing reads under in-place mutations
  (`df <- df[complete.cases(df), ]` correctly keeps `df` in
  references).
- A Python-only artifact (a `pickle` value or a `module/*` content type)
  consumed by an R cell now fails with a structured error naming the
  variable and the re-export fix, instead of aborting the R subprocess
  and surfacing a generic "Rscript exited without producing a result
  manifest" - symmetric with the existing R-only (RDS) → Python guard
  (#107).
- A Python numpy array / non-tabular scalar read into an R cell now
  warns that the value is flattened into a `data.frame` (the Arrow shape
  metadata can't round-trip into R) instead of changing shape silently
  (#107).
- macOS / Linux + Python 3.14 SQLite I/O flake in cache_warm tests gets
  one retry (`tests/conftest.py`); Iceberg `temp_warehouse` fixture
  disposes its catalog engine before yield to close the related flake.

### Security

- **Phase A scorecard hygiene** - `SECURITY.md`, Dependabot config,
  least-privilege workflow permissions.
- **Phase C SHA pinning** - every GitHub Action across every workflow
  pinned to a 40-char commit SHA with the version annotation in a
  trailing comment. Docker base images (the shipped image + the
  df-cluster example) are pinned by `sha256` digest. A Dependabot
  `docker` ecosystem keeps both digests and Action SHAs current via
  weekly group PRs.
- **Token-permission least privilege** - `docs.yml` and `release.yml`
  default to read-only, escalating to `contents: write` only in the
  single job that pushes the rendered site (mike → gh-pages) or creates
  the GitHub Release.
- WS upgrade owner-gating closes the cross-session-read path noted
  above.

### Compatibility

- **Cache:** non-breaking for Python-only notebooks. `compute_lockfile_hash`
  was extended to fold `renv.lock`, but the extension is a no-op when
  the file is absent (every Python-only notebook gets byte-identical
  hash output).
- **WS protocol:** the new `MessageType` extraction is purely a
  refactor - frame strings are unchanged. The new reconnect-grace
  - per-cell-watchdog frames are additive; clients that ignore unknown
    frames continue to work.
- **REST API:** unchanged.
- **Wheel ABI:** still `abi3-py312` (one wheel per platform covers 3.12+).
- **Python deps:** no breaking changes; R support is fully optional
  (Python-only users don't need R installed).

## 0.1.0 - 2026-05-20

First stable release of Strata Notebook. The package is published on
PyPI as `strata-notebook`; the Python module is imported as `strata`.
Wheels ship for Linux (x86_64, aarch64), macOS (x86_64, arm64), and
Windows (x86_64) and are abi3-compatible from Python 3.12 through 3.14.

Strata refuses to start outside a uv-managed Python environment;
`uv tool install strata-notebook` is the canonical install path,
with `uv add strata-notebook` for project-style installs. `pip
install` into a hand-rolled `python -m venv` is rejected by the
startup guard. The notebook app boots via `strata-notebook` (or
`python -m strata`); `strata-worker` boots a remote worker; and
`strata run | export | import` covers headless notebook tooling.

### Added

#### Notebook UI and lifecycle

- notebook home / create / open flows with recent-notebook tracking
- notebook rename, delete, duplicate, and management improvements
- per-notebook Python environments (managed by `uv`) with status, sync,
  import / export, and async environment jobs
- Python-version selection in the new-notebook flow
- inline cell display outputs: PNG images, markdown, `display(...)` side
  effects, `plt.show()` / `Figure.show()`, ordered multiple visible outputs
  per cell
- markdown cells for prose / documentation
- timing instrumentation and a browser benchmark for create / open flows

#### SQL cells

- SQL cell language with `# @sql connection=<name>` annotation, named-bind
  parameters resolved from upstream cells, and an Arrow-IPC artifact
  produced per query
- per-driver `DriverAdapter` Protocol with capability flags (per-table
  freshness, snapshot support, separate probe connection requirement)
- five built-in driver adapters:
  - **PostgreSQL** via ADBC, freshness via `pg_stat_user_tables`
  - **SQLite** via ADBC, freshness via `PRAGMA data_version` /
    `schema_version`, read-only via URI `mode=ro` plus `PRAGMA query_only`
  - **Snowflake** via ADBC, URI-as-identity, runtime schema resolution,
    `write_role` for read / write principal split
  - **BigQuery** via ADBC, credentials principal in identity, ambient-ADC
    sentinel, notebook-relative credential paths, `write_credentials_path`
    for read / write principal split
  - **DuckDB** (embedded) via the native DuckDB DBAPI, layered RO
    enforcement (file flag + cursor-level `BEGIN TRANSACTION READ ONLY`)
- write cells via `# @sql write=true`, with per-statement status tables
- `# @cache fingerprint | forever | session | ttl=N | snapshot` policies
- `# @after <cell>` ordering-only DAG annotation
- Connections panel + REST API for managing `[connections.<name>]` blocks,
  with literal auth values blanked on disk during the write round-trip
- schema-discovery sidebar enumerating tables and columns visible through
  each connection
- `sql_orders_report` example notebook demonstrating a five-cell SQL pipeline

#### Module export and cross-cell library code

- cells that mix runtime work and library code (defs, classes, literal
  constants) can now share the library code across cells; the planner
  slices the cell's AST, keeps the shareable parts, and validates the
  slice with `symtable` so each kept def / class is self-contained
- `module_export_blocked` diagnostic surfaces pre-flight on cell open and
  names the specific function and unresolved variable
- `from __future__ import annotations` correctly relaxes cross-cell
  type-hint references (PEP 563 stringifies annotations, so the
  free-variable check drops them)
- module-level globals written from inside a function are detected
- comprehension elements walk with loop targets locally scoped
- Python 3.14 / PEP 749 deferred-annotation behavior: annotation references
  go through an explicit AST walk so the cross-cell check is consistent
  across `symtable`'s version-dependent free-variable reporting
- `library_cells` example notebook walking through cross-cell library code

#### Deployment

- local service-mode demo stack, smoke script, and deployment guide
- Fly-hosted notebook defaults use persistent notebook storage and a
  larger auto-extending volume configuration
- Docker builds reuse uv and Cargo caches more effectively for faster
  local iteration

#### Release infrastructure

- `pip install strata-notebook` / `uv add strata-notebook` (the bare
  `strata` name on PyPI was held by an unrelated config framework)
- wheel ships the frontend SPA bundled at `strata/_frontend/`, so
  `strata-notebook` works out of the box without a separate frontend build
- abi3-py312 wheel format - one wheel per platform covers Python 3.12+
- tag-driven release workflow with TestPyPI auto-publish and
  PyPI publish gated by a protected GitHub Environment
- post-build wheel smoke test (`wheel-test` job) installs the Linux
  x86_64 wheel into a fresh uv venv, exercises console scripts and
  `/health`, asserts the bundled SPA is served at `/`, and runs the
  matrix against Python 3.12 / 3.13 / 3.14 - packaging bugs fail
  the run before the artifact reaches the index

### Changed

- markdown rendering uses `markdown-it` + `DOMPurify` rather than a
  hand-rolled renderer, with consistent output between in-place cell
  preview and `Markdown(...)` display outputs
- docs split into separate Strata Core and Strata Notebook quickstarts;
  the root README is an umbrella landing page
- notebook create bootstraps the initial environment asynchronously,
  making first open substantially faster
- notebook open / create flows reuse prefetched state and lazy-load
  secondary panels to reduce perceived latency
- add-cell UI replaces per-type buttons with a unified menu
- write-cell status table preserves per-statement rowcounts and is no
  longer truncated to a default cap
- connection-editor UI fixed for round-trip fidelity (auth blanking,
  driver-specific extras, theme correctness) and dark-mode parity

### Fixed

- service-mode session discovery / reconnect policy and related UX
  regressions
- reconnect metadata loss for remote execution state
- run-all only executing the first cell
- missing-package install UX in the cell output area
- local service-mode browser routing and notebook creation flow
- relative connection paths now resolve against the notebook directory,
  not the server CWD
- recent-notebook list is server-validated on home-page load so deleted
  notebooks no longer land the user on a "session not found" toast; a
  Clear button next to the section title wipes the local list without
  touching on-disk notebooks
- `update_notebook_connections` is now idempotent when no `[connections]`
  block exists and the request is empty - saves with no change no longer
  churn `updated_at` or rewrite the on-disk TOML shape (invariant 6)
- timing-based perf assertion in `test_concurrent_scans_dont_block_each_other`
  replaced with a structural correctness check (no more CI flakes from
  runner load)

### Security

- read-only enforcement for SQL cells is layered (file-handle flag +
  session-level guard) rather than SQL-text keyword filtering - a SQL
  cell cannot write to the database regardless of how the connection
  was specified
- BigQuery / Snowflake adapters route reads and writes through different
  principals when configured (`write_credentials_path`, `write_role`),
  with `read_only` kwarg on `canonicalize_connection_id` so changing the
  write principal does not invalidate read-cell caches

## 0.1.0a2 - 2026-05-20

Third release-validation dry-run. Four changes from `0.1.0a1`:

- **Wheel smoke-test job** added to the release workflow. After the
  five wheel matrix jobs finish, a new `wheel-test` job downloads the
  Linux x86_64 wheel, installs it into a fresh uv-managed venv, and
  exercises import + console scripts (`strata`, `strata-worker`) +
  server boot + `/health` + the served SPA at `/`. The TestPyPI
  publish job now depends on `wheel-test`, so a packaging bug fails
  the CI run before the artifact reaches the index. Catches the
  class of bug we hit on `0.1.0a0` (missing `packaging` dep would
  have been caught locally instead of in the smoke test we ran
  after the publish failed).
- **`GET /` assertion in the smoke test.** `server.py::_mount_frontend()`
  silently skips mounting the SPA when `src/strata/_frontend/index.html`
  is absent, so a wheel without the bundle would still pass `/health`.
  The smoke now also fetches `/` and asserts the response is the SPA
  index (grep for `<!doctype html`).
- **`abi3-py312` forward-compat matrix** on `wheel-test`. Same wheel
  is installed and smoke-tested against Python 3.12, 3.13, and 3.14
  via a job-level matrix. The release contract is "one wheel per
  platform covers 3.12+"; this validates it against every minor uv
  knows about.
- **`workflow_dispatch` recovery now checks out the tagged ref.**
  Previously the manual-rerun path checked out whatever branch the
  user dispatched from - if `main` had moved since the tag, the
  rebuilt wheels would have the tagged version label but `main`'s
  source. Now every checkout uses
  `${{ inputs.version }}` → `v${inputs.version}` for dispatch,
  falling back to `github.ref` for the tag-push path.

This alpha will **approve the PyPI gate** (unlike `a0` / `a1` which
rejected it) to validate the PyPI trusted-publisher config + the
GitHub Release creation job before claiming the stable `0.1.0` slot.

## 0.1.0a1 - 2026-05-19

Second release-validation dry-run. `0.1.0a0` uploaded all 5 platform
wheels to TestPyPI successfully but the sdist was rejected with
HTTP 400 ("License-File LICENSE does not exist in distribution
file") - maturin's sdist is built via `cargo package` rooted at
`rust/` and didn't pick up `LICENSE` and `README.md` from the repo
root. Added both to `[tool.maturin] include` with `format = ["sdist"]`
so they land in the archive matching the PEP 639 metadata.

The pipeline never published to PyPI on `0.1.0a0` because the
TestPyPI failure short-circuited the run. `0.1.0a1` is the retry
with the fix; no other changes from `0.1.0a0`.

## 0.1.0a0 - 2026-05-19

Release-validation dry-run. The first tagged release in the project's
history; exercises the full publish pipeline (multi-platform wheel
matrix, TestPyPI auto-publish, manually-gated PyPI publish) before
the stable 0.1.0 cut. The wheel content is identical to what 0.1.0
will ship; only the version label differs. Anyone installing
`strata-notebook==0.1.0a0` from PyPI will get a working install with
the feature surface planned for 0.1.0 (described above); the alpha
label exists so the version slot can be discarded if the dry-run
surfaces any release-pipeline bugs.

The first stable release is still planned as 0.1.0. See the section
above for the feature inventory; this dry-run aims to validate that
the inventory ships correctly.
