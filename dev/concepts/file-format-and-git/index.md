# File format and git

## Notebook file format

Each notebook is a directory on disk:

```
my_notebook/
├── notebook.toml          # Stable config: ID, name, workers, mounts, env, ai
├── pyproject.toml         # Python dependencies (uv-managed)
├── uv.lock                # Locked dependencies
├── cells/
│   ├── a1b2c3d4.py        # Cell source files
│   ├── a1b2c3d4.toml      # Each cell's entry: language, order, overrides
│   ├── e5f6g7h8.py
│   └── e5f6g7h8.toml
├── work/                  # Gitignored: where cells run and write their files
└── .strata/               # Gitignored, runtime state, not committed
    ├── runtime.json           # Display outputs, provenance hashes, env metadata
    ├── console/               # Per-cell stdout/stderr ({cell_id}.json)
    ├── fetch/                 # The bytes each @fetch last read
    ├── tables/index.json      # The tables each cell's last good run read
    ├── reads/index.json       # The bytes each cell's last good run moved, per input
    ├── writes/index.json      # The files each cell's last good run wrote through rw mounts
    └── artifacts/
        ├── artifacts.sqlite   # Artifact metadata
        └── blobs/             # Serialized cell outputs
```

`notebook.toml` and `cells/` hold stable config you'd commit to git; `.strata/` holds runtime state that changes on every execution (display outputs, console snapshots, the last `uv sync` timestamp, per-cell provenance hashes).

`notebook.toml` defines the notebook's identity and its notebook-wide settings:

```toml
notebook_id = "f7bd9094-..."
name = "my_analysis"
created_at = 2026-04-12T10:31:00Z
```

Each cell's entry, `cells/<id>.toml`, says how it runs and where it sits:

```toml
# cells/a1b2c3d4.toml
file = "a1b2c3d4.py"
language = "python"
order = "a0"
```

`order` is a key that sorts between any two others, so adding or moving a cell writes
that cell's entry alone. See [`notebook.toml`](https://bearingresearch.com/strata/dev/reference/notebook-toml/#cellsidtoml-a-cells-entry).

## Version control

Strata notebooks are designed to live in git. Unlike Jupyter `.ipynb`
files, which co-mingle source, outputs, and execution counts in one
JSON blob and produce a multi-kilobyte diff every time a cell is
re-run, a Strata notebook is just a directory of plain text:

- **Cells are plain text files.** Python cells are `.py`, prompt cells
  `.prompt`, SQL cells `.sql`, R cells `.r`, markdown cells `.md` and
  widget cells `.widget`. Normal
  `git diff`, `git blame`, code review on a pull request, syntax highlighting in every IDE. Moving a cell
  edits one line of its entry, not a giant JSON re-serialize.
- **Adding a cell touches only that cell's files.** Its source and its
  entry (`cells/<id>.toml`) are new files, so two people who each add a
  cell on their own branch merge without a conflict, both cells in place.
  Nothing shared, such as an edit time, changes with them.
- **`notebook.toml` is the manifest.** Stable config only: workers,
  mounts, env, AI defaults, and the active variant per group
  (see [Variant Cells](https://bearingresearch.com/strata/dev/guides/cells/loops-and-variants/#variant-cells)). Reviewers see
  exactly what changed about the notebook's *shape*, not its execution
  history.
- **`.strata/` is gitignored.** Display outputs, console snapshots, the
  `uv sync` timestamp, per-cell provenance hashes, the artifact store:
  none of it touches commits. Re-running a cell never changes the tracked
  tree.
- **Secrets stay off disk.** Env keys matching `KEY`/`SECRET`/`TOKEN`/
  `PASSWORD`/`CREDENTIAL` are blanked before persisting, so the writer
  can't accidentally commit an API key. The name survives only when the
  block also holds a non-sensitive value; an `[env]` with nothing but
  blanked secrets is not written at all. An empty value for such a key is
  a placeholder, not an override: until you re-enter it, cells see the
  server's own value for that variable.
- **uv lockfile in committed config.** `pyproject.toml` + `uv.lock` pin
  the Python environment exactly the same way the rest of your repo
  does; collaborators get a reproducible environment from a fresh clone.

Put together: a Strata notebook commit shows *what changed about the
work*, not *what happened during the last run*.
