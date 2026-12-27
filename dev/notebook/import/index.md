# Coming from Jupyter

`strata import` converts a Jupyter `.ipynb` file into a Strata
notebook directory, or unpacks a [snapshot](#importing-a-snapshot) back
into one. Most of this page covers Jupyter. The result is a normal Strata notebook, same
DAG analysis, same artifact store, same execution model, that you
can open in the UI, run headlessly, edit, or export.

## What survives, what doesn't

Read this before you decide to import a particular notebook.

**What survives:**

- **Code and markdown cells**, in source order, including variable
  rebinding patterns like `df = df.dropna()` (Strata's DAG handles
  read-before-write correctly).
- **`;`-suppression** of the trailing display (Strata's harness
  auto-displays bare expressions; the converter detects `df;` and
  appends a `pass` so the display is skipped).
- **`%pip install`, `!pip install`, `%conda install`** - packages
  captured into the new notebook's `pyproject.toml`.
- **`%env`, `%set_env`** - translated to `# @env KEY=VAL` cell
  annotations, moved to the top of the cell so they apply.
- **`%run script.py`** - translated to `exec(Path(...).read_text())`.
- **`%%writefile`** - translated to `Path(...).write_text(...)`.
- **`%timeit`, `%time` (line form)** - the magic prefix and its
  options are dropped; the body keeps running.

Only a line that starts a statement is read as a magic or shell
escape: a `%` or `!` inside a string, a bracketed expression or a
backslash continuation stays Python. A magic that was the only
statement of an indented block leaves a `pass` behind.

**What you lose:**

- **All cell outputs.** Imported cells start blank; first run
  produces fresh outputs from the resolved environment. This is
  intentional - the whole point of content-addressed caching is to
  produce outputs from a known source + env, not to trust whatever
  was last serialized into the `.ipynb`.
- **Widgets** (`ipywidgets`, `tqdm.notebook`, custom display).
  Strata's display protocol covers DataFrames, plots, markdown,
  images - but interactive JS widgets don't survive.
- **`%matplotlib inline` / `notebook`.** Dropped. Strata captures
  figures via the display protocol automatically.
- **Raw cells.** Skipped entirely (counted in the import report).
- **`!shell` commands** other than `pip install`, and **`%%bash`,
  `%%sh`, `%%script` cells**. Dropped with a marker comment (a shell
  cell keeps its body as comments below the marker); assignment-form (`var = !cmd`) drops the command
  and stubs `var = []` so downstream code still parses. Restore
  manually with `subprocess.run(...)` if the escape was load-bearing.
- **Non-Python `%%` cell magics** (`%%R`, `%%ruby`, `%%javascript`,
  `%%html`, `%%latex`, `%%svg`, `%%markdown`). Dropped.
- **`%%sql`.** Dropped - convert by hand to a Strata
  [SQL cell](https://bearingresearch.com/strata/dev/guides/cells/sql/#sql-cells) if you want it back.
- **REPL-inspection magics** (`%who`, `%whos`, `%lsmagic`, `%history`,
  `%alias`, etc.). Dropped; no Strata equivalent.

Everything above is listed in the import report
(`<notebook_dir>/import_report.md`). Line magics with nothing to do in
Strata (`%matplotlib`, `%load_ext`, the REPL-inspection ones and the
rest of the drop rows in the [table below](#magic-translation-table))
are removed without a trace in the cell and listed under *Magics
translated*. Cell magics, shell commands and unrecognized magics leave
a `# strata: ...` marker comment where they were and are listed under
*Magics dropped* or *Shell commands dropped*.

## When to use it

- **You arrived from Jupyter** and want to try Strata on a notebook
  you already have. One command and you're working in Strata's model
  (content-addressed caching, explicit DAG, distributed workers,
  prompt cells, …) without rewriting from scratch.
- **You're picking up someone else's analysis** that lives as an
  `.ipynb` on GitHub or Kaggle. Import it once, iterate normally.
- **You're stress-testing Strata** against real-world notebooks:
  the import + corpus-runner combo is the validation harness Strata
  itself uses pre-release.

The import is **one-shot**, not a live sync. The `.ipynb` is treated
as input; the resulting notebook directory is the source of truth
from then on. There's no "save back to ipynb", that's a separate
[planned feature](#round-trip-back-to-ipynb).

## Usage

```bash
strata import <path/to/notebook.ipynb> [options]
```

### Options

| Flag         | Description                                                                                       |
| ------------ | ------------------------------------------------------------------------------------------------- |
| `--out <dir>` | Target notebook directory, used as typed. Defaults to a sibling directory named after the file's stem, lowercased with spaces as `_`. |
| `--check-deps` | After capturing dependencies, run `uv lock` to verify they resolve into a lockfile. |
| `--new-id` | For a [snapshot](#importing-a-snapshot): give the copy a notebook id of its own, even when the original's is not in use here. |

### Examples

```bash
# Side-by-side default: ./my_analysis.ipynb → ./my_analysis/
strata import my_analysis.ipynb

# Place the result elsewhere
strata import ~/Downloads/kaggle_titanic.ipynb --out ~/work/titanic

# Then open or run normally
strata-notebook --notebook-dir ~/work     # UI
strata run ~/work/titanic                       # headless
```

## REST

```
POST /v1/notebooks/import
Content-Type: multipart/form-data
```

| Field         | Type        | Description                                                                  |
| ------------- | ----------- | ---------------------------------------------------------------------------- |
| `file`        | file (required) | The `.ipynb` upload. Hard cap of 50 MB per request.                       |
| `name`        | string      | Override the notebook name. Defaults to the upload's filename stem.          |
| `parent_path` | string      | Override the storage location. Must lie inside the configured storage root. |

Returns the same notebook state shape as `POST /v1/notebooks/create`
plus an `import_report` field with the conversion details. On
malformed input, invalid JSON, non-nbformat structure, path
traversal in `name`, collision with an existing notebook, returns a
clean `400` or `409` with `detail` set. An upload over the cap is a
`413`.

## What the converter does

### Cell-by-cell, in source order

| Jupyter cell    | Strata cell                                                  |
| --------------- | ------------------------------------------------------------ |
| Markdown        | Markdown cell with the source verbatim                       |
| Code            | Python cell (after magic translation, see below)             |
| Code (R kernel) | R cell with the source verbatim                              |
| Raw             | Skipped; counted in the report                               |

A notebook whose kernel language is R (IRkernel) imports its code
cells as [R cells](https://bearingresearch.com/strata/dev/guides/cells/) as written: no magic, shell or `;`
translation and no dependency capture. Install the packages it loads
in system R or with renv.

Variable rebinding (`df = df.dropna()`, `df = df[df.col > 0]`, …)
is a first-class pattern. Strata's DAG analyser handles read-before-
write semantics correctly: the cell appears as both a producer
*and* a consumer of `df`, so the upstream edge is drawn and downstream
cells see the post-mutation view.

### `;`-display-suppression preserved

`df;` in Jupyter evaluates `df` but suppresses the auto-displayed
value. Strata's harness auto-displays the last bare expression too,
so the converter detects the trailing `;` (with or without an
adjacent comment) and appends a `pass` so the harness skips display.
The cell still runs. As in IPython, only a `;` that ends the last
statement counts: one inside a comment or a string does not.

### Magic translation table

Two dicts in `strata.notebook.jupyter_import`, `_LINE_MAGIC_TABLE`
and `_CELL_MAGIC_TABLE`. Adding a row extends support; rows can be:

| Magic | Action |
|---|---|
| `%matplotlib inline`, `%matplotlib notebook` | Dropped. Strata captures figures via the display protocol. |
| `%load_ext`, `%reload_ext`, `%autoreload`, `%config`, `%colors`, `%rerun` | Dropped. |
| `%capture`, `%xmode`, `%pdb`, `%debug`, `%tb` | Dropped. |
| `%who`, `%who_ls`, `%whos`, `%lsmagic`, `%magic`, `%history`, `%alias`, `%alias_magic` | Dropped (interactive REPL inspection has no Strata equivalent). |
| `%timeit`, `%time` (line form) | Magic and its options stripped, body kept. |
| `%pip install <pkgs>`, `!pip install <pkgs>`, `%conda install <pkgs>` | Packages captured into `pyproject.toml`. |
| `%env KEY=VAL`, `%set_env KEY=VAL` | Translated to a `# @env KEY=VAL` annotation at the top of the cell. |
| `%run script.py` | Translated to an `exec(Path("script.py").read_text())` (with a self-contained `Path` import). |
| `%%bash`, `%%sh`, `%%script` | Dropped; the body is kept as comments under a marker, so re-enabling it is a deliberate edit. |
| `%%writefile <path>`, `%%file <path>` | Translated to `Path(<path>).write_text(<body>)`. |
| `%%timeit`, `%%time`, `%%capture` | Recurse on body as plain code. |
| `%%javascript`, `%%js`, `%%html`, `%%latex`, `%%svg`, `%%markdown` | Dropped. Strata has no equivalent renderer. |
| `%%R`, `%%ruby`, `%%perl`, `%%cython`, `%%fortran`, `%%sql` | Dropped (non-Python languages and embedded SQL aren't auto-translatable; use Strata's SQL cell type for `%%sql` content). |
| Anything unrecognized | Dropped with a `# strata: unsupported magic '%<name>' dropped` comment at the original location (`unsupported cell magic '%%<name>'` for a cell magic). |

### `!shell` commands

Auto-running shell from an untrusted notebook is a real hazard
(stress-testing public Kaggle notebooks is a primary use case), so
the converter is conservative:

- **`!pip install pkg1 pkg2`**: packages captured to deps,
  source line removed.
- **`var = !cmd`** (assignment-form shell escape) command dropped,
  `var` stub-bound to `[]` so downstream code still parses. Restore
  manually with `subprocess.run(...)` if the shell escape matters.
- **Other `!cmd`**: dropped with a marker comment. Surfaces in the
  import report's *Shell commands dropped* section.
- **`%%bash`, `%%sh`, `%%script` cells**: dropped the same way, with
  the body kept as comments under the marker.

### Dependencies

Four sources, in priority order, earlier sources shadow later ones,
so a version-pinned spec from `requirements.txt` wins over a bare
inferred-from-imports entry:

1. Sibling `requirements.txt` next to the `.ipynb`, read as pip
   does: backslash continuations joined, inline `# comments` and
   options such as `--hash=...` dropped.
2. Sibling `pyproject.toml` next to the `.ipynb`.
3. `%pip install` / `!pip install` lines extracted from cells.
4. **Bare imports in cell source.** AST-walk each cell, collect
   top-level import names, filter stdlib (via `sys.stdlib_module_names`)
   and local sibling modules (anything that resolves to a `*.py` or
   `*/__init__.py` next to the notebook). Map import names to PyPI
   names via a small hand-maintained dict for common mismatches:
   `cv2 → opencv-python`, `sklearn → scikit-learn`, `PIL → Pillow`,
   `bs4 → beautifulsoup4`, `yaml → PyYAML`, `mpl_toolkits → matplotlib`,
   `pkg_resources → setuptools`, etc. A `google.cloud.<x>` import maps
   to its own `google-cloud-<x>` package (`from google.cloud import
   bigquery → google-cloud-bigquery`, `pubsub_v1 → google-cloud-pubsub`),
   except where the distribution is named differently
   (`google.cloud.sql.connector → cloud-sql-python-connector`,
   `secretmanager → google-cloud-secret-manager`,
   `devtools.cloudbuild_v1 → google-cloud-build`, and so on).
   Anything not in the
   dict is assumed to use the same name on PyPI (right ~95% of the
   time).

The combined set is deduped with PEP 503-normalized package names
(so `scikit-learn` and `scikit_learn` collapse to one entry) and
filtered to **PEP 508 specifiers only** (each is parsed as one):
`pyproject.toml`'s `dependencies` won't accept editable installs
(`-e .`), bare URLs (`git+https://…`), local paths, or a malformed
line. Skipped specs land in the import
report so you can address them by hand.

The deps are written to the new notebook's `pyproject.toml`. First
`uv sync` (which runs automatically when you open the notebook in
the UI, or when you invoke `strata run`) resolves them. The
importer doesn't call `uv add` itself, that's slow, networked, and
partial-failure-prone. In personal mode that sync builds any dependency
without a wheel, running its build code as you before any cell runs, so
read what an untrusted notebook installs first (see
[Environment](https://bearingresearch.com/strata/dev/notebook/environment/#how-it-works)).

## The import report

Every import writes `<notebook_dir>/import_report.md` and the same
content is returned inline on the REST response (`import_report.report_text`).

Sections appear only when relevant, a clean notebook with no magics,
no shell, and no deps produces a short report with just the counts.
Sections that surface when applicable:

- **Counts**: markdown / code cells, `;`-suppression instances,
  skipped cell types.
- **Magics translated**: list of every magic the converter rewrote
  or absorbed, including the no-op line magics it removed without a
  marker (`%matplotlib`, `%load_ext`, `%who`, ...).
- **Magics dropped**: cell magics and unrecognized magics with no
  Strata equivalent, plus `%pip` / `%conda` other than `install` and
  `%env` / `%run` lines with nothing to act on; the source carries a marker comment where each one used to live.
- **Shell commands dropped**: `!cmd` lines (except `!pip install`)
  and shell cell magics that the converter removed.
- **Dependencies captured**: what landed in `pyproject.toml`,
  ready for `uv sync` to resolve.
- **Files and modules beside the notebook**: a relative path a cell
  reads (`pd.read_csv("data/x.csv")`, `open`, `np.load`, `os.listdir`,
  ...) that names something next to the `.ipynb`, and a helper module
  next to it that a cell imports. Cells run in the notebook's `work/`
  folder, and the `.ipynb`'s folder is not on `sys.path`, so both fail
  at run time as imported. Each line names its fix: the `# @mount` to
  add and the path to read through it, or the package to
  `uv add --editable`. `strata import` prints how many there are, and the
  REST response lists them in `import_report.beside_notebook`.
- **Warnings**: anything noteworthy; e.g. pip-only specs skipped
  for not being valid PEP 508.

## Limitations by design

- **No output preservation.** Imported cells start blank. Running
  the notebook through Strata produces fresh outputs from a known
  environment, which is exactly the signal the
  [corpus-runner stress test](#stress-testing-with-the-corpus-runner)
  is built to validate. Pre-loaded author outputs would mask
  execution incompatibilities.
- **No widgets.** `application/vnd.jupyter.widget-view+json`
  outputs go with every other output, and `%%javascript` cells are
  dropped like any renderer magic. Strata's display protocol doesn't
  model Jupyter's interactive widgets.
- **No round-trip back to `.ipynb`.** Tracked as a follow-up; out
  of scope for the import path itself.
- **Kaggle hard-coded paths.** Notebooks that reference
  `/kaggle/input/...` directly will fail on first run outside
  Kaggle. The path lives unchanged in the imported source; surface
  it in the report or rewrite by hand.

## Stress-testing with the corpus runner

The same `import_notebook` machinery the CLI and REST endpoint use
backs the corpus runner under `tests/notebook/test_jupyter_corpus.py`.
Five hand-crafted smoke fixtures get scored through:

```
parse:    can we read the .ipynb at all?
convert:  did jupyter_import produce a valid Strata notebook dir?
dag:      does the DAG build with no cycles / unbound references?
run:      does `strata run` complete with no exceptions?
artifact: do leaf cells produce non-empty artifacts?
```

The fast tier (`parse + convert + dag`) runs on every PR. The full
tier (`+ run + artifact`) is opt-in:

```bash
STRATA_CORPUS_RUN=1 uv run pytest tests/notebook/test_jupyter_corpus.py
```

The runner does a `uv sync` per fixture and a real `strata run`,
so it's slow (network) and intended for nightly schedules or
manual pre-release verification.

### Extended corpus + nightly CI

`tests/notebook/jupyter_corpus/extended.yaml` lists public `.ipynb`
URLs pinned to specific commit SHAs. The `jupyter-corpus` GitHub
Actions workflow fetches each one nightly (04:00 UTC) and runs it
through the same rubric. Failures are report-only, the workflow
uploads a junit XML artifact, doesn't gate other CI. The cache is
keyed by the manifest's content hash so once a URL has been
fetched it's served from disk on subsequent runs.

Anyone can trigger the workflow from the Actions tab via
`workflow_dispatch`. Adding a new entry: pick a stable repo, pin to
a commit SHA, run `STRATA_CORPUS_RUN=1 pytest -k <name>` locally to
verify the entry clears the bar you set, commit the manifest line.

## Round-trip back to `.ipynb`

Out of scope today. Tracked as a follow-up because preserving the
import-lossy parts (Jupyter outputs, widget metadata, original
magic text) would compromise the import itself.

## Importing a snapshot

A snapshot is the bundle `strata export <dir> --to snapshot` writes (or
`GET …/export?fmt=snapshot` serves): the committed files, the per-cell runtime
state, and the records and bytes of whichever artifacts were included. The
same verb reads it back, told apart by the file:

```bash
strata import analysis.ipynb        # Jupyter
strata import demo.snapshot.zip     # a snapshot → ./demo/
```

Over REST the same bundle is a multipart upload to
`POST /v1/notebooks/import-snapshot`, with the `file`, `name` and
`parent_path` fields of the Jupyter route and a 2 GiB cap. Either way, a
bundle whose files would expand to more than 16 GiB is refused before anything
is extracted, as is one where a file the import reads whole (`artifacts.json`,
`notebook.toml`, a cell, a lockfile, a console log) is over 16 MiB. Artifact and
fetched bytes are streamed, so they have no such limit.

What you get:

- **Carried cells are cache hits** before anything runs, with their outputs
  and console restored.
- **Fetched bytes come along with `include=all`**. A cell whose `@fetch` is
  pinned or `refetch=never` runs without reaching its URL. Each file must hash
  to the digest it is filed under, or the import is refused.
- **Cells the snapshot only described open idle**. They ran and their result is
  current; it just isn't here. With a team store configured, running one pulls
  it rather than recomputing, because the notebook computes the same provenance
  the snapshot recorded.
- **A notebook id already in use** under your storage root is replaced, and
  every artifact id and lineage edge that embeds it is rewritten. That way two
  copies of one notebook never share an id, which would collide as soon as both
  publish to a shared store. A copy living outside the storage root can't be
  seen, so it can't be detected: `strata import --new-id` replaces the id whatever
  is in use, for a copy that will share a store with the original.

The destination must be absent or empty. The import is built beside it and
moved into place only once it's complete. A failure partway leaves nothing
behind, and a retry works.

A bundle is a file somebody sent you, so its member names, cell ids, cell
files and artifact ids are checked before anything is written. One that names a
path outside the notebook is refused rather than unpacked. So is an artifact
record of the wrong shape (a state other than `ready` or `superseded`, a size
that is not a whole number, a lineage field that is not JSON), which the store
would otherwise keep and trip over later. The same rule holds
for any notebook you open: a `notebook.toml` whose cell `file` points outside
`cells/` (an absolute path, or one climbing out with `..`) is refused with an
error naming the cell, so a cloned notebook can't read or rewrite other files.
