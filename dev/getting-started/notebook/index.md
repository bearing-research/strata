# Your first notebook

Strata Notebook is an interactive notebook with content-addressed
caching, automatic dependency tracking, and cascade execution. This
quickstart walks through a real three-cell pipeline, then surfaces
the distinctive features (prompt cells, cascade, cache hits) on top
of it.

This is the **web UI** quickstart - you drive the notebook in a
browser. The same notebook can also be driven by a
[coding agent](https://bearingresearch.com/strata/dev/notebook/agent/) or watched live from a
[terminal](https://bearingresearch.com/strata/dev/notebook/tui/).

![The Strata notebook UI: two named Python cells, load and summarize, each with
its source and an interactive table of results, the outline on the left, the
Notebook settings rail collapsed on the right, and a bottom drawer showing the DAG of load, summarize
and plot with per-cell timings.](https://bearingresearch.com/strata/dev/assets/notebook-anatomy-light.png#only-light)
![The Strata notebook UI: two named Python cells, load and summarize, each with
its source and an interactive table of results, the outline on the left, the
Notebook settings rail collapsed on the right, and a bottom drawer showing the DAG of load, summarize
and plot with per-cell timings.](https://bearingresearch.com/strata/dev/assets/notebook-anatomy-dark.png#only-dark)

The pipeline below is the one in that screenshot.

## 1. Take the tutorial

Strata ships sample notebooks that run without an API key, so there is nothing to clone.
Start with the two-minute one on what the cache saves.

=== "uv (recommended)"

    Install the CLI from PyPI into a tool environment of its own, then
    open the tutorial:

    ```bash
    uv tool install "strata-notebook[mcp,tui]"
    strata tutorial caching
    ```

    Open the URL it prints. Requires [uv](https://docs.astral.sh/uv/);
    pipx, pip and conda work too ([Install](https://bearingresearch.com/strata/dev/getting-started/installation/)).

    The `mcp` and `tui` extras are for `strata agent` and `strata watch`
    (see [What's next](#whats-next)); the web UI needs neither. SQL
    cells need the `sql` extra plus a driver extra for each database,
    for example
    `uv tool install "strata-notebook[mcp,tui,sql,sql-duckdb,sql-sqlite]"`;
    without it a notebook that holds a SQL cell does not open.

=== "Docker"

    From a clone of the repo:

    ```bash
    docker compose up -d --build
    ```

    The compose file runs Strata in personal mode (single-user,
    writes enabled). See [Docker deployment](https://bearingresearch.com/strata/dev/deployment/docker/)
    for details.

    Open [http://localhost:8765](http://localhost:8765) and pick
    **Open a sample** on the home page.

=== "From source (one-time setup)"

    Clone the repo, then install it and build the frontend:

    ```bash
    uv sync                      # Python deps + Strata, editable
    cd frontend && npm ci && npm run build && cd ..
    ```

    Then open the tutorial:

    ```bash
    uv run strata tutorial caching
    ```

    Open the URL it prints. The npm step above is one-time setup,
    not part of the recurring start command.

`strata tutorial caching` copies the sample into your storage directory under a fresh
name, so you can edit it freely. It uses the server on `:8765`, or starts one if none is
running and keeps it until you press ++ctrl+c++ (pass `--server` for another address).
The first open builds the copy's environment before it returns, so it takes a little
longer. `strata tutorial` alone lists the samples.

The rest of this page builds a pipeline of your own. Leave that server running. On later
sessions, start one with `strata-notebook` (`uv run strata-notebook` from source). Personal
mode is the default (single-user, writes enabled), so a local run needs no configuration.

## 2. Create a notebook

Click **New notebook** on the home page at
[http://localhost:8765](http://localhost:8765). Pick a name, a parent
directory under the notebook storage root, and a Python version.
Strata creates a directory containing `notebook.toml`, a per-notebook
`pyproject.toml`, and a `cells/` folder.

The notebook opens empty, with buttons for a first **Python**, **SQL**,
**Prompt** or **Markdown** cell. **+ Add cell** below them offers every
kind.

By default the storage root is `~/.strata/notebooks` - **not** the
directory you launched from - so new notebooks land there regardless of
your shell's working directory. To put them somewhere else (the current
directory is a common choice), start the server with `--notebook-dir`:

```bash
strata-notebook --notebook-dir .          # current directory
strata-notebook --notebook-dir ~/work/nb  # or any path
```

(or set `STRATA_NOTEBOOK_STORAGE_DIR`). The server prints the active
location on startup.

Each notebook gets its own Python environment, managed by `uv`, so
installing pandas in one notebook doesn't touch another. Everything
autosaves: source goes to `cells/` and diffs cleanly in git, no JSON
blobs in commits. Runtime state goes to `.strata/`, which the default
`.gitignore` keeps out.

### Cell types

The **+ Add cell** menu offers six kinds, and Python is the default.
A cell's kind is fixed when you create it - the kind shown in the cell
header is a label, not a picker - so to change one, delete the cell and
re-add it with the kind you want.

| Kind | What it's for |
| --- | --- |
| **Python** | Regular Python code. Most cells. |
| **SQL** | A SQL query against a declared connection. Connection name is an annotation; the result is a pyarrow Table available downstream. Needs the `sql` extra and a driver extra (see [Install](https://bearingresearch.com/strata/dev/getting-started/installation/)). |
| **R** | R code - stats and tidyverse. See [Cell kinds](https://bearingresearch.com/strata/dev/guides/cells/). |
| **Prompt** | LLM call as a DAG node. The body is a template with `{{ variable }}` substitution from upstream cells; the response is cached as an artifact like any other cell output. |
| **Widget** | A declarative control panel - one control per line (`alpha = slider(0, 1)`, plus number/dropdown/checkbox/text). Each control is an input downstream cells consume; with **⚡ Live** on, dragging one recomputes the cells that depend on it. |
| **Markdown** | Prose between cells. Rendered as HTML; not part of the DAG. |

Two more shapes are **annotations on a Python cell** rather than menu
entries - you add a Python cell and put the annotation on its first
line:

| Shape | Annotation |
| --- | --- |
| **Loop** | `# @loop max_iter=N carry=state` - re-runs the cell with `carry` threaded across iterations, one artifact per step. |
| **Variant** | `# @variant group name` - several cells share one DAG slot, for A/B-ing implementations of the same step. |

Library, mount, and worker shapes are annotation-driven too. See
[Cell kinds](https://bearingresearch.com/strata/dev/guides/cells/) for the full surface and
[Annotations](https://bearingresearch.com/strata/dev/reference/annotations/) for every annotation.

## 3. Walk through a pipeline

Three cells, one real DAG. We'll load the iris dataset, summarize
by species, and plot a scatter.

**Before typing**, open **Notebook settings** in the sidebar, then the
**Environment** panel, and add `scikit-learn`, `pandas`, and `matplotlib`. Each `uv add` runs
in the background and the notebook surfaces a sync banner while it's
working. Wait for the banner to clear before running the first cell.

!!! note "Display rendering"
    The output blocks below are shown as text for the doc. In the
    UI, DataFrames render in an interactive grid (page, sort, filter,
    and search over the full cached artifact, with CSV / Parquet
    export), matplotlib figures render as inline PNGs, prompt-cell
    responses render as structured JSON (when `@output_schema` is set)
    or markdown.

### Load the data

```python
# @name load
import time
import pandas as pd
from sklearn.datasets import load_iris

time.sleep(2)  # simulate the latency of a real fetch
iris = load_iris(as_frame=True)
df = iris.frame.copy()
df["species"] = pd.Categorical.from_codes(df["target"], iris.target_names)
feature_names = iris.feature_names
df.head()
```

```text title="Output"
   sepal length (cm)  sepal width (cm)  petal length (cm)  petal width (cm)  target species
0                5.1               3.5                1.4               0.2       0  setosa
1                4.9               3.0                1.4               0.2       0  setosa
2                4.7               3.2                1.3               0.2       0  setosa
3                4.6               3.1                1.5               0.2       0  setosa
4                5.0               3.6                1.4               0.2       0  setosa
```

The `# @name load` line labels the cell in the DAG view and its header; without
it, a cell is labelled by the variables it defines. See
[`@name`](https://bearingresearch.com/strata/dev/reference/annotations/python/#name).

Press ++shift+enter++. The first run pauses ~2 seconds (the simulated
fetch) and the DataFrame preview renders below the cell.

### Summarize by species

```python
# @name summarize
stats = df.groupby("species", observed=True)[feature_names].mean().round(2)
stats
```

```text title="Output"
            sepal length (cm)  sepal width (cm)  petal length (cm)  petal width (cm)
species
setosa                   5.01              3.43               1.46              0.25
versicolor               5.94              2.77               4.26              1.33
virginica                6.59              2.97               5.55              2.03
```

Strata reads this cell's AST, sees it references `df` and `feature_names`
from the loader, and wires an edge. The DAG view in the bottom
drawer (click **expand**) shows the dependency.

The outline on the left has a layer for each cell. Its height is the cell's
share of the run time and its fill is the cell's state; click one to go to the
cell.

### Plot

```python
# @name plot
import matplotlib.pyplot as plt

plt.style.use("strata")

fig, ax = plt.subplots(figsize=(6, 4))
for species, group in df.groupby("species", observed=True):
    ax.scatter(
        group["sepal length (cm)"],
        group["petal length (cm)"],
        label=str(species),
        alpha=0.7,
    )
ax.set_xlabel("Sepal length (cm)")
ax.set_ylabel("Petal length (cm)")
ax.legend()
fig
```

The matplotlib figure renders inline as a PNG. `plt.style.use("strata")`
is optional: it is a style that ships with Strata, with a transparent
background and grey text, so the chart reads on the light and the dark
theme. Without it, matplotlib draws its own white box.

## 4. Re-run for cache hits

Press ++shift+enter++ on the loader cell again. The 2-second pause
is gone, Strata returned the cached `df` instantly, and the cell
header shows a **cached** badge with what it saved. The right of the
header gives the load time ("loaded in 5ms" or similar).

The cache is content-addressed: the cache key is a hash of the
cell's source, its upstream artifacts, and the environment lockfile.
Re-running with the same three is a cache hit. No `@memoize`,
no manual invalidation, and the cached result is byte-identical to
what produced it the first time. The notebook keeps each cell's
current value plus its last 3 earlier ones
([`STRATA_NOTEBOOK_KEEP_SUPERSEDED_VERSIONS`](https://bearingresearch.com/strata/dev/reference/configuration/#notebook)),
so reverting a recent edit is a hit too and an older value is
computed again. A cell's console output is keyed by the same hash and
replayed with it, so even a cell that only `print`s and feeds nothing
downstream is cached. A cell that must always
run (a side effect, a live API call, a fresh random draw) opts out
with [`# @nocache`](https://bearingresearch.com/strata/dev/reference/annotations/python/#nocache).

## 5. Edit upstream, watch the cascade

Edit the loader, say, change `time.sleep(2)` to `time.sleep(1)`.
Strata re-analyzes the source and computes a new provenance hash, so
the loader's cached result no longer matches its source and the cell
flips **stale**. So do the summary and plot cells: they referenced
`df`, which is no longer the cached value. (Hover **Why stale?** on
any of them to see the reason: `source of "load" changed` on the loader,
`upstream "load" changed` on the others.)

Now press ++shift+enter++ on the plot cell. Strata walks back through
the stale upstream cells and runs loader → summary → plot in
topological order, with a live progress strip showing which cell is
executing. There is no confirmation step: cascades run automatically,
so running a cell always gives you a result computed from current
inputs.

![The same notebook after the loader is edited: the loader reads stale, with a
"Why stale?" pill and its old output dimmed under "Output from the previous
run", and all three cells are outlined in amber in the DAG below.](https://bearingresearch.com/strata/dev/assets/cascade-stale-light.png#only-light)
![The same notebook after the loader is edited: the loader reads stale, with a
"Why stale?" pill and its old output dimmed under "Output from the previous
run", and all three cells are outlined in amber in the DAG below.](https://bearingresearch.com/strata/dev/assets/cascade-stale-dark.png#only-dark)

Revert the edit (`time.sleep(1)` back to `time.sleep(2)`) and
re-run: every cell becomes a cache hit on the way through, no work
happens, the cascade short-circuits to milliseconds.

## 6. Add a prompt cell (optional)

Prompt cells are the most distinctive Strata feature beyond caching.
The body is a template; the response is a cached DAG node like any
other cell.

In the cell menu, click **+ Add cell** and pick **Prompt**. Paste
this in:

```text
# @model claude-sonnet-4-6
# @temperature 0.3
# @system You are a botanist describing distinguishing features of iris species.

Given these per-species feature means, write one sentence per
species describing its most distinguishing trait:

{{ stats }}
```

Hit ++shift+enter++. The `{{ stats }}` placeholder gets substituted
with the upstream DataFrame, the prompt goes to the configured LLM,
and the response is stored as an artifact keyed by `(template,
inputs, model config)`. Running again with the same upstream
`stats` and the same template is a cache hit, no second API call.

Needs `ANTHROPIC_API_KEY` (or another provider's key) configured in
the Runtime panel. See [Provider configuration](https://bearingresearch.com/strata/dev/guides/cells/prompt/#provider-configuration)
for provider setup and [Prompt cells](https://bearingresearch.com/strata/dev/guides/cells/prompt/#prompt-cells)
for the full annotation surface (`@output_schema`, `@validate_retries`).

## 7. Other display types

The cells above used trailing expressions for the DataFrame and
the matplotlib `Figure`. Other shapes you can put at the end of a
cell, or call from `display()`:

| Trailing expression | Renders as |
| --- | --- |
| pandas DataFrame / Series | Interactive grid: page, sort, filter, and search over the full cached artifact, with CSV / Parquet export. |
| matplotlib `Figure` | Inline PNG. `plt.style.use("strata")` gives it a transparent background that suits both themes. |
| PIL `Image` | Inline PNG. |
| dict / list / primitive | Fenced JSON block. |
| numpy ndarray | A one-line summary of its shape and dtype. |
| `Markdown("**hi**")` | The `Markdown` helper renders inline HTML. |
| plotly, altair, great_tables, anything with `_repr_html_` or `_repr_mimebundle_` | Its page, interactive, in a sandboxed frame sized to fit. Its script runs, but reaches nothing of the notebook. plotly and altair load their JavaScript from a CDN, so they need a network connection. |
| `Image.open(...)` | Rendered inline as PNG. Video and audio are not display types; store them as artifacts and open them outside the notebook. |

Use `display(x)` for **multiple** outputs in one cell (each call
adds a new render below the cell). For one trailing expression at
the end, no `display()` needed: the harness auto-displays it.

## Cell operations

| Action | How |
| --- | --- |
| Run cell | ++shift+enter++ or **Run** button in gutter |
| Add cell | **Add cell below** in the gutter, or **Add cell** in the header |
| Delete cell | **Delete cell** in the gutter |
| Duplicate cell | **Duplicate cell** in the gutter |
| Move cell | **Move up** / **Move down** in the gutter |
| Change cell kind | Not editable - delete and re-add with the new kind |
| Keyboard help | Press ++question++ |

A short cell's gutter shows its first action (Run, for a code cell) and **More
actions** (`⋯`); the other actions are in that menu.

## What's next

- [Use a coding agent](https://bearingresearch.com/strata/dev/notebook/agent/): hand this notebook to Claude Code and watch it build, in a browser or a terminal - one command sets it up
- [Agent scratchpad](https://bearingresearch.com/strata/dev/notebook/scratchpad/): the other way round - an agent working on something else using a notebook as **cached** throwaway compute instead of temp scripts; installs as a one-command plugin
- [Terminal viewer](https://bearingresearch.com/strata/dev/notebook/tui/) to watch this notebook live from a terminal with `strata watch ./my-notebook`
- [Concepts](https://bearingresearch.com/strata/dev/concepts/caching/) for how the DAG, caching, and cascade work
- [Cell kinds](https://bearingresearch.com/strata/dev/guides/cells/) for the full surface (Python, prompt, SQL, R, widget, markdown, loop, variant)
- [Annotations](https://bearingresearch.com/strata/dev/reference/annotations/) for `@worker`, `@mount`, `@loop`, and friends
- [Workers](https://bearingresearch.com/strata/dev/notebook/workers/) for `# @worker gpu-fly` and dispatching to remote compute
- [Coming from Jupyter](https://bearingresearch.com/strata/dev/notebook/import/) for `strata import nb.ipynb`
- [Export and import](https://bearingresearch.com/strata/dev/notebook/export/) for sharing a notebook as a single self-contained markdown or HTML file, or as a snapshot bundle (state and artifacts) that imports back
- [Environment](https://bearingresearch.com/strata/dev/notebook/environment/) for package management and Python versions
- [How Strata compares](https://bearingresearch.com/strata/dev/notebook/comparison/)
- [Keyboard shortcuts](https://bearingresearch.com/strata/dev/notebook/keyboard/)
