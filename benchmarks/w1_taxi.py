#!/usr/bin/env python3
"""Time the dogfood W1 taxi notebook: build, edit, all hits, and plain Python.

Builds a fresh ten-cell notebook with the ``strata`` CLI, then times each step as
the wall clock of the whole command, ``--repeat`` times, alternating, after one
warm-up build:

- build: ``strata run --force --no-sync``
- edit: a new ``weekly["edit"] = n`` appended to the weekly cell, then ``strata run --no-sync``
- all hits: ``strata run --no-sync`` with nothing changed
- baseline: the notebook's ten cell files, as they are then, exec'd in order in one
  process of the notebook's venv

Every step must finish with every cell ok, the edit must rerun exactly three cells, the
all-hits run must hit all ten, and the notebook's report must equal plain Python's, or the
script fails. Prints one JSON object.

Usage:
    python benchmarks/w1_taxi.py --data tlc            # NYC TLC yellow taxi, Jan-Jun 2024
    python benchmarks/w1_taxi.py --data synthetic --rows 200000 --repeat 1
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

MONTHS = ["2024-01", "2024-02", "2024-03", "2024-04", "2024-05", "2024-06"]
TLC_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
# `clean`'s rows on the TLC files: a changed cell or data file shows here.
TLC_TRIPS = 19_662_601
EDITED_CELLS = {"weekly", "weekly_plot", "report"}

CELLS: dict[str, str] = {
    "config": """\
DATA_DIR = {data_dir!r}
MONTHS = ["2024-01", "2024-02", "2024-03", "2024-04", "2024-05", "2024-06"]
AIRPORT_ZONES = [1, 132, 138]
""",
    "raw": """\
import pandas as pd

raw = pd.concat(
    [pd.read_parquet(f"{DATA_DIR}/yellow_tripdata_{m}.parquet") for m in MONTHS],
    ignore_index=True,
)
""",
    "clean": """\
import pandas as pd

start = pd.Timestamp(MONTHS[0] + "-01")
end = pd.Timestamp(MONTHS[-1] + "-01") + pd.offsets.MonthBegin(1)
minutes = (raw["tpep_dropoff_datetime"] - raw["tpep_pickup_datetime"]).dt.total_seconds() / 60
clean = raw[
    (raw["tpep_pickup_datetime"] >= start)
    & (raw["tpep_pickup_datetime"] < end)
    & (raw["trip_distance"] > 0)
    & (raw["trip_distance"] < 200)
    & (raw["fare_amount"] >= 0)
    & (raw["total_amount"] >= 0)
    & (minutes > 0)
    & (minutes < 360)
].reset_index(drop=True)
clean["duration_min"] = (
    clean["tpep_dropoff_datetime"] - clean["tpep_pickup_datetime"]
).dt.total_seconds() / 60
""",
    # A numpy week, not `dt.to_period("W")`, which alone took 10 s on the TLC rows:
    # the cells stay cheap, so what is measured is Strata's overhead. numpy's weeks
    # start on Thursday (1970-01-01), so the shift makes them start on Monday.
    "weekly": """\
import numpy as np

monday = np.timedelta64(3, "D")
week = (clean["tpep_pickup_datetime"].to_numpy() + monday).astype("datetime64[W]") - monday
weekly = (
    clean.groupby(week)
    .agg(trips=("total_amount", "size"), revenue=("total_amount", "sum"),
         mean_fare=("fare_amount", "mean"), mean_distance=("trip_distance", "mean"))
    .reset_index(names="week")
)
""",
    "heatmap": """\
pickup = clean["tpep_pickup_datetime"]
heatmap = (
    clean.groupby([pickup.dt.dayofweek.rename("dow"), pickup.dt.hour.rename("hour")])
    .size()
    .unstack(fill_value=0)
)
heatmap.columns = [str(c) for c in heatmap.columns]
heatmap = heatmap.reset_index()
""",
    "airport": """\
airport = clean[
    clean["PULocationID"].isin(AIRPORT_ZONES) | clean["DOLocationID"].isin(AIRPORT_ZONES)
]
airport_summary = (
    airport.groupby("PULocationID")
    .agg(trips=("total_amount", "size"), mean_total=("total_amount", "mean"),
         mean_tip=("tip_amount", "mean"), mean_minutes=("duration_min", "mean"))
    .reset_index()
)
""",
    "weekly_plot": """\
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

fig, ax = plt.subplots(figsize=(8, 3))
ax.plot(weekly["week"].dt.strftime("%Y-%m-%d"), weekly["trips"])
ax.set_xticks(ax.get_xticks()[::4])
ax.set_title("Weekly yellow-taxi trips")
weekly_trips_png = "weekly.png"
fig.savefig(weekly_trips_png)
plt.close(fig)
""",
    "heatmap_peak": """\
peak = heatmap.set_index("dow").stack().idxmax()
peak_slot = {"dow": int(peak[0]), "hour": int(peak[1])}
""",
    "airport_tips": """\
airport_tip_rate = float(
    (airport_summary["mean_tip"] * airport_summary["trips"]).sum()
    / airport_summary["trips"].sum()
)
""",
    "report": """\
import json

report = {
    "trips": int(len(clean)),
    "revenue": round(float(clean["total_amount"].sum()), 2),
    "weeks": int(len(weekly)),
    "peak_slot": peak_slot,
    "airport_trips": int(airport_summary["trips"].sum()),
    "airport_mean_tip": round(airport_tip_rate, 3),
}
print(json.dumps(report))
""",
}

# Runs in the notebook's venv: the ten files in one namespace, then the report.
BASELINE = """\
import json, sys
ns = {}
for path in sys.argv[1:]:
    exec(compile(open(path).read(), path, "exec"), ns)
print(json.dumps(ns["report"]))
"""


def fetch_tlc(data_dir: Path) -> None:
    for month in MONTHS:
        target = data_dir / f"yellow_tripdata_{month}.parquet"
        if not target.exists():
            partial = target.with_suffix(".part")
            urllib.request.urlretrieve(TLC_URL.format(month=month), partial)
            partial.rename(target)


def write_synthetic(data_dir: Path, rows: int) -> int:
    """Parquet files with the TLC columns the cells read, random values, about ``rows`` in
    all; returns how many."""
    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq

    rng = np.random.default_rng(0)
    per_month = max(rows // len(MONTHS), 1)
    for month in MONTHS:
        start = np.datetime64(f"{month}-01T00:00:00", "us")
        span = np.timedelta64(28 * 24 * 3600, "s").astype("timedelta64[us]")
        pickup = start + (rng.random(per_month) * span.astype(np.int64)).astype("timedelta64[us]")
        minutes = rng.exponential(15, per_month)
        dropoff = pickup + (minutes * 60e6).astype("timedelta64[us]")
        fare = rng.gamma(2, 9, per_month)
        tip = fare * rng.uniform(0, 0.3, per_month)
        table = pa.table(
            {
                "VendorID": rng.integers(1, 3, per_month, dtype=np.int32),
                "tpep_pickup_datetime": pickup,
                "tpep_dropoff_datetime": dropoff,
                "passenger_count": rng.integers(1, 5, per_month).astype(np.float64),
                "trip_distance": rng.exponential(3, per_month),
                "PULocationID": rng.integers(1, 266, per_month, dtype=np.int32),
                "DOLocationID": rng.integers(1, 266, per_month, dtype=np.int32),
                "payment_type": rng.integers(1, 5, per_month, dtype=np.int64),
                "fare_amount": fare,
                "tip_amount": tip,
                "total_amount": fare + tip + 3.5,
            }
        )
        pq.write_table(table, data_dir / f"yellow_tripdata_{month}.parquet")
    return per_month * len(MONTHS)


def strata(*args: str, cwd: Path | None = None) -> str:
    done = subprocess.run(
        [sys.executable, "-m", "strata.cli", *args],
        cwd=cwd,
        capture_output=True,
        text=True,
    )
    if done.returncode != 0:
        raise SystemExit(f"strata {' '.join(args)} failed:\n{done.stdout}\n{done.stderr}")
    return done.stdout


def build_notebook(parent: Path, data_dir: Path) -> tuple[Path, dict[str, str]]:
    """The notebook and each cell name's id."""
    created = json.loads(strata("new", "w1", "--parent", str(parent), "--format", "json"))
    notebook = Path(created["notebook_dir"])
    strata("dep", "add", str(notebook), "numpy", "pandas", "pyarrow", "matplotlib")
    sources = parent / "cells"
    sources.mkdir()
    ids: dict[str, str] = {}
    for index, (name, code) in enumerate(CELLS.items(), 1):
        path = sources / f"{index:02d}_{name}.py"
        path.write_text(code.format(data_dir=str(data_dir)) if name == "config" else code)
        added = json.loads(
            strata("cell", "add", str(notebook), "--file", str(path), "--format", "json")
        )
        ids[name] = added["id"]
    return notebook, ids


def run(notebook: Path, *flags: str) -> tuple[float, dict]:
    start = time.perf_counter()
    out = strata("run", str(notebook), "--no-sync", "--format", "json", *flags)
    return time.perf_counter() - start, json.loads(out)


def cells_of(result: dict, names: dict[str, str]) -> dict[str, dict]:
    by_id = {cell["id"]: cell for cell in result["cells"]}
    return {
        name: {
            "status": by_id[cell_id]["status"],
            "cache_hit": bool(by_id[cell_id].get("cache_hit")),
            "duration_ms": by_id[cell_id].get("duration_ms"),
        }
        for name, cell_id in names.items()
    }


def check(step: str, cells: dict[str, dict]) -> None:
    failed = {name: c["status"] for name, c in cells.items() if c["status"] != "ok"}
    if failed:
        raise SystemExit(f"{step}: cells not ok: {failed}")
    ran = {name for name, c in cells.items() if not c["cache_hit"]}
    if step == "edit" and ran != EDITED_CELLS:
        raise SystemExit(f"edit reran {sorted(ran)}, expected {sorted(EDITED_CELLS)}")
    if step == "all_hits" and ran:
        raise SystemExit(f"all hits reran {sorted(ran)}")
    if step == "build" and len(ran) != len(CELLS):
        raise SystemExit(f"build ran {sorted(ran)}, expected all {len(CELLS)}")


def notebook_report(result: dict, names: dict[str, str]) -> dict:
    """What the notebook's ``report`` cell printed, in a run where it ran."""
    (cell,) = (c for c in result["cells"] if c["id"] == names["report"])
    return json.loads(cell["stdout"].strip().splitlines()[-1])


def baseline(notebook: Path, names: dict[str, str], work: Path) -> tuple[float, dict]:
    """The notebook's cell files as they are now, in order, in one process."""
    python = notebook / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    files = [str(notebook / "cells" / f"{cell_id}.py") for cell_id in names.values()]
    start = time.perf_counter()
    done = subprocess.run(
        [str(python), "-c", BASELINE, *files], cwd=work, capture_output=True, text=True
    )
    elapsed = time.perf_counter() - start
    if done.returncode != 0:
        raise SystemExit(f"baseline failed:\n{done.stderr}")
    return elapsed, json.loads(done.stdout.strip().splitlines()[-1])


def versions(notebook: Path) -> dict[str, str]:
    python = notebook / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    code = (
        "import json, sys, pandas, pyarrow; print(json.dumps({'python': sys.version.split()[0],"
        " 'pandas': pandas.__version__, 'pyarrow': pyarrow.__version__}))"
    )
    out = subprocess.run([str(python), "-c", code], capture_output=True, text=True, check=True)
    return json.loads(out.stdout)


def strata_commit() -> str | None:
    repo = Path(__file__).resolve().parent.parent
    done = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, capture_output=True, text=True, check=False
    )
    return done.stdout.strip() or None


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data", choices=["tlc", "synthetic"], required=True)
    parser.add_argument("--rows", type=int, default=1_000_000, help="synthetic rows in all")
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument(
        "--data-dir",
        type=lambda p: Path(p).expanduser().resolve(),
        help="where the data files are kept between runs, synthetic ones under synthetic/ "
        "(default: a temporary folder)",
    )
    args = parser.parse_args()
    if args.repeat < 1:
        parser.error("--repeat must be at least 1")

    with tempfile.TemporaryDirectory(prefix="w1-") as tmp:
        root = Path(tmp)
        data_dir = args.data_dir or root / "data"
        if args.data == "synthetic":
            # Never over the TLC files kept beside it.
            data_dir = data_dir / "synthetic"
        data_dir.mkdir(parents=True, exist_ok=True)
        if args.data == "tlc":
            fetch_tlc(data_dir)
            rows = None
        else:
            rows = write_synthetic(data_dir, args.rows)
        work = root / "baseline"
        work.mkdir()

        notebook, ids = build_notebook(root, data_dir)
        strata("run", str(notebook), "--force", "--format", "json")  # syncs, and warms up
        weekly = notebook / "cells" / f"{ids['weekly']}.py"
        weekly_source = weekly.read_text()

        times: dict[str, list[float]] = {"build": [], "edit": [], "all_hits": [], "baseline": []}
        runs: list[dict] = []
        reports: list[dict] = []
        for n in range(args.repeat):
            elapsed, result = run(notebook, "--force")
            check("build", cells := cells_of(result, ids))
            times["build"].append(elapsed)
            runs.append({"step": "build", "seconds": elapsed, "cells": cells})
            reports.append(notebook_report(result, ids))

            weekly.write_text(weekly_source + f'weekly["edit"] = {n}\n')
            elapsed, result = run(notebook)
            check("edit", cells := cells_of(result, ids))
            times["edit"].append(elapsed)
            runs.append({"step": "edit", "seconds": elapsed, "cells": cells})
            reports.append(notebook_report(result, ids))

            elapsed, result = run(notebook)
            check("all_hits", cells := cells_of(result, ids))
            times["all_hits"].append(elapsed)
            runs.append({"step": "all_hits", "seconds": elapsed, "cells": cells})

            elapsed, report = baseline(notebook, ids, work)
            times["baseline"].append(elapsed)
            runs.append({"step": "baseline", "seconds": elapsed})
            reports.append(report)

        # The notebook computes what plain Python does, every time.
        if any(report != reports[0] for report in reports):
            raise SystemExit(f"the reports differ: {reports}")
        if args.data == "tlc" and reports[0]["trips"] != TLC_TRIPS:
            raise SystemExit(f"clean has {reports[0]['trips']} rows, expected {TLC_TRIPS}")
        process_cpu_count = getattr(os, "process_cpu_count", None)
        print(
            json.dumps(
                {
                    "data": args.data,
                    "rows": rows,
                    "trips": reports[0]["trips"],
                    "median_seconds": {k: statistics.median(v) for k, v in times.items()},
                    "runs": runs,
                    "strata_commit": strata_commit(),
                    **versions(notebook),
                    "platform": platform.platform(),
                    "cpu_count": os.cpu_count(),
                    "usable_cpu_count": process_cpu_count() if process_cpu_count else None,
                },
                indent=2,
            )
        )


if __name__ == "__main__":
    main()
