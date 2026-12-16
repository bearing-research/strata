"""Unit tests for ``harness.execute_batch``, which runs a sequence of cells in one process.

The function runs on a background thread and the test is the fake parent on two real
``os.pipe`` pairs; no subprocess.
"""

from __future__ import annotations

import os
import threading
from pathlib import Path
from typing import Any

import orjson
import pytest

from strata.notebook.harness import execute_batch

# Pipe / thread plumbing


def _read_frame(stream: Any) -> dict | None:
    """Read one length-line JSON frame from the harness."""
    line = stream.readline()
    if not line:
        return None
    return orjson.loads(line)


def _send_response(stream: Any, payload: dict) -> None:
    """Write one JSON response line to the harness."""
    stream.write(orjson.dumps(payload) + b"\n")
    stream.flush()


@pytest.fixture
def batch_pipes(tmp_path):
    """Yields (frame_r, frame_w, resp_r, resp_w, output_dir): two pipe pairs and a temp dir."""
    frame_r, frame_w = os.pipe()
    resp_r, resp_w = os.pipe()
    output_dir = tmp_path / "batch_out"
    output_dir.mkdir()

    frame_w_f = os.fdopen(frame_w, "wb")
    resp_r_f = os.fdopen(resp_r, "rb")
    frame_r_f = os.fdopen(frame_r, "rb")
    resp_w_f = os.fdopen(resp_w, "wb")

    yield frame_r_f, frame_w_f, resp_r_f, resp_w_f, output_dir

    for stream in (frame_w_f, resp_r_f, frame_r_f, resp_w_f):
        try:
            stream.close()
        except Exception:
            pass


def _run_in_thread(
    cells: list[dict],
    output_dir: Path,
    frame_w_f: Any,
    resp_r_f: Any,
    manifest: dict | None = None,
) -> tuple[threading.Thread, list[BaseException]]:
    errors: list[BaseException] = []

    def target() -> None:
        try:
            execute_batch(cells, output_dir, frame_w_f, resp_r_f, manifest or {})
        except BaseException as exc:
            errors.append(exc)
        finally:
            # Close the write end so the test thread's readline() returns
            # EOF once frames are drained.
            try:
                frame_w_f.close()
            except Exception:
                pass

    thread = threading.Thread(target=target)
    thread.start()
    return thread, errors


# Happy path


def test_batch_display_that_is_a_variable_reuses_its_payload(batch_pipes):
    """The batch path deduplicates the same way the single-cell path does.

    A cell ending in a bare consumed variable hands one object to both
    serialization loops; writing it twice is wasted work, and for a lazy or
    one-shot source the two writes disagree.
    """
    frame_r, frame_w, resp_r, resp_w, output_dir = batch_pipes

    cells = [
        {
            "cell_id": "c1",
            "source": "import pandas as pd\ndf = pd.DataFrame({'a': [1, 2, 3]})\ndf",
            "consumed_vars": ["df"],
            "env": {},
            "source_hash": "src-c1",
            "env_hash": "env",
        },
    ]

    thread, errors = _run_in_thread(cells, output_dir, frame_w, resp_r)

    frames: list[dict] = []
    while True:
        frame = _read_frame(frame_r)
        if frame is None:
            break
        frames.append(frame)
        if frame["type"] == "cache_check":
            _send_response(resp_w, {"cache_hit": False, "provenance_hash": "abc"})
        elif frame["type"] == "persist":
            _send_response(resp_w, {"ok": True, "uri": "strata://test/c1"})
        elif frame["type"] == "batch_end":
            break

    thread.join(timeout=5)
    assert not errors, f"harness raised: {errors!r}"

    persist = next(f["payload"] for f in frames if f["type"] == "persist")
    variable = persist["outputs"]["df"]
    display = persist["display_outputs"][0]

    assert display["file"] == variable["file"]
    assert not list((output_dir / "c1").glob("__display__*"))


def test_batch_runs_two_cells_with_cache_miss_then_persist(batch_pipes):
    """Two cells, both cache-miss, both succeed. Verify frame sequence
    and that serialized blobs land at output_dir/<cell_id>/{var}{ext}.
    """
    frame_r, frame_w, resp_r, resp_w, output_dir = batch_pipes

    cells = [
        {
            "cell_id": "c1",
            "source": "x = 41",
            "consumed_vars": ["x"],
            "env": {},
            "source_hash": "src-c1",
            "env_hash": "env",
        },
        {
            "cell_id": "c2",
            "source": "y = x + 1",
            "inputs": ["x"],
            "consumed_vars": ["y"],
            "env": {},
            "source_hash": "src-c2",
            "env_hash": "env",
        },
    ]

    thread, errors = _run_in_thread(cells, output_dir, frame_w, resp_r)

    frames: list[dict] = []
    while True:
        frame = _read_frame(frame_r)
        if frame is None:
            break
        frames.append(frame)
        if frame["type"] == "cache_check":
            _send_response(resp_w, {"cache_hit": False, "provenance_hash": "abc"})
        elif frame["type"] == "persist":
            _send_response(
                resp_w, {"ok": True, "uri": f"strata://test/{frame['payload']['cell_id']}"}
            )
        elif frame["type"] == "batch_end":
            break

    thread.join(timeout=5)
    assert not thread.is_alive(), "harness thread did not exit"
    assert not errors, f"harness raised: {errors!r}"

    types = [f["type"] for f in frames]
    assert types == [
        "cell_start",
        "cache_check",
        "persist",
        "cell_start",
        "cache_check",
        "persist",
        "batch_end",
    ], f"unexpected frame sequence: {types}"

    persist_c1 = next(
        f["payload"] for f in frames if f["type"] == "persist" and f["payload"]["cell_id"] == "c1"
    )
    assert "x" in persist_c1["outputs"]
    assert persist_c1["outputs"]["x"]["preview"] == 41

    persist_c2 = next(
        f["payload"] for f in frames if f["type"] == "persist" and f["payload"]["cell_id"] == "c2"
    )
    assert "y" in persist_c2["outputs"]
    assert persist_c2["outputs"]["y"]["preview"] == 42

    # Files on disk under per-cell subdirs.
    assert (output_dir / "c1" / persist_c1["outputs"]["x"]["file"]).exists()
    assert (output_dir / "c2" / persist_c2["outputs"]["y"]["file"]).exists()

    end_frame = frames[-1]
    assert end_frame["type"] == "batch_end"
    assert end_frame["payload"]["reason"] == "complete"


# Cell error mid-batch


def test_batch_ends_on_cell_error(batch_pipes):
    """Second cell raises; batch ends with cell_error reason and the
    third cell never starts.
    """
    frame_r, frame_w, resp_r, resp_w, output_dir = batch_pipes

    cells = [
        {
            "cell_id": "c1",
            "source": "x = 1",
            "consumed_vars": ["x"],
            "env": {},
        },
        {
            "cell_id": "c2",
            "source": "raise RuntimeError('boom')",
            "consumed_vars": [],
            "env": {},
        },
        {
            "cell_id": "c3",
            "source": "z = 99",
            "consumed_vars": ["z"],
            "env": {},
        },
    ]

    thread, errors = _run_in_thread(cells, output_dir, frame_w, resp_r)

    frames: list[dict] = []
    while True:
        frame = _read_frame(frame_r)
        if frame is None:
            break
        frames.append(frame)
        if frame["type"] == "cache_check":
            _send_response(resp_w, {"cache_hit": False, "provenance_hash": "abc"})
        elif frame["type"] == "persist":
            _send_response(resp_w, {"ok": True, "uri": "strata://test"})
        elif frame["type"] == "batch_end":
            break

    thread.join(timeout=5)
    assert not errors

    types = [f["type"] for f in frames]
    # c1 succeeds; c2 errors; c3 must NOT have a cell_start.
    assert "cell_start" in types
    assert types.count("cell_start") == 2, f"c3 must not start: {types}"
    cell_errors = [f for f in frames if f["type"] == "cell_error"]
    assert len(cell_errors) == 1
    assert cell_errors[0]["payload"]["cell_id"] == "c2"
    assert cell_errors[0]["payload"]["error"] == "RuntimeError: boom"
    assert "RuntimeError" in cell_errors[0]["payload"]["traceback"]

    end_frame = frames[-1]
    assert end_frame["type"] == "batch_end"
    assert end_frame["payload"]["reason"] == "cell_error"
    assert end_frame["payload"]["failed_cell_id"] == "c2"


# Cache hit


def _serve_hit_then_reader(frame_r, resp_w, staged_for_c2: dict, inputs_dir) -> list[dict]:
    """c1 a hit on x, every other cell a miss; c2 is sent *staged_for_c2*."""
    frames: list[dict] = []
    while True:
        frame = _read_frame(frame_r)
        if frame is None:
            break
        frames.append(frame)
        if frame["type"] == "cache_check":
            cell_id = frame["payload"]["cell_id"]
            if cell_id == "c1":
                _send_response(
                    resp_w,
                    {
                        "cache_hit": True,
                        "provenance_hash": "p1",
                        "cached_outputs": {"x": {"content_type": "json/object", "file": "x.json"}},
                        "cached_displays": [],
                    },
                )
            else:
                response: dict = {"cache_hit": False, "provenance_hash": "p2"}
                if cell_id == "c2":
                    response |= {"inputs": staged_for_c2, "inputs_dir": str(inputs_dir)}
                _send_response(resp_w, response)
        elif frame["type"] == "persist":
            _send_response(resp_w, {"ok": True, "uri": "strata://test"})
        elif frame["type"] == "batch_end":
            break
    return frames


def test_a_hit_loads_nothing_and_its_reader_gets_the_staged_value(batch_pipes, monkeypatch):
    """c1 is a hit on x, which c0 defined before it: c2 reads the stored x the parent
    stages for it, never c0's, and the hit itself deserializes nothing (#1828)."""
    from strata.notebook import harness

    frame_r, frame_w, resp_r, resp_w, output_dir = batch_pipes
    inputs_dir = output_dir.parent / "inputs"
    (inputs_dir / "c1").mkdir(parents=True)
    (inputs_dir / "c1" / "x.json").write_bytes(orjson.dumps(7))
    loads: list[tuple[str, str]] = []
    real_load = harness._deserialize_one

    def _spy(var_name, spec, base_dir):
        loads.append((var_name, spec["file"]))
        return real_load(var_name, spec, base_dir)

    monkeypatch.setattr(harness, "_deserialize_one", _spy)
    cells = [
        {"cell_id": "c0", "source": "x = 1", "consumed_vars": ["x"], "env": {}},
        {"cell_id": "c1", "source": "x = 41", "consumed_vars": ["x"], "env": {}},
        {
            "cell_id": "c2",
            "source": "y = x * 2",
            "inputs": ["x"],
            "consumed_vars": ["y"],
            "env": {},
        },
    ]

    thread, errors = _run_in_thread(cells, output_dir, frame_w, resp_r)
    staged = {"x": {"content_type": "json/object", "file": "c1/x.json"}}
    frames = _serve_hit_then_reader(frame_r, resp_w, staged, inputs_dir)
    thread.join(timeout=5)
    assert not errors

    persist_c2 = next(
        f["payload"] for f in frames if f["type"] == "persist" and f["payload"]["cell_id"] == "c2"
    )
    assert persist_c2["outputs"]["y"]["preview"] == 14
    assert loads == [("x", "c1/x.json")]


def test_a_hit_no_running_cell_reads_is_never_loaded(batch_pipes, monkeypatch):
    from strata.notebook import harness

    frame_r, frame_w, resp_r, resp_w, output_dir = batch_pipes
    loads: list[str] = []
    monkeypatch.setattr(
        harness, "_deserialize_one", lambda var_name, spec, base_dir: loads.append(var_name)
    )
    cells = [
        {"cell_id": "c1", "source": "x = 41", "consumed_vars": ["x"], "env": {}},
        {"cell_id": "c2", "source": "y = 2", "consumed_vars": ["y"], "env": {}},
    ]

    thread, errors = _run_in_thread(cells, output_dir, frame_w, resp_r)
    frames = _serve_hit_then_reader(frame_r, resp_w, {}, output_dir)
    thread.join(timeout=5)

    assert not errors
    assert frames[-1]["payload"] == {"reason": "complete"}
    assert loads == []


# Mount name save/restore


def test_display_capture_reinstalls_per_cell(batch_pipes):
    """Each cell needs its own DisplayCapture.

    ``install()`` uses ``setdefault``, so without a reinstall cell B's ``display(...)`` would
    land in cell A's capture.
    """
    frame_r, frame_w, resp_r, resp_w, output_dir = batch_pipes

    cells = [
        # ``display`` and ``Markdown`` are injected by ``DisplayCapture.install``;
        # no import needed.
        {
            "cell_id": "c1",
            "source": "display(Markdown('cell A'))\n",
            "consumed_vars": [],
            "env": {},
        },
        {
            "cell_id": "c2",
            "source": "display(Markdown('cell B'))\n",
            "consumed_vars": [],
            "env": {},
        },
    ]

    thread, errors = _run_in_thread(cells, output_dir, frame_w, resp_r)

    frames: list[dict] = []
    while True:
        frame = _read_frame(frame_r)
        if frame is None:
            break
        frames.append(frame)
        if frame["type"] == "cache_check":
            _send_response(resp_w, {"cache_hit": False, "provenance_hash": "p"})
        elif frame["type"] == "persist":
            _send_response(resp_w, {"ok": True, "uri": "strata://test"})
        elif frame["type"] == "batch_end":
            break

    thread.join(timeout=5)
    assert not errors

    persists = {p["payload"]["cell_id"]: p["payload"] for p in frames if p["type"] == "persist"}
    # Each cell produced exactly one display output; a display call landing on the
    # previous cell's orphaned capture would leave cell B's display_outputs empty.
    assert len(persists["c1"]["display_outputs"]) == 1, persists["c1"]["display_outputs"]
    assert len(persists["c2"]["display_outputs"]) == 1, persists["c2"]["display_outputs"]


def test_display_filenames_use_serializer_convention(batch_pipes):
    """Display outputs are named ``__display__N{ext}``, which ``_is_display_variable_name``
    recognizes; ``display_N`` would classify them as regular pickles.
    """
    frame_r, frame_w, resp_r, resp_w, output_dir = batch_pipes

    cells = [
        {
            "cell_id": "c1",
            "source": "display(Markdown('hello'))\n",
            "consumed_vars": [],
            "env": {},
        },
    ]

    thread, errors = _run_in_thread(cells, output_dir, frame_w, resp_r)

    frames: list[dict] = []
    while True:
        frame = _read_frame(frame_r)
        if frame is None:
            break
        frames.append(frame)
        if frame["type"] == "cache_check":
            _send_response(resp_w, {"cache_hit": False, "provenance_hash": "p"})
        elif frame["type"] == "persist":
            _send_response(resp_w, {"ok": True, "uri": "strata://test"})
        elif frame["type"] == "batch_end":
            break

    thread.join(timeout=5)
    assert not errors

    persist = next(p["payload"] for p in frames if p["type"] == "persist")
    assert persist["display_outputs"], "expected at least one display output"
    display_meta = persist["display_outputs"][0]
    # Filename must start with __display__ so the serializer treats it
    # as display content (not a regular pickle).
    assert display_meta["file"].startswith("__display__"), display_meta


def test_mount_name_save_restore(batch_pipes, tmp_path):
    """A cell-level mount must not clobber a pre-existing user variable
    with the same name: the cells after the mount-declaring one see the user value.
    """
    frame_r, frame_w, resp_r, resp_w, output_dir = batch_pipes

    mount_dir = tmp_path / "mounted"
    mount_dir.mkdir()

    cells = [
        {
            "cell_id": "c1",
            "source": "data = 'user value'",
            "consumed_vars": ["data"],
            "env": {},
        },
        {
            "cell_id": "c2",
            "source": "from pathlib import Path; saw_path = isinstance(data, Path)",
            "consumed_vars": ["saw_path"],
            "env": {},
        },
        {
            "cell_id": "c3",
            "source": "still_user = data",
            "inputs": ["data"],
            "consumed_vars": ["still_user"],
            "env": {},
        },
    ]

    thread, errors = _run_in_thread(cells, output_dir, frame_w, resp_r)

    frames: list[dict] = []
    while True:
        frame = _read_frame(frame_r)
        if frame is None:
            break
        frames.append(frame)
        if frame["type"] == "cache_check":
            # The mount comes with the cell's check, prepared just before it runs.
            mounts = (
                {"data": {"local_path": str(mount_dir), "mode": "ro"}}
                if frame["payload"]["cell_id"] == "c2"
                else {}
            )
            _send_response(
                resp_w, {"cache_hit": False, "provenance_hash": "p", "mount_manifest": mounts}
            )
        elif frame["type"] == "persist":
            _send_response(resp_w, {"ok": True, "uri": "strata://test"})
        elif frame["type"] == "batch_end":
            break

    thread.join(timeout=5)
    assert not errors

    # c2 saw `data` as a Path (the mount binding).
    persist_c2 = next(
        f["payload"] for f in frames if f["type"] == "persist" and f["payload"]["cell_id"] == "c2"
    )
    assert persist_c2["outputs"]["saw_path"]["preview"] is True

    # c3 saw `data` restored to "user value": the mount didn't leak.
    persist_c3 = next(
        f["payload"] for f in frames if f["type"] == "persist" and f["payload"]["cell_id"] == "c3"
    )
    assert persist_c3["outputs"]["still_user"]["preview"] == "user value"


# R-only artifact (RDS) input


def test_batch_surfaces_rds_input_as_its_readers_cell_error(batch_pipes):
    """An RDS input sent to a Python cell that runs is that cell's error, not
    subprocess_died, and the batch ends there."""
    frame_r, frame_w, resp_r, resp_w, output_dir = batch_pipes
    inputs_dir = output_dir.parent / "inputs"
    (inputs_dir / "u1").mkdir(parents=True)
    # Bytes are irrelevant: the dispatcher rejects on content_type.
    (inputs_dir / "u1" / "fit.rds").write_bytes(b"\x1f\x8b\x08\x00fakerds")
    staged = {"fit": {"content_type": "application/x-r-rds", "file": "u1/fit.rds"}}

    cells = [
        {"cell_id": "c1", "source": "x = 1", "consumed_vars": ["x"], "env": {}},
        {
            "cell_id": "c2",
            "source": "score = fit + 1",
            "consumed_vars": ["score"],
            "inputs": ["fit"],
            "env": {},
        },
        # Must not start once c2 errors.
        {"cell_id": "c3", "source": "y = 2", "consumed_vars": ["y"], "env": {}},
    ]

    thread, errors = _run_in_thread(cells, output_dir, frame_w, resp_r)

    frames: list[dict] = []
    while True:
        frame = _read_frame(frame_r)
        if frame is None:
            break
        frames.append(frame)
        if frame["type"] == "cache_check":
            response: dict = {"cache_hit": False, "provenance_hash": "abc"}
            if frame["payload"]["cell_id"] == "c2":
                response |= {"inputs": staged, "inputs_dir": str(inputs_dir)}
            _send_response(resp_w, response)
        elif frame["type"] == "persist":
            _send_response(resp_w, {"ok": True, "uri": "strata://test"})
        elif frame["type"] == "batch_end":
            break

    thread.join(timeout=5)
    assert not errors, f"execute_batch let the error escape: {errors}"

    types = [f["type"] for f in frames]
    assert types.count("cell_start") == 2, f"expected only c1+c2 to start, got: {types}"
    cell_errors = [f for f in frames if f["type"] == "cell_error"]
    assert len(cell_errors) == 1
    err_payload = cell_errors[0]["payload"]
    assert err_payload["cell_id"] == "c2"
    # Actionable text rather than NameError.
    assert "fit" in err_payload["error"]
    assert "saveRDS" in err_payload["error"]
    assert "data.frame" in err_payload["error"]
    assert frames[-1]["payload"] == {"reason": "cell_error", "failed_cell_id": "c2"}


def test_batch_injects_ambient_client(batch_pipes):
    """A ``strata_url`` in a batched cell injects the ambient ``strata`` client.

    The batch path is a separate injection site from single-cell and the warm pool. The
    client is excluded from outputs and closed on exit.
    """
    frame_r, frame_w, resp_r, resp_w, output_dir = batch_pipes

    cells = [
        {
            "cell_id": "c1",
            # NameError if strata is not injected in the batch path.
            "source": "client_type = type(strata).__name__",
            "consumed_vars": ["client_type"],
            "env": {},
            "strata_url": "http://127.0.0.1:8765",
            "source_hash": "src-c1",
            "env_hash": "env",
        },
    ]

    thread, errors = _run_in_thread(cells, output_dir, frame_w, resp_r)

    frames: list[dict] = []
    while True:
        frame = _read_frame(frame_r)
        if frame is None:
            break
        frames.append(frame)
        if frame["type"] == "cache_check":
            _send_response(resp_w, {"cache_hit": False, "provenance_hash": "abc"})
        elif frame["type"] == "persist":
            _send_response(resp_w, {"ok": True, "uri": "strata://test/c1"})
        elif frame["type"] == "batch_end":
            break

    thread.join(timeout=5)
    assert not thread.is_alive(), "harness thread did not exit"
    assert not errors, f"harness raised: {errors!r}"

    cell_errors = [f for f in frames if f["type"] == "cell_error"]
    assert not cell_errors, f"strata not injected in batch path: {cell_errors}"

    persist = next(f["payload"] for f in frames if f["type"] == "persist")
    assert "client_type" in persist["outputs"]
    assert persist["outputs"]["client_type"]["preview"] == "StrataClient"
    # The injected client is an input, not a cell output.
    assert "strata" not in persist["outputs"]


def test_batch_warns_on_inplace_mutation_of_input(batch_pipes):
    """An in-place mutation of an upstream DataFrame warns in the cell's persist frame.

    Uses the aliased form (``alias = df; alias.loc[...] = ...``) that only runtime
    detection catches; a batch cannot recapture, so it warns.
    """
    frame_r, frame_w, resp_r, resp_w, output_dir = batch_pipes

    cells = [
        {
            "cell_id": "make",
            "source": "import pandas as pd\ndf = pd.DataFrame({'a': [1, 2, 3]})",
            "consumed_vars": ["df"],
            "references": [],
            "env": {},
            "source_hash": "src-make",
            "env_hash": "env",
        },
        {
            "cell_id": "mutate",
            "source": "alias = df\nalias.loc[0, 'a'] = 9",
            "inputs": ["df"],
            "consumed_vars": [],
            "references": ["df"],
            "env": {},
            "source_hash": "src-mutate",
            "env_hash": "env",
        },
    ]

    thread, errors = _run_in_thread(cells, output_dir, frame_w, resp_r)

    frames: list[dict] = []
    while True:
        frame = _read_frame(frame_r)
        if frame is None:
            break
        frames.append(frame)
        if frame["type"] == "cache_check":
            _send_response(resp_w, {"cache_hit": False, "provenance_hash": "abc"})
        elif frame["type"] == "persist":
            _send_response(resp_w, {"ok": True, "uri": "strata://test/x"})
        elif frame["type"] == "batch_end":
            break

    thread.join(timeout=5)
    assert not thread.is_alive(), "harness thread did not exit"
    assert not errors, f"harness raised: {errors!r}"

    persist_make = next(
        f["payload"] for f in frames if f["type"] == "persist" and f["payload"]["cell_id"] == "make"
    )
    persist_mutate = next(
        f["payload"]
        for f in frames
        if f["type"] == "persist" and f["payload"]["cell_id"] == "mutate"
    )

    assert persist_make["mutation_warnings"] == []
    warnings = persist_mutate["mutation_warnings"]
    assert len(warnings) == 1
    assert warnings[0]["var_name"] == "df"


def test_a_cells_inputs_load_under_its_env(batch_pipes, monkeypatch):
    """As in a single run: a library configured at import (jax and JAX_ENABLE_X64) reads
    the env of the cell that loads it, not the server's."""
    import os

    from strata.notebook import harness

    frame_r, frame_w, resp_r, resp_w, output_dir = batch_pipes
    inputs_dir = output_dir.parent / "inputs"
    (inputs_dir / "u1").mkdir(parents=True)
    (inputs_dir / "u1" / "x.json").write_bytes(b"1")
    seen: dict[str, str | None] = {}
    real_load = harness._deserialize_one

    def _record(var_name, spec, base_dir):
        seen[var_name] = os.environ.get("STRATA_BATCH_PROBE")
        return real_load(var_name, spec, base_dir)

    monkeypatch.setattr(harness, "_deserialize_one", _record)
    monkeypatch.delenv("STRATA_BATCH_PROBE", raising=False)
    cells = [
        {
            "cell_id": "c1",
            "source": "y = x + 1",
            "consumed_vars": ["y"],
            "inputs": ["x"],
            "env": {"STRATA_BATCH_PROBE": "1"},
        },
    ]

    thread, errors = _run_in_thread(cells, output_dir, frame_w, resp_r)
    while True:
        frame = _read_frame(frame_r)
        if frame is None:
            break
        if frame["type"] == "cache_check":
            staged = {"x": {"content_type": "json/object", "file": "u1/x.json"}}
            _send_response(
                resp_w,
                {
                    "cache_hit": False,
                    "provenance_hash": "abc",
                    "inputs": staged,
                    "inputs_dir": str(inputs_dir),
                },
            )
        elif frame["type"] == "persist":
            _send_response(resp_w, {"ok": True})
    thread.join(timeout=10)

    assert not errors, f"execute_batch raised: {errors}"
    assert seen == {"x": "1"}
    assert os.environ.get("STRATA_BATCH_PROBE") is None, "the override must not leak"


def test_a_cells_sys_exit_ends_the_batch_as_its_error(batch_pipes):
    """Not the batch's process: the cell fails, as one that raised does."""
    frame_r, frame_w, resp_r, resp_w, output_dir = batch_pipes
    cells = [
        {
            "cell_id": "c1",
            "source": "import sys\nsys.exit(3)",
            "consumed_vars": [],
            "env": {},
        },
        {
            "cell_id": "c2",
            "source": "z = 99",
            "consumed_vars": ["z"],
            "env": {},
        },
    ]
    thread, errors = _run_in_thread(cells, output_dir, frame_w, resp_r)
    frames: list[dict] = []
    while True:
        frame = _read_frame(frame_r)
        if frame is None:
            break
        frames.append(frame)
        if frame["type"] == "cache_check":
            _send_response(resp_w, {"cache_hit": False, "provenance_hash": "abc"})
        elif frame["type"] == "batch_end":
            break
    thread.join(timeout=5)

    assert not errors
    cell_errors = [f["payload"] for f in frames if f["type"] == "cell_error"]
    assert [e["cell_id"] for e in cell_errors] == ["c1"]
    assert cell_errors[0]["error"] == (
        "RuntimeError: the cell exited with status 3, which stops it before its end"
    )
    assert frames[-1]["payload"]["reason"] == "cell_error"


def _closing_cells(closing: str) -> list[dict]:
    """c1 replaces its client's close with *closing*; c2 runs after it."""
    base = {"env": {}, "env_hash": "env"}
    return [
        {
            **base,
            "cell_id": "c1",
            "source": f"import sys\ndef close():\n    {closing}\nstrata.close = close\n",
            "consumed_vars": [],
            "strata_url": "http://127.0.0.1:9",
            "source_hash": "src-c1",
        },
        {**base, "cell_id": "c2", "source": "z = 99", "consumed_vars": ["z"], "source_hash": "s2"},
    ]


def _drive(batch_pipes, cells: list[dict]) -> tuple[list[dict], list[BaseException]]:
    frame_r, frame_w, resp_r, resp_w, output_dir = batch_pipes
    thread, errors = _run_in_thread(cells, output_dir, frame_w, resp_r)
    frames: list[dict] = []
    while True:
        frame = _read_frame(frame_r)
        if frame is None:
            break
        frames.append(frame)
        if frame["type"] == "cache_check":
            _send_response(resp_w, {"cache_hit": False, "provenance_hash": "abc"})
        elif frame["type"] == "persist":
            _send_response(resp_w, {"ok": True, "uri": "strata://test/x"})
        elif frame["type"] == "batch_end":
            break
    thread.join(timeout=5)
    assert not thread.is_alive(), "harness thread did not exit"
    return frames, errors


def test_a_cells_exit_from_its_client_close_does_not_end_the_batch(batch_pipes):
    frames, errors = _drive(batch_pipes, _closing_cells("sys.exit(5)"))

    assert not errors, errors
    persisted = [f["payload"]["cell_id"] for f in frames if f["type"] == "persist"]
    assert persisted == ["c1", "c2"]


def test_an_interrupt_in_a_client_close_still_stops_the_batch(batch_pipes):
    frames, errors = _drive(batch_pipes, _closing_cells("raise KeyboardInterrupt"))

    assert [type(e) for e in errors] == [KeyboardInterrupt]
    assert "c2" not in [f["payload"].get("cell_id") for f in frames if f["type"] == "cell_start"]


def test_an_interrupt_in_a_client_close_still_restores_the_names_it_bound(batch_pipes):
    from strata.notebook import harness

    frame_r, frame_w, resp_r, resp_w, output_dir = batch_pipes
    cell = _closing_cells("raise KeyboardInterrupt")[0]
    namespace = {"strata": "the batch's own"}
    errors: list[BaseException] = []

    def run() -> None:
        try:
            harness._run_one_batched_cell(
                cell, namespace, output_dir, frame_w, resp_r, {}, {}, harness._StoredGlobals(), []
            )
        except BaseException as exc:
            errors.append(exc)
        finally:
            frame_w.close()

    thread = threading.Thread(target=run)
    thread.start()
    while (frame := _read_frame(frame_r)) is not None:
        if frame["type"] == "cache_check":
            _send_response(resp_w, {"cache_hit": False, "provenance_hash": "abc"})
        elif frame["type"] == "persist":
            _send_response(resp_w, {"ok": True, "uri": "strata://test/x"})
    thread.join(timeout=5)

    assert [type(e) for e in errors] == [KeyboardInterrupt]
    assert namespace["strata"] == "the batch's own"


def test_a_style_one_cell_uses_does_not_restyle_the_next(batch_pipes):
    """Cells in a batch share a process; each starts from matplotlib's first settings,
    as a cell run on its own does, so its figure does not depend on what ran before."""
    pytest.importorskip("matplotlib.pyplot")
    frame_r, frame_w, resp_r, resp_w, output_dir = batch_pipes

    def cell(cell_id: str, source: str) -> dict:
        return {
            "cell_id": cell_id,
            "source": source,
            "consumed_vars": [],
            "env": {"MPLBACKEND": "Agg"},
        }

    cells = [
        cell(
            "styled",
            "import matplotlib.pyplot as plt\nplt.style.use('strata')\n"
            "print(plt.rcParams['savefig.transparent'])\n",
        ),
        cell("plain", "import matplotlib\nprint(matplotlib.rcParams['savefig.transparent'])\n"),
    ]

    thread, errors = _run_in_thread(cells, output_dir, frame_w, resp_r)

    frames: list[dict] = []
    while True:
        frame = _read_frame(frame_r)
        if frame is None:
            break
        frames.append(frame)
        if frame["type"] == "cache_check":
            _send_response(resp_w, {"cache_hit": False, "provenance_hash": "p"})
        elif frame["type"] == "persist":
            _send_response(resp_w, {"ok": True, "uri": "strata://test"})
        elif frame["type"] == "batch_end":
            break

    thread.join(timeout=5)
    assert not errors

    stdout = {
        f["payload"]["cell_id"]: f["payload"]["stdout"] for f in frames if f["type"] == "persist"
    }
    assert stdout == {"styled": "True\n", "plain": "False\n"}


@pytest.fixture
def agg_pyplot():
    """pyplot on Agg, as a harness on a machine without a display has it: the batch runs
    in a thread here, where a GUI backend (macOS's default) cannot make a figure."""
    plt = pytest.importorskip("matplotlib.pyplot")
    backend = plt.get_backend()
    plt.switch_backend("Agg")
    yield
    plt.switch_backend(backend)


def _figure_cell(cell_id: str, source: str, inputs: list[str] | None = None) -> dict:
    return {
        "cell_id": cell_id,
        "source": "import matplotlib.pyplot as plt\n" + source,
        "consumed_vars": ["ax", "axd"],
        "inputs": inputs or [],
        "env": {},
    }


def _displays(frames: list[dict]) -> dict[str, list[str]]:
    return {
        f["payload"]["cell_id"]: [d["content_type"] for d in f["payload"]["display_outputs"]]
        for f in frames
        if f["type"] == "persist"
    }


def test_each_cell_in_a_batch_shows_its_own_figures(batch_pipes, agg_pyplot):
    """As Jupyter's inline backend: a figure left open is shown when its cell ends and
    closed, so a later cell's ``plt.show()`` shows only its own (#1870)."""
    pytest.importorskip("matplotlib.pyplot")
    cells = [
        _figure_cell("unshown", "fig, ax = plt.subplots()\nax.plot([1, 2, 3])\nprint('-')\n"),
        _figure_cell("shown", "fig2, ax2 = plt.subplots()\nax2.plot([3, 2, 1])\nplt.show()\n"),
        _figure_cell("pyplot", "plt.plot([1, 2])\nprint('-')\n"),
        _figure_cell("again", "plt.plot([2, 1])\nplt.show()\nprint(plt.get_fignums())\n"),
        _figure_cell("none", "plt.show()\n"),
    ]
    frames, errors = _drive(batch_pipes, cells)

    assert not errors, errors
    assert _displays(frames) == {
        "unshown": ["image/png"],
        "shown": ["image/png"],
        "pyplot": ["image/png"],
        "again": ["image/png"],
        "none": [],
    }
    persists = {f["payload"]["cell_id"]: f["payload"] for f in frames if f["type"] == "persist"}
    # The figures before it were closed: its plot made a figure of its own.
    assert persists["again"]["stdout"] == "[1]\n"


@pytest.mark.parametrize(
    ("made", "drawn"),
    [
        ("fig, ax = plt.subplots()\n", "ax.set_title('t')\n"),
        ("fig, axd = plt.subplot_mosaic('AB')\n", "axd['A'].set_title('t')\n"),
        ("fig, _ = plt.subplots()\nax = {'q1': {'main': fig}}\n", "ax['q1']['main'].clf()\n"),
    ],
    ids=["axes", "mosaic", "nested"],
)
def test_a_cell_in_a_batch_shows_a_figure_it_draws_on(batch_pipes, agg_pyplot, made, drawn):
    """As it would run alone, where loading the figure puts it back into pyplot."""
    pytest.importorskip("matplotlib.pyplot")
    read = "axd" if "axd" in made else "ax"
    cells = [
        _figure_cell("maker", made + "print('-')\n"),
        _figure_cell("reader", drawn + "plt.show()\n", inputs=[read]),
    ]
    frames, errors = _drive(batch_pipes, cells)

    assert not errors, errors
    assert _displays(frames) == {"maker": ["image/png"], "reader": ["image/png"]}


def test_a_cell_in_a_batch_that_only_reads_a_figure_has_not_changed_it(batch_pipes, agg_pyplot):
    """Closing it after the cell that made it leaves its stored form as it was."""
    pytest.importorskip("matplotlib.pyplot")
    cells = [
        _figure_cell("maker", "fig, ax = plt.subplots()\nax.plot([1, 2])\n"),
        _figure_cell("reader", "print(len(ax.lines))\n", inputs=["ax"]),
    ]
    frames, errors = _drive(batch_pipes, cells)

    assert not errors, errors
    reader = next(
        f["payload"]
        for f in frames
        if f["type"] == "persist" and f["payload"]["cell_id"] == "reader"
    )
    assert reader["stdout"] == "1\n"
    assert reader["mutation_warnings"] == []


@pytest.mark.parametrize(
    "drawn",
    ["import os\nfig.savefig(os.devnull, format='png')\n", "plt.tight_layout()\nplt.show()\n"],
    ids=["renders-it", "through-pyplot"],
)
def test_a_cell_in_a_batch_has_a_figure_it_reads_as_it_would_alone(batch_pipes, agg_pyplot, drawn):
    """Open and current, as loading it puts it back, and not changed by being so."""
    pytest.importorskip("matplotlib.pyplot")
    cells = [
        _figure_cell("maker", "fig, ax = plt.subplots()\nax.plot([1, 2])\n"),
        _figure_cell("reader", drawn + "print(plt.gcf() is fig)\n", inputs=["fig"]),
    ]
    frames, errors = _drive(batch_pipes, cells)

    assert not errors, errors
    reader = next(
        f["payload"]
        for f in frames
        if f["type"] == "persist" and f["payload"]["cell_id"] == "reader"
    )
    assert reader["stdout"] == "True\n"
    assert reader["mutation_warnings"] == []
    shown = 1 if "show" in drawn else 0
    assert [d["content_type"] for d in reader["display_outputs"]] == ["image/png"] * shown


class _Lazy:
    """A proxy whose ``__class__`` cannot be read, as a lazy object's may fail to load."""

    @property
    def __class__(self):  # type: ignore[override]
        raise RuntimeError("not loaded")


@pytest.mark.parametrize(
    "inputs",
    [
        lambda axs: [axs],
        lambda axs: [{"q": {"main": axs[0, 0]}}],
        lambda axs: [[str(i) for i in range(150_000)], axs],
        lambda axs: [{"x": _Lazy()}, axs],
    ],
    ids=["object-array", "nested-dict", "after-a-large-input", "beside-a-proxy"],
)
def test_a_closed_figure_an_input_reaches_is_put_back(inputs):
    plt = pytest.importorskip("matplotlib.pyplot")
    from strata.notebook.display import runtime

    figure, axs = plt.subplots(2, 2)
    try:
        runtime.close_figures()
        assert plt.get_fignums() == []

        runtime.reopen_figures(inputs(axs))

        assert plt.gcf() is figure
    finally:
        plt.close("all")


def test_a_large_input_is_looked_through_only_so_far(monkeypatch):
    np = pytest.importorskip("numpy")
    plt = pytest.importorskip("matplotlib.pyplot")
    from strata.notebook.display import runtime

    looked = []
    walked = runtime._walked
    monkeypatch.setattr(runtime, "_walked", lambda ref: looked.append(1) or walked(ref))
    column = np.array([str(i) for i in range(3 * runtime._WALK_LIMIT)], dtype=object)
    plt.figure()
    try:
        runtime.close_figures()

        runtime.reopen_figures([column])

        assert len(looked) <= runtime._WALK_LIMIT
    finally:
        plt.close("all")
