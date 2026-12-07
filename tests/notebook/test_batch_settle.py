"""A batched cell's outputs are renamed into the store and finalized off the harness's
path (#1717): the next cell runs while they are hashed and made durable."""

from __future__ import annotations

import asyncio
import threading
from pathlib import Path

import pytest

from strata.notebook import executor as executor_module
from strata.notebook.artifact_integration import NotebookArtifactManager
from strata.notebook.executor import CellExecutor
from tests.notebook.test_executor_batch import (
    _cell_spec,
    _make_session_with_cells,
    _populate_consumed_vars,
)

_CELLS = [("c1", "x = [1, 2, 3]\n"), ("c2", "y = x + [4]\n"), ("c3", "z = len(y)\n")]


def _batch(tmp_path: Path):
    session = _make_session_with_cells(tmp_path, _CELLS)
    specs = _populate_consumed_vars([_cell_spec(c, s) for c, s in _CELLS], session)
    return session, CellExecutor(session), specs


def _state(session, cell_id: str, var: str) -> str:
    uri = session.notebook_state.get_cell(cell_id).artifact_uris[var]
    artifact_id, version = uri.removeprefix("strata://artifact/").split("@v=")
    store = session.get_artifact_manager().artifact_store
    return store.get_artifact(artifact_id, int(version)).state


@pytest.mark.asyncio
async def test_the_next_cell_runs_before_the_outputs_before_it_are_final(tmp_path, monkeypatch):
    session, executor, specs = _batch(tmp_path)
    second = threading.Event()
    waited: list[bool] = []
    hash_blob = executor_module.hash_blob

    def held(store, artifact_id, version):
        if "_cell_c1_" in artifact_id:
            # Holds c1's outputs back until c2's code starts, which needs no wait of them.
            waited.append(second.wait(timeout=10))
        return hash_blob(store, artifact_id, version)

    monkeypatch.setattr(executor_module, "hash_blob", held)

    async def started(cell_id: str) -> None:
        if cell_id == "c2":
            second.set()

    told: list[tuple[str, str, str]] = []

    async def reported(result) -> None:
        # Each is reported once its outputs are current, and in the order they ran.
        var = {"c1": "x", "c2": "y"}.get(result.cell_id)
        told.append((result.cell_id, result.status, _state(session, result.cell_id, var)))

    result = await executor._run_batch(
        specs[:2],
        use_cache=True,
        batch_timeout_seconds=600.0,
        on_cell_event=reported,
        on_cell_start=started,
    )

    assert waited == [True]
    assert told == [("c1", "ok", "ready"), ("c2", "ok", "ready")]
    assert result.completed


@pytest.mark.asyncio
async def test_an_output_is_renamed_into_the_store_and_synced_by_its_finalize(
    tmp_path, monkeypatch
):
    from vestigo.store import ArtifactStore

    session, executor, specs = _batch(tmp_path)
    adopted: list[tuple[str, bool]] = []
    written: list[str] = []
    adopt = ArtifactStore.adopt_blob_file

    def adopting(self, artifact_id, version, path, attempt=None, *, durable=True):
        adopted.append((artifact_id, durable))
        return adopt(self, artifact_id, version, path, attempt, durable=durable)

    monkeypatch.setattr(ArtifactStore, "adopt_blob_file", adopting)
    store = session.get_artifact_manager().artifact_store
    write = store.blob_store.write_blob

    def writing(artifact_id, version, data):
        written.append(artifact_id)
        return write(artifact_id, version, data)

    monkeypatch.setattr(store.blob_store, "write_blob", writing)

    result = await executor._run_batch(specs[:2], use_cache=True, batch_timeout_seconds=600.0)

    assert result.completed
    x_id = session.notebook_state.get_cell("c1").artifact_uris["x"]
    x_id = x_id.removeprefix("strata://artifact/").split("@v=")[0]
    assert (x_id, False) in adopted
    assert x_id not in written
    assert _state(session, "c1", "x") == "ready"
    # A single run of c2 reads it back: a hit on what the batch kept.
    hit = await executor.execute_cell("c2", _CELLS[1][1])
    assert hit.cache_hit is True


@pytest.mark.asyncio
async def test_outputs_that_cannot_be_made_final_end_the_batch_there(tmp_path, monkeypatch):
    """The cells after it ran on a value never kept: none of theirs is kept either."""
    session, executor, specs = _batch(tmp_path)
    finalize = NotebookArtifactManager.finalize_cell_outputs

    def refusing(self, staged):
        if any(item.artifact_id.endswith("_cell_c1_var_x") for item in staged):
            raise ValueError("the disk is full")
        return finalize(self, staged)

    monkeypatch.setattr(NotebookArtifactManager, "finalize_cell_outputs", refusing)
    told: list[str] = []

    async def reported(result) -> None:
        told.append(result.cell_id)

    result = await executor._run_batch(
        specs, use_cache=True, batch_timeout_seconds=600.0, on_cell_event=reported
    )

    statuses = {r.cell_id: r.status for r in result.cell_results}
    assert statuses == {"c1": "persist_failed", "c2": "not_run", "c3": "not_run"}
    assert (result.completed, result.failed_cell_id, result.end_reason) == (
        False,
        "c1",
        "persist_failed",
    )
    assert told == ["c1"]
    # Nothing it staged is kept, nor named as the cells' values.
    store = session.get_artifact_manager().artifact_store
    kept = [
        version
        for cell_id in ("c1", "c2")
        for version in store.list_versions_by_id_prefix(
            f"nb_{session.notebook_state.id}_cell_{cell_id}_var_"
        )
        # Its console is kept, as a record of what ran; a hit needs the values.
        if version.state == "ready" and not version.id.endswith("__console__")
    ]
    assert kept == []
    assert session.notebook_state.get_cell("c1").artifact_uris == {}
    assert session.notebook_state.get_cell("c2").artifact_uris == {}
    # Nor recorded as a run that kept them.
    assert session.notebook_state.get_cell("c2").last_provenance_hash is None


def _refuse(monkeypatch, artifact_suffix: str) -> None:
    finalize = NotebookArtifactManager.finalize_cell_outputs

    def refusing(self, staged):
        if any(item.artifact_id.endswith(artifact_suffix) for item in staged):
            raise ValueError("the disk is full")
        return finalize(self, staged)

    monkeypatch.setattr(NotebookArtifactManager, "finalize_cell_outputs", refusing)


def _states(session, cell_id: str, var: str) -> list[str]:
    store = session.get_artifact_manager().artifact_store
    prefix = f"nb_{session.notebook_state.id}_cell_{cell_id}_var_{var}"
    return [v.state for v in store.list_versions_by_id_prefix(prefix) if v.id == prefix]


@pytest.mark.asyncio
async def test_a_cell_that_does_not_read_the_failed_one_keeps_its_outputs(tmp_path, monkeypatch):
    """It ran once, on nothing lost: Run All must not run it again."""
    cells = [
        ("c1", "x = [1, 2, 3]\n"),
        ("c2", "w = 7\n"),
        ("c3", "y = x + [4]\n"),
        ("c4", "z = len(y) + w\n"),
    ]
    session = _make_session_with_cells(tmp_path, cells)
    specs = _populate_consumed_vars([_cell_spec(c, s) for c, s in cells], session)
    _refuse(monkeypatch, "_cell_c1_var_x")
    told: list[str] = []

    async def reported(result) -> None:
        told.append(result.cell_id)

    result = await CellExecutor(session)._run_batch(
        specs[:3], use_cache=True, batch_timeout_seconds=600.0, on_cell_event=reported
    )

    statuses = {r.cell_id: r.status for r in result.cell_results}
    assert statuses == {"c1": "persist_failed", "c2": "ok", "c3": "not_run"}
    assert told == ["c1", "c2"]
    assert _state(session, "c2", "w") == "ready"
    assert session.notebook_state.get_cell("c2").last_provenance_hash is not None
    assert session.notebook_state.get_cell("c3").last_provenance_hash is None


@pytest.mark.asyncio
async def test_a_persist_that_fails_after_staging_leaves_nothing_building(tmp_path, monkeypatch):
    session, executor, specs = _batch(tmp_path)
    store_console = CellExecutor._store_console_outputs

    def failing(self, cell_id, *args, **kwargs):
        if cell_id == "c1":
            raise OSError("the database is locked")
        return store_console(self, cell_id, *args, **kwargs)

    monkeypatch.setattr(CellExecutor, "_store_console_outputs", failing)

    result = await executor._run_batch(specs[:2], use_cache=True, batch_timeout_seconds=600.0)

    assert not result.completed
    assert _states(session, "c1", "x") == ["failed"]
    assert session.notebook_state.get_cell("c1").artifact_uris == {}


@pytest.mark.asyncio
async def test_a_stop_while_outputs_are_made_final_still_settles_them(tmp_path, monkeypatch):
    """Each staged output ends ready or failed, never left building."""
    cells = [
        ("a", "x = [1]\n"),
        ("b", "y = x + [2]\n"),
        ("c", "z = y + [3]\n"),
        ("d", "n = len(z)\n"),
    ]
    session = _make_session_with_cells(tmp_path, cells)
    specs = _populate_consumed_vars([_cell_spec(c, s) for c, s in cells], session)
    entered, release = threading.Event(), threading.Event()
    hash_blob = executor_module.hash_blob

    def held(store, artifact_id, version):
        if artifact_id.endswith("_cell_b_var_y"):
            entered.set()
            release.wait(timeout=30)
        return hash_blob(store, artifact_id, version)

    monkeypatch.setattr(executor_module, "hash_blob", held)
    run = asyncio.ensure_future(
        CellExecutor(session)._run_batch(specs[:3], use_cache=True, batch_timeout_seconds=600.0)
    )
    # Until c's outputs are staged behind b's and the harness has said it is done.
    for _ in range(600):
        if entered.is_set() and _states(session, "c", "z") == ["building"]:
            break
        await asyncio.sleep(0.05)
    assert _states(session, "c", "z") == ["building"]
    await asyncio.sleep(1.0)
    run.cancel()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await run

    assert _states(session, "b", "y") == ["ready"]
    assert _states(session, "c", "z") == ["ready"]


@pytest.mark.asyncio
async def test_a_nocache_cell_is_final_before_the_next_cell_keys_on_its_bytes(
    tmp_path, monkeypatch
):
    """A value that outlives its key is read by its digest: hashed once, at its store."""
    from vestigo.store import ArtifactStore

    cells = [("c1", "# @nocache\nx = [1, 2, 3]\n"), ("c2", "y = x + [4]\n"), ("c3", "z = len(y)\n")]
    session = _make_session_with_cells(tmp_path, cells)
    specs = _populate_consumed_vars([_cell_spec(c, s) for c, s in cells], session)
    backfilled: list[str] = []
    content_digest = ArtifactStore.content_digest

    def backfilling(self, artifact_id, version):
        backfilled.append(artifact_id)
        return content_digest(self, artifact_id, version)

    monkeypatch.setattr(ArtifactStore, "content_digest", backfilling)
    second = threading.Event()
    waited: list[bool] = []
    finalize = NotebookArtifactManager.finalize_cell_outputs

    def held(self, staged):
        if any("_cell_c1_" in s.artifact_id for s in staged):
            # c1's row has no digest until here; c2 is keyed on it before.
            waited.append(second.wait(timeout=10))
        return finalize(self, staged)

    monkeypatch.setattr(NotebookArtifactManager, "finalize_cell_outputs", held)
    key_batch_cell = CellExecutor._key_batch_cell

    async def keyed(self, cell_id, source):
        try:
            return await key_batch_cell(self, cell_id, source)
        finally:
            if cell_id == "c2":
                second.set()

    monkeypatch.setattr(CellExecutor, "_key_batch_cell", keyed)

    result = await CellExecutor(session)._run_batch(
        specs[:2], use_cache=True, batch_timeout_seconds=600.0
    )

    assert waited == [True]
    assert result.completed
    assert not [a for a in backfilled if a.endswith("_cell_c1_var_x")]
    assert session.get_artifact_manager().pending_digests == {}


@pytest.mark.asyncio
async def test_a_nocache_cell_that_read_a_lost_output_keeps_nothing(tmp_path, monkeypatch):
    cells = [
        ("c1", "x = [1, 2, 3]\n"),
        ("c2", "# @nocache\ny = x + [4]\n"),
        ("c3", "z = len(y)\n"),
    ]
    session = _make_session_with_cells(tmp_path, cells)
    specs = _populate_consumed_vars([_cell_spec(c, s) for c, s in cells], session)
    _refuse(monkeypatch, "_cell_c1_var_x")

    result = await CellExecutor(session)._run_batch(
        specs[:2], use_cache=True, batch_timeout_seconds=600.0
    )

    statuses = {r.cell_id: r.status for r in result.cell_results}
    assert statuses == {"c1": "persist_failed", "c2": "not_run"}
    assert _states(session, "c2", "y") == ["failed"]
    assert session.notebook_state.get_cell("c2").artifact_uris == {}
    assert session.get_artifact_manager().pending_digests == {}


@pytest.mark.asyncio
async def test_a_run_whose_records_cannot_be_written_is_still_reported(tmp_path, monkeypatch):
    """Its outputs are final: it ran, and Run All must not run it again."""
    session, executor, specs = _batch(tmp_path)
    persist_displays = session.persist_display_outputs

    def failing(cell_id, displays):
        if cell_id == "c1":
            raise OSError("runtime.json cannot be written")
        return persist_displays(cell_id, displays)

    monkeypatch.setattr(session, "persist_display_outputs", failing)
    told: list[tuple[str, str]] = []

    async def reported(result) -> None:
        told.append((result.cell_id, result.status))

    result = await executor._run_batch(
        specs[:2], use_cache=True, batch_timeout_seconds=600.0, on_cell_event=reported
    )

    assert result.completed
    assert told == [("c1", "ok"), ("c2", "ok")]
    assert _state(session, "c1", "x") == "ready"


@pytest.mark.asyncio
async def test_a_stop_ends_the_running_code_before_the_outputs_before_it_are_final(
    tmp_path, monkeypatch
):
    import os

    pid_file = tmp_path / "pid"
    cells = [
        ("c1", "x = [1, 2, 3]\n"),
        (
            "c2",
            "import os, pathlib, time\n"
            f"pathlib.Path({str(pid_file)!r}).write_text(str(os.getpid()))\n"
            "while True:\n"
            "    time.sleep(0.05)\n"
            "y = x\n",
        ),
        ("c3", "z = len(y)\n"),
    ]
    session = _make_session_with_cells(tmp_path, cells)
    specs = _populate_consumed_vars([_cell_spec(c, s) for c, s in cells], session)
    release = threading.Event()
    hash_blob = executor_module.hash_blob

    def held(store, artifact_id, version):
        if artifact_id.endswith("_cell_c1_var_x"):
            release.wait(timeout=60)
        return hash_blob(store, artifact_id, version)

    monkeypatch.setattr(executor_module, "hash_blob", held)
    run = asyncio.ensure_future(
        CellExecutor(session)._run_batch(specs[:2], use_cache=True, batch_timeout_seconds=600.0)
    )
    try:
        for _ in range(600):
            if pid_file.exists() and pid_file.read_text():
                break
            await asyncio.sleep(0.05)
        pid = int(pid_file.read_text())
        run.cancel()

        # c1's outputs are still being made final; c2's code is stopped meanwhile.
        alive = True
        for _ in range(400):
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                alive = False
                break
            await asyncio.sleep(0.05)
        assert not alive
    finally:
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await run
    assert _states(session, "c1", "x") == ["ready"]
