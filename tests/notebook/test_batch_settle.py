"""A batched cell's outputs are renamed into the store and finalized off the harness's
path (#1717): the next cell runs while they are hashed and made durable."""

from __future__ import annotations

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
