"""A scratchpad shares code it cannot export as a module by value, as any other value,
and keeps a run whose value cannot be serialized at all.

A notebook exports a def or class another cell reads as a synthetic module built from
its source, and refuses what that cannot hold (a lambda, a def closing over a value set
at run time). A scratchpad pickles those with cloudpickle instead. A value no codec
holds (a connection) fails a notebook's cell that made it; in a scratchpad, the cell
that reads it.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from strata.notebook import mcp_server
from strata.notebook.mcp_server import _edit_cell, _scratch_run
from strata.notebook.session import SessionManager
from strata.notebook.writer import create_notebook
from tests.notebook.e2e_fixtures import _reset_ws_globals

LAMBDA = "scale = 3\nmk = lambda x: x * scale"


@pytest.fixture(autouse=True)
def _server(monkeypatch):
    config = SimpleNamespace(
        host="0.0.0.0",
        port=8765,
        public_base_url=None,
        public_base_path="",
        principal_auth_enabled=False,
    )
    monkeypatch.setattr(mcp_server, "_server_config", lambda: config)
    _reset_ws_globals()
    yield
    _reset_ws_globals()


def _open(tmp_path, *, scratchpad):
    sm = SessionManager()
    session = sm.open_notebook(create_notebook(tmp_path, "nb", scratchpad=scratchpad))
    return sm, session


# A private name set at run time is not stored, so a module could not be given it.
CLOSES_OVER_UNSTORED = "_f32 = float('2.0')\ndef mk(v):\n    return v * _f32 * 1.5"


@pytest.mark.asyncio
@pytest.mark.parametrize("source", [LAMBDA, CLOSES_OVER_UNSTORED])
async def test_a_scratchpad_shares_code_it_cannot_export_by_value(tmp_path, source):
    sm, session = _open(tmp_path, scratchpad=True)
    made = await _scratch_run(sm, source)

    out = await _scratch_run(sm, "mk(2)")
    assert (out["status"], out["value"]) == ("ok", 6)
    # Nor is it warned of before it runs.
    cell = session.notebook_state.get_cell(made["cell"])
    assert [d.code for d in cell.annotation_diagnostics] == []


@pytest.mark.asyncio
async def test_a_class_shared_by_value_is_one_class_in_its_readers(tmp_path):
    sm, _ = _open(tmp_path, scratchpad=True)
    await _scratch_run(sm, "class Foo:\n    pass\nmk = lambda: Foo()")
    made = await _scratch_run(sm, "obj = mk()")
    # Calling code shared by value does not read as mutating it.
    assert "diagnostics" not in made

    assert (await _scratch_run(sm, "isinstance(obj, Foo)"))["value"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize("source", [LAMBDA, CLOSES_OVER_UNSTORED])
async def test_a_notebook_still_refuses_code_it_cannot_export(tmp_path, source):
    sm, _ = _open(tmp_path, scratchpad=False)
    await _scratch_run(sm, source)

    out = await _scratch_run(sm, "mk(2)")
    assert out["status"] == "error"
    assert "This cell defines reusable code used downstream (mk)" in out["error"]


CONNECTION = "import sqlite3\ncon = sqlite3.connect(':memory:')\nn = 1"


@pytest.mark.asyncio
async def test_a_value_that_cannot_be_saved_fails_the_cell_that_reads_it(tmp_path):
    sm, session = _open(tmp_path, scratchpad=True)
    made = await _scratch_run(sm, CONNECTION)
    assert made["status"] == "ok"

    out = await _scratch_run(sm, "con.execute('select 1').fetchone()")
    assert out["status"] == "error"
    assert f"`con` from cell {made['cell']} could not be saved (cannot pickle" in out["error"]
    assert "Create `con` in the cell that uses it." in out["error"]
    assert "reran" not in out

    # Its other values are read from its cached run: it is not run again.
    assert (await _scratch_run(sm, "n + 1"))["value"] == 2
    assert session.notebook_state.get_cell(made["cell"]).cache_hit is True


@pytest.mark.asyncio
async def test_a_reader_never_gets_a_saved_value_from_an_older_run(tmp_path):
    sm, _ = _open(tmp_path, scratchpad=True)
    made = await _scratch_run(sm, "con = 'an older value'")
    reader = await _scratch_run(sm, "con")
    assert reader["value"] == "an older value"

    session = sm.get_session(sm.list_sessions()[0])
    # It defines nothing else, so nothing else is its last stored version.
    await _edit_cell(
        sm, session.id, made["cell"], "con = __import__('sqlite3').connect(':memory:')"
    )
    out = await _scratch_run(sm, "con", cell=reader["cell"])
    assert out["status"] == "error"
    assert "could not be saved" in out["error"]
    # Nor does its key, or lineage, name that version.
    cell = session.notebook_state.get_cell(made["cell"])
    assert "con" not in cell.artifact_uris
    assert "_var_con@" not in (cell.artifact_uri or "")


@pytest.mark.asyncio
async def test_a_cell_keyed_on_what_it_read_still_hits_without_its_unsaved_value(tmp_path):
    # A file it read keys it over its reads (``code_keys``): the run found there is the
    # one that stored what it could.
    data = tmp_path / "data.txt"
    data.write_text("1")
    sm, session = _open(tmp_path, scratchpad=True)
    source = f"import sqlite3\nn = int(open({str(data)!r}).read())\n" + CONNECTION.split("\n")[1]
    made = await _scratch_run(sm, source)
    assert made["status"] == "ok"

    out = await _scratch_run(sm, "con")
    assert "could not be saved" in out["error"]
    assert "reran" not in out
    assert (await _scratch_run(sm, "n + 1"))["value"] == 2
    assert session.notebook_state.get_cell(made["cell"]).cache_hit is True

    # A changed file runs it again, and a revert reads the reverted file's value (only
    # the newest run's unsaved names are kept, so the older run is not a hit).
    data.write_text("2")
    assert (await _scratch_run(sm, "n + 1"))["value"] == 3
    data.write_text("1")
    assert (await _scratch_run(sm, "n + 10"))["value"] == 11


@pytest.mark.asyncio
async def test_a_nocache_cell_keyed_on_what_it_read_is_found_by_its_values(tmp_path):
    """A ``# @nocache`` run keeps no console under its key, only its values: a reader
    reads them, not a rerun of it."""
    data = tmp_path / "data.txt"
    data.write_text("1")
    sm, session = _open(tmp_path, scratchpad=True)
    made = await _scratch_run(sm, f"# @nocache\nn = int(open({str(data)!r}).read())\n")
    assert made["status"] == "ok"

    assert (await _scratch_run(sm, "n + 1"))["value"] == 2
    out = await _scratch_run(sm, "n + 10")
    assert (out["value"], "reran" in out) == (11, False)


@pytest.mark.asyncio
async def test_a_hit_on_a_run_that_saved_the_value_reads_it_again(tmp_path):
    """Its key moves back through an upstream edit, so its last run's record is not this
    run's."""
    sm, _ = _open(tmp_path, scratchpad=True)
    mode = await _scratch_run(sm, "mode = 'saved'")
    made = await _scratch_run(
        sm,
        "import sqlite3\ncon = sqlite3.connect(':memory:') if mode == 'conn' else mode\nn = 1",
    )
    reader = await _scratch_run(sm, "con")
    assert reader["value"] == "saved"
    session = sm.get_session(sm.list_sessions()[0])
    await _edit_cell(sm, session.id, mode["cell"], "mode = 'conn'")
    assert (await _scratch_run(sm, "con", cell=reader["cell"]))["status"] == "error"

    await _edit_cell(sm, session.id, mode["cell"], "mode = 'saved'")
    out = await _scratch_run(sm, "con", cell=reader["cell"])
    assert out["value"] == "saved"
    assert session.notebook_state.get_cell(made["cell"]).cache_hit is True

    # And back again, a hit too: the version that run saved is not this run's value, so
    # the reader's last run is no longer current.
    await _edit_cell(sm, session.id, mode["cell"], "mode = 'conn'")
    await _scratch_run(sm, "n")
    assert session.notebook_state.get_cell(made["cell"]).cache_hit is True
    assert session.notebook_state.get_cell(reader["cell"]).status != "ready"
    out = await _scratch_run(sm, "con", cell=reader["cell"])
    assert "could not be saved" in out["error"]


@pytest.mark.asyncio
async def test_after_a_restart_the_cell_still_hits_and_its_reader_is_told(tmp_path):
    sm, session = _open(tmp_path, scratchpad=True)
    await _scratch_run(sm, CONNECTION)
    await _scratch_run(sm, "n + 1")

    _reset_ws_globals()
    sm = SessionManager()
    sm.open_notebook(session.path)
    out = await _scratch_run(sm, "con")
    assert "reran" not in out
    assert "could not be saved (cannot pickle" in out["error"]
    assert (await _scratch_run(sm, "n + 2"))["value"] == 3


@pytest.mark.asyncio
async def test_a_notebook_fails_the_cell_whose_value_cannot_be_saved(tmp_path):
    sm, _ = _open(tmp_path, scratchpad=False)
    made = await _scratch_run(sm, CONNECTION)

    out = await _scratch_run(sm, "con")
    assert out["status"] == "error"
    assert f"Failed to materialise upstream cell {made['cell']}" in out["error"]
    assert "could not be saved for the cells that read it" in out["error"]
