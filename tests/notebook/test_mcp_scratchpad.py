"""The scratchpad MCP profile: two tools over the server's one session.

Cells run for real (the cold harness on the test interpreter), so each view is
what an agent would read back.
"""

from __future__ import annotations

import asyncio
import json
import re
from types import SimpleNamespace

import pytest
from mcp.server.mcpserver.exceptions import ToolError

from strata.agent_guidance import section
from strata.notebook import mcp_server, ws
from strata.notebook.mcp_server import (
    SCRATCHPAD_TOOLS,
    STALE_IN_AGENT_TERMS,
    _add_cell,
    _edit_cell,
    _scratch_run,
    _scratchpad,
    build_mcp_app,
)
from strata.notebook.models import StalenessReason
from strata.notebook.scopes import CLASSIFIED_TOOLS, required_scopes_for_tool
from strata.notebook.session import SessionManager
from strata.notebook.writer import create_notebook
from strata.types import Principal
from tests.notebook.e2e_fixtures import _reset_ws_globals


def _config(**overrides):
    settings = {
        "host": "0.0.0.0",
        "port": 8765,
        "public_base_url": None,
        "public_base_path": "",
        "principal_auth_enabled": False,
    }
    return SimpleNamespace(**{**settings, **overrides})


@pytest.fixture(autouse=True)
def _server(monkeypatch):
    """What the tools read of the running server's config; WS state reset around each test."""
    monkeypatch.setattr(mcp_server, "_server_config", _config)
    _reset_ws_globals()
    yield
    _reset_ws_globals()


@pytest.fixture
def scratch(tmp_path):
    """A SessionManager with one open notebook, and its session id."""
    sm = SessionManager()
    session = sm.open_notebook(create_notebook(tmp_path, "scratch"))
    return sm, session.id


@pytest.mark.asyncio
async def test_run_adds_a_cell_and_returns_what_it_showed(scratch):
    sm, session_id = scratch
    out = await _scratch_run(sm, "x = 40 + 2\nx")

    assert out["status"] == "ok"
    assert out["cache_hit"] is False
    assert out["value"] == 42
    assert out["defines"] == ["x"]
    assert out["url"] == f"http://127.0.0.1:8765/#/notebook/{session_id}"
    assert "fix" not in out and "reran" not in out and "saved_ms" not in out
    assert [cell.id for cell in sm.get_session(session_id).notebook_state.cells] == [out["cell"]]


@pytest.mark.asyncio
async def test_a_value_json_cannot_hold_shows_its_repr(scratch):
    """A list of tuples or a dict with int keys is pickled; its repr is the answer."""
    sm, _ = scratch
    out = await _scratch_run(sm, "sorted({101: 0.5, 102: 0.9}.items(), key=lambda kv: -kv[1])")

    assert out["value"] == "[(102, 0.9), (101, 0.5)]"


@pytest.mark.asyncio
async def test_an_unchanged_cell_hits_and_fresh_runs_it_again(scratch):
    sm, _ = scratch
    first = await _scratch_run(sm, "x = 1\nprint('ran')\nx")

    again = await _scratch_run(sm, "x = 1\nprint('ran')\nx", cell=first["cell"])
    assert again["cache_hit"] is True
    assert again["saved_ms"] == first["duration_ms"]
    assert again["value"] == 1

    fresh = await _scratch_run(sm, "x = 1\nprint('ran')\nx", cell=first["cell"], fresh=True)
    assert fresh["cache_hit"] is False
    assert fresh["stdout"] == "ran\n"


def _sources(sm, session_id):
    return [c.source for c in sm.get_session(session_id).notebook_state.cells]


@pytest.mark.asyncio
async def test_a_repeated_snippet_runs_its_cell_again_and_hits(scratch):
    sm, session_id = scratch
    await _scratch_run(sm, "x = 1")
    first = await _scratch_run(sm, "y = x + 1\nprint('ran')\ny")

    again = await _scratch_run(sm, "y = x + 1\nprint('ran')\ny")
    assert again["cell"] == first["cell"]
    assert again["cache_hit"] is True
    assert again["value"] == 2
    assert _sources(sm, session_id) == ["x = 1", "y = x + 1\nprint('ran')\ny"]

    # A cell that defines nothing is its own copy too.
    shown = await _scratch_run(sm, "print(y)")
    assert (await _scratch_run(sm, "print(y)"))["cell"] == shown["cell"]


@pytest.mark.asyncio
async def test_a_snippet_sent_with_windows_line_endings_finds_its_cell(scratch):
    sm, _ = scratch
    first = await _scratch_run(sm, "x = 1\r\nx")

    assert (await _scratch_run(sm, "x = 1\r\nx"))["cell"] == first["cell"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("source", "fresh"),
    [("x = 1", True), ("# @nocache\nx = 1", False)],
)
async def test_a_new_value_for_a_cell_others_read_comes_from_a_new_cell(scratch, source, fresh):
    """Run in place, it would change what the reading cell was computed from."""
    sm, session_id = scratch
    first = await _scratch_run(sm, source)
    await _scratch_run(sm, "y = x + 1")

    out = await _scratch_run(sm, source, fresh=fresh)
    assert out["cell"] != first["cell"]
    assert _sources(sm, session_id) == [source, "y = x + 1", source]


@pytest.mark.asyncio
async def test_a_fresh_run_of_a_cell_nothing_reads_reruns_it_in_place(scratch):
    sm, session_id = scratch
    first = await _scratch_run(sm, "x = 1\nprint('ran')")

    out = await _scratch_run(sm, "x = 1\nprint('ran')", fresh=True)
    assert out["cell"] == first["cell"]
    assert out["cache_hit"] is False
    assert out["stdout"] == "ran\n"
    assert _sources(sm, session_id) == ["x = 1\nprint('ran')"]


@pytest.mark.asyncio
async def test_a_cell_edited_while_its_run_waited_is_not_run_for_the_snippet(scratch, monkeypatch):
    sm, session_id = scratch
    first = await _scratch_run(sm, "x = 1\nx")
    reserve = ws._reserve_execution_request

    async def edited_meanwhile(execution_state, requested_cell):
        await _edit_cell(sm, session_id, first["cell"], "x = 100\nx")
        return await reserve(execution_state, requested_cell)

    monkeypatch.setattr(ws, "_reserve_execution_request", edited_meanwhile)
    out = await _scratch_run(sm, "x = 1\nx")
    assert out["fix"] == "call `run` again"
    assert "value" not in out
    assert _sources(sm, session_id) == ["x = 100\nx"]


@pytest.mark.asyncio
async def test_a_snippet_whose_names_were_redefined_since_is_added_again(scratch):
    """Run in place, the old cell would leave the later definition the one cells read."""
    sm, session_id = scratch
    old = await _scratch_run(sm, "x = 1")
    await _scratch_run(sm, "x = 2")

    out = await _scratch_run(sm, "x = 1")
    assert out["cell"] != old["cell"]
    assert (await _scratch_run(sm, "x"))["value"] == 1
    assert _sources(sm, session_id) == ["x = 1", "x = 2", "x = 1", "x"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("repeated", "redefinition", "value"),
    [
        # It read the definition a later cell replaced.
        ("y = x * 10\ny", "x = 5", 50),
        # It reads the name it defines, so a copy at the end reads its own last value.
        ("x = x + 1\nx", "x = 5", 6),
        # A builtin a later cell shadows.
        ("len([1, 2])", "def len(items):\n    return 0", 0),
    ],
)
async def test_a_snippet_that_would_read_a_newer_definition_is_added_again(
    scratch, repeated, redefinition, value
):
    sm, session_id = scratch
    await _scratch_run(sm, "x = 1")
    old = await _scratch_run(sm, repeated)
    await _scratch_run(sm, redefinition)

    out = await _scratch_run(sm, repeated)
    assert out["cell"] != old["cell"]
    assert out["value"] == value
    assert _sources(sm, session_id).count(repeated) == 2


@pytest.mark.asyncio
async def test_run_names_the_upstream_cells_it_brought_up_to_date(scratch):
    sm, session_id = scratch
    upstream = await _scratch_run(sm, "x = 1")
    await _scratch_run(sm, "y = x + 1\ny")
    await _edit_cell(sm, session_id, upstream["cell"], "x = 10")

    out = await _scratch_run(sm, "z = x * 2\nz")
    assert out["reran"] == [{"cell": upstream["cell"], "reason": "its source changed"}]
    assert out["value"] == 20


@pytest.mark.asyncio
async def test_a_cell_that_raises_returns_its_traceback_and_no_fix(scratch):
    sm, _ = scratch
    out = await _scratch_run(sm, "1 / 0")
    assert out["status"] == "error"
    assert "ZeroDivisionError" in out["traceback"]
    assert "fix" not in out and "value" not in out


@pytest.mark.asyncio
async def test_a_missing_module_gets_a_fix_naming_the_environment_and_how_to_add_it(scratch):
    sm, session_id = scratch
    path = sm.get_session(session_id).path
    out = await _scratch_run(sm, "import strata_no_such_module_anywhere")
    assert out["status"] == "error"
    assert "ModuleNotFoundError" in out["traceback"]
    assert out["fix"] == (
        "`strata_no_such_module_anywhere` is not installed in the notebook's own "
        "environment; add the package that provides it with "
        f"`uv add --project {path} <package>`, then call `run` again"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "source",
    [
        # A library the cell imports lacks one of its own: not the cell's import.
        "\n".join(
            [
                "import pathlib, sys",
                "pathlib.Path('lib_lacking.py').write_text('import strata_no_such_module_x')",
                "sys.path.insert(0, '.')",
                "import lib_lacking",
            ]
        ),
        # A submodule: its package may be installed.
        "import json.strata_no_such_submodule",
    ],
    ids=["inside a library", "a submodule"],
)
async def test_a_module_missing_elsewhere_gets_no_fix(scratch, source):
    sm, _ = scratch
    out = await _scratch_run(sm, source)
    assert out["status"] == "error"
    assert "ModuleNotFoundError" in out["traceback"]
    assert "fix" not in out


def _missing(session):
    return mcp_server._missing_module_fix(
        session,
        "ModuleNotFoundError: No module named 'polars'",
        'Traceback (most recent call last):\n  File "<cell 1234abcd>", line 1, in <module>\n',
    )


def test_the_scratchpads_own_environment_is_named_as_the_scratchpads(tmp_path):
    from strata.notebook.env_backend import UvBackend
    from strata.scratch import SCRATCH_DIR

    path = tmp_path / SCRATCH_DIR
    fix = _missing(SimpleNamespace(backend=UvBackend(path), path=path))
    assert fix == (
        "`polars` is not installed in the scratchpad's own environment; add the package that "
        f"provides it with `uv add --project {path} <package>`, then call `run` again"
    )


def test_a_shared_environment_gets_no_command_run_beside_the_server(tmp_path):
    from strata.notebook.shared_env import SharedEnvBackend

    assert (
        _missing(
            SimpleNamespace(backend=SharedEnvBackend(tmp_path, tmp_path / "envs"), path=tmp_path)
        )
        is None
    )


def test_a_project_environment_not_yet_recorded_names_no_interpreter(tmp_path):
    from strata.notebook.project_env import ProjectEnvBackend

    notebook = create_notebook(tmp_path, "scratch")
    fix = _missing(SimpleNamespace(backend=ProjectEnvBackend(notebook), path=notebook))
    assert fix == (
        "`polars` is not installed in the project's environment; install the package that "
        "provides it there, with the tool that manages it, then call `run` again"
    )


@pytest.mark.asyncio
async def test_a_module_missing_inside_the_cells_code_is_its_own_exception(scratch):
    """Only the cell's own import: one a function raises is the traceback's to explain."""
    sm, _ = scratch
    out = await _scratch_run(sm, "raise ValueError(\"No module named 'x'\")")
    assert out["status"] == "error"
    assert "fix" not in out


@pytest.mark.asyncio
async def test_a_refused_cell_gets_a_fix_naming_it(scratch):
    sm, _ = scratch
    out = await _scratch_run(sm, "# @timeout soon\nx = 1")
    assert out["status"] == "error"
    assert "traceback" not in out
    assert out["fix"] == f"fix what `error` names, then call `run` again with cell={out['cell']!r}"


@pytest.mark.asyncio
async def test_an_image_is_written_to_a_file(scratch):
    sm, _ = scratch
    out = await _scratch_run(
        sm,
        "import matplotlib\nmatplotlib.use('Agg')\nimport matplotlib.pyplot as plt\n"
        "fig, ax = plt.subplots()\nax.plot([1, 2])\nfig",
    )
    assert out["status"] == "ok", out
    assert "value" not in out
    with open(out["path"], "rb") as handle:
        assert handle.read(8) == b"\x89PNG\r\n\x1a\n"


@pytest.mark.asyncio
async def test_without_one_open_session_run_and_scratchpad_say_how_to_get_one(tmp_path):
    sm = SessionManager()
    for refused in (await _scratch_run(sm, "x = 1"), _scratchpad(sm)):
        assert refused["status"] == "error"
        assert refused["error"] == "no notebook is open on this server"
        assert refused["fix"].startswith("open one: `strata agent --no-tui --server")

    sm.open_notebook(create_notebook(tmp_path, "one"))
    sm.open_notebook(create_notebook(tmp_path, "two"))
    out = await _scratch_run(sm, "x = 1")
    assert out["error"].startswith("2 notebooks are open")
    assert out["fix"] == "close all but one of them in the notebook UI"


@pytest.mark.asyncio
async def test_an_unknown_cell_is_refused(scratch):
    sm, _ = scratch
    out = await _scratch_run(sm, "x = 1", cell="ghost")
    assert out["error"] == "no cell 'ghost' in the scratchpad"
    assert "`scratchpad`" in out["fix"]


@pytest.mark.asyncio
async def test_an_unusable_environment_is_refused_before_a_cell_is_added(scratch, monkeypatch):
    sm, session_id = scratch
    session = sm.get_session(session_id)
    monkeypatch.setattr(session, "environment_execution_block_message", lambda: "not ready")
    monkeypatch.setattr(session, "environment_sync_state", "failed")

    out = await _scratch_run(sm, "x = 1")
    assert out == {
        "status": "error",
        "error": "not ready",
        "fix": f"run `uv sync` in {session.path}, then call `run` again",
    }
    assert session.notebook_state.cells == []


@pytest.mark.asyncio
async def test_scratchpad_lists_what_exists_and_finds_a_name(scratch):
    sm, session_id = scratch
    cell = (await _scratch_run(sm, "df = list(range(3))\ndf"))["cell"]
    session = sm.get_session(session_id)

    inventory = _scratchpad(sm)
    assert inventory["notebook"] == str(session.path)
    assert inventory["cwd"] == str(session.path / "work")
    assert inventory["python"] == str(session.venv_python)
    (entry,) = inventory["cells"]
    assert entry["cell"] == cell and entry["defines"] == ["df"] and entry["status"] == "ready"
    assert entry["cold_ms"] >= 0

    found = _scratchpad(sm, "df")
    assert found["cell"] == cell
    assert found["source"] == "df = list(range(3))\ndf"
    assert found["value"] == [0, 1, 2]
    assert _scratchpad(sm, "nope") == {"variable": "nope", "defined": False, "available": ["df"]}


@pytest.fixture
async def read_a_file(tmp_path):
    """A scratchpad whose one cell read a file: the manager, its session, the cell, the file."""
    data = tmp_path / "data.txt"
    data.write_text("2")
    sm = SessionManager()
    session = sm.open_notebook(create_notebook(tmp_path, "scratch", scratchpad=True))
    out = await _scratch_run(sm, f"x = int(open({str(data)!r}).read())")
    assert out["status"] == "ok", out
    return sm, session, out["cell"], data


@pytest.mark.asyncio
async def test_the_inventory_sees_a_file_a_cell_read_change_under_the_session(read_a_file):
    """Nothing watches it, so the tool looks again: stale, not the last pass's ready."""
    sm, session, cell, data = read_a_file
    # Just after a run nothing moved, so no pass is made.
    assert not session.code_keys_moved()
    await mcp_server._observe_code_reads(sm)
    assert _scratchpad(sm)["cells"][0]["status"] == "ready"

    data.write_text("3")
    # A check keeps no observation.
    assert session.code_keys_moved() and session.code_keys_moved()
    await mcp_server._observe_code_reads(sm)

    (entry,) = _scratchpad(sm)["cells"]
    assert (entry["cell"], entry["status"], entry["changed_code"]) == (cell, "stale", str(data))
    assert not session.code_keys_moved()


@pytest.mark.asyncio
async def test_while_a_run_is_active_the_inventory_checks_again_later(read_a_file, monkeypatch):
    sm, _, _, data = read_a_file
    data.write_text("3")
    running = [True]
    monkeypatch.setattr(ws, "notebook_has_active_execution", lambda notebook_id: running[0])

    await mcp_server._observe_code_reads(sm)

    assert _scratchpad(sm)["cells"][0]["status"] == "ready"
    running[0] = False
    await mcp_server._observe_code_reads(sm)
    assert _scratchpad(sm)["cells"][0]["status"] == "stale"


def _listed(app) -> dict[str, dict | None]:
    return {tool.name: tool.meta for tool in asyncio.run(app.state.mcp_server.list_tools())}


def test_the_scratchpad_profile_lists_two_always_loaded_tools_with_instructions():
    app = build_mcp_app(SessionManager(), profile="scratchpad")
    assert _listed(app) == {name: {"anthropic/alwaysLoad": True} for name in SCRATCHPAD_TOOLS}
    assert app.state.mcp_server.instructions == section("instructions")
    assert SCRATCHPAD_TOOLS <= CLASSIFIED_TOOLS
    assert required_scopes_for_tool("scratchpad") == ("notebook:read",)


@pytest.mark.parametrize("tool", ["run", "run_snippet"])
def test_a_tool_that_writes_a_cell_and_runs_it_needs_both_scopes(tool, monkeypatch):
    monkeypatch.setattr(mcp_server, "_server_config", lambda: _config(principal_auth_enabled=True))
    runner = Principal(id="runner", scopes=frozenset({"notebook:execute"}))
    monkeypatch.setattr(mcp_server, "_caller", lambda context: runner)
    app = build_mcp_app(SessionManager(), profile="scratchpad")

    with pytest.raises(ToolError, match=f"'{tool}' requires the notebook:write scope"):
        asyncio.run(app.state.mcp_server.call_tool(tool, {"source": "x = 1"}))
    assert required_scopes_for_tool(tool) == ("notebook:write", "notebook:execute")


def test_every_staleness_reason_has_words_for_the_agent():
    assert STALE_IN_AGENT_TERMS.keys() == set(StalenessReason)


def test_the_link_uses_the_public_url_behind_a_proxy(monkeypatch):
    monkeypatch.setattr(
        mcp_server,
        "_server_config",
        lambda: _config(public_base_url="https://lab.example.com/", public_base_path="/o/acme"),
    )
    assert mcp_server._notebook_url("s1") == "https://lab.example.com/o/acme/#/notebook/s1"


def test_unlisted_tools_stay_callable_and_all_lists_them():
    app = build_mcp_app(SessionManager(), profile="scratchpad")
    content = asyncio.run(app.state.mcp_server.call_tool("list_notebooks", {}))
    assert content is not None
    every = _listed(build_mcp_app(SessionManager(), profile="scratchpad", all_tools=True))
    assert SCRATCHPAD_TOOLS < every.keys() and "run_cell" in every


def test_the_notebook_profile_is_unchanged():
    app = build_mcp_app(SessionManager())
    assert app.state.mcp_server.instructions is None
    assert not SCRATCHPAD_TOOLS & _listed(app).keys()


def test_every_tool_the_guidance_names_exists():
    tools = _listed(build_mcp_app(SessionManager(), profile="scratchpad", all_tools=True))
    called = set(re.findall(r"`(\w+)\(", section("notebook_claude_md")))
    assert called and called <= tools.keys()
    named = set(re.findall(r"`(\w+)`", section("instructions")))
    assert SCRATCHPAD_TOOLS <= named


def test_the_instructions_fit_what_claude_code_keeps():
    # Claude Code cuts server instructions at 4,096 characters.
    assert len(section("instructions")) < 4096


@pytest.mark.asyncio
async def test_an_undeclared_read_comes_back_with_its_fix(scratch, tmp_path):
    sm, _ = scratch
    data = tmp_path / "rows.txt"
    data.write_text("1\n2\n")
    out = await _scratch_run(sm, f"n = len(open({str(data)!r}).read().split())\nn")
    assert out["status"] == "ok" and out["value"] == 2
    (diagnostic,) = out["diagnostics"]
    assert diagnostic["code"] == "undeclared_read"
    assert "rows.txt" in diagnostic["message"]


@pytest.mark.asyncio
async def test_a_cell_that_is_not_python_is_refused(scratch):
    sm, session_id = scratch
    cell = (await _add_cell(sm, session_id, "SELECT 1", language="sql"))["id"]

    out = await _scratch_run(sm, "x = 1", cell=cell)
    assert out["error"] == f"cell {cell!r} is a sql cell, and `run` writes Python"
    assert sm.get_session(session_id).notebook_state.get_cell(cell).source == "SELECT 1"


@pytest.mark.asyncio
async def test_a_busy_notebook_leaves_the_cells_as_they_were(scratch, monkeypatch):
    sm, session_id = scratch
    kept = (await _scratch_run(sm, "x = 1"))["cell"]

    async def busy(execution_state, requested_cell):
        return "other"

    monkeypatch.setattr(ws, "_reserve_execution_request", busy)

    def cells():
        # A reload replaces the state, so read it fresh.
        return [(c.id, c.source) for c in sm.get_session(session_id).notebook_state.cells]

    added = await _scratch_run(sm, "y = 2")
    assert added["fix"] == "call `run` again once that run finishes"
    assert cells() == [(kept, "x = 1")]

    edited = await _scratch_run(sm, "x = 3", cell=kept)
    assert edited["fix"] == f"call `run` again with cell={kept!r} once that run finishes"
    # Not rewritten under the run that holds the notebook.
    assert cells() == [(kept, "x = 1")]


@pytest.mark.asyncio
async def test_a_long_run_goes_on_and_its_cell_waits_for_it(scratch, tmp_path):
    """Several MCP clients cancel a call after 60 seconds, and the run with it."""
    sm, session_id = scratch
    go, runs = tmp_path / "go", tmp_path / "runs"
    source = (
        "# @nocache\n"
        "import time\nfrom pathlib import Path\n"
        f"with Path({str(runs)!r}).open('a') as ran:\n    ran.write('x')\n"
        "print('epoch 1', flush=True)\n"
        f"while not Path({str(go)!r}).exists():\n    time.sleep(0.05)\n"
        "total = 7\ntotal"
    )

    started = await _scratch_run(sm, source, wait_seconds=0.2)
    cell = started["cell"]
    assert started["status"] == "running"
    assert f"cell={cell!r}" in started["next"] and "stop=True" in started["next"]
    async with asyncio.timeout(60):
        while "epoch 1" not in (await _scratch_run(sm, cell=cell, wait_seconds=0.1)).get(
            "stdout", ""
        ):
            pass
    # Asked for by its source, it is the same run; another has to wait its turn.
    assert (await _scratch_run(sm, source, wait_seconds=0.1))["status"] == "running"
    assert "run finishes" in (await _scratch_run(sm, "y = 1", wait_seconds=0.1))["fix"]
    # Nor does a run past the cache pass for this one, which may have come from it.
    fresh = await _scratch_run(sm, cell=cell, fresh=True, wait_seconds=0.1)
    assert "run finishes" in fresh["fix"]
    # Whoever gives up on waiting for it leaves it going.
    waiting = asyncio.create_task(_scratch_run(sm, cell=cell, wait_seconds=600))
    await asyncio.sleep(0.1)
    waiting.cancel()
    await asyncio.gather(waiting, return_exceptions=True)

    go.touch()
    async with asyncio.timeout(60):
        done = await _scratch_run(sm, cell=cell)
    assert (done["status"], done["value"]) == ("ok", 7)
    assert "epoch 1" in done["stdout"]
    assert runs.read_text() == "x"
    assert [c.id for c in sm.get_session(session_id).notebook_state.cells] == [cell]

    # Its result was given: the cell runs again.
    assert (await _scratch_run(sm, cell=cell))["status"] == "ok"
    assert runs.read_text() == "xx"


@pytest.mark.asyncio
async def test_a_long_run_that_ended_unwatched_tells_how_it_failed(scratch, tmp_path):
    sm, session_id = scratch
    go = tmp_path / "go"
    source = (
        "import time\nfrom pathlib import Path\n"
        f"while not Path({str(go)!r}).exists():\n    time.sleep(0.05)\n"
        "1 / 0"
    )
    cell = (await _scratch_run(sm, source, wait_seconds=0.2))["cell"]
    go.touch()
    async with asyncio.timeout(60):
        while await ws.cells_under_run(session_id) != (set(), set()):
            await asyncio.sleep(0.05)

    failed = await _scratch_run(sm, cell=cell)
    assert failed["status"] == "error" and "ZeroDivisionError" in failed["traceback"]


async def _ended_unwatched(sm, session_id, go, source):
    """A run of *source* its caller stopped waiting for, which then ended."""
    waits = f"import time\nfrom pathlib import Path\nwhile not Path({str(go)!r}).exists():\n"
    started = await _scratch_run(sm, f"{waits}    time.sleep(0.05)\n{source}", wait_seconds=0.2)
    assert started["status"] == "running", started
    go.touch()
    async with asyncio.timeout(60):
        while await ws.cells_under_run(session_id) != (set(), set()):
            await asyncio.sleep(0.05)
    return started["cell"]


@pytest.mark.asyncio
async def test_a_long_run_out_of_date_when_asked_for_runs_again(scratch, tmp_path):
    sm, session_id = scratch
    base = (await _scratch_run(sm, "base = 1"))["cell"]
    cell = await _ended_unwatched(sm, session_id, tmp_path / "go", "total = base + 1\ntotal")
    await _scratch_run(sm, "base = 10", cell=base)

    assert (await _scratch_run(sm, cell=cell))["value"] == 11


@pytest.mark.asyncio
async def test_a_stop_too_late_gives_the_result(scratch, tmp_path):
    sm, session_id = scratch
    cell = await _ended_unwatched(sm, session_id, tmp_path / "go", "7")

    late = await _scratch_run(sm, cell=cell, stop=True)
    assert (late["status"], late["value"]) == ("ok", 7)
    assert "not running" in (await _scratch_run(sm, cell=cell, stop=True))["error"]


@pytest.mark.asyncio
async def test_a_long_run_the_server_failed_says_what_to_do(scratch, tmp_path, monkeypatch):
    sm, _ = scratch

    async def fails(*_args, **_kwargs):
        await asyncio.sleep(0.5)

    monkeypatch.setattr(ws, "execute_cell_and_broadcast", fails)
    cell = (await _scratch_run(sm, "x = 1", wait_seconds=0.1))["cell"]
    failed = await _scratch_run(sm, cell=cell)
    assert "the server failed" in failed["error"] and "fresh=True" in failed["fix"]


@pytest.mark.asyncio
async def test_a_wait_counts_what_comes_before_the_cell(scratch, monkeypatch):
    sm, session_id = scratch
    session = sm.get_session(session_id)
    waited = []
    execute = ws.execute_cell_exclusive

    async def slow():
        await asyncio.sleep(0.5)

    async def recorded(*args, **kwargs):
        waited.append(kwargs["wait_seconds"])
        return await execute(*args, **kwargs)

    monkeypatch.setattr(session, "refresh_project_environment", slow)
    monkeypatch.setattr(ws, "execute_cell_exclusive", recorded)
    assert (await _scratch_run(sm, "x = 1", wait_seconds=30))["status"] == "ok"
    assert 0 < waited[0] <= 29.5


@pytest.mark.asyncio
async def test_a_long_run_can_be_stopped(scratch):
    sm, _ = scratch
    cell = (await _scratch_run(sm, "import time\ntime.sleep(600)", wait_seconds=0.2))["cell"]

    stopped = await _scratch_run(sm, cell=cell, stop=True)
    assert (stopped["cell"], stopped["status"]) == (cell, "cancelled")

    assert "not running" in (await _scratch_run(sm, cell=cell, stop=True))["error"]
    assert (await _scratch_run(sm, "x = 1"))["status"] == "ok"


@pytest.mark.asyncio
async def test_a_run_of_nothing_is_refused(scratch):
    sm, _ = scratch
    assert "`source`" in (await _scratch_run(sm))["fix"]
    assert "`cell`" in (await _scratch_run(sm, "x = 1", stop=True))["fix"]


@pytest.mark.asyncio
async def test_a_failed_upstream_is_named_as_failed(scratch):
    sm, _ = scratch
    upstream = await _scratch_run(sm, "x = 1 / 0")
    assert upstream["status"] == "error"

    out = await _scratch_run(sm, "y = x + 1")
    assert out["reran"] == [{"cell": upstream["cell"], "reason": "it had failed"}]


def test_scratchpad_shows_storage_its_sweep_could_not_free(scratch):
    from dataclasses import asdict

    from strata.notebook.scratch_storage import SAFE_TO_DELETE, Storage, storage_path

    sm, session_id = scratch
    path = storage_path(sm.get_session(session_id).path)
    held = [{"cell": "a", "bytes": 300}]
    under = Storage(store_bytes=100, soft_limit_bytes=200, over_by_bytes=0, swept_at=0.0)
    path.write_text(json.dumps(asdict(under)))
    assert "storage" not in _scratchpad(sm)

    over = Storage(
        store_bytes=300, soft_limit_bytes=200, over_by_bytes=100, swept_at=0.0, largest=held
    )
    path.write_text(json.dumps(asdict(over)))
    storage = _scratchpad(sm)["storage"]
    assert (storage["over_by_bytes"], storage["largest"]) == (100, held)
    assert "strata scratch ls" in storage["fix"] and SAFE_TO_DELETE in storage["fix"]


@pytest.mark.asyncio
async def test_a_run_needing_a_retired_cell_gets_its_source_in_the_fix(scratch):
    from strata.notebook.ops import LocalNotebookOps
    from strata.notebook.scratch_storage import retire_cell, scratch_manager

    sm, session_id = scratch
    session = sm.get_session(session_id)
    gone = (await _scratch_run(sm, "x = 41"))["cell"]
    ops = LocalNotebookOps.from_session(session)
    retire_cell(ops, session.path, scratch_manager(session.path), ops.get_cell(gone))

    failed = await _scratch_run(sm, "x + 1")
    assert failed["status"] == "error"
    assert gone in failed["fix"] and "x = 41" in failed["fix"]


@pytest.mark.asyncio
async def test_a_retired_cell_or_its_variable_asked_for_by_name_gets_its_source(scratch):
    from strata.notebook.ops import LocalNotebookOps
    from strata.notebook.scratch_storage import retire_cell, scratch_manager

    sm, session_id = scratch
    session = sm.get_session(session_id)
    gone = (await _scratch_run(sm, "x = 41"))["cell"]
    ops = LocalNotebookOps.from_session(session)
    retire_cell(ops, session.path, scratch_manager(session.path), ops.get_cell(gone))

    refused = await _scratch_run(sm, "x = 42", cell=gone)
    assert refused["status"] == "error"
    assert "x = 41" in refused["fix"]
    looked = mcp_server._scratchpad(sm, name="x")
    assert looked["defined"] is False
    assert gone in looked["fix"] and "x = 41" in looked["fix"]


@pytest.mark.asyncio
async def test_a_failure_on_something_else_keeps_its_own_fix(scratch):
    from strata.notebook.ops import LocalNotebookOps
    from strata.notebook.scratch_storage import retire_cell, scratch_manager

    sm, session_id = scratch
    session = sm.get_session(session_id)
    gone = (await _scratch_run(sm, "x = 41"))["cell"]
    ops = LocalNotebookOps.from_session(session)
    retire_cell(ops, session.path, scratch_manager(session.path), ops.get_cell(gone))

    failed = await _scratch_run(sm, "1 / 0\nx")
    assert failed["status"] == "error"
    assert "x = 41" not in failed.get("fix", "")


@pytest.fixture
def scratchpad(tmp_path):
    """A SessionManager over one scratchpad (it keeps every variable), and its path."""
    sm = SessionManager()
    path = create_notebook(tmp_path, "scratch", scratchpad=True)
    sm.open_notebook(path)
    return sm, path


@pytest.mark.asyncio
async def test_a_scratchpad_warns_of_shared_outputs_only_where_a_cell_reads_both(
    scratchpad, monkeypatch
):
    sm, path = scratchpad
    frames = []

    async def record(notebook_id, message, **kwargs):
        frames.append(message)

    monkeypatch.setattr(ws, "_broadcast_message", record)
    made = await _scratch_run(sm, "recs = [{'a': 1}]\nr = recs[0]")
    assert made["status"] == "ok" and "diagnostics" not in made
    # Nor does its console in the browser.
    (output,) = [f["payload"] for f in frames if f["type"] == "cell_output"]
    assert output["mutation_warnings"] == []
    # Recorded for its readers, through every time its result is applied.
    session = sm.get_session(sm.list_sessions()[0])
    assert session.notebook_state.get_cell(made["cell"]).shared_outputs == [["recs", "r", "dict"]]
    assert "diagnostics" not in await _scratch_run(sm, "len(recs)")

    # Kept across a restart: the reader may come long after.
    sm2 = SessionManager()
    sm2.open_notebook(path)
    both = await _scratch_run(sm2, "recs[0] is r")
    assert both["value"] is False
    (diagnostic,) = both["diagnostics"]
    assert diagnostic["code"] == "shared_input"
    assert diagnostic["message"].startswith(
        f"'recs' and 'r' shared a mutable dict object in cell {made['cell']}; "
    )


@pytest.mark.asyncio
async def test_a_notebook_too_warns_the_cell_that_reads_both(scratch):
    """As a scratchpad does (#1871): the cell that made them is not warned."""
    sm, session_id = scratch
    session = sm.get_session(session_id)
    made = await _scratch_run(sm, "recs = [{'a': 1}]\nr = recs[0]")
    read = await _scratch_run(sm, "recs[0] is r")

    assert [d["code"] for d in read["diagnostics"]] == ["shared_input"]
    assert session.notebook_state.get_cell(made["cell"]).run_diagnostics == []


def test_the_output_frame_keeps_its_shape_for_a_shared_output_warning():
    from strata.notebook.execution_result import CellExecutionResult
    from strata.notebook.immutability import SharedOutputWarning
    from strata.notebook.ws_payloads import cell_result_payload

    warning = SharedOutputWarning(
        var_name="recs", message="m", suggestion="s", shared_with="r", shared_type="dict"
    )
    result = CellExecutionResult(cell_id="c", success=True, mutation_warnings=[warning])

    payload = cell_result_payload(True, ws._execution_result_payload("c", result))
    assert payload["mutation_warnings"] == [{"var_name": "recs", "message": "m", "suggestion": "s"}]


@pytest.mark.asyncio
async def test_a_reader_whose_run_reran_the_cell_that_made_its_values_is_warned(scratchpad):
    """The producer runs as the reader's upstream step, and its result is applied twice."""
    sm, _ = scratchpad
    made = await _scratch_run(sm, "recs = [{'a': 1}]\nr = recs[0]")
    session = sm.get_session(sm.list_sessions()[0])
    await _edit_cell(sm, session.id, made["cell"], "recs = [{'a': 2}]\nr = recs[0]")

    out = await _scratch_run(sm, "recs[0] is r")
    assert out["reran"] == [{"cell": made["cell"], "reason": "its source changed"}]
    assert [d["code"] for d in out["diagnostics"]] == ["shared_input"]
    assert session.notebook_state.get_cell(made["cell"]).shared_outputs == [["recs", "r", "dict"]]


def _apply(session, cell_id, **fields):
    from strata.notebook.execution_result import CellExecutionResult

    cell = session.notebook_state.get_cell(cell_id)
    session._set_run_diagnostics(cell, CellExecutionResult(cell_id=cell_id, **fields))
    return cell


@pytest.mark.asyncio
async def test_a_batch_reader_gets_the_shared_value_itself_and_no_warning(scratchpad):
    sm, _ = scratchpad
    made = await _scratch_run(sm, "recs = [{'a': 1}]\nr = recs[0]")
    reader = await _scratch_run(sm, "recs[0] is r")
    session = sm.get_session(sm.list_sessions()[0])
    producer = session.notebook_state.get_cell(made["cell"])

    def read_in(batch: str) -> list[str]:
        cell = _apply(session, reader["cell"], success=True, execution_method="batch", batch=batch)
        return [d.code for d in cell.run_diagnostics]

    producer.batch = "one"  # ran in the reader's harness: it handed on the values
    assert read_in("one") == []
    # Loaded from the store, as copies: it ran in another harness, or was a hit.
    producer.batch = "another"
    assert read_in("one") == ["shared_input"]
    producer.batch = None
    assert read_in("one") == ["shared_input"]
    (diagnostic,) = _apply(
        session, reader["cell"], success=True, execution_method="cold"
    ).run_diagnostics
    assert diagnostic.code == "shared_input"


@pytest.mark.asyncio
async def test_a_failed_run_leaves_the_pairs_of_the_values_still_stored(scratchpad):
    from strata.notebook.immutability import MutationWarning

    sm, _ = scratchpad
    made = await _scratch_run(sm, "recs = [{'a': 1}]\nr = recs[0]")
    session = sm.get_session(sm.list_sessions()[0])
    warning = MutationWarning(var_name="recs", message="m", suggestion=None)

    cell = _apply(session, made["cell"], success=False, mutation_warnings=[warning])
    assert cell.shared_outputs == [["recs", "r", "dict"]]
