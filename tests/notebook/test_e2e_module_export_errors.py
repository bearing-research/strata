"""E2E tests: unsupported cross-cell module export errors."""

from __future__ import annotations

import tempfile
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from tests.notebook.e2e_fixtures import (
    NotebookBuilder,
    create_test_app,
    execute_cell_and_wait,
    open_notebook_session,
    ws_connect,
)


@pytest.fixture
def setup():
    """Create app, client, and temp directory."""
    app = create_test_app()
    client = TestClient(app)
    with tempfile.TemporaryDirectory() as tmpdir:
        yield client, Path(tmpdir)


class TestUnsupportedModuleExports:
    """Unsupported reusable-code cells should fail clearly over WS."""

    def test_def_with_unresolved_runtime_dep_error_surfaces_over_websocket(self, setup):
        # ``x`` is bound nowhere in the notebook, so the synthetic module would
        # NameError when ``add`` is called; execution blocks with a precise message.
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell(
                "c1",
                """
def add(y):
    return x + y
""".strip(),
            )
            .add_cell("c2", "result = add(2)", after="c1")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                result = execute_cell_and_wait(ws, "c1")

                assert result["type"] == "cell_error"
                assert "cannot be shared across cells yet" in result["payload"]["error"]
                assert "function `add`" in result["payload"]["error"]
                assert "x" in result["payload"]["error"]

                state = ws.sync()
                c1 = next(cell for cell in state["payload"]["cells"] if cell["id"] == "c1")
                c2 = next(cell for cell in state["payload"]["cells"] if cell["id"] == "c2")
                assert c1["status"] == "error"
                assert c2["status"] == "idle"

    def test_top_level_lambda_error_surfaces_over_websocket(self, setup):
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell("c1", "add = lambda y: y + 1")
            .add_cell("c2", "result = add(2)", after="c1")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                result = execute_cell_and_wait(ws, "c1")

                assert result["type"] == "cell_error"
                assert "cannot be shared across cells yet" in result["payload"]["error"]
                assert (
                    "top-level lambdas are not shareable across cells" in result["payload"]["error"]
                )

                state = ws.sync()
                c1 = next(cell for cell in state["payload"]["cells"] if cell["id"] == "c1")
                c2 = next(cell for cell in state["payload"]["cells"] if cell["id"] == "c2")
                assert c1["status"] == "error"
                assert c2["status"] == "idle"

    def test_a_cell_that_cannot_share_its_code_is_refused_before_it_runs(self, setup):
        """Its code alone says so: hours of training are not lost to it."""
        client, tmp = setup
        ran = tmp / "ran"
        nb = (
            NotebookBuilder(tmp)
            .add_cell("c1", f"open({str(ran)!r}, 'w').close()\nadd = lambda y: y + 1")
            .add_cell("c2", "result = add(2)", after="c1")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                result = execute_cell_and_wait(ws, "c1")

        assert "cannot be shared across cells yet" in result["payload"]["error"]
        assert not ran.exists()
