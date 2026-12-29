"""E2E tests: staleness detection after source edits.

When an upstream cell's source changes, downstream cells should be
marked as stale, and re-execution should reflect the new values.
"""

from __future__ import annotations

import tempfile
import time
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
    app = create_test_app()
    client = TestClient(app)
    with tempfile.TemporaryDirectory() as tmpdir:
        yield client, Path(tmpdir)


class TestStalenessDetection:
    """Editing an upstream cell marks downstream cells as stale."""

    def test_source_edit_sends_dag_update(self, setup):
        client, tmp = setup
        nb = NotebookBuilder(tmp).add_cell("c1", "x = 1").add_cell("c2", "y = x + 1", after="c1")

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                ws.update_source("c1", "x = 100")

                dag_msg = ws.receive_until("dag_update")
                assert "edges" in dag_msg["payload"]
                assert "topological_order" in dag_msg["payload"]

    def test_re_execution_after_edit(self, setup):
        """After editing c1, re-executing c2 should use new c1 value."""
        client, tmp = setup
        nb = NotebookBuilder(tmp).add_cell("c1", "x = 1").add_cell("c2", "y = x + 1", after="c1")

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                execute_cell_and_wait(ws, "c1")
                execute_cell_and_wait(ws, "c2")

                ws.update_source("c1", "x = 100")
                ws.receive_until("dag_update")
                ws.clear()

                execute_cell_and_wait(ws, "c1")

                # c2 must see x=100.
                r2 = execute_cell_and_wait(ws, "c2")
                assert r2["type"] == "cell_output"
                assert "y" in r2["payload"]["outputs"]
                # Cache miss expected since c1 changed
                assert r2["payload"].get("cache_hit") is not True

    def test_edit_and_cascade(self, setup):
        """After editing c1, executing c2 triggers cascade to re-run c1."""
        client, tmp = setup
        nb = NotebookBuilder(tmp).add_cell("c1", "x = 1").add_cell("c2", "y = x + 1", after="c1")

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                execute_cell_and_wait(ws, "c1")
                execute_cell_and_wait(ws, "c2")

                # Edit c1 without re-executing it.
                ws.update_source("c1", "x = 999")
                ws.receive_until("dag_update")
                # Status frames may follow; they just accumulate in the buffer.
                ws.clear()

                # c1's source changed and its status was reset, so c2 cascades.
                result = execute_cell_and_wait(ws, "c2")
                assert result["type"] == "cell_output"
                assert "y" in result["payload"]["outputs"]

    def test_edit_exported_function_invalidates_downstream(self, setup):
        """Editing a module-exported function should invalidate downstream reuse."""
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell("c1", "def add(a, b):\n    return a + b")
            .add_cell("c2", "result = add(2, 3)", after="c1")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                execute_cell_and_wait(ws, "c1")
                first = execute_cell_and_wait(ws, "c2")
                assert first["type"] == "cell_output"
                assert first["payload"]["outputs"]["result"]["preview"] == 5

                resp = client.put(
                    f"/v1/notebooks/{sid}/cells/c1",
                    json={"source": "def add(a, b):\n    return a * b"},
                )
                assert resp.status_code == 200

                data = resp.json()
                c2 = next(cell for cell in data["cells"] if cell["id"] == "c2")
                # c2 ran, so the c1 edit invalidated its result: STALE with an UPSTREAM
                # reason, not a bare idle.
                assert c2["status"] == "stale"
                assert "upstream" in c2.get("staleness_reasons", [])

                ws.clear()
                updated = execute_cell_and_wait(ws, "c2")
                assert updated["type"] == "cell_output"
                assert updated["payload"].get("cache_hit") is not True
                assert updated["payload"]["outputs"]["result"]["preview"] == 6


class TestAnEditDuringARun:
    """Only the running cell is locked against edits, so its upstream can be
    edited while it runs. The run then read the upstream's old value."""

    def test_the_run_stays_running_and_finishes_stale(self, setup):
        client, tmp = setup
        release = tmp / "release"  # b runs until the test has edited a
        nb = (
            NotebookBuilder(tmp)
            .add_cell("a", "x = 1")
            .add_cell(
                "b",
                "import pathlib, time\n"
                f"while not pathlib.Path({str(release)!r}).exists():\n"
                "    time.sleep(0.05)\n"
                "y = x + 1",
                "a",
            )
            .add_cell("c", "z = y * 10\nz", "b")
        )
        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                execute_cell_and_wait(ws, "a")

                ws.execute_cell("b")
                ws.receive_until("cell_status", cell_id="b", status="running")
                ws.clear()
                ws.update_source("a", "x = 100")
                ws.receive_until("dag_update")
                ws.receive_until("cell_status", cell_id="c")  # the edit's verdicts are out

                # The edit's recompute left the running cell alone, in the
                # session and on the wire.
                assert session.notebook_state.get_cell("b").status.value == "running"
                assert not [
                    m for m in ws.messages_of_type("cell_status") if m["payload"]["cell_id"] == "b"
                ]

                release.touch()
                finished = ws.receive_until("cell_status", cell_id="b", max_messages=200)
                assert finished["payload"]["status"] == "stale"  # not ready
                statuses = {cell["id"]: cell["status"] for cell in ws.sync()["payload"]["cells"]}
                assert statuses["a"] in ("idle", "stale")  # edited, not re-run
                assert statuses["b"] == "stale"  # built from the old a

                ws.clear()
                output = execute_cell_and_wait(ws, "c")
                # Stale says so, so running c offers the cascade that
                # rebuilds a and b, and c computes from x = 100.
                assert ws.messages_of_type("cascade_prompt")
                assert "1010" in str(output["payload"])


class TestARestEditDuringARun:
    """REST edits keep the WebSocket's rules: the running cell refuses them, and any
    other edit leaves it running. Finding 15 (formal/tla/Staleness.tla)."""

    def _chain(self, tmp: Path, release: Path):
        return (
            NotebookBuilder(tmp)
            .add_cell("a", "x = 1")
            .add_cell(
                "b",
                "import pathlib, time\n"
                f"pathlib.Path({str(self._started(release))!r}).touch()\n"
                f"while not pathlib.Path({str(release)!r}).exists():\n"
                "    time.sleep(0.05)\n"
                "y = x + 1",
                "a",
            )
            .add_cell("c", "z = y * 10\nz", "b")
        )

    def _started(self, release: Path) -> Path:
        return release.with_name("b_started")

    def _wait_for_b(self, release: Path):
        """Until b's code runs. Its status says running a moment before, while Run All still
        checks what b reads: a deleted before that check is b's own input gone."""
        deadline = time.monotonic() + 60
        while not self._started(release).exists():
            assert time.monotonic() < deadline, "b never started"
            time.sleep(0.01)

    def test_the_running_cell_refuses_an_edit_and_a_delete(self, setup):
        client, tmp = setup
        release = tmp / "release"
        nb = self._chain(tmp, release)
        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                execute_cell_and_wait(ws, "a")
                ws.execute_cell("b")
                ws.receive_until("cell_status", cell_id="b", status="running")

                response = client.put(f"/v1/notebooks/{sid}/cells/b", json={"source": "y = 5"})
                assert response.status_code == 409
                assert response.json()["detail"]["code"] == "cell_busy"
                deleted = client.delete(f"/v1/notebooks/{sid}/cells/b")
                assert deleted.status_code == 409
                assert deleted.json()["detail"]["code"] == "cell_busy"
                assert session.notebook_state.get_cell("b").status.value == "running"

                release.touch()
                finished = ws.receive_until("cell_status", cell_id="b", max_messages=300)
                assert finished["payload"]["status"] == "ready"
                assert "y = x + 1" in session.notebook_state.get_cell("b").source

    def test_a_cell_a_run_all_is_done_with_can_be_deleted(self, setup):
        """The first cell stays the requested one until the whole run ends."""
        client, tmp = setup
        release = tmp / "release"
        nb = self._chain(tmp, release)
        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                ws.run_all()
                ws.receive_until("cell_status", cell_id="a", status="ready", max_messages=300)

                self._wait_for_b(release)

                assert client.delete(f"/v1/notebooks/{sid}/cells/a").status_code == 200
                assert session.notebook_state.get_cell("b").status.value == "running"

                release.touch()
                ws.receive_until("cell_output", cell_id="b", max_messages=300)

    @pytest.mark.parametrize(
        "giver, change",
        [("a", "delete"), ("a2", "delete"), ("a2", "rename"), ("a", "delete, and edit d")],
    )
    def test_a_cell_whose_input_went_during_a_run_all_does_not_run(self, setup, giver, change):
        """The batch holds the old x, which the notebook no longer gives d (or gives it from
        a, which a2 shadowed)."""
        client, tmp = setup
        release = tmp / "release"
        nb = self._chain(tmp, release)
        if giver == "a2":
            nb.add_cell("a2", "x = 2", "a")
        nb.add_cell("d", "w = x + 100", "c").add_cell("e", "w", "d")
        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                ws.run_all()
                ws.receive_until("cell_status", cell_id=giver, status="ready", max_messages=300)
                self._wait_for_b(release)
                url = f"/v1/notebooks/{sid}/cells/{giver}"
                if change.startswith("delete"):
                    changed = client.delete(url)
                else:
                    changed = client.put(url, json={"source": "q = 2"})
                if change.endswith("edit d"):
                    edited = {"source": "w = x + 100  # undone later"}
                    assert client.put(f"/v1/notebooks/{sid}/cells/d", json=edited).is_success
                release.touch()
                assert changed.status_code == 200

                told = ws.receive_until("cell_error", cell_id="d", max_messages=300)
                assert "deleted or changed while Run All was running" in told["payload"]["error"]
                ws.receive_until("cell_status", cell_id="d", status="error", max_messages=300)
                assert session.notebook_state.get_cell("d").artifact_uris == {}

    def test_an_edit_of_another_cell_leaves_it_running(self, setup):
        client, tmp = setup
        release = tmp / "release"
        nb = self._chain(tmp, release)
        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                execute_cell_and_wait(ws, "a")
                ws.execute_cell("b")
                ws.receive_until("cell_status", cell_id="b", status="running")

                response = client.put(f"/v1/notebooks/{sid}/cells/a", json={"source": "x = 100"})
                assert response.status_code == 200
                assert session.notebook_state.get_cell("b").status.value == "running"
                statuses = {cell["id"]: cell["status"] for cell in response.json()["cells"]}
                assert statuses["b"] == "running"

                release.touch()
                finished = ws.receive_until("cell_status", cell_id="b", max_messages=300)
                assert finished["payload"]["status"] == "stale"  # built from the old a


class TestDAGRestructuring:
    def test_add_new_dependency(self, setup):
        """Edit c2 to reference a new variable from c1."""
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell("c1", "x = 1\nz = 99")
            .add_cell("c2", "y = x + 1", after="c1")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                ws.update_source("c2", "y = x + z")
                dag_msg = ws.receive_until("dag_update")

                # DAG should show edges from c1 to c2 for both x and z
                edges = dag_msg["payload"]["edges"]
                c1_to_c2_vars = [
                    e["variable"]
                    for e in edges
                    if e["from_cell_id"] == "c1" and e["to_cell_id"] == "c2"
                ]
                assert "x" in c1_to_c2_vars
                assert "z" in c1_to_c2_vars

    def test_remove_dependency(self, setup):
        """Edit c2 to no longer reference c1's variable."""
        client, tmp = setup
        nb = NotebookBuilder(tmp).add_cell("c1", "x = 1").add_cell("c2", "y = x + 1", after="c1")

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                ws.update_source("c2", "y = 999")
                dag_msg = ws.receive_until("dag_update")

                # No edge from c1 to c2 anymore
                edges = dag_msg["payload"]["edges"]
                c1_to_c2 = [
                    e for e in edges if e["from_cell_id"] == "c1" and e["to_cell_id"] == "c2"
                ]
                assert len(c1_to_c2) == 0
