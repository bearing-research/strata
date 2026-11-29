"""A cell's ambient ``strata`` client in a run no server serves says so (#1725).

``strata run`` executes in a process with no server, and the client's URL is the
configured one. A cell that called it failed with a bare ``URLError``.
"""

from __future__ import annotations

import json
import urllib.error
from pathlib import Path

import pytest

from strata.notebook import harness, pool_worker
from tests.notebook.test_cli import _build_notebook, _mk_fake_venv


@pytest.fixture
def closed_port():
    """A port nothing answers on: privileged, so no test's server can take it (a free one
    released could be), and refused at once (a bound one waits for a timeout on macOS)."""
    return 1


@pytest.fixture(autouse=True)
def _no_leftover_client(monkeypatch):
    # A client sets its module's ``_run_client``, which strata.checkpoint reads.
    monkeypatch.setattr(harness._client_mod, "_run_client", None)
    monkeypatch.setattr(pool_worker._client_mod, "_run_client", None)


def _inject(how: str, manifest: dict):
    namespace: dict = {}
    if how == "harness":
        return harness.inject_client(manifest, namespace)
    return pool_worker._inject_client({"output_dir": ".", **manifest}, namespace, None)


@pytest.mark.parametrize("how", ["harness", "pool_worker"])
def test_both_harnesses_raise_the_reason_in_place_of_the_socket_error(how, closed_port):
    url = f"http://127.0.0.1:{closed_port}"
    told = _inject(how, {"strata_url": url, "strata_unserved": "No server serves this run"})
    untold = _inject(how, {"strata_url": url})
    try:
        with pytest.raises(RuntimeError, match=r"^No server serves this run \("):
            told._request("GET", "/v1/health")
        with pytest.raises(urllib.error.URLError):
            untold._request("GET", "/v1/health")
    finally:
        told.close()
        untold.close()


def test_a_cell_using_it_under_strata_run_fails_saying_why(
    tmp_path: Path, monkeypatch, capsys, closed_port
):
    from strata.cli import main

    monkeypatch.setenv("STRATA_PORT", str(closed_port))
    nb = _build_notebook(
        tmp_path,
        cells=[
            (
                "scan",
                "rows = strata.materialize(inputs=[], transform={'executor': 'scan@v1'})\n",
                None,
            )
        ],
    )
    _mk_fake_venv(nb)

    assert main(["run", str(nb), "--no-sync", "--format", "json"]) != 0
    [cell] = json.loads(capsys.readouterr().out)["cells"]

    assert cell["status"] == "error"
    assert "needs a running Strata server, and none serves this run" in cell["error"]
    assert "strata cell run --server URL --session ID" in cell["error"]


def test_a_run_the_server_executes_has_no_reason(tmp_path: Path, monkeypatch):
    from strata import server
    from strata.notebook.executor import CellExecutor
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession

    nb = _build_notebook(tmp_path, cells=[("a", "x = 1\n", None)])
    executor = CellExecutor(NotebookSession(parse_notebook(nb), nb))
    assert executor._unserved()

    monkeypatch.setattr(server, "_state", object())
    assert executor._unserved() == ""
