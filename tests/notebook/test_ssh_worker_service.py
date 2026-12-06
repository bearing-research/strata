"""Tests for the SSH-worker service layer (establish + register / teardown).

A fake supervisor replaces tunnel and provisioning, so these cover registering the tunnel as a
`[[workers]]` entry and reversing it, against a real local notebook session.
"""

from __future__ import annotations

import pytest

from strata.notebook.parser import parse_notebook
from strata.notebook.remote_worker_supervisor import TunnelRecord
from strata.notebook.session import NotebookSession
from strata.notebook.ssh_worker_service import (
    default_worker_name,
    establish_ssh_worker,
    teardown_ssh_worker,
)
from tests.notebook.test_cli import _build_notebook


class FakeSupervisor:
    """Records establish/teardown and hands back a canned tunnel record."""

    def __init__(self) -> None:
        self.established: list[tuple[str, str]] = []
        self.torn_down: list[tuple[str, bool]] = []
        self.present: set[str] = set()

    def establish(self, name, ssh_target, **kwargs):
        self.established.append((name, ssh_target))
        self.present.add(name)
        return TunnelRecord(
            name=name,
            ssh_target=ssh_target,
            local_port=6000,
            remote_port=9000,
            remote_pid=42,
            healthy=True,
            executor_url="http://127.0.0.1:6000/v1/execute",
        )

    def teardown(self, name, *, stop_remote=False):
        self.torn_down.append((name, stop_remote))
        existed = name in self.present
        self.present.discard(name)
        return existed


@pytest.fixture
def session(tmp_path):
    nb = _build_notebook(tmp_path, cells=[("a", "x = 1", None)])
    return NotebookSession(parse_notebook(nb), nb)


def test_default_worker_name_slugifies_host():
    assert default_worker_name("user@gpu-box.internal") == "gpu-box.internal"
    assert default_worker_name("gpu-box") == "gpu-box"
    assert default_worker_name("user@10.0.0.5:22") == "10.0.0.5"
    assert default_worker_name("@") == "remote"


def test_establish_registers_worker_and_sets_default(session):
    sup = FakeSupervisor()
    record = establish_ssh_worker(session, sup, ssh_target="user@gpu-box", set_default=True)
    assert record.executor_url == "http://127.0.0.1:6000/v1/execute"
    assert sup.established == [("gpu-box", "user@gpu-box")]
    # Registered as a direct executor worker, keyed to the target, set default.
    worker = next(w for w in session.notebook_state.workers if w.name == "gpu-box")
    assert worker.backend.value == "executor"
    assert worker.config.url == "http://127.0.0.1:6000/v1/execute"
    assert worker.config.transport == "direct"
    assert worker.runtime_id == "ssh:user@gpu-box"
    assert session.notebook_state.worker == "gpu-box"


def test_establish_honors_explicit_name(session):
    sup = FakeSupervisor()
    establish_ssh_worker(session, sup, ssh_target="user@box", name="gpu")
    assert [w.name for w in session.notebook_state.workers] == ["gpu"]
    assert session.notebook_state.worker is None  # set_default defaulted False


def test_establish_refused_in_service_mode(session, monkeypatch):
    sup = FakeSupervisor()
    started = []
    monkeypatch.setattr(
        "strata.notebook.workers.notebook_worker_definitions_editable", lambda state: False
    )
    with pytest.raises(PermissionError):
        establish_ssh_worker(
            session, sup, ssh_target="user@box", server_port=lambda: started.append(1)
        )
    assert started == []  # no listener for a connect refused
    assert sup.established == []  # never opened an SSH connection


def test_teardown_removes_registration_and_tunnel(session):
    sup = FakeSupervisor()
    establish_ssh_worker(session, sup, ssh_target="user@box", name="gpu", set_default=True)
    assert teardown_ssh_worker(session, sup, "gpu") is True
    assert sup.torn_down == [("gpu", False)]
    assert [w.name for w in session.notebook_state.workers] == []
    assert session.notebook_state.worker is None  # default cleared with the worker


def test_teardown_route_answers_403_when_definitions_are_server_managed(session, monkeypatch):
    import asyncio

    from fastapi import HTTPException

    from strata.notebook.routes import teardown_ssh_worker_endpoint

    establish_ssh_worker(session, FakeSupervisor(), ssh_target="user@box", name="gpu")
    monkeypatch.setattr(
        "strata.notebook.workers.notebook_worker_definitions_editable", lambda state: False
    )
    with pytest.raises(HTTPException) as excinfo:
        asyncio.run(teardown_ssh_worker_endpoint("nb", session, "gpu"))
    assert excinfo.value.status_code == 403
    assert "managed by the server" in excinfo.value.detail
    assert [w.name for w in session.notebook_state.workers] == ["gpu"]


def test_teardown_unregistered_name_still_tears_tunnel(session):
    sup = FakeSupervisor()
    sup.present.add("ghost")  # a tunnel with no notebook registration
    assert teardown_ssh_worker(session, sup, "ghost") is True
    assert sup.torn_down == [("ghost", False)]


@pytest.mark.parametrize("signed", [True, False], ids=["signed", "direct"])
def test_a_worker_that_reaches_the_server_is_registered_signed(session, signed):
    from dataclasses import replace

    from strata.notebook.remote_executor import SERVER_VIA_SOCKET

    class Supervisor(FakeSupervisor):
        def establish(self, name, ssh_target, **kwargs):
            self.server_port = kwargs["server_port"]
            return replace(super().establish(name, ssh_target, **kwargs), signed=signed)

    sup = Supervisor()

    establish_ssh_worker(session, sup, ssh_target="user@gpu-box", server_port=lambda: 7100)

    (worker,) = session.notebook_state.workers
    assert sup.server_port == 7100
    assert (worker.config.transport, worker.config.strata_url) == (
        ("signed", SERVER_VIA_SOCKET) if signed else ("direct", None)
    )
    assert worker.runtime_id == "ssh:user@gpu-box"  # cached results stay where they were
