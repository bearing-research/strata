"""Establish and tear down SSH-tunneled workers for a notebook session.

The logic behind the ``/workers/ssh`` routes, testable without FastAPI or a
network. A worker is provisioned and tunneled via the supervisor, then
registered as a ``[[workers]]`` entry so it routes like any other.
"""

from __future__ import annotations

import logging
import re
from typing import TYPE_CHECKING

logger = logging.getLogger(__name__)

# How long connecting waits for a collection already underway on the notebook.
_ADD_WAIT_SECONDS = 60.0

if TYPE_CHECKING:
    from collections.abc import Callable

    from strata.notebook.left_runs import Recovered
    from strata.notebook.remote_worker_supervisor import RemoteWorkerSupervisor, TunnelRecord
    from strata.notebook.session import NotebookSession


def default_worker_name(ssh_target: str) -> str:
    """Derive a worker name from an SSH target's host (slugified)."""
    host = ssh_target.split("@")[-1].split(":")[0]
    slug = re.sub(r"[^a-zA-Z0-9._-]+", "-", host).strip("-.")
    return slug or "remote"


def establish_ssh_worker(
    session: NotebookSession,
    supervisor: RemoteWorkerSupervisor,
    *,
    ssh_target: str,
    name: str | None = None,
    remote_port: int | None = None,
    local_port: int | None = None,
    extras: str = "notebook",
    pin: str | None = None,
    install: bool = True,
    set_default: bool = False,
    server_port: Callable[[], int | None] | None = None,
) -> TunnelRecord:
    """Provision and tunnel a remote worker, register it in ``notebook.toml``; return the tunnel.

    With *server_port* (``signed_listener.ssh_worker_server_port_from``), called once the
    connect is allowed, a worker the box lets reach that port back through the tunnel runs
    on the signed transport: its console and ``# @output_dir`` files arrive while a cell
    runs.

    Raises :class:`PermissionError` before provisioning if worker definitions
    are not editable (service mode, or ``notebook_workers_editable`` off). A failed
    registration tears the tunnel down.
    """
    from strata.notebook.ops import LocalNotebookOps, NotebookOpsError
    from strata.notebook.remote_executor import SERVER_VIA_SOCKET
    from strata.notebook.workers import (
        notebook_worker_definitions_editable,
        scratchpad_worker_refusal,
    )

    if not notebook_worker_definitions_editable(session.notebook_state):
        raise PermissionError("worker definitions are managed by the server")

    worker_name = name or default_worker_name(ssh_target)
    # Before provisioning anything: the registration would be refused after.
    if worker_name == "local":
        raise NotebookOpsError("'local' is reserved for the built-in worker")
    refusal = scratchpad_worker_refusal(session.notebook_state, worker_name)
    if refusal is not None:
        raise NotebookOpsError(refusal)
    record = supervisor.establish(
        worker_name,
        ssh_target,
        remote_port=remote_port,
        local_port=local_port,
        extras=extras,
        pin=pin,
        install=install,
        server_port=server_port() if server_port is not None else None,
    )
    try:
        LocalNotebookOps.from_session(session).add_worker(
            worker_name,
            url=record.executor_url,
            transport="signed" if record.signed else "direct",
            strata_url=SERVER_VIA_SOCKET if record.signed else None,
            # Per-target runtime id keeps this worker's cached results apart from local runs.
            runtime_id=f"ssh:{record.ssh_target}",
            set_default=set_default,
        )
    except NotebookOpsError:
        supervisor.teardown(worker_name)  # don't leave a tunnel with no registration
        raise
    # add_worker reloaded the session.
    return record


def collect_left_runs(session: NotebookSession, name: str) -> list[Recovered]:
    """Keep what this notebook's runs lost on worker *name* left there (``left_runs``).

    Best effort: the worker is connected whatever this finds.
    """
    from strata.notebook.executor import CellExecutor

    spec = next((w for w in session.notebook_state.workers if w.name == name), None)
    if spec is None:
        return []
    try:
        # Not for as long as a failed run's collection would: someone is waiting.
        return CellExecutor(session).collect_left_runs(spec, wait=_ADD_WAIT_SECONDS) or []
    except Exception:
        logger.exception("Could not collect lost runs from worker %s", name)
        return []


def teardown_ssh_worker(
    session: NotebookSession,
    supervisor: RemoteWorkerSupervisor,
    name: str,
    *,
    stop_remote: bool = False,
) -> bool:
    """Close the tunnel for *name* and remove its ``[[workers]]`` entry.

    Returns whether a tunnel was present; a missing entry is a no-op.
    """
    from strata.notebook.ops import LocalNotebookOps

    existed = supervisor.teardown(name, stop_remote=stop_remote)
    if any(worker.name == name for worker in session.notebook_state.workers):
        # remove_worker reloads the session.
        LocalNotebookOps.from_session(session).remove_worker(name)
    return existed
