"""MCP server: expose the live notebook session to an external coding agent.

Mounted at ``/mcp`` (streamable HTTP) when ``mcp_enabled`` is set. Wraps the
:class:`~strata.notebook.ops.NotebookOps` contract the ``strata`` CLI drives,
so an agent operates a warm session (its artifact cache and cell state) rather
than an offline copy.

Needs the ``[mcp]`` extra: :func:`build_mcp_app` returns ``None`` without it.
Tool logic lives in module-level ``_*`` functions that take a
``SessionManager``, testable without an MCP client; :func:`build_mcp_app`
registers thin wrappers whose docstrings are the agent-facing tool descriptions.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import re
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal
from weakref import WeakKeyDictionary

import anyio
import anyio.to_thread

from strata.auth.principal import get_principal, principal_context
from strata.notebook.models import StalenessReason
from strata.notebook.ops import LocalNotebookOps, NotebookOpsError, RunResult
from strata.notebook.scopes import required_scopes_for_tool, session_visible_to_caller

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine
    from pathlib import Path

    from starlette.applications import Starlette

    from strata.notebook.execution_result import CellExecutionResult
    from strata.notebook.session import NotebookSession, SessionManager
    from strata.types import Principal


logger = logging.getLogger(__name__)

# How long an agent's tool call waits for a cell: under the 60 s that several MCP clients
# give a call before they cancel it.
RUN_WAIT_SECONDS = 50.0


def _resolve_ops(session_manager: SessionManager, session_id: str) -> LocalNotebookOps:
    """Wrap the server's warm session for *session_id* in ``LocalNotebookOps``.

    Raises ``ValueError`` (a tool error to the agent) when no such session is open:
    MCP operates on sessions the UI or CLI already opened, not arbitrary paths.
    """
    return LocalNotebookOps.from_session(_live_session(session_manager, session_id))


def _visible_sessions(session_manager: SessionManager) -> list[tuple[str, Any]]:
    """Every open ``(session_id, session)`` the caller may use."""
    return [
        (session_id, session)
        for session_id in session_manager.list_sessions()
        if (session := session_manager.get_session(session_id)) is not None
        and session_visible_to_caller(session)
    ]


def _list_notebooks(session_manager: SessionManager) -> list[dict[str, Any]]:
    """Return one ``{session_id, name, path}`` entry per open session the caller may use."""
    return [
        {"session_id": session_id, "name": session.notebook_state.name, "path": str(session.path)}
        for session_id, session in _visible_sessions(session_manager)
    ]


def _get_notebook(session_manager: SessionManager, session_id: str) -> dict[str, Any]:
    """Return every cell's curated view for an open session, in order."""
    ops = _resolve_ops(session_manager, session_id)
    return {"cells": [cell.model_dump(mode="json") for cell in ops.list_cells()]}


def _get_cell(session_manager: SessionManager, session_id: str, cell_id: str) -> dict[str, Any]:
    """Return one cell's curated view (source, status, outputs, …)."""
    return _resolve_ops(session_manager, session_id).get_cell(cell_id).model_dump(mode="json")


# So the handed-over file opens in the right tool. Unknown types keep ``.bin``.
_OUTPUT_EXTENSIONS = {
    "image/png": ".png",
    "text/markdown": ".md",
    "text/html": ".html",
    "json/object": ".json",
    "arrow/ipc": ".arrow",
    "pickle/object": ".pickle",
    "application/x-r-rds": ".rds",
}


def _save_cell_output(
    session_manager: SessionManager,
    session_id: str,
    cell_id: str,
    index: int = -1,
) -> dict[str, Any]:
    """Write one display output into the notebook and return where it landed.

    Always the notebook's own ``.strata/outputs/``, never a caller-named path, so
    the tool cannot become an arbitrary filesystem write.
    """
    from strata.notebook.ops import display_output_at

    session = _live_session(session_manager, session_id)
    cell = session.notebook_state.get_cell(cell_id)
    if cell is None:
        raise ValueError(f"no cell with id {cell_id!r}")
    output, resolved = display_output_at(cell, index)

    out_dir = session.path / ".strata" / "outputs"
    out_dir.mkdir(parents=True, exist_ok=True)
    ext = _OUTPUT_EXTENSIONS.get(output.content_type or "", ".bin")
    dest = out_dir / f"{cell_id}-{resolved}{ext}"
    saved = _resolve_ops(session_manager, session_id).save_output(cell_id, dest, index=resolved)
    return saved.model_dump(mode="json")


def _dag(session_manager: SessionManager, session_id: str) -> dict[str, Any]:
    """Return the dependency graph (edges, topological order, roots, leaves)."""
    return _resolve_ops(session_manager, session_id).dag().model_dump(mode="json")


def _get_variable(session_manager: SessionManager, session_id: str, name: str) -> dict[str, Any]:
    """Return the cell that defines *name*.

    When *name* is not defined, returns ``defined: False`` plus the available
    variable names, so a miss doubles as discovery.
    """
    ops = _resolve_ops(session_manager, session_id)
    producers = ops.dag().variable_producer
    producer = producers.get(name)
    if producer is None:
        return {"variable": name, "defined": False, "available": sorted(producers)}
    if producer.startswith(("sweep:", "fanout:")):
        # No single producing cell: list each instance and the name `lineage`
        # takes for it.
        from strata.notebook.dag import SweepProducer

        session = _live_session(session_manager, session_id)
        group = session.dag.variable_producer.get(name) if session.dag else None
        variants: list[dict[str, str]] = []
        if isinstance(group, SweepProducer):
            variants = [
                {
                    "variant": variant_name,
                    "cell_id": cell_id,
                    # Fan-out instances share a cell and differ by ``@variant=``;
                    # sweep members are separate cells storing the plain name.
                    "lineage_variable": (
                        f"{name}@variant={variant_name}" if group.fanout_cell is not None else name
                    ),
                }
                for variant_name, cell_id in group.variants
            ]
        return {"variable": name, "defined": True, "defined_in": producer, "variants": variants}
    # Let a get_cell failure propagate rather than report "defined".
    cell = ops.get_cell(producer).model_dump(mode="json")
    return {"variable": name, "defined": True, "defined_in": cell["id"], "cell": cell}


async def _set_variant(
    session_manager: SessionManager,
    session_id: str,
    group: str,
    active: str | None = None,
    mode: str | None = None,
) -> dict[str, Any]:
    """Switch a variant group's active variant and/or its mode, as the UI tab strip does.

    The group and variant names are checked against the ones cells declare: the
    writer would otherwise add a junk ``[[variant_group]]`` block to the committed
    notebook.toml for a typo, or report a variant the DAG is not using.
    """
    if active is None and mode is None:
        raise ValueError("Provide `active` and/or `mode`.")
    if mode is not None and mode not in ("switch", "sweep"):
        raise ValueError(f"unknown mode {mode!r} (switch|sweep)")

    session = _live_session(session_manager, session_id)
    cells = session.notebook_state.cells
    groups = sorted({c.variant_group for c in cells if c.variant_group})
    if group not in groups:
        raise ValueError(
            f"no variant group {group!r}. Declared: {', '.join(groups) or 'none'}. "
            "A group exists once a cell carries `# @variant <group> <name>`."
        )
    if active is not None:
        names = sorted(
            {c.variant_name for c in cells if c.variant_group == group and c.variant_name}
        )
        if active not in names:
            raise ValueError(
                f"group {group!r} has no variant {active!r}. Variants: {', '.join(names)}"
            )

    # Mode first, matching the route (`active` is ignored in sweep mode).
    if mode is not None:
        session.set_variant_mode(group, mode)
    if active is not None:
        session.set_variant_active(group, active)
    # Without the broadcast an attached viewer keeps stale tabs and badges.
    await _sync_and_broadcast(session_id, session)
    await _agent_note(session_id, "mcp", f"variant {group} → {active or mode}")
    return {
        "variant_groups": [
            vg.model_dump(mode="json") for vg in session.notebook_state.variant_groups
        ],
        "cells": [
            cell.model_dump(mode="json")
            for cell in _resolve_ops(session_manager, session_id).list_cells()
        ],
    }


def _status(session_manager: SessionManager, session_id: str) -> dict[str, Any]:
    """Return a compact per-cell status + staleness summary."""
    return _resolve_ops(session_manager, session_id).status().model_dump(mode="json")


async def _run_cell(
    session_manager: SessionManager,
    session_id: str,
    cell_id: str,
    mode: str = "normal",
    *,
    confirm_reads: bool = False,
    approve_reads: bool = False,
    wait_seconds: float | None = None,
) -> dict[str, Any]:
    """Execute a cell in the warm session, broadcasting live frames to spectators.

    Goes through ``execute_cell_and_broadcast`` (not the silent
    ``LocalNotebookOps.run_cell``) so an attached browser or TUI sees the run live.
    Returns the agent-facing ``RunResult`` view, or with *confirm_reads* the large
    reads that stopped it (as the REST route's 409). A run still going after
    *wait_seconds* is left to finish, with status ``running``.
    """
    from strata.notebook.ws import (
        NotebookBusyError,
        RunGoesOn,
        large_read_message,
        reads_to_confirm,
        run_cells,
    )

    if mode not in ("normal", "rerun", "force"):
        raise ValueError(f"unknown run mode {mode!r} (normal|rerun|force)")

    session = _live_session(session_manager, session_id)
    if session.notebook_state.get_cell(cell_id) is None:
        raise NotebookOpsError(f"no cell with id {cell_id!r}")

    await session.sync_a_moved_lock()
    block_reason = session.environment_execution_block_message()
    if block_reason:
        raise ValueError(block_reason)

    if confirm_reads or approve_reads:
        asking = await reads_to_confirm(
            session,
            run_cells(session, cell_id, mode),  # type: ignore[arg-type]
            force=mode != "normal",
        )
        if asking and not approve_reads:
            return {
                "cell_id": cell_id,
                "status": "error",
                "error_code": "large_read",
                "error": large_read_message(session),
                "reads": [read.payload() for read in asking],
            }
        for read in asking:
            session.approve_reads(read.cell_id, read.machine, read.fingerprint)

    try:
        run = await _execute(
            session,
            session_id,
            cell_id,
            mode,  # type: ignore[arg-type]
            wait_seconds=wait_seconds,
        )
    except RunGoesOn:
        await _agent_note(session_id, "mcp", f"started cell {cell_id}")
        return {
            "cell_id": cell_id,
            "status": "running",
            "next": "the run goes on; call get_cell with wait_seconds until its status is not "
            "running, or cancel_cell to stop it",
        }
    except NotebookBusyError as exc:
        raise NotebookOpsError(f"{exc} Retry after the current run finishes.")
    return run.model_dump(mode="json")


async def _execute(
    session: Any,
    session_id: str,
    cell_id: str,
    mode: Literal["normal", "rerun", "force"],
    operation: Callable[[Any], Coroutine[Any, Any, Any]] | None = None,
    wait_seconds: float | None = None,
) -> RunResult:
    """Run a cell and narrate it, under the WS handlers' reservation so an agent run
    can't race a browser's. *operation*, if given, runs the cell itself, inside it.

    Raises ``NotebookBusyError`` while another run holds the notebook, and
    ``NotebookOpsError`` when the executor itself failed (the server log has why), and
    ``RunGoesOn`` when the run outlasts *wait_seconds*.
    """
    from strata.notebook.ws import execute_cell_exclusive

    result = await execute_cell_exclusive(
        session, cell_id, session_id, mode=mode, operation=operation, wait_seconds=wait_seconds
    )
    return await _narrated(session_id, cell_id, result)


async def _narrated(session_id: str, cell_id: str, result: CellExecutionResult | None) -> RunResult:
    """What a finished run came to, said to whoever watches."""
    from strata.notebook.ops import _run_result_from_wire

    if result is None:
        raise NotebookOpsError(f"cell {cell_id!r} could not be executed")
    run = _run_result_from_wire(result.to_dict())
    await _agent_note(session_id, "mcp", f"ran cell {cell_id} → {run.status}")
    return run


async def _cancel_cell(
    session_manager: SessionManager, session_id: str, cell_id: str
) -> dict[str, Any]:
    """Cancel the cell's run, as the WS ``cell_cancel`` frame and the REST route do."""
    from strata.notebook.ops import CancelResult
    from strata.notebook.ws import cancel_cell_run

    session = _live_session(session_manager, session_id)
    cell = session.notebook_state.get_cell(cell_id)
    if cell is None:
        raise NotebookOpsError(f"no cell with id {cell_id!r}")
    cancelled = await cancel_cell_run(session, cell_id, session_id)
    if cancelled:
        await _agent_note(session_id, "mcp", f"cancelled cell {cell_id}")
    return CancelResult(cell_id=cell_id, cancelled=cancelled, status=cell.status).model_dump(
        mode="json"
    )


async def _set_widget_value(
    session_manager: SessionManager,
    session_id: str,
    cell_id: str,
    values: dict[str, Any],
) -> dict[str, Any]:
    """Set a widget cell's controls and re-materialize it, as dragging the slider does.

    Persists the values, re-runs the widget in force mode, marks downstream stale,
    and for a ``# @live`` widget chains the cost-gated cascade. Widget selection is
    runtime state, so editing the cell source alone cannot change it.
    """
    from strata.notebook.models import CellLanguage
    from strata.notebook.ops import NotebookOpsError, _run_result_from_wire
    from strata.notebook.widget_analyzer import analyze_widget_cell, coerce_widget_values
    from strata.notebook.ws import NotebookBusyError, apply_widget_values, execute_cell_exclusive

    session = _live_session(session_manager, session_id)
    cell = session.notebook_state.get_cell(cell_id)
    if cell is None:
        raise NotebookOpsError(f"no cell with id {cell_id!r}")
    if cell.language != CellLanguage.WIDGET:
        raise NotebookOpsError(f"cell {cell_id!r} is a {cell.language} cell, not a widget")

    descriptors = analyze_widget_cell(cell.source).descriptors
    coerced = coerce_widget_values(descriptors, values)
    if not coerced:
        declared = ", ".join(sorted(d.name for d in descriptors)) or "none"
        raise NotebookOpsError(
            f"no value in {sorted(values)} matches a control of cell {cell_id!r} "
            f"(declared: {declared})"
        )

    block_reason = session.environment_execution_block_message()
    if block_reason:
        raise ValueError(block_reason)

    try:
        result = await execute_cell_exclusive(
            session,
            cell_id,
            session_id,
            mode="force",
            # Same path as the WS handler: values written under the reservation,
            # and a `# @live` widget chains the same cost-gated cascade.
            operation=lambda execution_state: apply_widget_values(
                session, cell_id, coerced, execution_state, session_id
            ),
        )
    except NotebookBusyError as exc:
        raise NotebookOpsError(f"{exc} Retry after the current run finishes.")
    if result is None:
        raise NotebookOpsError(f"widget cell {cell_id!r} could not be re-materialized")

    # No reload: the shared path already broadcast everything, and a reload
    # from disk would label the cascade's fresh cells stale.
    await _agent_note(
        session_id,
        "mcp",
        "widget " + ", ".join(f"{name}={value}" for name, value in sorted(coerced.items())),
    )
    return {
        "cell_id": cell_id,
        "values": dict(cell.widget_values),
        "run": _run_result_from_wire(result.to_dict()).model_dump(mode="json"),
    }


async def _run_tests(
    session_manager: SessionManager, session_id: str, cell_id: str
) -> dict[str, Any]:
    """Run a cell's unit tests in the warm session and return per-test outcomes."""
    ops = _resolve_ops(session_manager, session_id)
    result = await ops.run_tests(cell_id)
    await _agent_note(
        session_id,
        "mcp",
        f"ran tests for {cell_id} → {result.passed} passed, {result.failed} failed",
    )
    return result.model_dump(mode="json")


async def _broadcast_notebook(session_id: str, session: Any) -> None:
    """Push a full ``notebook_state`` to the session's WS spectators after a mutation.

    The offline ``LocalNotebookOps`` verbs do not broadcast; this makes an agent's
    edits appear live in an attached browser or TUI.
    """
    from strata.notebook.ws import broadcast_notebook_sync

    await broadcast_notebook_sync(session_id, session)


async def _agent_note(session_id: str, source: Literal["mcp", "agent"], text: str) -> None:
    """Surface a one-line ``agent_note`` frame in an attached terminal viewer's Agent tab.

    ``source`` is ``"mcp"`` for narrated tool actions and ``"agent"`` for explicit
    notes. A no-op when nothing is attached.
    """
    from strata.notebook.protocol import MessageType
    from strata.notebook.ws import _broadcast_message, _make_message, next_notebook_sequence
    from strata.notebook.ws_payloads import AgentNotePayload

    await _broadcast_message(
        session_id,
        # A real sequence: a hard-coded 0 reads as a gap to a client.
        _make_message(
            MessageType.AGENT_NOTE,
            next_notebook_sequence(session_id),
            AgentNotePayload(source=source, text=text).model_dump(mode="json"),
        ),
    )


def _live_session(session_manager: SessionManager, session_id: str):
    """Return the server's warm session for *session_id*, or raise ``ValueError``."""
    session = session_manager.get_session(session_id)
    if session is None or not session_visible_to_caller(session):
        raise ValueError(f"no open notebook session {session_id!r}; call list_notebooks first")
    # An agent's tool call is someone working in the notebook.
    session.touch()
    return session


async def _sync_and_broadcast(session_id: str, session: Any) -> None:
    """Broadcast the live session after a file mutation.

    The mutation already reloaded it: ``LocalNotebookOps.from_session`` verbs and the
    session's variant setters ``reload()`` the server's live session in place, and a
    second reload would recompute staleness again on the event loop.
    """
    await _broadcast_notebook(session_id, session)


async def _add_cell(
    session_manager: SessionManager,
    session_id: str,
    source: str,
    after: str | None = None,
    language: str = "python",
    author: str | None = None,
) -> dict[str, Any]:
    """Add a new cell (backend-minted id), then sync + broadcast the new state."""
    session = _live_session(session_manager, session_id)
    view = LocalNotebookOps.from_session(session, author=author).add_cell(
        source, after=after, language=language
    )
    # A notebook opened without R cells has no R pool yet.
    await session.start_missing_warm_pools()
    await _sync_and_broadcast(session_id, session)
    await _agent_note(session_id, "mcp", f"added {language} cell {view.id}")
    return view.model_dump(mode="json")


async def _run_snippet(
    session_manager: SessionManager,
    session_id: str,
    source: str,
    after: str | None = None,
    language: str = "python",
    author: str | None = None,
    wait_seconds: float | None = None,
) -> dict[str, Any]:
    """Add a cell and run it immediately (the one-call scratchpad primitive).

    Returns the new cell view with the run result under ``run``.
    """
    view = await _add_cell(session_manager, session_id, source, after, language, author)
    run = await _run_cell(
        session_manager, session_id, view["id"], "normal", wait_seconds=wait_seconds
    )
    # The _add_cell view is pre-run; re-fetch to include rendered outputs.
    view = _get_cell(session_manager, session_id, view["id"])
    view["run"] = run
    return view


async def _edit_cell(
    session_manager: SessionManager,
    session_id: str,
    cell_id: str,
    source: str,
    author: str | None = None,
    *,
    by_its_run: bool = False,
) -> dict[str, Any]:
    """Replace a cell's source, then sync + broadcast the new state.

    Refused while the cell is running or requested, unless *by_its_run*: the
    scratchpad's run edits its own cell under its reservation, before it starts.
    """
    from strata.notebook.ws import cells_under_run

    session = _live_session(session_manager, session_id)
    _, busy = await cells_under_run(session_id)
    if cell_id in busy and not by_its_run:
        raise NotebookOpsError(
            f"Cannot update cell {cell_id} while it is executing; retry after it finishes"
        )
    view = LocalNotebookOps.from_session(session, author=author).edit_cell(cell_id, source)
    await _sync_and_broadcast(session_id, session)
    await _agent_note(session_id, "mcp", f"edited cell {cell_id}")
    return view.model_dump(mode="json")


async def _remove_cell(
    session_manager: SessionManager, session_id: str, cell_id: str
) -> dict[str, Any]:
    """Delete a cell (and its source / test files), then sync + broadcast.

    Refused while the cell is running or requested: gone, its run could not be cancelled.
    """
    from strata.notebook.ws import cells_under_run

    session = _live_session(session_manager, session_id)
    _, busy = await cells_under_run(session_id)
    if cell_id in busy:
        raise NotebookOpsError(f"Cell {cell_id} is running; cancel_cell stops it")
    LocalNotebookOps.from_session(session).remove_cell(cell_id)
    await _sync_and_broadcast(session_id, session)
    await _agent_note(session_id, "mcp", f"removed cell {cell_id}")
    return {"removed": cell_id}


async def _move_cell(
    session_manager: SessionManager, session_id: str, cell_id: str, index: int
) -> dict[str, Any]:
    """Move a cell to ``index`` in notebook order, then sync + broadcast."""
    session = _live_session(session_manager, session_id)
    cells = LocalNotebookOps.from_session(session).move_cell(cell_id, index)
    await _sync_and_broadcast(session_id, session)
    await _agent_note(session_id, "mcp", f"moved cell {cell_id} to position {index}")
    return {"cells": [cell.model_dump(mode="json") for cell in cells]}


async def _add_dependency(
    session_manager: SessionManager, session_id: str, package: str
) -> dict[str, Any]:
    """Add a Python dependency (``uv add``) to the warm session, then broadcast.

    ``mutate_dependency`` updates the live session in place, so no reload is needed.
    """
    session = _live_session(session_manager, session_id)
    result = await LocalNotebookOps.from_session(session).add_dependency(package)
    await _broadcast_notebook(session_id, session)
    await _agent_note(session_id, "mcp", f"added dependency {package}")
    return result.model_dump(mode="json")


async def _remove_dependency(
    session_manager: SessionManager, session_id: str, package: str
) -> dict[str, Any]:
    """Remove a Python dependency (``uv remove``) from the warm session, then broadcast."""
    session = _live_session(session_manager, session_id)
    result = await LocalNotebookOps.from_session(session).remove_dependency(package)
    await _broadcast_notebook(session_id, session)
    await _agent_note(session_id, "mcp", f"removed dependency {package}")
    return result.model_dump(mode="json")


async def _note(session_manager: SessionManager, session_id: str, message: str) -> dict[str, Any]:
    """Push an explicit narration line into the terminal viewer's Agent tab."""
    _live_session(session_manager, session_id)  # validate the session exists
    await _agent_note(session_id, "agent", message)
    return {"ok": True}


def _list_workers(session_manager: SessionManager, session_id: str) -> dict[str, Any]:
    """Return the notebook's registered workers + the default (read-only)."""
    return _resolve_ops(session_manager, session_id).list_workers().model_dump(mode="json")


async def _add_worker(
    session_manager: SessionManager,
    session_id: str,
    name: str,
    url: str,
    transport: str = "direct",
    runtime_id: str | None = None,
    token_env: str | None = None,
    set_default: bool = False,
) -> dict[str, Any]:
    """Register an executor worker in the notebook, then sync + broadcast."""
    session = _live_session(session_manager, session_id)
    view = LocalNotebookOps.from_session(session).add_worker(
        name,
        url=url,
        transport=transport,
        runtime_id=runtime_id,
        token_env=token_env,
        set_default=set_default,
    )
    await _sync_and_broadcast(session_id, session)
    await _agent_note(session_id, "mcp", f"registered worker {name} → {url}")
    return view.model_dump(mode="json")


async def _remove_worker(
    session_manager: SessionManager, session_id: str, name: str
) -> dict[str, Any]:
    """Remove a notebook-scoped worker, then sync + broadcast."""
    session = _live_session(session_manager, session_id)
    view = LocalNotebookOps.from_session(session).remove_worker(name)
    await _sync_and_broadcast(session_id, session)
    await _agent_note(session_id, "mcp", f"removed worker {name}")
    return view.model_dump(mode="json")


async def _set_default_worker(
    session_manager: SessionManager, session_id: str, name: str | None
) -> dict[str, Any]:
    """Set (or clear) the notebook default worker, then sync + broadcast."""
    session = _live_session(session_manager, session_id)
    view = LocalNotebookOps.from_session(session).set_default_worker(name)
    await _sync_and_broadcast(session_id, session)
    await _agent_note(session_id, "mcp", f"default worker → {name or 'local'}")
    return view.model_dump(mode="json")


async def _connect_ssh_worker(
    session_manager: SessionManager,
    session_id: str,
    ssh_target: str,
    name: str | None = None,
    set_default: bool = True,
    install: bool = True,
) -> dict[str, Any]:
    """Provision, tunnel and register a remote worker over SSH, then broadcast.

    The tunnel must live in this process, so the server-owned supervisor runs in a
    thread. Returns the tunnel record plus the updated worker list.
    """
    import asyncio
    from dataclasses import asdict

    from strata.api.signed_listener import ssh_worker_server_port_from
    from strata.notebook.routes import get_worker_supervisor
    from strata.notebook.ssh_worker_service import collect_left_runs, establish_ssh_worker

    session = _live_session(session_manager, session_id)
    record = await asyncio.to_thread(
        establish_ssh_worker,
        session,
        get_worker_supervisor(),
        ssh_target=ssh_target,
        name=name,
        install=install,
        set_default=set_default,
        server_port=ssh_worker_server_port_from(asyncio.get_running_loop()),
    )
    recovered = await asyncio.to_thread(collect_left_runs, session, record.name)
    await _sync_and_broadcast(session_id, session)
    await _agent_note(
        session_id, "mcp", f"connected ssh worker {record.name} → {record.ssh_target}"
    )
    return {
        "worker": asdict(record),
        "recovered": [asdict(run) for run in recovered],
        **_list_workers(session_manager, session_id),
    }


async def _disconnect_ssh_worker(
    session_manager: SessionManager,
    session_id: str,
    name: str,
    stop_remote: bool = False,
) -> dict[str, Any]:
    """Close a worker's SSH tunnel and remove its registration, then broadcast."""
    import asyncio

    from strata.notebook.routes import get_worker_supervisor
    from strata.notebook.ssh_worker_service import teardown_ssh_worker

    session = _live_session(session_manager, session_id)
    existed = await asyncio.to_thread(
        teardown_ssh_worker, session, get_worker_supervisor(), name, stop_remote=stop_remote
    )
    await _sync_and_broadcast(session_id, session)
    await _agent_note(session_id, "mcp", f"disconnected ssh worker {name}")
    return {"torn_down": existed, **_list_workers(session_manager, session_id)}


def _cell_output(session_manager: SessionManager, session_id: str, cell_id: str, variable: str):
    """The artifact a cell stored for one of its variables.

    Only variables a downstream cell reads become artifacts, so the error for a
    missing one says that too: it is the case an agent can act on.
    """
    session = _live_session(session_manager, session_id)
    manager = session.get_artifact_manager()
    for name, artifact in manager.list_cell_artifacts(cell_id):
        if name == variable:
            return manager.artifact_store, artifact
    # ``__console__`` / ``__display__N`` replay the run; ``__mount__<name>`` is what it wrote.
    stored = sorted(
        name
        for name, _ in manager.list_cell_artifacts(cell_id)
        if not name.startswith(("__console__", "__display__"))
    )
    raise ValueError(
        f"Cell {cell_id} has no stored output named {variable!r}. "
        f"Stored: {', '.join(stored) or 'none'}. Only variables a downstream "
        f"cell reads are kept as artifacts."
    )


def _chain(store, artifact, max_depth: int = 10) -> list[dict[str, Any]]:
    """Every step behind an artifact, newest first, as the page would show it."""
    from strata.services.artifact import ArtifactService

    lineage = ArtifactService().build_lineage(
        store,
        artifact=artifact,
        artifact_id=artifact.id,
        version=artifact.version,
        tenant_filter=None,
        max_depth=max_depth,
    )
    return [
        {
            "uri": node.uri,
            "type": node.type,
            "artifact_id": node.artifact_id,
            "version": node.version,
            "transform": node.transform_ref,
            "source": node.source,
            "build_env": node.build_env,
            "principal": node.principal,
            "content_sha256": node.content_sha256,
            "doi": node.doi,
        }
        for node in lineage.nodes
    ]


def _lineage(
    session_manager: SessionManager,
    session_id: str,
    cell_id: str,
    variable: str,
    max_depth: int = 10,
) -> dict[str, Any]:
    """The chain behind one of a cell's outputs."""
    store, artifact = _cell_output(session_manager, session_id, cell_id, variable)
    return {
        "artifact_id": artifact.id,
        "version": artifact.version,
        "provenance_hash": artifact.provenance_hash,
        "content_sha256": artifact.content_sha256,
        "steps": _chain(store, artifact, max_depth),
    }


def _promote(
    session_manager: SessionManager,
    session_id: str,
    cell_id: str,
    variable: str,
    name: str,
    alias: str | None = None,
    tags: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Copy a cell's output and its chain to the team store, and name it there."""
    from strata.artifact.transfer import RemoteStore, promote_artifact

    config = _server_config()
    base_url = getattr(config, "notebook_remote_store_url", None)
    if not base_url:
        raise ValueError(
            "No team store is configured, so there is nowhere to promote to. "
            "Set notebook_remote_store_url on the server."
        )

    store, artifact = _cell_output(session_manager, session_id, cell_id, variable)
    from strata.auth.principal import remote_store_headers

    target = RemoteStore(str(base_url), remote_store_headers(config))
    promotion = promote_artifact(
        store, target, artifact, name=name, alias=alias, tags=dict(tags or {})
    )
    return {
        "status": "pending" if promotion.alias_pending else "applied",
        "name": promotion.name,
        "artifact_uri": f"strata://artifact/{promotion.ref}",
        "copied": promotion.copied,
        "alias": promotion.alias,
        "store": str(base_url),
    }


def _publish_preflight(
    session_manager: SessionManager, session_id: str, cell_id: str, variable: str
) -> dict[str, Any]:
    """What publishing this output would put behind a link anyone can open.

    The whole chain travels: every upstream step's code and environment become
    readable by anyone with the URL.
    """
    store, artifact = _cell_output(session_manager, session_id, cell_id, variable)
    steps = _chain(store, artifact)
    return {
        "artifact_id": artifact.id,
        "version": artifact.version,
        "exposes": steps,
        "step_count": len(steps),
        "reads_source_of": [s["artifact_id"] for s in steps if s.get("source")],
        "note": (
            "Publishing mints a URL that needs no credentials. Every step "
            "listed here becomes readable through it, including the code each "
            "one ran."
        ),
    }


def _publish(
    session_manager: SessionManager,
    session_id: str,
    cell_id: str,
    variable: str,
    title: str | None = None,
) -> dict[str, Any]:
    """Mint the public link, after copying the chain to the store that serves it."""
    from strata.artifact.transfer import copy_chain

    store, artifact = _cell_output(session_manager, session_id, cell_id, variable)
    served = _served_store()
    published_id, published_version = artifact.id, artifact.version
    copied = 0
    if served is not None and served.db_path != store.db_path:
        # The link resolves from the served store, not the notebook's own;
        # without the copy the token lands where the page route never reads.
        written, landed = copy_chain(store, served, artifact, 10)
        copied = len(written)
        published_id, _, landed_version = landed.partition("@v=")
        published_version = int(landed_version)
    else:
        served = store

    # Stamp the caller for the audit row, as REST and CLI do. The tenant is
    # the artifact's own: the store refuses any other.
    caller = get_principal()
    publication = served.publish_artifact(
        published_id,
        published_version,
        title=title,
        published_by=caller.id if caller is not None else None,
    )
    return {
        # Empty when the version was already published: the store keeps only the
        # token's hash, so the link is shown once, when it is minted.
        "token": publication.token,
        "id": publication.id,
        "artifact_uri": f"strata://artifact/{published_id}@v={published_version}",
        "title": publication.title,
        "content_sha256": publication.content_sha256,
        "copied": copied,
    }


# --- scratchpad profile: two tools over the server's one session, no session_id ---

SCRATCHPAD_TOOLS = frozenset({"run", "scratchpad"})

# Why a cell is stale, in the agent's terms.
STALE_IN_AGENT_TERMS = {
    StalenessReason.SELF: "its source changed",
    StalenessReason.UPSTREAM: "an upstream cell changed",
    StalenessReason.ENV: "the environment changed",
    StalenessReason.EXTERNAL: "an input it declares changed",
    StalenessReason.FORCED: "a rerun was asked for",
    StalenessReason.CHECKING: "its mounted files are being hashed",
    StalenessReason.CODE: "a file it read changed",
}


class _Refused(Exception):
    """A scratchpad call that cannot go ahead, with the step that unblocks it."""

    def __init__(self, error: str, fix: str) -> None:
        super().__init__(error)
        self.fix = fix

    def view(self) -> dict[str, Any]:
        return {"status": "error", "error": str(self), "fix": self.fix}


def _notebook_url(session_id: str) -> str:
    """Where a person opens the session in the web UI."""
    config = _server_config()
    if config.public_base_url:
        # Behind a reverse proxy the bind address is not one a person can reach.
        origin = config.public_base_url.rstrip("/")
    else:
        host = "127.0.0.1" if config.host in ("0.0.0.0", "::") else config.host
        if ":" in host:
            host = f"[{host}]"
        origin = f"http://{host}:{config.port}"
    return f"{origin}{config.public_base_path}/#/notebook/{session_id}"


def _one_session(session_manager: SessionManager) -> tuple[str, Any]:
    """The server's one open session, or a refusal saying how to get to one."""
    open_sessions = _visible_sessions(session_manager)
    if not open_sessions:
        raise _Refused(
            "no notebook is open on this server",
            "open one: `strata agent --no-tui --server <this server's URL> <notebook dir>`",
        )
    if len(open_sessions) > 1:
        raise _Refused(
            f"{len(open_sessions)} notebooks are open on this server; the scratchpad uses one",
            "close all but one of them in the notebook UI",
        )
    session_id, session = open_sessions[0]
    session.touch()
    return session_id, session


def _stale_reason(reasons: list[str]) -> str:
    return ", ".join(STALE_IN_AGENT_TERMS[StalenessReason(reason)] for reason in reasons)


def _environment_fix(session: Any) -> str:
    from strata.notebook.project_env import ProjectEnvBackend

    if isinstance(session.backend, ProjectEnvBackend) and session.environment_sync_state in (
        "failed",
        "unknown",
    ):
        project = session.backend.described().get("project") or session.path.parent
        return (
            f"fix the project's environment in {project} (the error says "
            "how), then call `run` again: it tries again"
        )
    if session.environment_sync_state in ("failed", "unknown"):
        return f"run `uv sync` in {session.path}, then call `run` again"
    return "call `run` again once it finishes"


def _environment_view(session: Any) -> dict[str, Any]:
    """Where the cells run: the project's environment (``attached``, with what found it), or
    the scratchpad's own (``owned``)."""
    from strata.notebook.project_env import ProjectEnvBackend

    backend = session.backend
    if not isinstance(backend, ProjectEnvBackend):
        return {"mode": "owned"}
    described = backend.described()
    return {
        "mode": "attached",
        "project_python": described.get("attach"),
        "found_by": described.get("found_by"),
    }


def _why_it_ran(cell: Any) -> str:
    """Why an upstream cell ran before the one asked for."""
    if cell.status == "error":
        return "it had failed"
    reasons = cell.staleness.reasons if cell.staleness else []
    return _stale_reason(reasons) or "it had not run"


def _shown(cell: dict[str, Any]) -> dict[str, Any] | None:
    """The cell's last display output: what a trailing expression showed."""
    outputs = cell["outputs"]
    return outputs[-1] if outputs else None


def _as_stored(source: str) -> str:
    """*source* as the cell's file reads back."""
    return source.replace("\r\n", "\n").replace("\r", "\n")


def _same_cell(session: Any, source: str, fresh: bool) -> str | None:
    """The cell to run again instead of adding one with *source*: the last Python cell with
    exactly this source, if a cell added after every other would define and read what it
    does. A cell whose names a later one redefined, or that reads an older definition,
    computes something else. One that other cells read is not run again for a new value
    (``fresh``, ``# @nocache``, ``# @stochastic``): a new cell leaves their input as it was."""
    from strata.notebook.annotations import parse_annotations

    dag = session.dag
    if dag is None:
        return None
    source = _as_stored(source)
    for cell in reversed(session.notebook_state.cells):
        if cell.language != "python" or cell.source != source or cell.file_missing:
            continue
        # An earlier copy is behind this one on every count.
        current = cell.id not in dag.inactive_cells and all(
            dag.variable_producer.get(name) == cell.id for name in cell.defines
        )
        reads = (*cell.references, *cell.builtin_references)
        if not current or any(
            dag.read_producer(cell.id, name) != dag.variable_producer.get(name) for name in reads
        ):
            return None
        if dag.cell_downstream.get(cell.id):
            annotations = parse_annotations(cell.source, cell.language)
            if fresh or annotations.nocache or annotations.stochastic:
                return None
        return cell.id
    return None


@dataclass
class _GoingOn:
    """A scratchpad run whose caller stopped waiting before it ended."""

    source: str
    fresh: bool
    task: asyncio.Task[CellExecutionResult | None]
    reran: list[dict[str, str]]
    # What it computed from, as the run left it (``_computed_from``).
    left: dict[str, tuple[str, str]] | None = None


# By cell, until its result is asked for or the cell runs again.
_going_on: WeakKeyDictionary[NotebookSession, dict[str, _GoingOn]] = WeakKeyDictionary()


def _computed_from(session: NotebookSession, cell: str) -> dict[str, tuple[str, str]]:
    """The source and last-run token of *cell* and of every cell above it."""
    from strata.notebook import runs

    upstream = session.dag.cell_upstream if session.dag is not None else {}
    tokens = runs.read(session.path)
    found: dict[str, tuple[str, str]] = {}
    ahead = [cell]
    while ahead:
        cell_id = ahead.pop()
        state = session.notebook_state.get_cell(cell_id)
        if cell_id in found or state is None:
            continue
        found[cell_id] = (state.source, tokens.get(cell_id, ""))
        ahead.extend(upstream.get(cell_id, ()))
    return found


def _keep_going(session: NotebookSession, cell: str, going: _GoingOn) -> None:
    def ended(_task: asyncio.Task[CellExecutionResult | None]) -> None:
        going.left = _computed_from(session, cell)

    _going_on.setdefault(session, {})[cell] = going
    going.task.add_done_callback(ended)


def _forget(session: NotebookSession, cell: str, going: _GoingOn) -> None:
    runs = _going_on.get(session, {})
    if runs.get(cell) is going:
        del runs[cell]


def _run_to_join(
    session: NotebookSession, source: str | None, cell: str | None, fresh: bool
) -> tuple[str, _GoingOn] | None:
    """The run that a `run` with these arguments waits for instead of starting one: the one
    going on for that cell, or for the cell *source* would run again. One that has ended is
    for the cell alone to ask for, while nothing it computed from has changed or run since."""
    asked = cell or (_same_cell(session, source, False) if source is not None else None)
    going = _going_on.get(session, {}).get(asked or "")
    if asked is None or going is None:
        return None
    if going.task.done():
        if source is not None or fresh:
            return None
        if going.left is not None and going.left != _computed_from(session, asked):
            return None
    elif (source is not None and _as_stored(source) != going.source) or (fresh and not going.fresh):
        return None
    return asked, going


def _server_failed(cell: str) -> _Refused:
    return _Refused(
        f"the server failed running cell {cell!r}",
        f"call `run` again with cell={cell!r} and fresh=True; "
        "if it fails again, the server log has the cause",
    )


def _still_running(
    session_manager: SessionManager, session_id: str, cell: str, reran: list[dict[str, str]]
) -> dict[str, Any]:
    view = _get_cell(session_manager, session_id, cell)
    out: dict[str, Any] = {"cell": cell, "status": "running"}
    if reran:
        out["reran"] = reran
    # Until the cell is marked running, the console is the run's before.
    if view["status"] == "running":
        if view["console_stdout"]:
            out["stdout"] = view["console_stdout"]
        if view["console_stderr"]:
            out["stderr"] = view["console_stderr"]
    out["next"] = (
        f"the run goes on; call `run` with cell={cell!r} and no source to wait for its "
        "result, or with stop=True to end it"
    )
    out["url"] = _notebook_url(session_id)
    return out


async def _scratch_run(
    session_manager: SessionManager,
    source: str | None = None,
    cell: str | None = None,
    fresh: bool = False,
    wait_seconds: float | None = None,
    stop: bool = False,
) -> dict[str, Any]:
    """Add (or, given *cell*, replace) a Python cell, run it, and return a compact result.

    Without *source*, *cell* runs as it is. A run still going after *wait_seconds* is left to
    finish, and the next call for its cell waits for it. *stop* ends the cell's run instead."""
    from strata.notebook.ws import (
        NotebookBusyError,
        RunGoesOn,
        execute_cell_and_broadcast,
        finished_run,
        run_cells,
    )

    # From here: what comes before the cell counts against the client's patience too.
    deadline = None if wait_seconds is None else time.monotonic() + wait_seconds

    def left_to_wait() -> float | None:
        return None if deadline is None else max(deadline - time.monotonic(), 0.0)

    try:
        if cell is None and (source is None or stop):
            raise _Refused(
                "`run` was given no cell to stop" if stop else "`run` was given nothing to run",
                "pass `cell`; `scratchpad` lists the cells"
                if stop
                else "pass `source`, or the `cell` to run or wait for",
            )
        session_id, session = _one_session(session_manager)
        if cell is not None:
            existing = session.notebook_state.get_cell(cell)
            if existing is None:
                retired = _retired(session.path, cell=cell)
                fix = "call `scratchpad` for the cells there are, or leave out `cell` to add one"
                raise _Refused(
                    f"no cell {cell!r} in the scratchpad",
                    _came_back(retired, []) if retired is not None else fix,
                )
            if source is not None and existing.language != "python":
                raise _Refused(
                    f"cell {cell!r} is a {existing.language} cell, and `run` writes Python",
                    "leave out `cell` to add a Python cell",
                )
            if stop:
                if (await _cancel_cell(session_manager, session_id, cell))["cancelled"]:
                    _going_on.get(session, {}).pop(cell, None)
                    return {"cell": cell, "status": "cancelled", "url": _notebook_url(session_id)}
                if _run_to_join(session, None, cell, False) is None:
                    raise _Refused(f"cell {cell!r} is not running", "there is nothing to stop")
                # It ended first: its result, below.
                source, fresh = None, False
        joined = _run_to_join(session, source, cell, fresh)
        if joined is not None:
            cell, going = joined
            await asyncio.wait({going.task}, timeout=left_to_wait())
            if not going.task.done():
                return _still_running(session_manager, session_id, cell, going.reran)
            if source is None:
                # Whoever sent the source was not told to come back; the one who was may yet.
                _forget(session, cell, going)
            try:
                run = await _narrated(session_id, cell, await finished_run(cell, going.task))
            except NotebookOpsError:
                raise _server_failed(cell)
            return _scratch_result(session_manager, session_id, session, cell, run, going.reran)
        # A project whose files or packages changed is detected and probed again first.
        await session.refresh_project_environment()
        await session.sync_a_moved_lock()
        # Before the cell is added, so a refusal leaves nothing behind.
        block = session.environment_execution_block_message()
        if block:
            raise _Refused(block, _environment_fix(session))
        edited = cell is not None and source is not None
        added = reused = False
        if cell is None:
            assert source is not None  # refused above
            cell = _same_cell(session, source, fresh)
            reused = cell is not None
            if cell is None:
                cell = (await _add_cell(session_manager, session_id, source))["id"]
                added = True
        target: str = cell
        mode: Literal["normal", "rerun"] = "rerun" if fresh else "normal"
        reran: list[dict[str, str]] = []

        async def edit_and_run(execution_state: Any) -> Any:
            # Under the reservation, so a busy refusal leaves an edited cell as it was.
            _going_on.get(session, {}).pop(target, None)
            if edited and source is not None:
                await _edit_cell(session_manager, session_id, target, source, by_its_run=True)
            elif reused and source is not None and _same_cell(session, source, fresh) != target:
                # Edited, moved or removed while the run waited for the notebook.
                raise _Refused(f"cell {target!r} changed while this run waited", "call `run` again")
            # The plan lists the target too.
            for cell_id in run_cells(session, target, mode):
                upstream = session.notebook_state.get_cell(cell_id)
                if cell_id != target and upstream is not None:
                    reran.append({"cell": cell_id, "reason": _why_it_ran(upstream)})
            return await execute_cell_and_broadcast(
                session, target, execution_state, session_id, mode=mode
            )

        try:
            run = await _execute(
                session,
                session_id,
                cell,
                mode,
                operation=edit_and_run,
                wait_seconds=left_to_wait(),
            )
        except RunGoesOn as goes_on:
            if source is None:
                started = session.notebook_state.get_cell(cell)
                source = started.source if started is not None else ""
            _keep_going(session, cell, _GoingOn(_as_stored(source), fresh, goes_on.task, reran))
            await _agent_note(session_id, "mcp", f"started cell {cell}")
            return _still_running(session_manager, session_id, cell, reran)
        except NotebookBusyError as exc:
            if added:
                # Not left behind for a retry without `cell` to duplicate.
                await _remove_cell(session_manager, session_id, cell)
                raise _Refused(str(exc), "call `run` again once that run finishes")
            raise _Refused(str(exc), f"call `run` again with cell={cell!r} once that run finishes")
        except NotebookOpsError:
            raise _server_failed(cell)
    except _Refused as refused:
        return refused.view()
    return _scratch_result(session_manager, session_id, session, cell, run, reran)


def _scratch_result(
    session_manager: SessionManager,
    session_id: str,
    session: NotebookSession,
    cell: str,
    run: RunResult,
    reran: list[dict[str, str]],
) -> dict[str, Any]:
    """A finished run, compactly: what it showed and printed, or what to do about its failure."""
    view = _get_cell(session_manager, session_id, cell)
    out: dict[str, Any] = {
        "cell": cell,
        "status": run.status,
        "cache_hit": run.cache_hit,
        "duration_ms": int(run.duration_ms),
    }
    if run.cache_hit:
        out["saved_ms"] = session.last_hit_saved_ms(cell)
    if reran:
        out["reran"] = reran
    shown = _shown(view) if run.status == "ok" else None
    if shown is not None and shown["content_type"] == "image/png":
        out["path"] = _save_cell_output(session_manager, session_id, cell)["path"]
    elif shown is not None:
        out["value"] = shown["preview"]
    if run.stdout:
        out["stdout"] = run.stdout
    if run.stderr:
        out["stderr"] = run.stderr
    if run.run_diagnostics:
        # What it read without declaring, or mutated, each with its fix.
        out["diagnostics"] = run.run_diagnostics
    if run.status == "error":
        out["error"] = run.error
        if run.traceback:
            # The cell's own exception: the traceback is the next step.
            out["traceback"] = run.traceback
            missing = _missing_module_fix(session, run.error, run.traceback)
            if missing is not None:
                out["fix"] = missing
        elif run.error_code == "cancelled":
            out["fix"] = f"the run was cancelled; call `run` again with cell={cell!r}"
        else:
            out["fix"] = f"fix what `error` names, then call `run` again with cell={cell!r}"
        came_back = _retired_source(session, view["references"], run.traceback or run.error)
        if came_back is not None:
            out["fix"] = came_back
    out["defines"] = view["defines"]
    out["url"] = _notebook_url(session_id)
    from strata.notebook.project_env import ProjectEnvBackend

    behind = session.backend.behind() if isinstance(session.backend, ProjectEnvBackend) else None
    if behind:
        out["environment_note"] = behind
    return out


_NO_MODULE = re.compile(r"^ModuleNotFoundError: No module named '([A-Za-z_][A-Za-z0-9_]*)'$")
_FRAME = re.compile(r'^  File "([^"]+)"', re.M)


def _missing_module_fix(session: Any, error: str | None, traceback: str | None) -> str | None:
    """The fix for a cell whose own top-level import its environment lacks, or None: which
    environment that is, and how to add the package to it. A module missing inside a
    library, or a submodule, is the traceback's to explain."""
    from pathlib import Path

    from strata.notebook.env_backend import UvBackend
    from strata.notebook.project_env import ProjectEnvBackend
    from strata.scratch import SCRATCH_DIR

    found = _NO_MODULE.match((error or "").strip())
    if found is None:
        return None
    # The import that failed is the cell's own: no library's frame after the cell's.
    frames = _FRAME.findall(traceback or "")
    if not frames or not frames[-1].startswith("<cell "):
        return None
    module = found.group(1)
    backend = session.backend
    if isinstance(backend, ProjectEnvBackend):
        described = backend.described()
        project = Path(described.get("project") or session.path.parent)
        own = [
            p
            for p in (project / module, project / f"{module}.py", project / "src" / module)
            if p.exists()
        ]
        if own:
            return (
                f"`{module}` is the project's own code ({own[0]}), not installed in its "
                "environment: install the project into it (editable), not a package of "
                "that name, then call `run` again"
            )
        where = f" ({described['attach']})" if described.get("attach") else ""
        if described.get("found_by") == "uv":
            how = (
                f"add the package that provides it to the project (`uv add <package>` in {project})"
            )
        else:
            how = "install the package that provides it there, with the tool that manages it"
        return (
            f"`{module}` is not installed in the project's environment{where}; {how}, "
            "then call `run` again"
        )
    if not isinstance(backend, UvBackend):
        return None  # a shared environment: a command run beside the server would miss it
    whose = "scratchpad's" if session.path.name == SCRATCH_DIR else "notebook's"
    return (
        f"`{module}` is not installed in the {whose} own environment; add the package that "
        f"provides it with `uv add --project {session.path} <package>`, then call `run` again"
    )


def _retired_source(session: Any, references: list[str], error: str | None) -> str | None:
    """The fix for a run that failed on a name only a retired cell defined, or None."""
    live = {name for cell in session.notebook_state.cells for name in cell.defines}
    # Only a failure on the missing name itself: another one keeps its own fix.
    missing = {
        name for name in set(references) - live if f"name '{name}' is not defined" in (error or "")
    }
    retired = _retired(session.path, names=missing)
    if retired is None:
        return None
    return _came_back(retired, sorted(missing & set(retired["defines"])))


def _retired(
    notebook_dir: Path, *, cell: str | None = None, names: set[str] | None = None
) -> dict[str, Any] | None:
    """The latest retirement of *cell*, or of a cell defining one of *names*, if any."""
    from strata.notebook.scratch_storage import retired_cells

    for record in reversed(retired_cells(notebook_dir)):
        if record["cell"] == cell or names and names & set(record["defines"]):
            return record
    return None


def _came_back(record: dict[str, Any], names: list[str]) -> str:
    """The fix for reaching what a retired cell held: run its source again."""
    import time

    retired = time.strftime("%Y-%m-%d", time.localtime(record["retired_at"]))
    what = f"{', '.join(names)} came from cell" if names else "it is cell"
    return (
        f"{what} {record['cell']}, retired on {retired} after going unused; "
        f"`run` its source again first:\n{record['source']}"
    )


async def _observe_code_reads(session_manager: SessionManager) -> None:
    """Before the inventory: a file a cell's run read that changed under the daemon (a
    module edited) makes a staleness pass, so the cell reads stale rather than ready. Not
    while a run is active (``refresh_staleness``); the check keeps no observation, so the
    next call makes it again."""
    import anyio

    from strata.notebook.ws import refresh_staleness

    try:
        _, session = _one_session(session_manager)
    except _Refused:
        # ``_scratchpad`` says why.
        return
    # On anyio's limiter, as the store's pool is sized to it (``compute_staleness_async``).
    if await anyio.to_thread.run_sync(session.code_keys_moved):
        await refresh_staleness(session)


def _scratchpad(session_manager: SessionManager, name: str | None = None) -> dict[str, Any]:
    """The inventory, or with *name* the cell that defines it."""
    from strata.notebook.layout import WORK_DIR
    from strata.notebook.scratch_storage import SAFE_TO_DELETE, read_storage, touch_shown

    try:
        session_id, session = _one_session(session_manager)
    except _Refused as refused:
        return refused.view()
    url = _notebook_url(session_id)

    if name is not None:
        found = _get_variable(session_manager, session_id, name)
        if not found["defined"]:
            undefined = {"variable": name, "defined": False, "available": found["available"]}
            retired = _retired(session.path, names={name})
            if retired is not None:
                undefined["fix"] = _came_back(retired, [name])
            return undefined
        if "cell" not in found:
            # A sweep or fan-out: no single defining cell.
            return {**found, "url": url}
        cell = found["cell"]
        # A look at its value is a use: it keeps the cell from retiring.
        touch_shown(session.path, cell["id"])
        defined: dict[str, Any] = {
            "variable": name,
            "defined": True,
            "cell": cell["id"],
            "status": cell["status"],
            "source": cell["source"],
        }
        shown = _shown(cell)
        if shown is not None and shown["content_type"] != "image/png":
            defined["value"] = shown["preview"]
        return {**defined, "url": url}

    cells = []
    for row in LocalNotebookOps.from_session(session).status().cells:
        entry: dict[str, Any] = {"cell": row.id, "defines": row.defines, "status": row.status}
        if row.staleness_reasons:
            entry["stale"] = _stale_reason(row.staleness_reasons)
        if row.changed_reads:
            entry["changed_reads"] = row.changed_reads
        if row.changed_code:
            entry["changed_code"] = row.changed_code
        cold_ms = session.get_estimated_duration(row.id)
        if cold_ms:
            entry["cold_ms"] = cold_ms
        cells.append(entry)
    inventory: dict[str, Any] = {
        "notebook": str(session.path),
        "cwd": str(session.path / WORK_DIR),
        "python": str(session.venv_python) if session.venv_python else None,
        "environment": _environment_view(session),
        "saved_ms": session.get_profiling_summary()["cache_savings_ms"],
        "cells": cells,
        "url": url,
    }
    storage = read_storage(session.path)
    if storage is not None and storage.over_by_bytes:
        # Shown, never hidden: what live cells hold is the person's to free.
        inventory["storage"] = {
            "over_by_bytes": storage.over_by_bytes,
            "soft_limit_bytes": storage.soft_limit_bytes,
            "largest": storage.largest,
            "fix": (
                "tell the person; `strata scratch ls` shows every scratchpad's size. "
                + SAFE_TO_DELETE
            ),
        }
    return inventory


def _server_config():
    """The running server's config."""
    from strata.server import get_state

    return get_state().config


def _served_store():
    """The store a published link resolves from, or ``None`` if none is set.

    The server's own instance, with its configured metadata DSN and blob backend.
    """
    from vestigo.store import get_artifact_store

    return get_artifact_store()


def _caller(context: Any) -> Principal | None:
    """The authenticated principal behind one MCP request, or ``None`` without auth.

    Parsed as the HTTP auth middleware does; the middleware has already refused a
    request without valid credentials.
    """
    from strata.auth.principal import (
        AuthError,
        parse_api_key_principal,
        parse_principal,
        verify_proxy_token,
    )

    config = _server_config()
    if not getattr(config, "principal_auth_enabled", False):
        return None
    if context is None:
        return None
    try:
        request = context.request_context.request
    except ValueError:
        # mcp 2 raises this outside a request (a tool called in-process).
        return None
    if request is None:
        return None
    headers = dict(request.headers)
    # Re-check the proxy token: a mount served another way would otherwise
    # trust the identity headers.
    if config.auth_mode != "api_key" and not verify_proxy_token(
        request.headers.get(config.proxy_token_header), config.proxy_token
    ):
        return None
    try:
        if config.auth_mode == "api_key":
            return parse_api_key_principal(headers, config)
        return parse_principal(headers, config)
    except AuthError:
        return None


def _mcp_import_failure(missing: str | None) -> str:
    """Why an installed mcp could not give the notebook its MCPServer.

    Either mcp is older than 2 (before FastMCP became MCPServer), or it is mcp 2
    missing its own dependency *missing*.
    """
    from importlib.metadata import PackageNotFoundError, version

    from packaging.version import Version

    try:
        installed = version("mcp")
    except PackageNotFoundError:
        # A bare source tree on sys.path has no distribution metadata.
        installed = "(version unknown)"
    else:
        if Version(installed).major < 2:
            return (
                f"mcp {installed} is installed, but the notebook's /mcp endpoint needs "
                "mcp>=2 (install strata-notebook[mcp]); /mcp is off"
            )
    return (
        f"mcp {installed} is installed, but importing it failed: no module named "
        f"{missing!r} (reinstall strata-notebook[mcp]); /mcp is off"
    )


def build_mcp_app(
    session_manager: SessionManager,
    profile: Literal["notebook", "scratchpad"] = "notebook",
    all_tools: bool = False,
) -> Starlette | None:
    """Build the streamable-HTTP MCP ASGI app, or ``None`` if ``[mcp]`` is absent.

    Mount it at ``/mcp``; the host app's lifespan must enter its lifespan (see
    ``server.py``).

    Parameters
    ----------
    session_manager : SessionManager
        The server's live session registry; tools resolve warm sessions from it.
    profile : {"notebook", "scratchpad"}
        ``scratchpad`` adds ``run`` and ``scratchpad`` and the server instructions,
        and lists only those two; the rest stay callable.
    all_tools : bool
        List every registered tool whatever the profile.
    """
    try:
        from mcp.server.mcpserver import MCPServer
    except ModuleNotFoundError as exc:
        if exc.name != "mcp":
            # Another tool may need this mcp version: warn, don't refuse to start.
            logger.warning(_mcp_import_failure(exc.name))
        return None

    from mcp.server.mcpserver.exceptions import ToolError, UnexpectedToolError

    class AuthorizingMCPServer(MCPServer):
        """Every tool call runs as the caller that made it, within its scopes.

        The caller is read from the tool call's own HTTP request, not the task serving
        the MCP session: one session's requests can carry different credentials. The
        principal is current for the call, so ``get_principal`` sees the caller. Scopes
        come from the same table the REST routes and WebSocket frames use.
        """

        def add_tool(self, fn: Any, *args: Any, description: str | None = None, **kwargs: Any):
            # 3.13 strips a docstring's indentation and 3.12 does not: one text on both.
            if description is None and fn.__doc__:
                description = inspect.cleandoc(fn.__doc__)
            return super().add_tool(fn, *args, description=description, **kwargs)

        async def list_tools(self) -> list[Any]:
            tools = await super().list_tools()
            if profile == "scratchpad" and not all_tools:
                return [tool for tool in tools if tool.name in SCRATCHPAD_TOOLS]
            return tools

        async def call_tool(
            self, name: str, arguments: dict[str, Any], context: Any | None = None
        ) -> Any:
            principal = _caller(context)
            if getattr(_server_config(), "principal_auth_enabled", False):
                for required in required_scopes_for_tool(name):
                    if principal is None or not principal.has_scope(required):
                        raise ToolError(f"'{name}' requires the {required} scope")
            with principal_context(principal):
                try:
                    return await super().call_tool(name, arguments, context)
                except UnexpectedToolError as exc:
                    # The tools raise these for the agent to read; anything else stays generic.
                    if isinstance(exc.__cause__, ValueError | NotebookOpsError):
                        raise ToolError(f"{exc}: {exc.__cause__}") from exc.__cause__
                    raise

    if profile == "scratchpad":
        from strata.agent_guidance import section

        instructions: str | None = section("instructions")
    else:
        instructions = None
    mcp = AuthorizingMCPServer("strata-notebook", instructions=instructions)

    @mcp.tool()
    def list_notebooks() -> list[dict[str, Any]]:
        """List the notebook sessions currently open on the Strata server.

        Returns one entry per session with its ``session_id`` (use it as the
        ``session_id`` argument to the other tools), human-readable ``name``,
        and on-disk ``path``. Sessions are opened by the notebook UI or the
        ``strata`` CLI; this tool does not open them.
        """
        return _list_notebooks(session_manager)

    @mcp.tool()
    def get_notebook(session_id: str) -> dict[str, Any]:
        """Return every cell of an open notebook session, in notebook order.

        Each cell view includes its id, source, language, status, defines /
        references, and rendered outputs.
        """
        return _get_notebook(session_manager, session_id)

    @mcp.tool()
    async def get_cell(session_id: str, cell_id: str, wait_seconds: float = 0) -> dict[str, Any]:
        """Return one cell's full curated view: source, status, and outputs.

        For a cell that is running, waits up to ``wait_seconds`` for it to finish. One
        still running after that has status ``running`` and what it has printed so far
        (workers that do not stream show theirs at the end). Errors
        if the notebook session or the cell id does not exist.
        """
        if wait_seconds > 0:
            from strata.notebook.ws import wait_for_cell

            _live_session(session_manager, session_id)
            await wait_for_cell(session_id, cell_id, wait_seconds)
        return await anyio.to_thread.run_sync(_get_cell, session_manager, session_id, cell_id)

    @mcp.tool()
    def save_cell_output(session_id: str, cell_id: str, index: int = -1) -> dict[str, Any]:
        """Write a cell's display output to a file and return its path.

        Use this to *look at* a plot or an image. `get_cell` tells you a cell
        produced an `image/png` and how big it is, but an image has no useful
        text preview, so reading the file is the only way to see it. Open the
        returned `path` with your own file-reading tool.

        `index` picks which display output in emission order; the default
        `-1` is the last one, which is what a cell ending in an expression
        produced. The file lands in the notebook's own `.strata/outputs/`
        and is overwritten on each call.
        """
        return _save_cell_output(session_manager, session_id, cell_id, index)

    @mcp.tool()
    async def set_variant(
        session_id: str,
        group: str,
        active: str | None = None,
        mode: str | None = None,
    ) -> dict[str, Any]:
        """Choose which variant of a group runs, or sweep them all.

        `active` picks one variant by name (switch mode). `mode` is `switch`
        (one at a time) or `sweep` (every variant runs, and a downstream cell
        reading the group receives a `{variant: value}` dict). Send either or
        both. Returns the group's state and the notebook's cells, whose
        staleness has been recomputed against the new selection.
        """
        return await _set_variant(session_manager, session_id, group, active, mode)

    @mcp.tool()
    def get_variable(session_id: str, name: str) -> dict[str, Any]:
        """Look up the cell that defines a variable: "do I already have `name`?"

        Use this before recomputing something: if `name` already exists, reference
        it in a new cell instead of rebuilding it. Returns the defining cell
        (source, status, outputs) under ``cell`` with ``defined: true``; if it
        isn't defined, ``defined: false`` plus the ``available`` variable names.
        """
        return _get_variable(session_manager, session_id, name)

    @mcp.tool()
    def dag(session_id: str) -> dict[str, Any]:
        """Return the notebook's dependency graph.

        Includes variable-level ``edges``, a ``topological_order``, and the
        ``roots`` / ``leaves``, which show how cell outputs feed downstream cells.
        """
        return _dag(session_manager, session_id)

    @mcp.tool()
    def status(session_id: str) -> dict[str, Any]:
        """Return a compact per-cell status + staleness summary for a session.

        Use it to see which cells are ready, stale (and why), or idle before
        deciding what to run. A ready cell with ``changed_reads`` read those files
        without declaring them, and they changed since: its cached result may be out
        of date, and a ``normal`` run would hit the same cache, so run it with
        ``rerun`` (or declare the files as a mount).
        """
        return _status(session_manager, session_id)

    @mcp.tool()
    async def run_cell(
        session_id: str,
        cell_id: str,
        mode: str = "normal",
        confirm_reads: bool = False,
        approve_reads: bool = False,
        wait_seconds: float = RUN_WAIT_SECONDS,
    ) -> dict[str, Any]:
        """Execute a cell in a warm session and return the run outcome.

        ``mode`` is one of: ``normal`` (use the cache, re-run stale upstreams
        first), ``rerun`` (bypass this cell's cache, still refresh upstreams), or
        ``force`` ("run this only": run against whatever upstream artifacts
        already exist). The run is broadcast live, so a browser or terminal
        viewer attached to the session watches it happen. Returns status
        (ok / error), cache hit, duration, and captured stdout / stderr; call
        get_cell afterwards for the rendered outputs.

        A run that takes longer than ``wait_seconds`` returns status ``running`` and
        goes on without you: call get_cell with ``wait_seconds`` until it is done.
        Wait longer only if your client lets a tool call take that long: one it gives
        up on is cancelled, and the run with it.

        With ``confirm_reads``, a run whose inputs would move more data than the
        server's threshold does not start: it returns error_code ``large_read`` with
        each cell's inputs, ``bytes_to_move`` and ``cost``. Ask the user, then call
        again with ``approve_reads`` to run; the yes is kept for that cell, machine
        and inputs. Without either, such a run goes ahead.
        """
        return await _run_cell(
            session_manager,
            session_id,
            cell_id,
            mode,
            confirm_reads=confirm_reads,
            approve_reads=approve_reads,
            wait_seconds=wait_seconds,
        )

    @mcp.tool()
    async def cancel_cell(session_id: str, cell_id: str) -> dict[str, Any]:
        """Cancel a cell's run, whoever started it (this agent, the CLI, a browser).

        Stops the run and leaves the cell idle, as the browser's stop button
        does; a run_cell waiting on it returns status error with error_code
        ``cancelled``. Returns ``cancelled: false`` when the cell was not
        running; a finished cell keeps its state.
        """
        return await _cancel_cell(session_manager, session_id, cell_id)

    @mcp.tool()
    async def set_widget_value(
        session_id: str, cell_id: str, values: dict[str, Any]
    ) -> dict[str, Any]:
        """Set a widget cell's controls and re-run it at the new values.

        ``values`` maps control name to value, as ``get_cell`` reports them
        under ``controls``; send only the ones you are changing. The widget
        re-materializes and everything downstream goes stale, exactly as when a
        person moves the slider, and anyone watching the session sees it.
        Returns the controls' new values and the widget's run outcome.
        """
        return await _set_widget_value(session_manager, session_id, cell_id, values)

    @mcp.tool()
    async def run_tests(session_id: str, cell_id: str) -> dict[str, Any]:
        """Run a Python cell's unit tests (``cells/{cell_id}.test.py``).

        Returns pass / fail / error / skip counts and per-test cases. Errors if
        the cell has no test file.
        """
        return await _run_tests(session_manager, session_id, cell_id)

    @mcp.tool()
    async def add_cell(
        session_id: str,
        source: str,
        after: str | None = None,
        language: str = "python",
        author: str | None = None,
    ) -> dict[str, Any]:
        """Add a new cell and return it (the server mints the cell id).

        ``after`` inserts the cell after that cell id (omit to append at the
        end). ``language`` is one of python, markdown, sql, r, prompt. The new
        cell appears live in any attached viewer.

        ``author`` names you on the cell, so a person opening the notebook can
        tell which cells an agent wrote. Send the same value on every call:
        your own name or id. On a server that authenticates its callers the
        authenticated identity is used instead and this is ignored.
        """
        return await _add_cell(session_manager, session_id, source, after, language, author)

    @mcp.tool()
    async def run_snippet(
        session_id: str,
        source: str,
        after: str | None = None,
        language: str = "python",
        author: str | None = None,
        wait_seconds: float = RUN_WAIT_SECONDS,
    ) -> dict[str, Any]:
        """Add a cell and run it in one call: the scratchpad primitive.

        Prefer this over add_cell + run_cell for quick exploration: it mints a
        cell, executes it (normal mode: a cache hit if the source + inputs are
        unchanged), and returns the new cell view with the run outcome (status,
        cache_hit, stdout, stderr) nested under ``run``. The run appears live in
        any attached viewer. Use ``add_cell`` without a run only when you want to
        stage a cell without executing it. As with run_cell, a run longer than
        ``wait_seconds`` goes on by itself: its ``run`` has status ``running``.

        ``author`` names you on the cell, so a person opening the notebook can
        tell which cells an agent wrote. Send the same value on every call:
        your own name or id. On a server that authenticates its callers the
        authenticated identity is used instead and this is ignored.
        """
        return await _run_snippet(
            session_manager, session_id, source, after, language, author, wait_seconds
        )

    @mcp.tool()
    async def edit_cell(
        session_id: str, cell_id: str, source: str, author: str | None = None
    ) -> dict[str, Any]:
        """Replace a cell's source and return the updated cell.

        Downstream cells that consumed the old output become stale; use status /
        run_cell to re-materialize them.

        ``author`` names you on the cell, so a person opening the notebook can
        tell which cells an agent wrote. Send the same value on every call:
        your own name or id. On a server that authenticates its callers the
        authenticated identity is used instead and this is ignored.
        """
        return await _edit_cell(session_manager, session_id, cell_id, source, author)

    @mcp.tool()
    async def remove_cell(session_id: str, cell_id: str) -> dict[str, Any]:
        """Delete a cell and its source / test files. Returns the removed id."""
        return await _remove_cell(session_manager, session_id, cell_id)

    @mcp.tool()
    async def move_cell(session_id: str, cell_id: str, index: int) -> dict[str, Any]:
        """Move a cell to a new 0-based position and return the new cell order."""
        return await _move_cell(session_manager, session_id, cell_id, index)

    @mcp.tool()
    async def add_dependency(session_id: str, package: str) -> dict[str, Any]:
        """Add a Python dependency to the notebook (runs ``uv add``).

        ``package`` is a uv/pip requirement (e.g. ``polars`` or ``polars>=1.0``).
        Returns whether the lockfile changed; cells that import the package can
        then be run. May take a few seconds while the environment resolves.
        """
        return await _add_dependency(session_manager, session_id, package)

    @mcp.tool()
    async def remove_dependency(session_id: str, package: str) -> dict[str, Any]:
        """Remove a Python dependency from the notebook (runs ``uv remove``)."""
        return await _remove_dependency(session_manager, session_id, package)

    @mcp.tool()
    async def note(session_id: str, message: str) -> dict[str, Any]:
        """Post a short note into the terminal viewer's Agent tab for the human watching.

        Your own actions (running / editing cells, etc.) already appear there
        automatically. Use this to narrate your reasoning or plan, e.g. "About
        to refactor featurize into two cells", so the person watching the
        notebook in the terminal viewer (strata-notebook-tui) can follow what
        you're doing.
        """
        return await _note(session_manager, session_id, message)

    @mcp.tool()
    def list_workers(session_id: str) -> dict[str, Any]:
        """List the notebook's registered workers and which is the default.

        Each worker has a ``name`` (use it as ``# @worker <name>`` in a cell, or
        as the notebook default), its ``backend`` / ``transport`` / ``url``, and
        ``is_default``. The built-in ``local`` worker is always present. Use this
        before routing a cell to confirm a worker exists.
        """
        return _list_workers(session_manager, session_id)

    @mcp.tool()
    async def add_worker(
        session_id: str,
        name: str,
        url: str,
        transport: str = "direct",
        runtime_id: str | None = None,
        token_env: str | None = None,
        set_default: bool = False,
    ) -> dict[str, Any]:
        """Register a remote executor worker so cells can run on it.

        ``url`` is the worker's ``/v1/execute`` endpoint (e.g.
        ``http://127.0.0.1:9000/v1/execute``); ``transport`` is ``direct`` for a
        plain HTTP worker. Set ``token_env`` to the name of an env var holding the
        worker's bearer token, ``runtime_id`` to a stable fingerprint of the
        worker's environment (so its cached results don't collide with local
        runs), and ``set_default=True`` to route every cell there by default.
        Re-adding an existing name replaces it. Then route a cell with
        ``# @worker <name>`` (or rely on the default). Returns the updated worker
        list.
        """
        return await _add_worker(
            session_manager,
            session_id,
            name,
            url,
            transport,
            runtime_id,
            token_env,
            set_default,
        )

    @mcp.tool()
    async def set_default_worker(session_id: str, name: str | None = None) -> dict[str, Any]:
        """Set the notebook's default worker (``name=None`` or ``"local"`` clears it).

        Cells without a ``# @worker`` annotation run on the default. Returns the
        updated worker list.
        """
        return await _set_default_worker(session_manager, session_id, name)

    @mcp.tool()
    async def remove_worker(session_id: str, name: str) -> dict[str, Any]:
        """Remove a notebook-scoped worker (clears the default if it named it)."""
        return await _remove_worker(session_manager, session_id, name)

    @mcp.tool()
    async def connect_ssh_worker(
        session_id: str,
        ssh_target: str,
        name: str | None = None,
        set_default: bool = True,
        install: bool = True,
    ) -> dict[str, Any]:
        """Run cells on a remote box the user gave you SSH access to.

        When the user hands you an SSH target for compute (e.g. a GPU box),
        call this: it connects to ``ssh_target`` (``user@host`` or an
        ~/.ssh/config alias), installs strata-worker there if missing, launches
        it, opens a secure tunnel, and registers it as a worker, so cells then
        run on that box, cached by provenance like everything else. With
        ``set_default`` (the default) every cell runs there; give a specific cell
        ``# @worker local`` to keep it on this machine. A remote cell runs on the
        *box's* filesystem, so its mounts and absolute paths are the box's, not
        yours. Needs key-based SSH (no password prompts). May take a while on
        first connect while it installs. Returns the tunnel record + worker list.
        """
        return await _connect_ssh_worker(
            session_manager, session_id, ssh_target, name, set_default, install
        )

    @mcp.tool()
    async def disconnect_ssh_worker(
        session_id: str, name: str, stop_remote: bool = False
    ) -> dict[str, Any]:
        """Close a remote SSH worker's tunnel and unregister it.

        With ``stop_remote`` also stops the strata-worker process on the box; by
        default it's left running so a later reconnect is fast.
        """
        return await _disconnect_ssh_worker(session_manager, session_id, name, stop_remote)

    @mcp.tool()
    def lineage(
        session_id: str, cell_id: str, variable: str, max_depth: int = 10
    ) -> dict[str, Any]:
        """Read the chain behind one of a cell's outputs.

        Every step that produced it, newest first, each with the code it ran,
        the environment it ran in, who computed it and the digest of its bytes.
        ``variable`` is the name the cell assigned; only variables a downstream
        cell reads are stored, and the error lists what is. ``__mount__<name>``
        is what a run wrote through a read-write mount: its files and digests.
        """
        return _lineage(session_manager, session_id, cell_id, variable, max_depth)

    @mcp.tool()
    def promote(
        session_id: str,
        cell_id: str,
        variable: str,
        name: str,
        alias: str | None = None,
        tags: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Share a cell's output with the team, under a name they can ask for.

        Copies the artifact and everything behind it into the team's store.
        The chain travels because that store's cache is keyed by provenance, so
        each ancestor that arrives saves the next person the same computation.
        This mints no public link; use ``publish`` for that.

        ``alias`` (e.g. champion) is moved to this version; a protected alias
        comes back as ``pending`` for someone else to approve. Needs a team
        store configured on the server.
        """
        return _promote(session_manager, session_id, cell_id, variable, name, alias, tags)

    @mcp.tool()
    def publish_preflight(session_id: str, cell_id: str, variable: str) -> dict[str, Any]:
        """See what publishing an output would expose, before publishing it.

        Publishing mints a URL that needs no credentials, and the whole chain
        goes with it: every upstream step's code and environment become
        readable by anyone with the link. Show this list to the user and get
        their agreement before calling ``publish``.
        """
        return _publish_preflight(session_manager, session_id, cell_id, variable)

    @mcp.tool()
    def publish(
        session_id: str, cell_id: str, variable: str, title: str | None = None
    ) -> dict[str, Any]:
        """Mint a public link to a cell's output. Ask the user first.

        This is not undoable by you: the URL needs no credentials and exposes
        the whole chain behind the artifact. Call ``publish_preflight`` and put
        what it returns in front of the user before calling this. The token is
        returned only when the link is minted; for a version already published it
        is empty. Withdrawing is ``strata artifact unpublish <token or id>``.
        """
        return _publish(session_manager, session_id, cell_id, variable, title)

    if profile == "scratchpad":
        # Kept in context instead of behind tool search; a user's alwaysLoad: false still wins.
        always_load = {"anthropic/alwaysLoad": True}

        @mcp.tool(meta=always_load)
        async def run(
            source: str | None = None,
            cell: str | None = None,
            fresh: bool = False,
            wait_seconds: float | None = RUN_WAIT_SECONDS,
            stop: bool = False,
        ) -> dict[str, Any]:
            """Run Python in the scratchpad and return the result; it stays for later calls.

            Without ``cell``, adds a cell with ``source`` and runs it, or runs the
            cell that already has exactly this source when a new one would compute
            the same thing. With ``cell``, replaces that cell's source and runs it:
            edit a cell rather than adding a copy. A cell whose source and inputs
            are unchanged returns its stored result (``cache_hit``, ``saved_ms``).
            ``fresh=True`` runs this cell again whatever its cache says; upstream
            cells still come from the cache when current.

            A run that takes longer than ``wait_seconds`` returns status ``running``
            with what it printed so far, and goes on: call ``run`` with its ``cell``
            and no ``source`` to wait for the result, or with ``stop=True`` to end it.
            Until then no other cell runs. Wait longer (null: to the end) only if your
            client lets a tool call take that long; one it gives up on ends the run.

            Returns ``status`` (ok / error / running), ``value`` (what a trailing expression
            showed), ``stdout`` / ``stderr``, ``traceback`` when the cell raised,
            ``defines``, ``reran`` (upstream cells brought up to date first, and why),
            ``path`` (a file holding an image the cell showed; read it to see the
            plot), ``diagnostics`` (files it read without declaring them, values
            it mutated, or two it reads that shared an object where they were made,
            each with its fix), ``environment_note`` (the project's
            environment is behind what it declares, and how to sync it) and ``url``
            (the notebook, for a person).
            A failure that is not the cell's own exception carries a ``fix`` line
            saying what to do next, and so does an import the environment lacks.
            """
            return await _scratch_run(session_manager, source, cell, fresh, wait_seconds, stop)

        @mcp.tool(meta=always_load)
        async def scratchpad(name: str | None = None) -> dict[str, Any]:
            """What the scratchpad already holds; look here before computing again.

            Without ``name``: every cell's id, ``defines``, ``status``, why it is
            stale, what its last uncached run took (``cold_ms``), plus the notebook
            directory, the cells' ``cwd``, the ``python`` they run on and the time
            the cache has saved. With ``name``: the cell defining that variable, its
            source and shown ``value``, or the names that do exist.
            """
            await _observe_code_reads(session_manager)
            return _scratchpad(session_manager, name)

    from mcp.server.transport_security import TransportSecuritySettings

    # The server's Host allowlist and origin guard already apply to /mcp; the SDK's own
    # check (localhost only) would refuse hosts STRATA_ALLOWED_HOSTS admits.
    security = TransportSecuritySettings(enable_dns_rebinding_protection=False)
    # The default path would nest the endpoint at "/mcp/mcp".
    app = mcp.streamable_http_app(streamable_http_path="/", transport_security=security)
    # Lets tests read the tool list without an MCP client.
    app.state.mcp_server = mcp
    return app
