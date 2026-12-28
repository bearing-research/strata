"""Inspect REPL: interactive exploration of a cell's inputs.

Spawns a subprocess with the cell's input variables loaded and evaluates
expressions in it until closed. The subprocess body and its JSON line protocol
live in :mod:`strata.notebook.inspect_harness`.
"""

from __future__ import annotations

import asyncio
import functools
import json
import logging
import shutil
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from strata.notebook.session import NotebookSession

logger = logging.getLogger(__name__)

# The script loads serializer.py from this package, so nothing needs copying
# into the per-session temp dir.
_HARNESS_PATH = Path(__file__).parent / "inspect_harness.py"


class InspectSession:
    """An inspect REPL subprocess for one cell, with its inputs pre-loaded."""

    def __init__(self, cell_id: str):
        self.cell_id = cell_id
        self.process: asyncio.subprocess.Process | None = None
        self.ready = False
        self._manifest_dir: Path | None = None

    async def start(
        self,
        session: NotebookSession,
        timeout_seconds: float = 15,
    ) -> str:
        """Resolve the cell's inputs into a temp dir and spawn the REPL subprocess.

        Returns ``"ready"`` on success, otherwise an error message.
        """
        from strata.notebook.executor import CellExecutor, _no_interpreter_message
        from strata.notebook.harness_env import configured_allowlist, harness_env
        from strata.notebook.harness_user import (
            LocalExecutionRefused,
            hand_over,
            identity_env,
            prepare_work_dir,
            resolve_harness_user,
            spawn_kwargs,
        )
        from strata.notebook.run_scope import in_thread

        # An inspect process evaluates whatever is typed into it, so it runs as cell code.
        try:
            harness_user = resolve_harness_user()
        except LocalExecutionRefused as exc:
            return str(exc)
        # As a cell run: nothing starts in a venv an environment job is changing.
        if blocked := session.environment_execution_block_message():
            return blocked
        # The notebook's interpreter only, never whatever ``python`` is on PATH.
        python_executable = session.venv_python
        if python_executable is None:
            return _no_interpreter_message(session)

        # Persists for the session lifetime.
        self._manifest_dir = Path(tempfile.mkdtemp(prefix="strata_inspect_"))

        executor = CellExecutor(session, session.warm_pool)
        await executor._materialize_upstreams(self.cell_id)
        # Off the loop: an input can be gigabytes.
        input_specs = await in_thread(
            functools.partial(
                executor._load_input_blobs,
                self.cell_id,
                self._manifest_dir,
                share=harness_user is not None,
            )
        )

        manifest = {
            "inputs": input_specs,
            "output_dir": str(self._manifest_dir),
            # Relative to the notebook's directory, where the REPL starts.
            "work_dir": (await in_thread(prepare_work_dir, session.path, harness_user)).name,
        }
        manifest_path = self._manifest_dir / "inspect_manifest.json"
        with open(manifest_path, "w") as f:
            json.dump(manifest, f)

        cmd = [
            str(python_executable),
            "-P",  # as run_harness: no shadowing by this package's modules
            str(_HARNESS_PATH),
            str(manifest_path),
        ]

        await in_thread(hand_over, self._manifest_dir, harness_user)
        allowlist = configured_allowlist()
        self.process = await asyncio.create_subprocess_exec(
            *cmd,
            cwd=str(session.path),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=identity_env(
                harness_env(allowlist) if allowlist else None, harness_user, session.path
            ),
            **spawn_kwargs(harness_user),
        )

        try:
            assert self.process.stdout is not None
            line = await asyncio.wait_for(
                self.process.stdout.readline(),
                timeout=timeout_seconds,
            )
            msg = json.loads(line.decode().strip())
            if msg.get("ok") and msg.get("result") == "ready":
                self.ready = True
                return "ready"
            return msg.get("error", "Unknown startup error")
        except TimeoutError:
            await self.close()
            return "Inspect process timed out during startup"
        except (OSError, ValueError, json.JSONDecodeError) as e:
            await self.close()
            return f"Inspect startup failed: {e}"

    async def evaluate(self, expr: str, timeout_seconds: float = 10) -> dict[str, Any]:
        """Evaluate an expression or statement in the inspect subprocess.

        Returns a dict with ``ok`` and either ``result``/``type``/``stdout`` or ``error``.
        """
        if not self.ready or self.process is None:
            return {"ok": False, "error": "Inspect session not ready"}

        if self.process.returncode is not None:
            self.ready = False
            return {"ok": False, "error": "Inspect process has exited"}

        try:
            assert self.process.stdin is not None
            assert self.process.stdout is not None
            cmd = json.dumps({"expr": expr}) + "\n"
            self.process.stdin.write(cmd.encode())
            await self.process.stdin.drain()

            line = await asyncio.wait_for(
                self.process.stdout.readline(),
                timeout=timeout_seconds,
            )
            if not line:
                self.ready = False
                return {"ok": False, "error": "Inspect process closed unexpectedly"}

            return json.loads(line.decode().strip())

        except TimeoutError:
            return {"ok": False, "error": f"Evaluation timed out after {timeout_seconds}s"}
        except (OSError, ValueError, json.JSONDecodeError) as e:
            return {"ok": False, "error": f"Evaluation failed: {e}"}

    async def close(self) -> None:
        """Close the inspect subprocess and clean up its temp dir."""
        if self.process is not None:
            try:
                if self.process.returncode is None:
                    # Ask it to exit gracefully, then kill if it lingers.
                    assert self.process.stdin is not None
                    cmd = json.dumps({"cmd": "close"}) + "\n"
                    self.process.stdin.write(cmd.encode())
                    await self.process.stdin.drain()
                    try:
                        await asyncio.wait_for(self.process.wait(), timeout=2)
                    except TimeoutError:
                        self.process.kill()
                        await self.process.wait()
            except (OSError, ValueError):
                # stdin already closed or process gone.
                self.process.kill()
                await self.process.wait()

        self.ready = False
        self.process = None

        if self._manifest_dir and self._manifest_dir.exists():
            shutil.rmtree(self._manifest_dir, ignore_errors=True)
            self._manifest_dir = None


class InspectManager:
    """Tracks inspect sessions; at most one per person and cell."""

    def __init__(self):
        self._sessions: dict[tuple[str, str], InspectSession] = {}

    async def open_session(
        self,
        author: str,
        cell_id: str,
        notebook_session: NotebookSession,
    ) -> tuple[InspectSession, str]:
        """Open *author*'s inspect session for a cell, closing any they already have on it.

        Returns the session and a status message.
        """
        await self.close_session(author, cell_id)

        inspect = InspectSession(cell_id)
        status = await inspect.start(notebook_session)

        if inspect.ready:
            self._sessions[author, cell_id] = inspect

        return inspect, status

    async def get_session(self, author: str, cell_id: str) -> InspectSession | None:
        """Return *author*'s live inspect session on the cell; a dead one is closed and dropped."""
        session = self._sessions.get((author, cell_id))
        if session and not session.ready:
            await session.close()
            del self._sessions[author, cell_id]
            return None
        return session

    async def close_session(self, author: str, cell_id: str) -> None:
        """Close *author*'s inspect session on the cell, if any."""
        session = self._sessions.pop((author, cell_id), None)
        if session:
            await session.close()

    async def close_all(self) -> None:
        """Close all inspect sessions."""
        for session in self._sessions.values():
            await session.close()
        self._sessions.clear()
