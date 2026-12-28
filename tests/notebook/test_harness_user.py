"""Who a cell runs as, and whether a service-mode host starts it at all.

A cell running as the server's user could read ``/proc/<server pid>/environ``, so a
service-mode server refuses to run cell code on its own host unless cells run as a
separate OS user. Switching users needs root, so here the harness user is the current
user; the root-only check lives in ``tests/test_harness_isolation.py``.
"""

from __future__ import annotations

import asyncio
import os
import stat
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from strata.notebook.harness_user import (
    REFUSAL,
    HarnessUser,
    LocalExecutionRefused,
    _process_table,
    hand_over,
    identity_env,
    leftover_processes,
    prepare_work_dir,
    resolve_harness_user,
    spawn_kwargs,
    sweep_leftovers,
)

posix_only = pytest.mark.skipif(sys.platform == "win32", reason="OS users are POSIX here")


def _server(monkeypatch, *, mode: str, user: str | None = None) -> None:
    monkeypatch.setattr(
        "strata.server._state",
        SimpleNamespace(config=SimpleNamespace(deployment_mode=mode, notebook_harness_user=user)),
    )


def _me() -> str:
    import pwd

    return pwd.getpwuid(os.getuid()).pw_name


def _session(tmp_path, source: str = "x = 1"):
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    notebook_dir = create_notebook(tmp_path, "Isolated")
    add_cell_to_notebook(notebook_dir, "c1", None)
    write_cell(notebook_dir, "c1", source)
    session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
    session.refresh_environment_runtime()
    return session


class TestResolution:
    def test_personal_mode_runs_as_the_server(self, monkeypatch):
        """One person on their own machine has nothing to isolate a cell from."""
        _server(monkeypatch, mode="personal")

        assert resolve_harness_user() is None

    def test_outside_a_server_nothing_is_refused(self, monkeypatch):
        """A CLI run has no server credentials for a cell to read, and falling back to the loaded
        config's default (service) mode would refuse every `strata run`.
        """
        monkeypatch.setattr("strata.server._state", None)

        assert resolve_harness_user() is None

    def test_service_mode_without_a_harness_user_refuses(self, monkeypatch):
        _server(monkeypatch, mode="service")

        with pytest.raises(LocalExecutionRefused) as caught:
            resolve_harness_user()

        # Both ways out, named.
        assert "server-managed worker" in str(caught.value)
        assert "STRATA_NOTEBOOK_HARNESS_USER" in str(caught.value)

    @posix_only
    def test_a_user_that_does_not_exist_is_named(self, monkeypatch):
        _server(monkeypatch, mode="service", user="no-such-user-strata")

        with pytest.raises(LocalExecutionRefused, match="no-such-user-strata"):
            resolve_harness_user()

    @posix_only
    def test_switching_to_someone_else_without_root_is_explained(self, monkeypatch):
        """Rather than the bare PermissionError Popen(user=) would raise."""
        if os.geteuid() == 0:
            pytest.skip("root can switch users")
        _server(monkeypatch, mode="service", user="nobody")

        with pytest.raises(LocalExecutionRefused, match="root"):
            resolve_harness_user()

    @posix_only
    def test_the_configured_user_is_resolved(self, monkeypatch):
        _server(monkeypatch, mode="service", user=_me())

        user = resolve_harness_user()

        assert user is not None
        assert (user.name, user.uid) == (_me(), os.getuid())


@posix_only
class TestSpawnArguments:
    def test_the_identity_travels_with_the_uid(self, tmp_path):
        """Popen(user=) changes the uid and nothing else; a cell told root's
        HOME fails every cache write under ``~``."""
        user = HarnessUser(name="cells", uid=1234, gid=1234, home=str(tmp_path))

        (tmp_path / "nb").mkdir()
        env = identity_env({"HOME": "/root", "USER": "root", "KEEP": "1"}, user, tmp_path / "nb")

        assert env == {"HOME": str(tmp_path), "USER": "cells", "LOGNAME": "cells", "KEEP": "1"}

    def test_a_user_with_no_home_gets_one_in_each_notebook(self, tmp_path, monkeypatch):
        owned: list[tuple[str, int, int, bool]] = []
        monkeypatch.setattr(
            os,
            "chown",
            lambda p, u, g, *, follow_symlinks: owned.append((p, u, g, follow_symlinks)),
        )
        user = HarnessUser("cells", os.geteuid() + 1, 4242, str(tmp_path / "missing"))
        homes = []
        for name in ("a", "b"):
            (tmp_path / name).mkdir()
            env = identity_env({}, user, tmp_path / name)
            assert env == identity_env({}, user, tmp_path / name)  # kept from run to run
            homes.append(Path(env["HOME"]))

        assert homes == [tmp_path.resolve() / name / ".strata/home" for name in ("a", "b")]
        assert all(stat.S_IMODE(home.stat().st_mode) == 0o700 for home in homes)
        assert (str(homes[0]), user.uid, 4242, False) in owned

    @pytest.mark.parametrize("link", [".strata", ".strata/home"])
    def test_nothing_a_link_names_becomes_a_home(self, tmp_path, monkeypatch, caplog, link):
        owned: list[Path] = []
        monkeypatch.setattr(os, "chown", lambda p, *a, **k: owned.append(p))
        (tmp_path / "host/home").mkdir(parents=True)
        (tmp_path / "nb" / link).parent.mkdir(parents=True)
        (tmp_path / "nb" / link).symlink_to(tmp_path / "host")
        user = HarnessUser("cells", os.geteuid() + 1, 1234, "/missing")

        env = identity_env({}, user, tmp_path / "nb")

        assert env is not None and env["HOME"] == "/missing"
        assert owned == [] and "is no directory" in caplog.text

    def test_a_file_is_no_home(self, tmp_path, monkeypatch):
        owned: list[Path] = []
        monkeypatch.setattr(os, "chown", lambda p, *a, **k: owned.append(p))
        (tmp_path / ".strata").mkdir()
        (tmp_path / "secret").touch()
        os.link(tmp_path / "secret", tmp_path / ".strata/home")

        env = identity_env({}, HarnessUser("cells", os.geteuid() + 1, 1, "/missing"), tmp_path)

        assert env is not None and env["HOME"] == "/missing" and owned == []

    def test_a_notebook_nothing_can_be_made_in_still_runs(self, tmp_path):
        user = HarnessUser("cells", os.geteuid(), 1234, "/missing")

        env = identity_env({}, user, tmp_path / "gone")

        assert env is not None and env["HOME"] == "/missing"

    def test_supplementary_groups_are_only_cleared_by_root(self):
        user = HarnessUser(name="cells", uid=1234, gid=1234, home="/home/cells")

        kwargs = spawn_kwargs(user)

        assert (kwargs["user"], kwargs["group"]) == (1234, 1234)
        assert ("extra_groups" in kwargs) is (os.geteuid() == 0)

    def test_no_user_changes_nothing(self):
        assert spawn_kwargs(None) == {}
        assert identity_env(None, None, Path("nb")) is None

    @pytest.mark.skipif(sys.platform != "linux", reason="PR_SET_CHILD_SUBREAPER is Linux's")
    def test_a_daemon_a_run_starts_with_setsid_stays_its_descendant(self):
        """``ray start`` and the like fork, ``setsid`` and exit, orphaning their daemon. The run
        adopts it rather than init, so the sweep holds it while the run lives."""
        import pwd
        import subprocess

        me = HarnessUser(_me(), os.getuid(), os.getgid(), pwd.getpwuid(os.getuid()).pw_dir)
        script = (
            "import os, time\n"
            "r, w = os.pipe()\n"
            "middle = os.fork()\n"
            "if middle == 0:\n"
            "    os.setsid()\n"
            "    mid = os.getpid()\n"
            "    if os.fork() == 0:\n"
            "        while os.getppid() == mid:\n"
            "            time.sleep(0.01)\n"
            "        os.write(w, str(os.getppid()).encode())\n"
            "    os._exit(0)\n"
            "os.waitpid(middle, 0)\n"
            "os.close(w)\n"
            "print(os.getpid(), os.read(r, 64).decode())\n"
        )

        run = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            timeout=60,
            check=True,
            **spawn_kwargs(me),
        )

        harness, adopter = run.stdout.split()
        assert adopter == harness


@posix_only
class TestHandOver:
    """Chowning to another user needs root, so ``os.chown`` records what it would change."""

    @staticmethod
    def _record_chowns(monkeypatch, on_chown=None) -> set[tuple[int, int]]:
        changed: set[tuple[int, int]] = set()

        def _chown(path, uid, gid, *, dir_fd=None, follow_symlinks=True):
            st = os.stat(path, dir_fd=dir_fd, follow_symlinks=follow_symlinks)
            changed.add((st.st_dev, st.st_ino))
            if on_chown is not None:
                on_chown(st)

        monkeypatch.setattr(os, "chown", _chown)
        return changed

    @staticmethod
    def _ids(*paths) -> set[tuple[int, int]]:
        return {(st.st_dev, st.st_ino) for st in (os.lstat(p) for p in paths)}

    @staticmethod
    def _cells() -> HarnessUser:
        return HarnessUser(name="cells", uid=os.geteuid() + 1, gid=os.getegid(), home="/")

    def test_every_entry_but_a_link_is_handed_over(self, tmp_path, monkeypatch):
        """A symlink is left as it is: the user owns its directory, so it can replace it."""
        outside = tmp_path / "outside"
        outside.mkdir()
        run = tmp_path / "run"
        (run / "a" / "b").mkdir(parents=True)
        (run / "a" / "b" / "f").write_text("x")
        (run / "g").write_text("y")
        (run / "link").symlink_to(outside)
        changed = self._record_chowns(monkeypatch)

        hand_over(run, self._cells())

        tree = [run, run / "a", run / "a" / "b", run / "a" / "b" / "f", run / "g"]
        assert changed == self._ids(*tree)

    def test_a_file_with_another_hard_link_is_not_handed_over(self, tmp_path, monkeypatch, caplog):
        """With ``fs.protected_hardlinks=0`` the user can link a server file into a directory it
        already owns (``renv/``, the renv cache); chowning that entry would hand the file over."""
        secret = tmp_path / "secret"
        secret.write_text("server's")
        run = tmp_path / "run"
        run.mkdir()
        os.link(secret, run / "planted")
        (run / "mine").write_text("x")
        changed = self._record_chowns(monkeypatch)

        hand_over(run, self._cells())

        assert changed == self._ids(run, run / "mine")
        assert "planted" in caplog.text and "hard link" in caplog.text

    def test_a_fifo_and_a_socket_the_user_left_do_not_stop_a_hand_over(self, tmp_path, monkeypatch):
        """A FIFO is opened without blocking; a socket cannot be opened and is left as it is."""
        import socket

        run = tmp_path / "run"
        run.mkdir()
        os.mkfifo(run / "fifo")
        monkeypatch.chdir(run)  # a socket path is capped near 100 bytes
        sock = socket.socket(socket.AF_UNIX)
        sock.bind("sock")
        changed = self._record_chowns(monkeypatch)
        try:
            hand_over(run, self._cells())
        finally:
            sock.close()

        assert changed == self._ids(run, run / "fifo")

    def test_a_directory_swapped_for_a_link_mid_walk_is_not_followed(self, tmp_path, monkeypatch):
        """A harness-user process can rename a directory it owns and put a link in its place
        while the walk is still in a sibling; root would then chown what the link names."""
        outside = tmp_path / "outside"
        (outside / "secret").mkdir(parents=True)
        run = tmp_path / "run"
        for name in ("a", "c"):
            (run / name).mkdir(parents=True)
            (run / name / "entry").write_text(name)
        triggers = {os.lstat(run / name / "entry").st_ino: name for name in ("a", "c")}
        swapped: list[str] = []

        def _attack(st) -> None:
            # Once the walk is inside one directory, swap the other, already listed, one.
            inside = triggers.get(st.st_ino)
            if inside is None or swapped:
                return
            other = "c" if inside == "a" else "a"
            (run / other).rename(tmp_path / f"moved-{other}")
            (run / other).symlink_to(outside)
            swapped.append(other)

        changed = self._record_chowns(monkeypatch, _attack)

        hand_over(run, self._cells())

        assert swapped
        assert not changed & self._ids(outside, outside / "secret")

    def test_a_run_directory_that_is_a_link_hands_over_nothing_it_names(
        self, tmp_path, monkeypatch
    ):
        outside = tmp_path / "outside"
        (outside / "secret").mkdir(parents=True)
        run = tmp_path / "run"
        run.symlink_to(outside)
        changed = self._record_chowns(monkeypatch)

        hand_over(run, self._cells())

        assert not changed & self._ids(outside, outside / "secret")


class TestEveryPlaceCellCodeStarts:
    """Refused on each site, and each refusal reaches the person running it."""

    def test_a_cell_is_refused_with_the_reason(self, tmp_path, monkeypatch):
        session = _session(tmp_path)
        _server(monkeypatch, mode="service")
        from strata.notebook.executor import CellExecutor

        result = asyncio.run(CellExecutor(session).execute_cell("c1", "x = 1"))

        assert result.success is False
        assert result.error is not None and REFUSAL in result.error

    def test_a_cache_hit_is_still_served(self, tmp_path, monkeypatch):
        """A hit starts no cell code, so there is nothing to refuse."""
        from strata.notebook.executor import CellExecutor
        from strata.notebook.parser import parse_notebook
        from strata.notebook.session import NotebookSession
        from strata.notebook.writer import add_cell_to_notebook, write_cell

        session = _session(tmp_path, "x = 41 + 1")
        # A reader, so c1's value is stored and a rerun can hit it.
        add_cell_to_notebook(session.path, "c2", "c1")
        write_cell(session.path, "c2", "y = x")
        session = NotebookSession(parse_notebook(session.path), session.path)
        session.refresh_environment_runtime()

        _server(monkeypatch, mode="personal")
        first = asyncio.run(CellExecutor(session).execute_cell("c1", "x = 41 + 1"))
        assert first.success, first.error

        _server(monkeypatch, mode="service")
        again = asyncio.run(CellExecutor(session).execute_cell("c1", "x = 41 + 1"))

        assert again.success, again.error
        assert again.cache_hit is True

    @posix_only
    def test_with_a_harness_user_the_cell_runs(self, tmp_path, monkeypatch):
        from strata.notebook.executor import CellExecutor

        session = _session(tmp_path)
        _server(monkeypatch, mode="service", user=_me())
        # The server's HOME is not the harness user's; the cell must be told its own.
        monkeypatch.setenv("HOME", str(tmp_path / "server-home"))
        source = "import os\nprint('HOME=' + os.environ['HOME'])"

        result = asyncio.run(CellExecutor(session).execute_cell("c1", source))

        assert result.success, result.error
        import pwd

        assert f"HOME={pwd.getpwnam(_me()).pw_dir}" in result.stdout

    @posix_only
    def test_a_cell_keeps_settings_in_its_notebooks_own_home(self, tmp_path, monkeypatch):
        import pwd

        from strata.notebook.executor import CellExecutor

        entry = list(pwd.getpwnam(_me()))
        entry[5] = str(tmp_path / "missing")
        monkeypatch.setattr(pwd, "getpwnam", lambda name: pwd.struct_passwd(entry))
        _server(monkeypatch, mode="service", user=_me())
        write = "from pathlib import Path\n(Path.home() / '.toolrc').touch()"
        read = "from pathlib import Path\nprint('SEEN', (Path.home() / '.toolrc').exists())"

        for name, cell_reads in (("one", True), ("two", False)):
            session = _session(tmp_path / name)
            if cell_reads:
                assert asyncio.run(CellExecutor(session).execute_cell("c1", write)).success
            result = asyncio.run(CellExecutor(session).execute_cell("c1", read))
            assert f"SEEN {cell_reads}" in result.stdout, result.error
        assert not (tmp_path / "missing").exists()

    def test_an_embedded_worker_is_this_host_too(self, tmp_path, monkeypatch):
        """``embedded://`` runs the harness in-place. It is a worker by name and
        not another machine, so it does not count as running cells elsewhere."""
        from strata.notebook.executor import CellExecutor

        session = _session(tmp_path)
        monkeypatch.setattr(
            "strata.server._state",
            SimpleNamespace(
                config=SimpleNamespace(
                    deployment_mode="service",
                    transforms_config={
                        "notebook_workers": [
                            {
                                "name": "gpu-a100",
                                "backend": "executor",
                                "runtime_id": "cuda-12.4",
                                "config": {"url": "embedded://local"},
                            }
                        ]
                    },
                )
            ),
        )
        session.notebook_state.worker = "gpu-a100"

        result = asyncio.run(CellExecutor(session).execute_cell("c1", "x = 1"))

        assert result.success is False
        assert result.error is not None and REFUSAL in result.error

    def test_a_batch_called_directly_reports_the_refusal_on_each_cell(self, tmp_path, monkeypatch):
        from strata.notebook.executor import CellExecutor

        session = _session(tmp_path)
        _server(monkeypatch, mode="service")

        batch = asyncio.run(
            CellExecutor(session)._run_batch(
                [{"cell_id": "c1"}, {"cell_id": "c2"}],
                use_cache=True,
                batch_timeout_seconds=30,
            )
        )

        assert batch.completed is False
        assert [r.status for r in batch.cell_results] == ["cell_error", "cell_error"]
        assert all(REFUSAL in (r.error or "") for r in batch.cell_results)

    def test_an_r_cell_is_refused_before_looking_for_r(self, tmp_path, monkeypatch):
        """Refused whether or not R is installed, so the reason is the refusal
        and not a missing Rscript."""
        from strata.notebook.executor import CellExecutor

        session = _session(tmp_path)
        _server(monkeypatch, mode="service")

        result = asyncio.run(
            CellExecutor(session)._run_r_harness(tmp_path / "manifest.json", timeout_seconds=5)
        )

        assert result["success"] is False
        assert result["error"] == REFUSAL

    def test_the_inspect_repl_is_refused(self, tmp_path, monkeypatch):
        """It evaluates whatever is typed into it."""
        from strata.notebook.inspect_repl import InspectSession

        session = _session(tmp_path)
        _server(monkeypatch, mode="service")

        answer = asyncio.run(InspectSession("c1").start(session))

        assert answer == REFUSAL

    def test_cell_tests_are_refused(self, tmp_path, monkeypatch):
        """A test run imports the cell's source."""
        from strata.notebook.executor import CellExecutor

        session = _session(tmp_path)
        _server(monkeypatch, mode="service")

        result = asyncio.run(
            CellExecutor(session).run_cell_tests("c1", "def test_x(cell):\n    assert True\n")
        )

        assert result.errored == 1
        assert REFUSAL in result.tests[0].message

    def test_no_warm_worker_is_spawned(self, tmp_path, monkeypatch):
        from strata.notebook import pool as pool_module

        spawned = []

        async def _spawn(*args, **kwargs):
            spawned.append(args)
            raise RuntimeError("should not spawn")

        monkeypatch.setattr(pool_module.asyncio, "create_subprocess_exec", _spawn)
        _server(monkeypatch, mode="service")

        asyncio.run(pool_module.WarmProcessPool(tmp_path, pool_size=1)._spawn_warm_process())

        assert spawned == []


class TestLeftoverProcesses:
    """Which harness-user processes a run no longer holds. A table is pid -> (parent, uid,
    session); the server is 100, started by 50 (a supervisor that runs other workers)."""

    CELLS, OTHER = 2000, 3000
    BASE = {1: (0, 0, 1), 50: (1, 0, 50), 100: (50, 0, 50)}

    def _leftovers(self, **procs: tuple[int, int, int]) -> list[int]:
        table = dict(self.BASE)
        table.update({int(pid[1:]): proc for pid, proc in procs.items()})
        return sorted(leftover_processes(table, 100, self.CELLS))

    def test_a_running_harness_and_its_children_are_held(self):
        assert self._leftovers(p200=(100, self.CELLS, 200), p201=(200, self.CELLS, 200)) == []

    def test_an_orphan_a_subreaper_above_the_server_adopted_is_a_leftover(self):
        """``systemd --user`` or ``tini -s`` adopts what an ended run left; the server's
        ancestors hold nothing."""
        assert self._leftovers(p300=(50, self.CELLS, 300), p301=(300, self.CELLS, 300)) == [
            300,
            301,
        ]

    def test_a_setsid_daemon_its_running_harness_adopted_is_held(self):
        """A harness is a subreaper, so what its run orphans stays under it."""
        assert self._leftovers(p200=(100, self.CELLS, 200), p203=(200, self.CELLS, 203)) == []

    def test_an_orphan_still_in_a_running_cells_session_is_held(self):
        """``cmd &`` from a shell the cell ran: init adopts it, the session stays."""
        assert self._leftovers(p200=(100, self.CELLS, 200), p202=(1, self.CELLS, 200)) == []

    def test_a_process_that_left_its_session_is_a_leftover_while_its_cell_runs(self):
        assert self._leftovers(p200=(100, self.CELLS, 200), p203=(1, self.CELLS, 203)) == [203]

    def test_an_orphan_whose_cell_ended_is_a_leftover(self):
        assert self._leftovers(p202=(1, self.CELLS, 200)) == [202]

    def test_a_double_forked_daemon_and_its_children_are_leftovers(self):
        assert self._leftovers(p400=(1, self.CELLS, 399), p401=(400, self.CELLS, 399)) == [
            400,
            401,
        ]

    def test_another_users_orphan_is_left_alone(self):
        assert self._leftovers(p500=(1, self.OTHER, 500)) == []

    def test_a_parent_loop_from_a_reused_pid_is_not_held(self):
        assert self._leftovers(p600=(601, self.CELLS, 600), p601=(600, self.CELLS, 600)) == [
            600,
            601,
        ]


@posix_only
class TestSweep:
    CELLS = 2000

    @pytest.fixture
    def killed(self, monkeypatch) -> list[tuple[int, int]]:
        """Every signal sent, as (pid, signal); a pidfd stands in for its pid."""
        from strata.notebook import harness_user

        sent: list[tuple[int, int]] = []
        pids: dict[int, int] = {}

        def _pidfd_open(pid: int) -> int:
            fd = os.open(os.devnull, os.O_RDONLY)
            pids[fd] = pid
            return fd

        monkeypatch.setattr(harness_user.sys, "platform", "linux")
        monkeypatch.setattr(harness_user.os, "kill", lambda pid, sig: sent.append((pid, sig)))
        monkeypatch.setattr(harness_user.os, "pidfd_open", _pidfd_open, raising=False)
        monkeypatch.setattr(
            harness_user.signal,
            "pidfd_send_signal",
            lambda fd, sig: sent.append((pids[fd], sig)),
            raising=False,
        )
        self._tables(monkeypatch, lambda: {700: (1, self.CELLS, 700)})
        return sent

    @staticmethod
    def _tables(monkeypatch, procs) -> None:
        """Each scan sees init, the server and what ``procs()`` returns then."""
        from strata.notebook import harness_user

        server = os.getpid()
        monkeypatch.setattr(
            harness_user,
            "_process_table",
            lambda: {1: (0, 0, 1), server: (1, 0, server), **procs()},
        )

    def _cells(self, uid: int = CELLS) -> HarnessUser:
        return HarnessUser(name="cells", uid=uid, gid=uid, home="/")

    def test_a_leftover_is_stopped_then_killed(self, killed):
        import signal

        sweep_leftovers(self._cells())

        assert killed == [(700, signal.SIGSTOP), (700, signal.SIGKILL)]

    def test_what_a_leftover_forked_is_stopped_before_anything_is_killed(self, killed, monkeypatch):
        """Killed a pass at a time, what the last pass missed would outlive the sweep."""
        import signal

        def _procs() -> dict[int, tuple[int, int, int]]:
            procs = {700: (1, self.CELLS, 700)}
            if (700, signal.SIGSTOP) in killed:
                procs[701] = (700, self.CELLS, 700)  # forked just before it stopped
            return procs

        self._tables(monkeypatch, _procs)

        sweep_leftovers(self._cells())

        assert killed == [
            (700, signal.SIGSTOP),
            (701, signal.SIGSTOP),
            (700, signal.SIGKILL),
            (701, signal.SIGKILL),
        ]

    def test_a_leftover_that_outforks_the_sweep_is_named_and_what_stopped_is_killed(
        self, killed, monkeypatch, caplog
    ):
        import signal

        from strata.notebook import harness_user

        newest = iter(range(1000, 2000))
        running: list[int] = []

        def _procs() -> dict[int, tuple[int, int, int]]:
            # A new process every scan, so no scan comes up clean.
            running.append(next(newest))
            return {pid: (1, self.CELLS, pid) for pid in range(1000, running[-1] + 1)}

        self._tables(monkeypatch, _procs)

        sweep_leftovers(self._cells())

        stops = [pid for pid, sig in killed if sig == signal.SIGSTOP]
        kills = [pid for pid, sig in killed if sig == signal.SIGKILL]
        assert stops and sorted(kills) == sorted(stops)
        unstopped = len(running) - len(stops)
        passes = harness_user._SWEEP_PASSES
        assert f"{unstopped} process(es) left running as cells kept forking past {passes}" in (
            caplog.text
        )

    def test_a_pid_reused_by_a_running_cell_is_not_signalled(self, killed, monkeypatch):
        """A leftover can exit and its pid go to a new harness between the scan and the pidfd."""
        server = os.getpid()
        scans = iter([{700: (1, self.CELLS, 700)}])
        self._tables(monkeypatch, lambda: next(scans, {700: (server, self.CELLS, 700)}))

        sweep_leftovers(self._cells())

        assert killed == []

    def test_without_pidfds_a_leftover_is_signalled_by_pid(self, killed, monkeypatch):
        """Linux before 5.3."""
        import errno
        import signal

        from strata.notebook import harness_user

        def _enosys(pid: int) -> int:
            raise OSError(errno.ENOSYS, "pidfd_open")

        monkeypatch.setattr(harness_user.os, "pidfd_open", _enosys, raising=False)

        sweep_leftovers(self._cells())

        assert killed == [(700, signal.SIGSTOP), (700, signal.SIGKILL)]

    @pytest.mark.parametrize("uid", ["root", "server"])
    def test_root_or_the_servers_own_user_is_never_swept(self, killed, uid, monkeypatch):
        """Every process of theirs outside the server would be a leftover: a login, init."""
        from strata.notebook import harness_user

        uid = 0 if uid == "root" else os.geteuid()
        server = os.getpid()
        table = {1: (0, 0, 1), server: (1, 0, server), 700: (1, uid, 700)}
        monkeypatch.setattr(harness_user, "_process_table", lambda: table)

        sweep_leftovers(self._cells(uid))

        assert killed == []

    def test_off_linux_nothing_is_swept(self, killed, monkeypatch):
        from strata.notebook import harness_user

        monkeypatch.setattr(harness_user.sys, "platform", "darwin")

        sweep_leftovers(self._cells())

        assert killed == []

    def test_as_pid_1_nothing_is_swept(self, killed, monkeypatch):
        """Every orphan is the server's child there, so none can be told from a cell."""
        from strata.notebook import harness_user

        monkeypatch.setattr(harness_user.os, "getpid", lambda: 1)

        sweep_leftovers(self._cells())

        assert killed == []

    def test_a_directory_is_handed_over_only_after_a_sweep(self, tmp_path, monkeypatch):
        from strata.notebook import harness_user

        order: list[str] = []
        monkeypatch.setattr(harness_user, "sweep_leftovers", lambda user: order.append("sweep"))
        monkeypatch.setattr(harness_user.os, "chown", lambda *a, **k: order.append("chown"))

        hand_over(tmp_path, self._cells(os.geteuid() + 1))

        assert order[0] == "sweep" and "chown" in order

    def test_work_is_handed_over_only_after_a_sweep(self, tmp_path, monkeypatch):
        from strata.notebook import harness_user

        order: list[str] = []
        monkeypatch.setattr(harness_user, "sweep_leftovers", lambda user: order.append("sweep"))
        monkeypatch.setattr(harness_user.os, "chown", lambda *a, **k: order.append("chown"))

        prepare_work_dir(tmp_path, self._cells(os.geteuid() + 1))

        assert order == ["sweep", "chown"]


@pytest.mark.skipif(sys.platform != "linux", reason="reads /proc")
def test_the_process_table_is_read_from_proc_without_the_dead():
    import subprocess
    import time

    child = subprocess.Popen([sys.executable, "-c", "pass"])
    try:
        deadline = time.monotonic() + 30
        status = Path(f"/proc/{child.pid}/status")
        while "\tZ" not in status.read_text().split("State:")[1][:3]:
            assert time.monotonic() < deadline
            time.sleep(0.05)

        table = _process_table()  # imported before conftest stubs the module's

        assert table[os.getpid()] == (os.getppid(), os.getuid(), os.getsid(0))
        assert child.pid not in table
    finally:
        child.wait()


def test_a_process_named_in_bytes_that_are_not_utf8_is_read(tmp_path):
    """A cell can name its process anything (prctl): one such name must not stop the sweep.
    Dead tasks, Z or X, are left out of the table."""

    def status(pid: int, state: str, name: bytes = b"python") -> None:
        (tmp_path / str(pid)).mkdir()
        (tmp_path / str(pid) / "status").write_bytes(
            b"Name:\t"
            + name
            + b"\n"
            + f"State:\t{state}\nPPid:\t1\nUid:\t1000\t1000\t1000\t1000\nNSsid:\t{pid}\n".encode()
        )

    status(10, "S (sleeping)", b"\xe2\x82")
    status(11, "Z (zombie)")
    status(12, "X (dead)")
    (tmp_path / "self").mkdir()

    assert _process_table(str(tmp_path)) == {10: (1, 1000, 10)}


def test_a_status_without_nssid_takes_the_session_from_stat(tmp_path):
    """Kernels before 4.1, or without PID namespaces, print no NSsid."""
    for pid in (10, 11):
        (tmp_path / str(pid)).mkdir()
        (tmp_path / str(pid) / "status").write_text(
            "Name:\tpython\nState:\tS (sleeping)\nPPid:\t1\nUid:\t1000\t1000\t1000\t1000\n"
        )
    # pid (comm) state ppid pgrp session ...; a ")" in the name is the process's own.
    (tmp_path / "10" / "stat").write_bytes(b"10 (a) b) S 1 7 9 0 -1")
    # 11 exited between the two reads.

    assert _process_table(str(tmp_path)) == {10: (1, 1000, 9)}


def test_a_stat_that_does_not_parse_fails_the_sweep(tmp_path):
    """Left out, a live leftover would go unswept, or a held run's chain would break."""
    (tmp_path / "10").mkdir()
    (tmp_path / "10" / "status").write_text(
        "Name:\tpython\nState:\tS (sleeping)\nPPid:\t1\nUid:\t1000\t1000\t1000\t1000\n"
    )
    (tmp_path / "10" / "stat").write_bytes(b"10 (py) S")

    with pytest.raises(IndexError):
        _process_table(str(tmp_path))


def _cells(tmp_path, *cells: tuple[str, str]):
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    notebook_dir = create_notebook(tmp_path, "Shared")
    after = None
    for cell_id, source in cells:
        add_cell_to_notebook(notebook_dir, cell_id, after)
        write_cell(notebook_dir, cell_id, source)
        after = cell_id
    session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
    session.refresh_environment_runtime()
    return session


def _run_cells(session, *cell_ids: str) -> None:
    from strata.notebook.executor import CellExecutor

    async def run() -> None:
        executor = CellExecutor(session)
        for cell_id in cell_ids:
            cell = session.notebook_state.get_cell(cell_id)
            result = await executor.execute_cell(cell_id, cell.source)
            assert result.success, result.error

    asyncio.run(run())


@posix_only
class TestAHarnessUsersOutputs:
    """Copied out of the run directory in a worker thread, hashed in the same pass, and
    renamed into the store from there (#1826)."""

    def test_an_output_is_renamed_in_never_read_whole_or_written(self, tmp_path, monkeypatch):
        import hashlib

        from vestigo.blob_store import LocalBlobStore

        from strata.notebook import executor as executor_module

        session = _cells(tmp_path, ("a", "x = list(range(10))\n"), ("b", "y = len(x)\n"))
        _server(monkeypatch, mode="service", user=_me())
        read: list[str] = []
        written: list[str] = []
        adopted: list[tuple[str, Path]] = []
        real_read, real_write = executor_module.read_run_file, LocalBlobStore.write_blob
        real_adopt = LocalBlobStore.adopt_blob_file

        def reading(directory, name):
            read.append(name)
            return real_read(directory, name)

        def writing(self, artifact_id, version, data):
            written.append(artifact_id)
            return real_write(self, artifact_id, version, data)

        def adopting(self, artifact_id, version, source_path, *, durable=True):
            adopted.append((artifact_id, Path(source_path)))
            return real_adopt(self, artifact_id, version, source_path, durable=durable)

        monkeypatch.setattr(executor_module, "read_run_file", reading)
        monkeypatch.setattr(LocalBlobStore, "write_blob", writing)
        monkeypatch.setattr(LocalBlobStore, "adopt_blob_file", adopting)

        _run_cells(session, "a")

        manager = session.get_artifact_manager()
        x_id = manager.cell_artifact_id("a", "x")
        latest = manager.artifact_store.get_latest_version(x_id)
        assert read == []
        assert x_id not in written
        # From the server's copy beside the store, not the run directory.
        ((_, source),) = [entry for entry in adopted if entry[0] == x_id]
        assert source.parent.parent == manager.artifact_dir / "runs"
        stored = manager.artifact_store.read_blob(x_id, latest.version)
        assert latest.content_sha256 == hashlib.sha256(stored).hexdigest()
        # And the copies are gone with the staging.
        assert list((manager.artifact_dir / "runs").iterdir()) == []

    def test_the_copy_is_made_off_the_event_loop(self, tmp_path, monkeypatch):
        import threading

        from strata.notebook import executor as executor_module

        session = _cells(tmp_path, ("a", "x = list(range(10))\n"), ("b", "y = len(x)\n"))
        _server(monkeypatch, mode="service", user=_me())
        copied_on: list[threading.Thread] = []
        real_copy = executor_module.copied_run_file

        def copying(directory, name, target):
            copied_on.append(threading.current_thread())
            return real_copy(directory, name, target)

        monkeypatch.setattr(executor_module, "copied_run_file", copying)

        _run_cells(session, "a")

        assert copied_on
        # asyncio.run runs the loop on this thread.
        assert threading.current_thread() not in copied_on

    def test_an_input_rebound_to_itself_is_staged_from_its_stored_version(
        self, tmp_path, monkeypatch
    ):
        """``x = x``: the run wrote nothing, so the value is the version it was handed,
        copied from the store; neither the run's link nor the shared copy is read."""
        from strata.notebook import executor as executor_module

        session = _cells(
            tmp_path,
            ("a", "x = list(range(5))\n"),
            ("b", "x = x\n"),
            ("c", "n = len(x)\n"),
        )
        _server(monkeypatch, mode="service", user=_me())
        _run_cells(session, "a")
        stored: list[tuple[str, int]] = []
        run_files: list[str] = []
        real_stored, real_copy = executor_module.stored_copy, executor_module.copied_run_file

        def from_store(manager, ref, path, digest):
            stored.append(ref)
            return real_stored(manager, ref, path, digest)

        def from_run(directory, name, target):
            run_files.append(name)
            return real_copy(directory, name, target)

        monkeypatch.setattr(executor_module, "stored_copy", from_store)
        monkeypatch.setattr(executor_module, "copied_run_file", from_run)

        _run_cells(session, "b")

        manager = session.get_artifact_manager()
        a_x, b_x = manager.cell_artifact_id("a", "x"), manager.cell_artifact_id("b", "x")
        assert stored == [(a_x, 1)]
        assert run_files == []
        store = manager.artifact_store
        assert store.read_blob(b_x, 1) == store.read_blob(a_x, 1)

    def test_a_shared_copy_the_cell_linked_elsewhere_is_still_reused(self, tmp_path, monkeypatch):
        """Where a user may hard-link a file it does not own, a cell can keep a link to
        its shared input: the rebound value never comes from that file."""
        from strata.notebook.executor import CellExecutor

        session = _cells(
            tmp_path,
            ("a", "x = list(range(5))\n"),
            ("b", "x = x\n"),
            ("c", "n = len(x)\n"),
        )
        _server(monkeypatch, mode="service", user=_me())
        _run_cells(session, "a")
        load = CellExecutor._load_input_blobs

        def loading(self, cell_id, output_dir, **kwargs):
            specs = load(self, cell_id, output_dir, **kwargs)
            os.link((output_dir / specs["x"]["file"]).resolve(), tmp_path / "kept")
            return specs

        monkeypatch.setattr(CellExecutor, "_load_input_blobs", loading)

        _run_cells(session, "b")

        manager = session.get_artifact_manager()
        a_x, b_x = manager.cell_artifact_id("a", "x"), manager.cell_artifact_id("b", "x")
        assert manager.artifact_store.read_blob(b_x, 1) == manager.artifact_store.read_blob(a_x, 1)

    def test_a_link_the_run_repointed_is_never_read(self, tmp_path, monkeypatch):
        from strata.notebook.executor import CellExecutor

        session = _cells(tmp_path, ("a", "x = list(range(5))\n"), ("b", "x = x\n"))
        _server(monkeypatch, mode="service", user=_me())
        _run_cells(session, "a")
        manager = session.get_artifact_manager()
        a_x = manager.cell_artifact_id("a", "x")
        secret = tmp_path / "secret"
        secret.write_bytes(b"SECRET")
        out, keep = tmp_path / "out", tmp_path / "keep"
        out.mkdir()
        keep.mkdir()
        (out / "x.in.json").symlink_to(secret)
        secret.chmod(0)

        copied = CellExecutor(session)._copied_outputs(
            out, {"x"}, keep, {"x": {"file": "x.in.json", "uri": f"strata://artifact/{a_x}@v=1"}}
        )

        run_file, ext = copied["x"]
        assert ext == ".json"
        assert run_file.path.read_bytes() == manager.artifact_store.read_blob(a_x, 1)

    def test_a_variables_failure_is_its_own(self, tmp_path, monkeypatch):
        """A file that cannot be copied fails its variable, never the other variables or
        the step that stores them."""
        from strata.notebook import executor as executor_module
        from strata.notebook.executor import CellExecutor

        session = _cells(tmp_path, ("a", "x = 1\ny = 2\n"))
        out, keep = tmp_path / "out", tmp_path / "keep"
        out.mkdir()
        keep.mkdir()
        (out / "x.json").write_text("1")
        (out / "y.json").write_text("2")
        real_copy = executor_module.copied_run_file

        def copying(directory, name, target):
            if name == "x.json":
                raise OSError("swapped while it ran")
            return real_copy(directory, name, target)

        monkeypatch.setattr(executor_module, "copied_run_file", copying)

        copied = CellExecutor(session)._copied_outputs(out, {"x", "y"}, keep, {})

        assert isinstance(copied["x"][0], OSError)
        assert copied["y"][0].path.read_text() == "2"

    def test_adopting_flushes_nothing_and_the_finalize_does(self, tmp_path, monkeypatch):
        from vestigo.blob_store import LocalBlobStore

        session = _cells(tmp_path, ("a", "x = list(range(10))\n"), ("b", "y = len(x)\n"))
        _server(monkeypatch, mode="service", user=_me())
        flushed: list[bool] = []
        synced: list[str] = []
        real_adopt, real_sync = LocalBlobStore.adopt_blob_file, LocalBlobStore.sync_blobs

        def adopting(self, artifact_id, version, source_path, *, durable=True):
            flushed.append(durable)
            return real_adopt(self, artifact_id, version, source_path, durable=durable)

        def syncing(self, keys):
            synced.extend(artifact_id for artifact_id, _ in keys)
            return real_sync(self, keys)

        monkeypatch.setattr(LocalBlobStore, "adopt_blob_file", adopting)
        monkeypatch.setattr(LocalBlobStore, "sync_blobs", syncing)

        _run_cells(session, "a")

        assert flushed and not any(flushed)
        assert session.get_artifact_manager().cell_artifact_id("a", "x") in synced


@posix_only
class TestAHarnessUsersInputs:
    """One read-only copy of each input version for the session, linked into every run."""

    @staticmethod
    def _consumers(tmp_path, monkeypatch):
        from strata.notebook.executor import CellExecutor

        session = _cells(
            tmp_path,
            ("a", "x = list(range(10))\n"),
            ("b", "y = len(x)\n"),
            ("c", "z = sum(x)\n"),
        )
        _server(monkeypatch, mode="service", user=_me())
        entries: list[tuple[bool, Path, int]] = []
        load = CellExecutor._load_input_blobs

        def loading(self, cell_id, output_dir, **kwargs):
            specs = load(self, cell_id, output_dir, **kwargs)
            if "x" in specs:
                entry = output_dir / specs["x"]["file"]
                entries.append((entry.is_symlink(), entry.resolve(), entry.stat().st_ino))
            return specs

        monkeypatch.setattr(CellExecutor, "_load_input_blobs", loading)
        _run_cells(session, "a", "b", "c")
        return session, entries

    @staticmethod
    def _shared(session) -> Path:
        """The session's held directory of shared copies."""
        shared = session.get_artifact_manager().shared_inputs
        (held,) = [path for path in shared.parent.iterdir() if path.is_dir()]
        return held

    def test_two_consumers_read_one_copy(self, tmp_path, monkeypatch):
        import stat

        session, entries = self._consumers(tmp_path, monkeypatch)

        held = self._shared(session)
        (copy,) = list(held.iterdir())
        info = copy.stat()
        assert [inode for _, _, inode in entries] == [info.st_ino, info.st_ino]
        assert stat.S_IMODE(info.st_mode) == 0o440
        assert info.st_uid == os.geteuid()
        # Nobody but the harness user's group passes through.
        assert stat.S_IMODE(held.stat().st_mode) & 0o007 == 0
        assert stat.S_IMODE(held.parent.stat().st_mode) & 0o007 == 0

    def test_each_runs_entry_is_a_link_to_it(self, tmp_path, monkeypatch):
        session, entries = self._consumers(tmp_path, monkeypatch)

        (copy,) = list(self._shared(session).iterdir())
        assert [(link, target) for link, target, _ in entries] == [
            (True, copy.resolve()),
            (True, copy.resolve()),
        ]

    def test_a_crashed_sessions_copies_are_swept_with_dead_runs(self, tmp_path, monkeypatch):
        from strata.notebook.run_dirs import HeldRun

        session, _ = self._consumers(tmp_path, monkeypatch)
        manager = session.get_artifact_manager()
        live = self._shared(session)
        # What a killed process leaves: its directory, and its lock free.
        crashed = HeldRun(manager.shared_inputs.parent)
        (crashed.path / "copy").write_bytes(b"an input")
        crashed.leave()

        manager.remove_dead_runs()

        assert not crashed.path.exists()
        assert list(live.iterdir())

    def test_the_shared_copies_go_when_the_session_closes(self, tmp_path, monkeypatch):
        from strata.notebook.executor import CellExecutor
        from strata.notebook.session import SessionManager
        from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

        notebook_dir = create_notebook(tmp_path, "Closed")
        add_cell_to_notebook(notebook_dir, "a", None)
        write_cell(notebook_dir, "a", "x = 1\n")
        add_cell_to_notebook(notebook_dir, "b", "a")
        write_cell(notebook_dir, "b", "y = x\n")
        _server(monkeypatch, mode="service", user=_me())
        manager = SessionManager()
        session = manager.open_notebook(notebook_dir)
        session.refresh_environment_runtime()

        async def run() -> Path:
            executor = CellExecutor(session)
            for cell_id, source in (("a", "x = 1\n"), ("b", "y = x\n")):
                assert (await executor.execute_cell(cell_id, source)).success
            held = self._shared(session)
            await asyncio.gather(*manager.close_session(session.id))
            return held

        held = asyncio.run(run())

        assert held.parent == notebook_dir / ".strata" / "shared_inputs"
        assert not held.exists()

    def test_a_copy_being_written_outlives_the_close_until_it_is_done(self, tmp_path):
        from strata.notebook.artifact_integration import SharedInputs

        shared = SharedInputs(tmp_path / "shared")
        with shared.writing() as (directory, _group):
            shared.close()
            assert directory.is_dir()
            (directory / "copy").write_bytes(b"an input")

        assert not directory.exists()

    def test_nothing_is_shared_after_the_close(self, tmp_path):
        from strata.notebook.artifact_integration import SharedInputs, SharedInputsClosed

        shared = SharedInputs(tmp_path / "shared")
        shared.close()

        with pytest.raises(SharedInputsClosed):
            with shared.writing():
                pass

        assert not (tmp_path / "shared").exists()

    def test_a_row_with_no_digest_is_not_read_to_name_its_copy(self, tmp_path, monkeypatch):
        """Rows from before digests: named by when the row was made, so a reader that finds
        the copy reads nothing of the store."""
        from dataclasses import replace

        session, _ = self._consumers(tmp_path, monkeypatch)
        manager = session.get_artifact_manager()
        store = manager.artifact_store
        a_x = manager.cell_artifact_id("a", "x")
        expected = store.read_blob(a_x, 1)
        get_artifact = store.get_artifact
        monkeypatch.setattr(
            store,
            "get_artifact",
            lambda artifact_id, version: replace(
                get_artifact(artifact_id, version), content_sha256=None
            ),
        )
        opened: list[str] = []
        open_reader = store.blob_store.open_blob_reader

        def opening(artifact_id, version):
            opened.append(artifact_id)
            return open_reader(artifact_id, version)

        monkeypatch.setattr(store.blob_store, "open_blob_reader", opening)

        first = manager.shared_blob(a_x, 1)
        again = manager.shared_blob(a_x, 1)

        assert first == again and first is not None
        assert first.read_bytes() == expected
        # Once, for the copy.
        assert len(opened) == 1

    def test_a_long_variable_name_is_shared_under_a_short_one(self, tmp_path, monkeypatch):
        session = _cells(tmp_path, ("a", f"{'v' * 180} = [1]\n"))
        _server(monkeypatch, mode="service", user=_me())
        manager = session.get_artifact_manager()
        stored = manager.store_cell_output(
            cell_id="a",
            variable_name="v" * 180,
            blob_data=b"[1]",
            content_type="json/object",
            provenance_hash="p" * 64,
        )

        shared = manager.shared_blob(stored.id, stored.version)

        assert shared is not None and shared.read_bytes() == b"[1]"

    @pytest.mark.parametrize("digest", ["../x", "/{root}/abs", "not hex"])
    def test_a_rows_digest_never_names_a_path(self, tmp_path, monkeypatch, digest):
        """An imported row's digest is its bundle's text: never part of a path."""
        from dataclasses import replace

        session, _ = self._consumers(tmp_path, monkeypatch)
        manager = session.get_artifact_manager()
        store = manager.artifact_store
        a_x = manager.cell_artifact_id("a", "x")
        digest = digest.format(root=str(tmp_path).lstrip("/"))
        get_artifact = store.get_artifact
        monkeypatch.setattr(
            store,
            "get_artifact",
            lambda artifact_id, version: replace(
                get_artifact(artifact_id, version), content_sha256=digest
            ),
        )

        shared = manager.shared_blob(a_x, 1)

        assert shared is not None and shared.parent == self._shared(session)
        assert not (tmp_path / "abs").exists()
        assert not (self._shared(session) / digest).exists()

    def test_another_users_copies_are_its_groups_alone(self, tmp_path, monkeypatch):
        """Let through to the harness user's group: the directories ``0710``, the file
        ``0440``, the server's, in that group."""
        import stat

        from strata.notebook import harness_user

        session = _cells(tmp_path, ("a", "x = [1]\n"))
        manager = session.get_artifact_manager()
        stored = manager.store_cell_output(
            cell_id="a",
            variable_name="x",
            blob_data=b"[1]",
            content_type="json/object",
            provenance_hash="p" * 64,
        )
        user = harness_user.HarnessUser("cells", os.geteuid() + 1, 4242, "/home/cells")
        monkeypatch.setattr(harness_user, "resolve_harness_user", lambda: user)
        groups: dict[Path, int] = {}
        monkeypatch.setattr(os, "chown", lambda path, uid, gid: groups.update({Path(path): gid}))

        shared = manager.shared_blob(stored.id, stored.version)

        assert shared is not None
        held, parent = shared.parent, shared.parent.parent
        assert [stat.S_IMODE(path.stat().st_mode) for path in (parent, held)] == [0o710, 0o710]
        assert stat.S_IMODE(shared.stat().st_mode) == 0o440
        assert shared.stat().st_uid == os.geteuid()
        assert groups[parent] == groups[held] == 4242
        # Given to the copy before it took its name.
        assert [gid for path, gid in groups.items() if path.parent == held] == [4242]
