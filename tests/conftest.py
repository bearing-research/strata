"""Shared pytest fixtures and helpers for Strata tests.

Ports and server polling, Arrow IPC conversion, test-server context managers, and the
base fixtures (temp_warehouse, strata_config, server_with_client).
"""

import asyncio
import functools
import gc
import io
import itertools
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal

# Python 3.10 has no datetime.UTC.
try:
    from datetime import UTC
except ImportError:
    UTC = UTC

import httpx
import pyarrow as pa
import pyarrow.ipc as ipc
import pytest
import uvicorn
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import (
    DoubleType,
    LongType,
    NestedField,
    StringType,
)
from strata_client.client import StrataClient

from strata.config import StrataConfig
from strata.fast_io import register_arrow_validator
from tests.server_helpers import stop_strata_server
from tests.shim_helpers import write_interpreter_shim

# The server and the CLI register it at startup; tests verify stores directly.
register_arrow_validator()

# Global-state isolation


def prepared_venv(notebook_dir: Path) -> None:
    """Give a notebook a ``.venv`` whose interpreter is this one, for ``--no-sync``.

    ``--no-sync`` refuses a venv without ``.venv/bin/python``. No Windows venv has one, and
    the notebook subsystem is skipped there, so a test needing this is too.
    """
    if os.name == "nt":
        pytest.skip("Strata's venv interpreter path is bin/python; not a Windows venv layout")
    python = notebook_dir / ".venv" / "bin" / "python"
    python.parent.mkdir(parents=True, exist_ok=True)
    if not python.exists():
        write_interpreter_shim(python)


def _collect_everything() -> None:
    """Thaw what the tests froze and collect it: what one test kept and a later one dropped."""
    gc.unfreeze()
    gc.collect()
    gc.freeze()


_MODULES_PER_THAW = 10
_modules_done = 0


@pytest.fixture(autouse=True, scope="session")
def _collect_after_the_session():
    """Its teardown runs in the last test's, so what the last thaw missed still fails a test."""
    yield
    _collect_everything()


@pytest.fixture(autouse=True, scope="module")
def _collect_after_some_modules(_collect_after_the_session):
    """A full collect walks every object the suite has loaded, so only every tenth module runs one.

    A leak it finds is blamed on that module's last test, not the one that dropped it.
    """
    global _modules_done
    yield
    _modules_done += 1
    if _modules_done % _MODULES_PER_THAW == 0:
        _collect_everything()


@pytest.fixture(autouse=True)
def _collect_after_each_test(_collect_after_some_modules):
    """Collect once the test's other fixtures are torn down.

    An object left open warns when it is collected, and a ResourceWarning is an error here:
    collecting now fails the test that leaked it, not whichever test the collector next runs in.
    What survives is frozen, so the next test's collect walks only what that test made: a full
    collect walks every object the suite has loaded, about a second each by the end of a run.
    """
    yield
    gc.collect()
    gc.freeze()


@functools.cache
def _r_missing(packages: tuple[str, ...]) -> str | None:
    """Why an R test cannot run here, or None. Probed once per package set.

    The 30s timeout only bites on a stale RPROFILE doing network I/O, which should skip
    rather than block CI.
    """
    rscript = shutil.which("Rscript")
    if rscript is None:
        return "Rscript not on PATH; install R (https://cran.r-project.org/) to run"
    for package in packages:
        try:
            proc = subprocess.run(
                [
                    rscript,
                    "-e",
                    f'q(status = if (requireNamespace("{package}", quietly = TRUE)) 0 else 1)',
                ],
                capture_output=True,
                timeout=30,
                check=False,
            )
        except (subprocess.TimeoutExpired, OSError):
            return f"R '{package}' package could not be probed"
        if proc.returncode != 0:
            return (
                f"R '{package}' package not loadable; install with `install.packages('{package}')`"
            )
    return None


def pytest_collection_modifyitems(config, items):
    """Skip an ``r``-marked test without R or the packages it names (CI's R job runs ``-m r``).

    With ``STRATA_TEST_REQUIRE_R`` set, as in the R job, a missing R fails the run: there a
    skip would pass with nothing checked.
    """
    required = os.environ.get("STRATA_TEST_REQUIRE_R") == "1"
    for item in items:
        for mark in item.iter_markers("r"):
            packages = mark.kwargs.get("packages", [])
            if mark.args or isinstance(packages, str) or set(mark.kwargs) - {"packages"}:
                raise pytest.UsageError(f"{item.nodeid}: write pytest.mark.r(packages=[...])")
            reason = _r_missing(tuple(packages))
            if reason is None:
                continue
            if required:
                raise pytest.UsageError(f"{item.nodeid}: {reason} (STRATA_TEST_REQUIRE_R=1)")
            item.add_marker(pytest.mark.skip(reason=reason))
            break


_INSTALLED = pytest.StashKey[set[str]]()


def _installed() -> set[str]:
    from importlib.metadata import distributions

    return {f"{d.metadata['Name']}=={d.version}" for d in distributions()}


def pytest_sessionstart(session):
    session.config.stash[_INSTALLED] = _installed()


def pytest_sessionfinish(session):
    """Fail a run that changed the installed packages: a later run then tests other code,
    and diffcone refuses a recording whose environment no longer matches."""
    if hasattr(session.config, "workerinput"):
        return  # the controller compares, once, after every worker is done
    before = session.config.stash.get(_INSTALLED, None)
    after = _installed()
    if before is None or before == after:
        return
    changed = sorted(before ^ after)
    session.config.get_terminal_writer().line(
        f"the test run changed the installed packages: {', '.join(changed)}", red=True
    )
    session.exitstatus = pytest.ExitCode.TESTS_FAILED


@pytest.fixture(autouse=True)
def _home_is_a_temp_dir(tmp_path_factory, monkeypatch):
    """Every Strata default under ``~/.strata`` lands in this test's temp dir.

    Each default derives from ``Path.home()``, so this one seam keeps tests that build a
    partial config out of the developer's real store.
    """
    # Its own directory, not under ``tmp_path``: some tests assert that
    # ``tmp_path`` is left empty.
    home = tmp_path_factory.mktemp("home")
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: home))
    # A worker's runs default to the shared temp directory, which tests in parallel share.
    monkeypatch.setenv("STRATA_WORKER_RUNS_DIR", str(home / "worker-runs"))


@pytest.fixture(autouse=True)
def _lost_runs_collected():
    """A lost remote run is collected in a thread: it ends with the test that lost it."""
    yield
    from strata.notebook import left_runs

    left_runs.settle(timeout=120)


@pytest.fixture(autouse=True)
def _never_publish_into_the_real_store(monkeypatch):
    """Keep ``strata artifact publish`` away from the developer's own store.

    With ``None``, ``cmd_publish`` mints in the store the test opened rather than the
    server's ``~/.strata/artifacts``. The bridge test overrides this.
    """
    monkeypatch.setattr("strata.artifact.cli._server_store", lambda: None)


@pytest.fixture(scope="session")
def _no_cloud_config_dir(tmp_path_factory):
    return tmp_path_factory.mktemp("no-cloud-config")


@pytest.fixture(autouse=True)
def _no_ambient_cloud_credentials(monkeypatch, _no_cloud_config_dir):
    """The object-store SDKs read the developer's own credentials; a test must see none.

    boto3 resolves its chain when a client is built, through whatever ``~/.aws``
    configures; a store built without credentials is what several tests assert on.
    """
    for name in (
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_PROFILE",
        "AWS_DEFAULT_PROFILE",
        "AWS_ROLE_ARN",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
        "GOOGLE_APPLICATION_CREDENTIALS",
        "AZURE_STORAGE_CONNECTION_STRING",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_CONFIG_FILE", str(_no_cloud_config_dir / "no-aws-config"))
    monkeypatch.setenv(
        "AWS_SHARED_CREDENTIALS_FILE", str(_no_cloud_config_dir / "no-aws-credentials")
    )
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")


@pytest.fixture(autouse=True)
def _allow_testclient_host(monkeypatch):
    """The in-process clients send ``Host: testserver`` or ``test``; personal mode refuses both."""
    monkeypatch.setenv("STRATA_ALLOWED_HOSTS", "testserver,test")


@pytest.fixture(autouse=True)
def _reset_process_globals():
    """Reset process-global server state after every test.

    ``strata.server._state``, the tenant registry and the artifact-store singleton are shared
    by every test on an xdist worker, so a leaked value fails an unrelated later test.
    """
    # Imported before the test: its first import builds the app, which reads the home
    # folder, and a test may have made that fail by the time it is torn down.
    import strata.server as server_module

    yield

    # Drain stream-cleanup tasks: tests that bypass the lifespan (a bare
    # ``TestClient(app)``) would otherwise orphan the TTL tasks, which log "Task was
    # destroyed but it is pending" once their loop closes. This only cancels, so it never raises.
    state = server_module._state
    if state is not None:
        streams = getattr(state, "streams", None)
        if streams is not None:
            streams.shutdown_cleanups()

    server_module._state = None
    from vestigo.store import reset_artifact_store

    from strata.auth.api_keys import reset_api_key_store
    from strata.cache.metadata import reset_caches
    from strata.notebook.worker_store import reset_notebook_worker_store
    from strata.rate_limiter import reset_rate_limiter
    from strata.tenancy.registry import reset_tenant_registry

    reset_artifact_store()
    reset_api_key_store()
    reset_notebook_worker_store()
    reset_tenant_registry()
    # The metadata store is a process global and a no-arg ``get_metadata_store()``
    # returns the installed one, so a test's store would leak into later callers
    # (including ``GET /metrics`` and ``POST /v1/metadata/cleanup``).
    reset_caches()
    # The rate limiter is a process global; a drained bucket left by one test
    # shows up as a spurious 429 in the next.
    reset_rate_limiter()
    # Vended lake credentials are registered per table location by whichever
    # test planned against a named catalog; a later test must not read with them.
    from strata.iceberg.lake_files import reset as reset_lake_files

    reset_lake_files()
    # A notebook's digest cache stays open across looks; a test's must not outlive it.
    from strata.notebook.mounts import close_digest_caches

    close_digest_caches()
    # The build runner's heartbeat task is bound to the loop that started it; a
    # leftover runner breaks the next lifespan's teardown ("attached to a different loop").
    _reset_transform_singletons()
    # Creating a worker app moves its secrets out of the environment into this
    # global; a token left there would make a later test's worker demand auth.
    from strata.notebook.remote_executor import _CAPTURED_SECRETS

    _CAPTURED_SECRETS.clear()
    # Health records are cached by URL and test workers reuse URLs, so a record
    # (or a test's sentinel) would answer for a later test's worker.
    from strata.notebook.workers import _worker_health_cache

    _worker_health_cache.clear()


# Common utility functions


# Chainguard still serves MinIO anonymously (quay.io and Docker Hub no longer do).
# Its free tier only has ``latest``, so pin by digest. To move it:
# ``docker pull cgr.dev/chainguard/minio`` and take the digest from
# ``docker inspect --format '{{index .RepoDigests 0}}'``.
_MINIO_DIGEST = "sha256:bd014394a80898e68c149f2311fdf8d5a2c2f3bb2c33b9327ae6d02b4b065ae1"
MINIO_IMAGE = f"cgr.dev/chainguard/minio@{_MINIO_DIGEST}"


def make_azurite():
    """An Azurite container that accepts any storage API version.

    The Azure SDKs adopt a new API version before Azurite supports it, and Azurite refuses
    a version it does not know with ``InvalidHeaderValue``. The image's own command, plus
    the check skipped.
    """
    from testcontainers.community.azurite import AzuriteContainer

    return AzuriteContainer("mcr.microsoft.com/azure-storage/azurite:latest").with_command(
        "azurite -l /data --blobHost 0.0.0.0 --queueHost 0.0.0.0 --tableHost 0.0.0.0"
        " --skipApiVersionCheck"
    )


def _reset_transform_singletons() -> None:
    """Reset build store and runner globals between test servers.

    The build store singleton caches its first db_path, so a later server's builds would land
    in the first server's database and sit in pending.
    """
    from vestigo.build_store import reset_build_store

    from strata.transforms.runner import reset_build_runner

    reset_build_store()
    reset_build_runner()


SERVICE_PROXY_TOKEN = "test-token"


# What a proxy in front of a ``service_auth()`` server sends for an ordinary caller.
SERVICE_CALLER = {"X-Strata-Proxy-Token": SERVICE_PROXY_TOKEN, "X-Strata-Principal": "user-1"}


def service_auth(mode: str = "service") -> dict[str, str]:
    """The settings service mode needs to start (it refuses no auth); none for personal."""
    if mode != "service":
        return {}
    return {"auth_mode": "trusted_proxy", "proxy_token": SERVICE_PROXY_TOKEN}


_port_tries = itertools.count()


def find_free_port() -> int:
    """Find an available port on localhost, for a server to bind a moment later.

    Out of this xdist worker's own share of the ports below those the OS hands out: one
    of the OS's could go to another worker, or to a connection, before the server had it.
    """
    worker = int(os.environ.get("PYTEST_XDIST_WORKER", "gw0").removeprefix("gw"))
    share = 22_000 // int(os.environ.get("PYTEST_XDIST_WORKER_COUNT", "1"))
    for attempt in itertools.islice(_port_tries, share):
        port = 10_000 + worker * share + attempt % share
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            try:
                s.bind(("127.0.0.1", port))
            except OSError:
                continue
            return port
    raise RuntimeError(f"no free port among worker {worker}'s {share}")


def wait_for_server(
    port: int, timeout: float = 60.0, thread: threading.Thread | None = None
) -> bool:
    """Poll /health until the server answers; True if ready, False if it died or timed out.

    ``timeout`` (seconds) is a generous hang guard, since a Windows runner under xdist can
    stall. Pass the serving ``thread`` to stop at once if it exits, e.g. on a failed bind.
    """
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            resp = httpx.get(f"http://127.0.0.1:{port}/health", timeout=1.0)
            if resp.status_code == 200:
                return True
        except Exception:
            pass
        if thread is not None and not thread.is_alive():
            return False
        time.sleep(0.1)
    return False


# IPC conversion helpers


def table_to_ipc_bytes(table: pa.Table) -> bytes:
    """Convert an Arrow table to IPC stream bytes."""
    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


def ipc_bytes_to_table(data: bytes) -> pa.Table:
    """Convert IPC stream bytes to an Arrow table."""
    reader = ipc.open_stream(io.BytesIO(data))
    return reader.read_all()


# Server context managers


@dataclass
class ServerContext:
    """Context for a running test server."""

    config: StrataConfig
    port: int
    base_url: str
    server_instance: uvicorn.Server | None = None
    thread: threading.Thread | None = None


@contextmanager
def run_server(config: StrataConfig, reset_caches: bool = False) -> Iterator[str]:
    """Run a Strata server in a daemon thread via uvicorn.run and yield its base URL.

    ``reset_caches`` resets the global metadata caches first. Raises RuntimeError if the
    server does not answer /health within 20 seconds.
    """
    from vestigo.store import reset_artifact_store

    import strata.server as server_module
    from strata.server import ServerState, app

    if reset_caches:
        from strata.cache.metadata import reset_caches as do_reset_caches

        do_reset_caches()

    reset_artifact_store()
    _reset_transform_singletons()

    server_module._state = ServerState(config)

    # A uvicorn.Server handle (not uvicorn.run) so teardown can stop it: orphaned
    # servers each keep a build-runner poll loop, and that load makes busy CI runners
    # refuse connections mid-suite.
    server_config = uvicorn.Config(
        app=app,
        host=config.host,
        port=config.port,
        log_level="error",
        # Match production (server.main): default ws="auto" imports uvicorn's
        # legacy websockets backend (DeprecationWarning; broken on CPython 3.14).
        ws="websockets-sansio",
    )
    server_instance = uvicorn.Server(server_config)
    server_thread = threading.Thread(target=server_instance.run, daemon=True)
    server_thread.start()

    # Generous window: the embedded build-runner poll loop can delay startup well
    # past a few seconds under CI load.
    base_url = f"http://{config.host}:{config.port}"
    for _ in range(200):  # 20 second timeout
        try:
            with httpx.Client() as client:
                resp = client.get(f"{base_url}/health", timeout=1.0)
                if resp.status_code == 200:
                    break
        except Exception:
            pass
        time.sleep(0.1)
    else:
        raise RuntimeError("Server failed to start")

    try:
        yield base_url
    finally:
        # Wait out the lifespan shutdown (which stops the build runner); abandoned
        # threads leave runners that starve later servers' startup.
        try:
            stop_strata_server(server_instance, server_thread, config.port)
        finally:
            server_module._state = None
            reset_artifact_store()
            _reset_transform_singletons()


# For raw httpx calls to these servers: httpx's 5 s default read timeout is shorter
# than a cold first request on a loaded Windows runner.
LIVE_SERVER_TIMEOUT = 30.0


@contextmanager
def run_server_with_context(
    cache_dir,
    artifact_dir=None,
    deployment_mode: Literal["personal", "service"] = "personal",
    **config_overrides,
) -> Iterator[ServerContext]:
    """Run a server and yield a ServerContext for graceful shutdown.

    Unlike ``run_server`` it supports ``artifact_dir`` and resets the artifact store on
    cleanup. Raises RuntimeError if the server fails to start.
    """
    from vestigo.store import reset_artifact_store

    from strata import server
    from strata.server import ServerState, app

    port = find_free_port()

    # Rate limiting off unless a test asks for it: every fixture server sees one
    # client making bursts of legitimate requests, and the default 20-token burst
    # can 429 a test's own setup requests.
    config_overrides.setdefault("rate_limit_enabled", False)
    config = StrataConfig(
        host="127.0.0.1",
        port=port,
        cache_dir=cache_dir,
        deployment_mode=deployment_mode,
        artifact_dir=artifact_dir,
        **config_overrides,
    )
    reset_artifact_store()
    _reset_transform_singletons()
    server._state = ServerState(config)

    server_config = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=port,
        log_level="warning",
        # Match production (server.main): default ws="auto" imports uvicorn's
        # legacy websockets backend (DeprecationWarning; broken on CPython 3.14).
        ws="websockets-sansio",
    )
    server_instance = uvicorn.Server(server_config)
    thread = threading.Thread(target=server_instance.run, daemon=True)
    thread.start()

    if not wait_for_server(port, thread=thread):
        raise RuntimeError(
            f"Server failed to start on port {port} "
            f"(serving thread {'still running' if thread.is_alive() else 'exited'})"
        )

    try:
        yield ServerContext(
            config=config,
            port=port,
            base_url=f"http://127.0.0.1:{port}",
            server_instance=server_instance,
            thread=thread,
        )
    finally:
        # Join generously so the lifespan shutdown (stopping the build runner)
        # completes instead of orphaning the thread (see run_server).
        server_instance.should_exit = True
        thread.join(timeout=15.0)
        server._state = None
        reset_artifact_store()
        _reset_transform_singletons()


# Fixtures


@pytest.fixture
def temp_warehouse(tmp_path):
    """A temporary warehouse with a sample Iceberg table; skipped on Windows (pyiceberg paths)."""
    if sys.platform == "win32":
        pytest.skip("pyiceberg + pyarrow LocalFileSystem path handling broken on Windows")
    warehouse_path = tmp_path / "warehouse"
    warehouse_path.mkdir()

    warehouse_uri = warehouse_path.as_uri()
    catalog_db = (warehouse_path / "catalog.db").as_posix()
    catalog = SqlCatalog(
        "strata",
        **{
            "uri": f"sqlite:///{catalog_db}",
            "warehouse": warehouse_uri,
        },
    )

    catalog.create_namespace("test_db")

    # Optional fields to match PyArrow defaults.
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "value", DoubleType(), required=False),
        NestedField(3, "name", StringType(), required=False),
        NestedField(4, "timestamp", LongType(), required=False),  # Epoch micros
    )

    table = catalog.create_table("test_db.events", schema)

    num_rows = 500
    base_ts = int(datetime(2024, 1, 1, tzinfo=UTC).timestamp() * 1_000_000)
    data = pa.table(
        {
            "id": pa.array(range(num_rows), type=pa.int64()),
            "value": pa.array([float(i * 1.5) for i in range(num_rows)], type=pa.float64()),
            "name": pa.array([f"item_{i}" for i in range(num_rows)], type=pa.string()),
            "timestamp": pa.array(
                [base_ts + i * 3600_000_000 for i in range(num_rows)],  # micros
                type=pa.int64(),
            ),
        }
    )

    table.append(data)

    # Close the fixture's write connection to catalog.db: overlapping with the
    # server's own SqlCatalog connection intermittently trips ``SQLITE_IOERR`` on
    # tmpfs + Python 3.14. The returned ``catalog`` reconnects lazily.
    catalog.engine.dispose()

    yield {
        "warehouse_path": warehouse_path,
        "table_uri": f"{warehouse_uri}#test_db.events",
        "catalog": catalog,
        "table": table,
    }
    catalog.close()


@pytest.fixture
def strata_config(tmp_path):
    """Create a test configuration."""
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    return StrataConfig(cache_dir=cache_dir)


@pytest.fixture
def server_with_client(temp_warehouse, tmp_path):
    """Start a server and yield a dict with ``client``, ``config`` and ``warehouse``."""
    import strata.server as server_module
    from strata.server import ServerState, app

    port = find_free_port()

    config = StrataConfig(
        host="127.0.0.1",
        port=port,
        cache_dir=tmp_path / "cache",
        deployment_mode="personal",
    )

    server_module._state = ServerState(config)

    # uvicorn.Server handle so teardown can stop it (see run_server).
    server_config = uvicorn.Config(
        app=app,
        host=config.host,
        port=config.port,
        log_level="error",
        # Match production (server.main): default ws="auto" imports uvicorn's
        # legacy websockets backend (DeprecationWarning; broken on CPython 3.14).
        ws="websockets-sansio",
    )
    server_instance = uvicorn.Server(server_config)
    server_thread = threading.Thread(target=server_instance.run, daemon=True)
    server_thread.start()

    if not wait_for_server(port, thread=server_thread):
        raise RuntimeError(
            f"Server failed to start on port {port} "
            f"(serving thread {'still running' if server_thread.is_alive() else 'exited'})"
        )

    client = StrataClient(base_url=f"http://127.0.0.1:{port}")

    yield {
        "client": client,
        "config": config,
        "warehouse": temp_warehouse,
    }

    client.close()
    stop_strata_server(server_instance, server_thread, port)


# The placeholder artifact ids the build-store tests build against, plus the
# canonical id ``update_build_output`` repoints a deduped build at.
BUILD_TARGET_IDS: tuple[str, ...] = (
    "a",
    "art-123",
    "canonical-artifact",
    *(f"art-{i}" for i in range(4)),
    *(f"artifact-{i}" for i in range(1, 4)),
)


def seed_build_targets(
    artifact_dir: Path,
    artifact_ids: Iterable[str] = BUILD_TARGET_IDS,
    versions: Iterable[int] = range(1, 8),
) -> None:
    """Create the artifact versions that build rows are allowed to reference.

    ``artifact_builds`` has a foreign key on ``(artifact_id, version)`` and production always
    creates the version first. Opening the artifact store also creates ``artifact_versions``
    in the shared database, without which the key cannot resolve.
    """
    from vestigo.store import ArtifactStore

    store = ArtifactStore(artifact_dir)
    try:
        for artifact_id in artifact_ids:
            for version in versions:
                created = store.create_artifact(artifact_id, f"seed-{artifact_id}-{version}")
                store.blob_store.write_blob(artifact_id, created, b"seed")
                store.finalize_artifact(artifact_id, created, "{}", 1, 4)
    finally:
        store.close()


def hold(monkeypatch, obj, method: str, *, first_call_only: bool = False) -> SimpleNamespace:
    """Make ``obj.method`` block until ``release`` is set; it then runs as before.

    ``entered`` is set when a call blocks and ``done`` when it returns. With
    ``first_call_only``, later calls do not block.
    """
    gate = SimpleNamespace(
        entered=threading.Event(), release=threading.Event(), done=threading.Event()
    )
    original = getattr(obj, method)

    def held(*args, **kwargs):
        if not (first_call_only and gate.entered.is_set()):
            gate.entered.set()
            # A guard, so a call stuck on the loop fails the test rather than hanging it.
            gate.release.wait(timeout=30)
        try:
            return original(*args, **kwargs)
        finally:
            gate.done.set()

    monkeypatch.setattr(obj, method, held)
    return gate


async def ran_while_held(gate, call, client: httpx.AsyncClient | None = None) -> tuple[bool, Any]:
    """Run ``call`` until ``gate``'s call blocks; whether the loop ran meanwhile, and the result.

    The loop ran if this coroutine resumed or, with ``client``, ``GET /health`` answered, before
    the held call returned. A store call made on the loop fails this.
    """
    task = asyncio.ensure_future(call)
    try:
        assert await asyncio.to_thread(gate.entered.wait, 30), "the held call was never made"
        if client is not None:
            assert (await client.get("/health")).status_code == 200
        ran = not gate.done.is_set()
    finally:
        gate.release.set()
    return ran, await task


@pytest.fixture
def in_process_server(tmp_path):
    """Install an in-process server: call it with ``StrataConfig`` overrides (personal mode by
    default); it returns the ``ServerState``. The autouse reset removes it after the test."""
    import strata.server as server_module
    from strata.server import ServerState

    states = []

    def start(**overrides) -> ServerState:
        config = StrataConfig(
            **{
                "host": "127.0.0.1",
                "deployment_mode": "personal",
                "cache_dir": tmp_path / "cache",
                "artifact_dir": tmp_path / "artifacts",
                "metadata_db": tmp_path / "meta.sqlite",
                "rate_limit_enabled": False,
                **overrides,
            }
        )
        state = ServerState(config)
        states.append(state)
        server_module._state = state
        return state

    yield start
    for state in states:
        state._planning_executor.shutdown(wait=False)
        state._fetch_executor.shutdown(wait=False)
        state.planner.close()


class RebindingDNS:
    """Name resolution that answers a name differently on each lookup.

    ``answers[name]`` is a list of address lists; each lookup takes the next and the last
    repeats, and other names go to the real resolver. Patched in as ``socket.getaddrinfo``,
    which both the guard and the socket layer use.
    """

    def __init__(self) -> None:
        self.answers: dict[str, list[list[str]]] = {}
        self.lookups: list[str] = []

    def getaddrinfo(self, host, port, *args, real, **kwargs):
        # anyio passes the name IDNA-encoded, as bytes.
        name = host.decode("ascii") if isinstance(host, bytes) else host
        if name not in self.answers:
            return real(host, port, *args, **kwargs)
        self.lookups.append(name)
        queue = self.answers[name]
        addresses = queue.pop(0) if len(queue) > 1 else queue[0]
        port_number = int(port or 0)
        return [
            (socket.AF_INET6, socket.SOCK_STREAM, 6, "", (address, port_number, 0, 0))
            if ":" in address
            else (socket.AF_INET, socket.SOCK_STREAM, 6, "", (address, port_number))
            for address in addresses
        ]


@pytest.fixture
def rebinding_dns(monkeypatch) -> RebindingDNS:
    dns = RebindingDNS()
    real = socket.getaddrinfo
    monkeypatch.setattr(
        socket, "getaddrinfo", lambda *args, **kwargs: dns.getaddrinfo(*args, real=real, **kwargs)
    )
    return dns
