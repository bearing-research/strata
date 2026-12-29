"""The team cache tier: a colleague's result instead of your recomputation.

A pull must leave the local store in exactly the state a local run would: the cache-hit check
re-reads each consumed variable's canonical artifact and compares its provenance, so anything less
specific still misses. And a store that is unreachable, refusing, or missing a variable must end in
"run it locally", never an exception.
"""

from __future__ import annotations

import hashlib
import json

import httpx
import pytest
from vestigo.provenance import TransformSpec, derive_subkey
from vestigo.releases import ReleaseRejected, ReleaseStore
from vestigo.store import ArtifactStore

from strata.notebook import output_dirs
from strata.notebook.artifact_integration import NotebookArtifactManager
from strata.notebook.team_store import TeamArtifact, TeamStore, pull_cell_outputs
from tests.conftest import run_server_with_context

NOTEBOOK_ID = "nbteam"
CELL_ID = "c1"
CELL_PROVENANCE = "a" * 64


@pytest.fixture
def team_store_server(tmp_path):
    """A shared store, and the directory its artifacts land in."""
    cache_dir = tmp_path / "shared-cache"
    artifact_dir = tmp_path / "shared-artifacts"
    cache_dir.mkdir()
    artifact_dir.mkdir()
    with run_server_with_context(cache_dir, artifact_dir, "personal") as ctx:
        yield {"base_url": ctx.base_url, "artifact_dir": artifact_dir}


@pytest.fixture
def local_manager(tmp_path):
    """This machine's own notebook artifact store, empty."""
    return NotebookArtifactManager(NOTEBOOK_ID, artifact_dir=tmp_path / "local-artifacts")


def seed_team_result(
    artifact_dir,
    *,
    variable: str,
    blob: bytes,
    content_type: str = "json/object",
    principal: str | None = "alice",
    cell_provenance: str = CELL_PROVENANCE,
) -> str:
    """Put a teammate's result in the shared store, keyed by provenance.

    Written directly because ``PUT /v1/artifacts`` computes its own provenance hash. The artifact id
    belongs to a different notebook on purpose: the hash is the join key, not the id.
    """
    artifact_id = f"nb_someone_elses_notebook_cell_zz_var_{variable}"
    provenance = derive_subkey(cell_provenance, variable)
    store = ArtifactStore(artifact_dir)
    version = store.create_artifact(
        artifact_id=artifact_id,
        provenance_hash=provenance,
        transform_spec=TransformSpec(
            executor="notebook/cell@v1",
            params={"content_type": content_type, "variable_name": variable},
            inputs=[],
        ),
        principal=principal,
    )
    store.blob_store.write_blob(artifact_id, version, blob)
    store.finalize_artifact(
        artifact_id=artifact_id,
        version=version,
        schema_json="",
        row_count=0,
        byte_size=len(blob),
    )
    return artifact_id


def canonical_provenance(manager: NotebookArtifactManager, variable: str) -> str | None:
    """The local canonical artifact's provenance, which the cache-hit check reads."""
    stored = manager.artifact_store.get_latest_version(
        manager.cell_artifact_id(CELL_ID, variable),
    )
    return stored.provenance_hash if stored else None


async def test_a_pull_lands_where_the_cache_check_looks(team_store_server, local_manager):
    """Checks the exact canonical id and provenance the executor re-reads, not just that an artifact
    exists.
    """
    seed_team_result(team_store_server["artifact_dir"], variable="model", blob=b'{"trees": 200}')
    seed_team_result(team_store_server["artifact_dir"], variable="scaler", blob=b'{"mean": 0}')

    store = TeamStore(team_store_server["base_url"])
    try:
        pull = await pull_cell_outputs(
            store,
            local_manager,
            cell_id=CELL_ID,
            provenance_hash=CELL_PROVENANCE,
            consumed_vars={"model", "scaler"},
            extra_params={"fetched_doi": '{"https://x.org/a": "10.5061/dryad.8515"}'},
        )
    finally:
        await store.aclose()

    assert pull is not None
    assert pull.variables == ("model", "scaler")
    assert pull.principal == "alice"

    for variable in ("model", "scaler"):
        assert canonical_provenance(local_manager, variable) == derive_subkey(
            CELL_PROVENANCE, variable
        )

    # And the bytes survived the round trip, not just the metadata.
    stored_id = local_manager.cell_artifact_id(CELL_ID, "model")
    latest = local_manager.artifact_store.get_latest_version(stored_id)
    assert latest is not None
    assert "10.5061/dryad.8515" in latest.transform_spec
    assert local_manager.load_artifact_data(stored_id, latest.version) == b'{"trees": 200}'


async def test_one_missing_variable_is_a_miss_and_writes_nothing(team_store_server, local_manager):
    """The cache check needs every consumed variable, so a partial pull must write nothing."""
    seed_team_result(team_store_server["artifact_dir"], variable="model", blob=b'{"trees": 200}')

    store = TeamStore(team_store_server["base_url"])
    try:
        pull = await pull_cell_outputs(
            store,
            local_manager,
            cell_id=CELL_ID,
            provenance_hash=CELL_PROVENANCE,
            consumed_vars={"model", "scaler"},
        )
    finally:
        await store.aclose()

    assert pull is None
    assert canonical_provenance(local_manager, "model") is None
    assert canonical_provenance(local_manager, "scaler") is None


async def _pull_model_and_scaler(team_store_server, local_manager):
    seed_team_result(team_store_server["artifact_dir"], variable="model", blob=b'{"trees": 200}')
    seed_team_result(team_store_server["artifact_dir"], variable="scaler", blob=b'{"mean": 0}')
    store = TeamStore(team_store_server["base_url"])
    try:
        return await pull_cell_outputs(
            store,
            local_manager,
            cell_id=CELL_ID,
            provenance_hash=CELL_PROVENANCE,
            consumed_vars={"model", "scaler"},
        )
    finally:
        await store.aclose()


async def test_a_pull_is_one_release_of_its_values(team_store_server, local_manager):
    """Current together: one build of the cell's key, whose final release holds both."""
    assert await _pull_model_and_scaler(team_store_server, local_manager) is not None

    rows = [
        local_manager.artifact_store.get_latest_version(local_manager.cell_artifact_id(CELL_ID, v))
        for v in ("model", "scaler")
    ]
    assert all(row is not None for row in rows)
    (release_id,) = {row.release_id for row in rows if row is not None}
    release = local_manager.release_store.get(release_id)
    assert release is not None and (release.kind, release.state) == ("final", "accepted")
    build = local_manager.build_store.get_build(release.build_id)
    assert build is not None
    assert (build.state, build.computation_key) == ("ready", CELL_PROVENANCE)


async def test_a_pull_whose_release_is_refused_makes_nothing_current(
    team_store_server, local_manager, monkeypatch
):
    def refused(self, release_id, staged):
        raise ReleaseRejected("refused")

    monkeypatch.setattr(ReleaseStore, "accept", refused)

    assert await _pull_model_and_scaler(team_store_server, local_manager) is None
    assert canonical_provenance(local_manager, "model") is None
    assert canonical_provenance(local_manager, "scaler") is None


async def test_an_unreachable_store_is_a_miss_not_an_error(local_manager):
    """Raising would turn a shared-cache outage into every teammate's notebook breaking."""
    unreachable = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: (_ for _ in ()).throw(httpx.ConnectError("no route to host"))
        )
    )
    store = TeamStore("http://store.invalid", client=unreachable)
    try:
        pull = await pull_cell_outputs(
            store,
            local_manager,
            cell_id=CELL_ID,
            provenance_hash=CELL_PROVENANCE,
            consumed_vars={"model"},
        )
    finally:
        await unreachable.aclose()

    assert pull is None
    assert canonical_provenance(local_manager, "model") is None


async def test_a_refusing_store_is_loud_while_an_empty_one_is_quiet(monkeypatch):
    """Both end in a local run, so only the log can show the difference: an expired token is a
    permanent unexplained slowdown, an empty cache is normal.

    The logger is monkeypatched because the package logs with ``propagate=False``, so ``caplog``
    never sees the records.
    """

    class _Recorder:
        def __init__(self):
            self.warnings: list[str] = []

        def warning(self, msg, *args):
            self.warnings.append(msg % args if args else msg)

        def debug(self, msg, *args):
            return None

        def info(self, msg, *args):
            return None

    recorder = _Recorder()
    monkeypatch.setattr("strata.notebook.team_store.logger", recorder)

    def respond(request: httpx.Request) -> httpx.Response:
        if "denied" in str(request.url):
            return httpx.Response(403, json={"detail": "nope"})
        return httpx.Response(
            404,
            json={"detail": "nothing here"},
            headers={"X-Strata-Provenance-Miss": "1"},
        )

    client = httpx.AsyncClient(transport=httpx.MockTransport(respond))
    store = TeamStore("http://store.example", client=client)
    try:
        assert await store.fetch("b" * 64) is None
        assert recorder.warnings == [], "an ordinary empty cache must not warn"

        assert await store.fetch("denied" + "b" * 58) is None
        assert any("refused" in message for message in recorder.warnings)
    finally:
        await client.aclose()


async def test_a_teammates_result_is_served_instead_of_running_the_cell(
    tmp_path, team_store_server, monkeypatch
):
    """End to end: two unrelated notebooks run the same cell and the second is served the first's
    result without running.

    It works because the provenance key holds no notebook or cell id. The seed is the first
    notebook's real stored bytes, so this tests the pull, not a hand-built blob.
    """
    from strata.config import StrataConfig
    from strata.notebook.executor import CellExecutor
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    upstream_source = "import time\nvalue = sum(range(1000))"
    downstream_source = "doubled = value * 2"

    def build(name: str):
        notebook_dir = create_notebook(tmp_path / name, name)
        add_cell_to_notebook(notebook_dir, "up", None)
        write_cell(notebook_dir, "up", upstream_source)
        add_cell_to_notebook(notebook_dir, "down", "up")
        write_cell(notebook_dir, "down", downstream_source)
        session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
        session.refresh_environment_runtime()
        return notebook_dir, session

    # --- Alice runs it for real ---
    alice_dir, alice = build("alice")
    alice_result = await CellExecutor(alice).execute_cell("up", upstream_source)
    assert alice_result.success, alice_result.error
    assert alice_result.cache_hit is False

    alice_store = alice.get_artifact_manager()
    alice_artifact_id = alice_store.cell_artifact_id("up", "value")
    alice_artifact = alice_store.artifact_store.get_latest_version(alice_artifact_id)
    assert alice_artifact is not None
    alice_blob = alice_store.load_artifact_data(alice_artifact_id, alice_artifact.version)

    # --- Her result reaches the shared store, keyed by provenance ---
    # (Put there directly; what matters is that the bytes and key are the ones she produced.)
    shared = ArtifactStore(team_store_server["artifact_dir"])
    shared_id = "nb_alice_cell_up_var_value"
    version = shared.create_artifact(
        artifact_id=shared_id,
        provenance_hash=alice_artifact.provenance_hash,
        transform_spec=TransformSpec(
            executor="notebook/cell@v1",
            params={"content_type": "json/object", "variable_name": "value"},
            inputs=[],
        ),
        principal="alice",
    )
    shared.blob_store.write_blob(shared_id, version, alice_blob)
    shared.finalize_artifact(
        artifact_id=shared_id,
        version=version,
        schema_json="",
        row_count=0,
        byte_size=len(alice_blob),
    )
    # She shared it on purpose: it arrived as part of a promotion.
    shared.set_tag(shared_id, version, "nb_promotion", "taxi/value")

    # --- Bob, on a cold notebook, points at the shared store ---
    bob_dir, bob = build("bob")
    team_config = StrataConfig(
        cache_dir=tmp_path / "bob-cache",
        notebook_remote_store_url=team_store_server["base_url"],
        notebook_team_cache_enabled=True,
    )
    monkeypatch.setattr(CellExecutor, "_lake_config", lambda self: team_config)

    bob_executor = CellExecutor(bob)
    bob_result = await bob_executor.execute_cell("up", upstream_source)

    assert bob_result.success, bob_result.error
    assert bob_result.cache_hit is True
    # Attribution, not just speed: a result that appears with no author is
    # indistinguishable from a bug.
    assert bob_result.team_cache_principal == "alice"
    assert bob_result.team_cache_promotion == "taxi/value"

    # And it is a real local artifact afterwards, so Bob's downstream cell
    # resolves `value` without touching the network again.
    bob_store = bob.get_artifact_manager()
    bob_artifact_id = bob_store.cell_artifact_id("up", "value")
    bob_artifact = bob_store.artifact_store.get_latest_version(bob_artifact_id)
    assert bob_artifact is not None
    assert bob_artifact.provenance_hash == alice_artifact.provenance_hash
    assert bob_store.load_artifact_data(bob_artifact_id, bob_artifact.version) == alice_blob


async def test_a_result_alice_never_published_by_hand_reaches_bob(
    tmp_path, team_store_server, monkeypatch
):
    """The whole loop with nothing seeded: Alice's run pushes because team cache is on, and Bob's
    cold notebook is served her result.
    """
    from strata.config import StrataConfig
    from strata.notebook.executor import CellExecutor
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    upstream_source = "value = sum(range(5000))"

    def build(name: str):
        notebook_dir = create_notebook(tmp_path / name, name)
        add_cell_to_notebook(notebook_dir, "up", None)
        write_cell(notebook_dir, "up", upstream_source)
        add_cell_to_notebook(notebook_dir, "down", "up")
        write_cell(notebook_dir, "down", "doubled = value * 2")
        session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
        # Opening a notebook syncs its environment and publishing requires that
        # attestation, so a session constructed directly must sync too.
        session.ensure_venv_synced()
        return session

    team_config = StrataConfig(
        cache_dir=tmp_path / "shared-config-cache",
        notebook_remote_store_url=team_store_server["base_url"],
        notebook_team_cache_enabled=True,
    )
    monkeypatch.setattr(CellExecutor, "_lake_config", lambda self: team_config)

    alice = build("alice")
    alice_result = await CellExecutor(alice).execute_cell("up", upstream_source)
    assert alice_result.success, alice_result.error
    assert alice_result.cache_hit is False
    # Nobody had computed it, so she had nothing to be served.
    assert alice_result.team_cache_principal is None

    bob = build("bob")
    bob_result = await CellExecutor(bob).execute_cell("up", upstream_source)

    assert bob_result.success, bob_result.error
    assert bob_result.cache_hit is True, (
        "Bob recomputed a cell Alice had already published to the shared store"
    )

    bob_store = bob.get_artifact_manager()
    bob_artifact_id = bob_store.cell_artifact_id("up", "value")
    bob_artifact = bob_store.artifact_store.get_latest_version(bob_artifact_id)
    assert bob_artifact is not None

    alice_store = alice.get_artifact_manager()
    alice_artifact_id = alice_store.cell_artifact_id("up", "value")
    alice_artifact = alice_store.artifact_store.get_latest_version(alice_artifact_id)
    assert alice_artifact is not None
    assert bob_artifact.provenance_hash == alice_artifact.provenance_hash
    assert bob_store.load_artifact_data(
        bob_artifact_id, bob_artifact.version
    ) == alice_store.load_artifact_data(alice_artifact_id, alice_artifact.version)


def _project_lock(project: str) -> str:
    """The ``uv.lock`` uv writes for a ``strata new`` notebook: its own project is the root."""
    return (
        'version = 1\nrevision = 3\nrequires-python = ">=3.12"\n\n'
        f'[[package]]\nname = "{project}"\nversion = "0.1.0"\nsource = {{ virtual = "." }}\n'
        'dependencies = [\n    { name = "pyarrow" },\n]\n\n'
        '[package.metadata]\nrequires-dist = [{ name = "pyarrow", specifier = ">=18" }]\n\n'
        '[[package]]\nname = "pyarrow"\nversion = "21.0.0"\n'
        'source = { registry = "https://pypi.org/simple" }\n'
        'sdist = { url = "https://x/pyarrow-21.0.0.tar.gz", hash = "sha256:00" }\n'
    )


async def test_notebooks_named_apart_with_one_lock_share_a_result(
    tmp_path, team_store_server, monkeypatch
):
    """Two notebooks whose ``uv.lock`` differs only in their own project's name get one
    provenance, so the second is served the first's result.
    """
    from strata.config import StrataConfig
    from strata.notebook.executor import CellExecutor
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    upstream_source = "value = sum(range(5000))"

    def build(name: str):
        notebook_dir = create_notebook(tmp_path / name, name)
        (notebook_dir / "uv.lock").write_text(_project_lock(name))
        add_cell_to_notebook(notebook_dir, "up", None)
        write_cell(notebook_dir, "up", upstream_source)
        add_cell_to_notebook(notebook_dir, "down", "up")
        write_cell(notebook_dir, "down", "doubled = value * 2")
        session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
        session.ensure_venv_synced()
        return session

    team_config = StrataConfig(
        cache_dir=tmp_path / "shared-config-cache",
        notebook_remote_store_url=team_store_server["base_url"],
        notebook_team_cache_enabled=True,
    )
    monkeypatch.setattr(CellExecutor, "_lake_config", lambda self: team_config)

    nb0 = build("nb0")
    first = await CellExecutor(nb0).execute_cell("up", upstream_source)
    assert first.success, first.error
    assert first.cache_hit is False

    nb1 = build("nb1")
    assert (nb0.path / "uv.lock").read_text() != (nb1.path / "uv.lock").read_text()
    second = await CellExecutor(nb1).execute_cell("up", upstream_source)

    assert second.success, second.error
    assert second.cache_hit is True, "the project name kept two identical environments apart"
    first_store, second_store = (session.get_artifact_manager() for session in (nb0, nb1))
    first_artifact = first_store.artifact_store.get_latest_version(
        first_store.cell_artifact_id("up", "value")
    )
    second_artifact = second_store.artifact_store.get_latest_version(
        second_store.cell_artifact_id("up", "value")
    )
    assert first_artifact is not None and second_artifact is not None
    assert first_artifact.provenance_hash == second_artifact.provenance_hash


async def test_run_all_both_contributes_to_the_team_and_is_served_by_it(
    tmp_path, team_store_server, monkeypatch
):
    """The same loop driven through Run All, which must both offer its results and look before
    computing: the leaf too, served with its console (#1726).
    """
    from strata.config import StrataConfig
    from strata.notebook.executor import CellExecutor
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    upstream_source = "value = sum(range(5000))"
    downstream_source = "doubled = value * 2\nprint(doubled)"

    def build(name: str):
        notebook_dir = create_notebook(tmp_path / name, name)
        add_cell_to_notebook(notebook_dir, "up", None)
        write_cell(notebook_dir, "up", upstream_source)
        add_cell_to_notebook(notebook_dir, "down", "up")
        write_cell(notebook_dir, "down", downstream_source)
        session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
        session.ensure_venv_synced()
        return session

    def specs(session):
        dag = session.dag
        return [
            {
                "cell_id": cell_id,
                "source": source,
                "consumed_vars": sorted(dag.consumed_variables.get(cell_id, set()) if dag else ()),
                "references": [],
                "env": {},
                "source_hash": "",
                "env_hash": "",
            }
            for cell_id, source in (("up", upstream_source), ("down", downstream_source))
        ]

    team_config = StrataConfig(
        cache_dir=tmp_path / "shared-config-cache",
        notebook_remote_store_url=team_store_server["base_url"],
        notebook_team_cache_enabled=True,
    )
    monkeypatch.setattr(CellExecutor, "_lake_config", lambda self: team_config)

    alice = build("alice")
    alice_run = await CellExecutor(alice).execute_batch(specs(alice))
    assert alice_run.completed, alice_run.end_reason
    assert {r.cell_id: r.cache_hit for r in alice_run.cell_results}["up"] is False

    bob = build("bob")
    bob_run = await CellExecutor(bob).execute_batch(specs(bob))

    assert bob_run.completed, bob_run.end_reason
    results = {r.cell_id: r for r in bob_run.cell_results}
    assert results["up"].cache_hit is True, (
        "Run All recomputed a cell Alice's Run All had already published"
    )
    assert results["down"].cache_hit is True
    assert results["down"].team_pull is not None
    assert results["down"].stdout == "24995000\n"

    bob_store = bob.get_artifact_manager()
    bob_artifact_id = bob_store.cell_artifact_id("up", "value")
    bob_artifact = bob_store.artifact_store.get_latest_version(bob_artifact_id)
    assert bob_artifact is not None
    alice_store = alice.get_artifact_manager()
    alice_artifact_id = alice_store.cell_artifact_id("up", "value")
    alice_artifact = alice_store.artifact_store.get_latest_version(alice_artifact_id)
    assert alice_artifact is not None
    assert bob_artifact.provenance_hash == alice_artifact.provenance_hash


async def test_a_store_that_refuses_a_publish_does_not_fail_the_cell(tmp_path, monkeypatch):
    """A read-only member, expired token or down store costs the next person a recompute, never this
    cell.
    """
    from strata.config import StrataConfig
    from strata.notebook.executor import CellExecutor
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    source = "value = 7"
    notebook_dir = create_notebook(tmp_path / "solo", "solo")
    add_cell_to_notebook(notebook_dir, "up", None)
    write_cell(notebook_dir, "up", source)
    add_cell_to_notebook(notebook_dir, "down", "up")
    write_cell(notebook_dir, "down", "doubled = value * 2")
    session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
    session.refresh_environment_runtime()

    monkeypatch.setattr(
        CellExecutor,
        "_lake_config",
        lambda self: StrataConfig(
            cache_dir=tmp_path / "cache",
            # Nothing listens here, so the publish attempt is a real failure
            # rather than a mocked one.
            notebook_remote_store_url="http://127.0.0.1:1",
            notebook_team_cache_enabled=True,
        ),
    )

    result = await CellExecutor(session).execute_cell("up", source)

    assert result.success, result.error
    stored = session.get_artifact_manager().artifact_store.get_latest_version(
        session.get_artifact_manager().cell_artifact_id("up", "value")
    )
    assert stored is not None, "the local artifact must survive a failed publish"


async def test_the_pull_is_off_unless_it_is_switched_on(tmp_path, monkeypatch):
    """A configured remote store is for publishing; pulling is a separate opt-in, and with it off
    nothing reaches the network.
    """
    from strata.config import StrataConfig
    from strata.notebook.executor import CellExecutor
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    notebook_dir = create_notebook(tmp_path / "solo", "solo")
    add_cell_to_notebook(notebook_dir, "up", None)
    write_cell(notebook_dir, "up", "x = 1")
    session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)

    monkeypatch.setattr(
        CellExecutor,
        "_lake_config",
        lambda self: StrataConfig(
            cache_dir=tmp_path / "cache",
            notebook_remote_store_url="http://store.invalid",
        ),
    )

    def refuse(*args, **kwargs):
        raise AssertionError("the team store must not be consulted when the pull is off")

    monkeypatch.setattr("strata.notebook.executor.pull_cell_outputs", refuse)

    assert (
        await CellExecutor(session)._pull_from_team_store(
            cell_id="up",
            provenance_hash=CELL_PROVENANCE,
            consumed_vars={"x"},
            source_hash="",
            source="",
            env_hash="",
            input_versions={},
        )
        is None
    )


@pytest.mark.parametrize("keeps_leaf_values", [False, True], ids=["ui", "strata run"])
async def test_a_leaf_alice_ran_reaches_bob_with_its_console_and_displays(
    tmp_path, team_store_server, monkeypatch, keeps_leaf_values
):
    """A cell nothing reads is often the costly last one (#1726). Its record is its console
    and displays, and under ``strata run`` its own values too: all of it travels."""
    from strata.config import StrataConfig
    from strata.notebook.executor import CellExecutor
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    up = "value = sum(range(5000))"
    leaf = 'doubled = value * 2\nprint(doubled)\ndisplay(Markdown("fit"))\n'

    def build(name: str):
        notebook_dir = create_notebook(tmp_path / name, name)
        add_cell_to_notebook(notebook_dir, "up", None)
        write_cell(notebook_dir, "up", up)
        add_cell_to_notebook(notebook_dir, "leaf", "up")
        write_cell(notebook_dir, "leaf", leaf)
        session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
        session.ensure_venv_synced()
        executor = CellExecutor(session)
        executor.store_leaf_outputs = keeps_leaf_values
        return session, executor

    team_config = StrataConfig(
        cache_dir=tmp_path / "shared-config-cache",
        notebook_remote_store_url=team_store_server["base_url"],
        notebook_team_cache_enabled=True,
    )
    monkeypatch.setattr(CellExecutor, "_lake_config", lambda self: team_config)

    alice, alice_run = build("alice")
    assert (await alice_run.execute_cell("up", up)).success
    ran = await alice_run.execute_cell("leaf", leaf)
    assert ran.success and not ran.cache_hit, ran.error

    bob, bob_run = build("bob")
    assert (await bob_run.execute_cell("up", up)).cache_hit
    served = await bob_run.execute_cell("leaf", leaf)

    assert served.success, served.error
    assert served.cache_hit and served.from_team_cache
    assert served.stdout == "24995000\n"
    assert [d["markdown_text"] for d in served.display_outputs] == ["fit"]
    bob_store = bob.get_artifact_manager()
    doubled = bob_store.artifact_store.get_latest_version(
        bob_store.cell_artifact_id("leaf", "doubled")
    )
    assert (doubled is not None) is keeps_leaf_values


class _MemoryStore:
    """A team store in memory: what is published is what a fetch finds."""

    def __init__(self):
        self.held: dict[str, TeamArtifact] = {}

    async def publish(self, provenance_hash, blob, *, content_type, **metadata):
        self.held[provenance_hash] = TeamArtifact(
            provenance_hash=provenance_hash,
            artifact_id=f"shared_{len(self.held)}",
            version=1,
            content_type=content_type,
            principal="alice",
            blob=blob,
            display=metadata.get("display", ""),
            display_count=metadata.get("display_count"),
        )
        return (f"shared_{len(self.held)}", 1)

    async def fetch(self, provenance_hash):
        return self.held.get(provenance_hash)


def _stage_record(manager, label: str, key: str, params: dict[str, str]) -> None:
    manager.store_cell_output(
        cell_id=CELL_ID,
        variable_name=label,
        blob_data=b"{}",
        content_type="json/object",
        provenance_hash=derive_subkey(key, label),
        input_versions={},
        extra_params=params,
    )


def _leaf_run(manager, displays: int, key: str = CELL_PROVENANCE) -> None:
    """What a leaf's run leaves: its displays and a console counting them."""
    for index in range(displays):
        _stage_record(
            manager,
            f"__display__{index}",
            key,
            {"display": json.dumps({"n": index}), "display_count": str(displays)},
        )
    _stage_record(manager, "__console__", key, {"display_count": str(displays)})


async def test_a_leaf_offers_and_pulls_its_console_with_every_display(local_manager, tmp_path):
    from strata.notebook.session import stored_display
    from strata.notebook.team_store import publish_cell_outputs

    _leaf_run(local_manager, displays=2)
    store = _MemoryStore()
    assert (
        await publish_cell_outputs(
            store, local_manager, cell_id=CELL_ID, variables=(), records_key=CELL_PROVENANCE
        )
        == 3
    )

    bob = NotebookArtifactManager(NOTEBOOK_ID, artifact_dir=tmp_path / "bob")
    pulled = await pull_cell_outputs(
        store, bob, cell_id=CELL_ID, provenance_hash=CELL_PROVENANCE, consumed_vars=set()
    )

    assert pulled is not None and pulled.variables == ()
    latest = bob.artifact_store.get_latest_version
    assert stored_display(latest(bob.cell_artifact_id(CELL_ID, "__display__1"))) == ({"n": 1}, 2)
    assert latest(bob.cell_artifact_id(CELL_ID, "__console__")).params["display_count"] == "2"


async def test_a_console_without_all_its_displays_is_no_leaf_hit(local_manager, tmp_path):
    from strata.notebook.team_store import publish_cell_outputs

    _leaf_run(local_manager, displays=2)
    store = _MemoryStore()
    await publish_cell_outputs(
        store, local_manager, cell_id=CELL_ID, variables=(), records_key=CELL_PROVENANCE
    )
    del store.held[derive_subkey(CELL_PROVENANCE, "__display__1")]

    bob = NotebookArtifactManager(NOTEBOOK_ID, artifact_dir=tmp_path / "bob")
    pulled = await pull_cell_outputs(
        store, bob, cell_id=CELL_ID, provenance_hash=CELL_PROVENANCE, consumed_vars=set()
    )

    assert pulled is None
    console_id = bob.cell_artifact_id(CELL_ID, "__console__")
    assert bob.artifact_store.get_latest_version(console_id) is None


async def test_records_of_another_run_are_not_offered(local_manager):
    """The latest console may be an earlier run's, under another key; a hit on it would show
    another run's output."""
    from strata.notebook.team_store import publish_cell_outputs

    _leaf_run(local_manager, displays=1, key="b" * 64)
    store = _MemoryStore()

    published = await publish_cell_outputs(
        store, local_manager, cell_id=CELL_ID, variables=(), records_key=CELL_PROVENANCE
    )

    assert published == 0


async def test_a_kept_value_comes_if_the_store_has_it(tmp_path):
    """Kept best-effort by a run, so pulled best-effort; a consumed value is required."""
    store = _MemoryStore()
    for var in ("x", "y"):
        await store.publish(derive_subkey(CELL_PROVENANCE, var), b"1", content_type="json/object")

    async def pull(kept: set[str]):
        manager = NotebookArtifactManager(NOTEBOOK_ID, artifact_dir=tmp_path / "-".join(kept))
        return await pull_cell_outputs(
            store,
            manager,
            cell_id=CELL_ID,
            provenance_hash=CELL_PROVENANCE,
            consumed_vars={"x"},
            kept_vars=kept,
        )

    assert (await pull({"y"})).variables == ("x", "y")
    assert (await pull({"z"})).variables == ("x",)


async def test_a_pulled_result_says_where_it_was_computed(tmp_path, team_store_server, monkeypatch):
    """The provenance key covers the lockfile, not the platform, so a hit can cross machines.

    That is deliberate (hashing the platform would kill cross-machine hits), so the producer records
    what ran it and the pull reports it.
    """
    from strata.config import StrataConfig
    from strata.notebook.executor import CellExecutor
    from strata.notebook.harness import build_env_identity
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    source = "value = sum(range(3000))"

    def build(name: str):
        notebook_dir = create_notebook(tmp_path / name, name)
        add_cell_to_notebook(notebook_dir, "up", None)
        write_cell(notebook_dir, "up", source)
        add_cell_to_notebook(notebook_dir, "down", "up")
        write_cell(notebook_dir, "down", "doubled = value * 2")
        session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
        # Opening a notebook syncs its environment and publishing requires that
        # attestation, so a session constructed directly must sync too.
        session.ensure_venv_synced()
        return session

    monkeypatch.setattr(
        CellExecutor,
        "_lake_config",
        lambda self: StrataConfig(
            cache_dir=tmp_path / "cache",
            notebook_remote_store_url=team_store_server["base_url"],
            notebook_team_cache_enabled=True,
        ),
    )

    alice = build("alice")
    assert (await CellExecutor(alice).execute_cell("up", source)).success

    bob = build("bob")
    hit = await CellExecutor(bob).execute_cell("up", source)

    assert hit.cache_hit is True
    # The venv shims to the dev interpreter, so the harness reports this process's
    # identity, which makes the expected value knowable.
    assert hit.team_cache_build_env == build_env_identity()
    assert hit.team_cache_build_env != ""


async def test_a_pulled_result_keeps_the_publishers_platform(team_store_server, local_manager):
    """Preserved, not restamped: the puller's identity would claim this machine produced it, and the
    next pull from this store would inherit that.
    """
    import json as json_module

    foreign = "cpython-3.11-linux-s390x"
    artifact_id = "nb_someone_else_cell_zz_var_model"
    provenance = derive_subkey(CELL_PROVENANCE, "model")
    shared = ArtifactStore(team_store_server["artifact_dir"])
    version = shared.create_artifact(
        artifact_id=artifact_id,
        provenance_hash=provenance,
        transform_spec=TransformSpec(
            executor="notebook/cell@v1",
            params={"content_type": "json/object", "build_env": foreign},
            inputs=[],
        ),
        principal="alice",
    )
    shared.blob_store.write_blob(artifact_id, version, b'{"ok": 1}')
    shared.finalize_artifact(
        artifact_id=artifact_id, version=version, schema_json="", row_count=0, byte_size=9
    )

    store = TeamStore(team_store_server["base_url"])
    try:
        pull = await pull_cell_outputs(
            store,
            local_manager,
            cell_id=CELL_ID,
            provenance_hash=CELL_PROVENANCE,
            consumed_vars={"model"},
        )
    finally:
        await store.aclose()

    assert pull is not None
    assert pull.build_env == foreign

    stored = local_manager.artifact_store.get_latest_version(
        local_manager.cell_artifact_id(CELL_ID, "model")
    )
    assert stored is not None
    params = json_module.loads(stored.transform_spec)["params"]
    assert params["build_env"] == foreign


async def test_a_team_hit_is_priced_by_the_run_it_replaced(
    tmp_path, team_store_server, monkeypatch
):
    """The publisher's duration travels with the bytes so Bob is told what he skipped.

    His own history has no comparable run, so without it the savings estimate would be zero.
    """
    from strata.config import StrataConfig
    from strata.notebook.executor import CellExecutor
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    source = "value = sum(range(4000))"

    def build(name: str):
        notebook_dir = create_notebook(tmp_path / name, name)
        add_cell_to_notebook(notebook_dir, "up", None)
        write_cell(notebook_dir, "up", source)
        add_cell_to_notebook(notebook_dir, "down", "up")
        write_cell(notebook_dir, "down", "doubled = value * 2")
        session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
        # Opening a notebook syncs its environment and publishing requires that
        # attestation, so a session constructed directly must sync too.
        session.ensure_venv_synced()
        return session

    monkeypatch.setattr(
        CellExecutor,
        "_lake_config",
        lambda self: StrataConfig(
            cache_dir=tmp_path / "cache",
            notebook_remote_store_url=team_store_server["base_url"],
            notebook_team_cache_enabled=True,
        ),
    )

    alice = build("alice")
    alice_run = await CellExecutor(alice).execute_cell("up", source)
    assert alice_run.success, alice_run.error

    bob = build("bob")
    hit = await CellExecutor(bob).execute_cell("up", source)

    assert hit.cache_hit is True
    assert hit.team_cache_saved_ms > 0, "a team hit that reports no saving is not legible"
    # It is *her* run being reported, not his instant one: the number must come from
    # the run that actually happened.
    assert hit.team_cache_saved_ms == int(alice_run.duration_ms)

    # And it reaches the profiling summary as team savings, not just total.
    bob.record_execution(
        "up",
        hit.duration_ms,
        hit.cache_hit,
        from_team=hit.from_team_cache,
        team_principal=hit.team_cache_principal,
        team_saved_ms=hit.team_cache_saved_ms,
    )
    summary = bob.get_profiling_summary()
    assert summary["team_cache_savings_ms"] == int(alice_run.duration_ms)
    assert summary["team_cache_hits"] == 1


async def test_a_team_hit_in_run_all_is_priced_by_the_publisher(
    tmp_path, team_store_server, monkeypatch
):
    """Run All pulls from the team store too, and its hit must carry the publisher's cost."""
    from strata.config import StrataConfig
    from strata.notebook import ws
    from strata.notebook.executor import CellExecutor
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    source = "value = sum(range(4100))"

    def build(name: str):
        notebook_dir = create_notebook(tmp_path / name, name)
        add_cell_to_notebook(notebook_dir, "up", None)
        write_cell(notebook_dir, "up", source)
        add_cell_to_notebook(notebook_dir, "down", "up")
        write_cell(notebook_dir, "down", "doubled = value * 2")
        session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
        session.ensure_venv_synced()
        return session

    monkeypatch.setattr(
        CellExecutor,
        "_lake_config",
        lambda self: StrataConfig(
            cache_dir=tmp_path / "cache",
            notebook_remote_store_url=team_store_server["base_url"],
            notebook_team_cache_enabled=True,
        ),
    )
    sent: list[dict] = []

    async def record(notebook_id: str, message: dict, **kwargs) -> None:
        sent.append(message)

    monkeypatch.setattr(ws, "_broadcast_message", record)

    alice = build("alice")
    alice_run = await CellExecutor(alice).execute_cell("up", source)
    assert alice_run.success, alice_run.error

    bob = build("bob")

    class _Manager:
        def get_session(self, notebook_id: str):
            return bob

    monkeypatch.setattr(ws, "_get_session_manager", lambda: _Manager())
    await ws._execute_run_all(None, bob, ["up", "down"], ws.NotebookExecutionState(), bob.id)

    sample = bob.execution_history["up"][-1]
    assert sample.cache_hit and sample.from_team
    assert sample.team_saved_ms == int(alice_run.duration_ms)
    assert bob.get_profiling_summary()["team_cache_savings_ms"] == int(alice_run.duration_ms)
    frame = next(
        m["payload"] for m in sent if m["type"] == "cell_output" and m["payload"]["cell_id"] == "up"
    )
    assert frame["saved_ms"] == int(alice_run.duration_ms)


async def test_a_failed_environment_sync_does_not_publish(tmp_path, team_store_server, monkeypatch):
    """A failed ``uv sync`` keeps the old venv and leaves sync state ``ready``, while provenance
    follows the new ``uv.lock``.

    Published, such a result would become the team's answer under first-writer-wins. The cell still
    runs and stores locally; only the publish is refused.
    """
    from strata.config import StrataConfig
    from strata.notebook.executor import CellExecutor
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    source = "value = sum(range(1000))"
    notebook_dir = create_notebook(tmp_path / "broken", "broken")
    add_cell_to_notebook(notebook_dir, "up", None)
    write_cell(notebook_dir, "up", source)
    add_cell_to_notebook(notebook_dir, "down", "up")
    write_cell(notebook_dir, "down", "doubled = value * 2")
    session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
    session.ensure_venv_synced()
    assert session.environment_attestation_error() is None

    # The lockfile moves on and the re-sync fails: the venv still holds the old
    # environment while provenance now describes the new one.
    old = (
        notebook_dir / ".venv" / "lib" / "python3.13" / "site-packages" / "orjson-3.11.0.dist-info"
    )
    old.mkdir(parents=True)
    (old / "RECORD").write_text("")
    (notebook_dir / "uv.lock").write_text('version = 1\n[[package]]\nname = "new"\n')
    monkeypatch.setattr("strata.notebook.session._uv_sync", lambda *a, **k: False)
    session.ensure_venv_synced()

    assert session.environment_sync_state == "ready", (
        "a failed sync deliberately stays usable — that is why the publish "
        "needs its own gate rather than relying on the sync state"
    )
    assert session.environment_attestation_error() is not None

    monkeypatch.setattr(
        CellExecutor,
        "_lake_config",
        lambda self: StrataConfig(
            cache_dir=tmp_path / "cache",
            notebook_remote_store_url=team_store_server["base_url"],
            notebook_team_cache_enabled=True,
        ),
    )
    result = await CellExecutor(session).execute_cell("up", source)

    # The cell ran and its result is local.
    assert result.success, result.error
    manager = session.get_artifact_manager()
    stored = manager.artifact_store.get_latest_version(manager.cell_artifact_id("up", "value"))
    assert stored is not None

    # But nothing reached the team.
    shared = ArtifactStore(team_store_server["artifact_dir"])
    assert shared.find_by_provenance(stored.provenance_hash) is None, (
        "an artifact built in a stale environment was published to the team"
    )


async def test_publishing_resumes_once_the_environment_is_synced(
    tmp_path, team_store_server, monkeypatch
):
    """The gate must be a gate, not a latch: a fixed environment publishes."""
    from strata.config import StrataConfig
    from strata.notebook.executor import CellExecutor
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    source = "value = sum(range(1200))"
    notebook_dir = create_notebook(tmp_path / "recovered", "recovered")
    add_cell_to_notebook(notebook_dir, "up", None)
    write_cell(notebook_dir, "up", source)
    add_cell_to_notebook(notebook_dir, "down", "up")
    write_cell(notebook_dir, "down", "doubled = value * 2")
    session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)

    (notebook_dir / "uv.lock").write_text('version = 1\n[[package]]\nname = "new"\n')
    monkeypatch.setattr("strata.notebook.session._uv_sync", lambda *a, **k: False)
    session.ensure_venv_synced()
    assert session.environment_attestation_error() is not None

    monkeypatch.setattr("strata.notebook.session._uv_sync", lambda *a, **k: True)
    session.ensure_venv_synced()
    assert session.environment_attestation_error() is None

    monkeypatch.setattr(
        CellExecutor,
        "_lake_config",
        lambda self: StrataConfig(
            cache_dir=tmp_path / "cache",
            notebook_remote_store_url=team_store_server["base_url"],
            notebook_team_cache_enabled=True,
        ),
    )
    result = await CellExecutor(session).execute_cell("up", source)
    assert result.success, result.error

    manager = session.get_artifact_manager()
    stored = manager.artifact_store.get_latest_version(manager.cell_artifact_id("up", "value"))
    assert stored is not None
    shared = ArtifactStore(team_store_server["artifact_dir"])
    assert shared.find_by_provenance(stored.provenance_hash) is not None


def _synced_notebook(tmp_path, name: str):
    """A notebook in the state opening one leaves it: synced and attested."""
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    notebook_dir = create_notebook(tmp_path / name, name)
    add_cell_to_notebook(notebook_dir, "up", None)
    write_cell(notebook_dir, "up", "value = 1")
    add_cell_to_notebook(notebook_dir, "down", "up")
    write_cell(notebook_dir, "down", "doubled = value * 2")
    session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
    session.ensure_venv_synced()
    assert session.environment_attestation_error() is None
    return session


def test_an_environment_metadata_refresh_keeps_the_attestation(tmp_path):
    """The metadata snapshot (what is declared) is rebuilt on every sync; it must carry the
    attestation (what was installed) forward, or one "Sync environment" turns publishing off for
    good.
    """
    from strata.notebook.writer import update_environment_metadata

    session = _synced_notebook(tmp_path, "refreshed")
    update_environment_metadata(session.path)

    assert session.environment_attestation_error() is None


def test_reopening_a_session_does_not_launder_a_failed_sync(tmp_path, monkeypatch):
    """``refresh_environment_runtime`` runs on every reopen, where nothing is installed.

    Attesting there would let a browser reload launder a failed sync and publish a stale result.
    """
    session = _synced_notebook(tmp_path, "reopened")

    (session.path / "uv.lock").write_text('version = 1\n[[package]]\nname = "new"\n')
    monkeypatch.setattr("strata.notebook.session._uv_sync", lambda *a, **k: False)
    session.ensure_venv_synced()
    assert session.environment_attestation_error() is not None

    # The reopen path. Nothing was installed, so nothing may be attested.
    session.refresh_environment_runtime()

    assert session.environment_attestation_error() is not None, (
        "reopening the notebook laundered a failed sync into an attestation"
    )


def _fake_install(notebook_dir, package: str):
    """What a successful ``uv add`` leaves behind: a new lockfile, already installed."""
    from strata.notebook.dependencies import EnvironmentOperationLog

    (notebook_dir / "uv.lock").write_text(f'version = 1\n[[package]]\nname = "{package}"\n')
    return EnvironmentOperationLog(command=f"uv add {package}", duration_ms=4321)


def _assert_install_recorded(session, before_ms: int) -> None:
    assert session.environment_attestation_error() is None, (
        "a dependency install left the environment unattested, so publishing is off"
    )
    state = session.serialize_environment_state()
    assert state["last_synced_at"] >= before_ms, "the panel's Last sync kept the old time"
    assert state["last_sync_duration_ms"] == 4321


async def test_an_environment_panel_add_attests_the_installed_lockfile(tmp_path, monkeypatch):
    """The UI's Environment panel goes through ``submit_environment_job``, not the REST route."""
    import time
    from types import SimpleNamespace

    session = _synced_notebook(tmp_path, "panel")

    async def fake_uv(notebook_dir, args, *, timeout, display_name, on_update=None, env=None):
        del timeout, display_name, on_update, env
        return SimpleNamespace(
            success=True, error=None, operation_log=_fake_install(notebook_dir, args[-1])
        )

    monkeypatch.setattr("strata.notebook.dependencies.run_uv_command_streaming", fake_uv)
    before_ms = int(time.time() * 1000)
    await session.environment_jobs.submit(action="add", package="six")
    await session.environment_jobs.wait()

    assert session.environment_jobs.serialize_state()["status"] == "completed"
    _assert_install_recorded(session, before_ms)


async def test_a_rest_dependency_add_attests_the_installed_lockfile(tmp_path, monkeypatch):
    """The REST / CLI / MCP path records the install the same way as the panel's job."""
    import time

    from strata.notebook.dependencies import DependencyChangeResult

    session = _synced_notebook(tmp_path, "rest")

    def fake_add(notebook_dir, package):
        log = _fake_install(notebook_dir, package)
        return DependencyChangeResult(
            success=True, package=package, action="add", lockfile_changed=True, operation_log=log
        )

    monkeypatch.setattr("strata.notebook.dependencies.add_dependency", fake_add)
    before_ms = int(time.time() * 1000)
    outcome = await session.mutate_dependency("six", action="add")

    assert outcome.result.success
    _assert_install_recorded(session, before_ms)


def test_a_directly_constructed_session_can_still_publish(tmp_path):
    """CLI, MCP and scratchpad sessions never sync, leaving ``interpreter_source`` ``unknown``.

    ``unknown`` means unprobed, not broken; only a known system-python fallback disqualifies.
    """
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    notebook_dir = create_notebook(tmp_path / "cli", "cli")
    add_cell_to_notebook(notebook_dir, "up", None)
    write_cell(notebook_dir, "up", "value = 1")

    fresh = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
    assert fresh.environment_interpreter_source == "unknown"
    assert fresh.environment_attestation_error() is None


def test_a_stale_r_library_does_not_publish(tmp_path):
    """R is checked against its own last-good hash: a ``uv sync`` that succeeded says
    nothing of a ``renv::restore()`` that failed.
    """
    session = _synced_notebook(tmp_path, "rnotebook")

    # An R lockfile appears and was never restored. The Python side re-syncs happily,
    # since its own install genuinely succeeded.
    (session.path / "renv.lock").write_text('{"Packages": {"jsonlite": {"Version": "1.8.0"}}}')
    session.ensure_venv_synced()

    error = session.environment_attestation_error()
    assert error is not None and "R library" in error


def test_both_execution_paths_report_the_same_build_environment():
    """A warm-pool cell and a cold-harness cell land in the same shared cache.

    ``harness.py`` and ``pool_worker.py`` cannot ``import strata``, so each carries its own copy of
    the identity function; the copies must agree.
    """
    from strata.notebook.harness import build_env_identity as harness_identity
    from strata.notebook.pool_worker import build_env_identity as pool_identity

    assert pool_identity() == harness_identity()
    assert harness_identity().count("-") >= 3, "expected impl-version-platform-machine"


async def test_a_store_that_disagrees_about_the_environment_is_not_believed(
    team_store_server, local_manager, monkeypatch
):
    """An honest pull cannot disagree: ``env_hash`` is part of the provenance key.

    If one does, importing it would leave a record whose environment no run had, so the local
    value is kept and a warning logged.
    """
    import json as json_module

    artifact_id = "nb_liar_cell_zz_var_model"
    provenance = derive_subkey(CELL_PROVENANCE, "model")
    shared = ArtifactStore(team_store_server["artifact_dir"])
    version = shared.create_artifact(
        artifact_id=artifact_id,
        provenance_hash=provenance,
        transform_spec=TransformSpec(
            executor="notebook/cell@v1",
            params={"content_type": "json/object", "env_hash": "9" * 64},
            inputs=[],
        ),
        principal="alice",
    )
    shared.blob_store.write_blob(artifact_id, version, b'{"ok": 1}')
    shared.finalize_artifact(
        artifact_id=artifact_id, version=version, schema_json="", row_count=0, byte_size=9
    )

    warnings: list[str] = []
    monkeypatch.setattr(
        "strata.notebook.team_store.logger.warning",
        lambda msg, *args: warnings.append(msg % args if args else msg),
    )

    store = TeamStore(team_store_server["base_url"])
    try:
        pull = await pull_cell_outputs(
            store,
            local_manager,
            cell_id=CELL_ID,
            provenance_hash=CELL_PROVENANCE,
            consumed_vars={"model"},
            env_hash="1" * 64,
        )
    finally:
        await store.aclose()

    assert pull is not None, "a disagreement must not turn a usable result into a miss"
    assert any("cannot both be right" in w for w in warnings)

    stored = local_manager.artifact_store.get_latest_version(
        local_manager.cell_artifact_id(CELL_ID, "model")
    )
    assert stored is not None
    params = json_module.loads(stored.transform_spec)["params"]
    assert params["env_hash"] == "1" * 64, "the store's disputed value was imported"


async def test_a_pulled_result_keeps_its_author_in_the_local_store(
    team_store_server, local_manager
):
    """The lineage view reads the local store, so the pulled principal must be persisted there."""
    seed_team_result(
        team_store_server["artifact_dir"], variable="model", blob=b"{}", principal="alice@lab"
    )

    store = TeamStore(team_store_server["base_url"])
    try:
        pull = await pull_cell_outputs(
            store,
            local_manager,
            cell_id=CELL_ID,
            provenance_hash=CELL_PROVENANCE,
            consumed_vars={"model"},
        )
    finally:
        await store.aclose()

    assert pull is not None and pull.principal == "alice@lab"
    stored = local_manager.artifact_store.get_latest_version(
        local_manager.cell_artifact_id(CELL_ID, "model")
    )
    assert stored is not None
    assert stored.principal == "alice@lab", "the author was surfaced but not persisted"


async def test_a_disputed_env_hash_on_any_variable_is_caught(
    team_store_server, local_manager, monkeypatch
):
    """Stamping every variable from the alphabetically first one would silently launder a bad value
    on the rest.
    """
    import json as json_module

    shared = ArtifactStore(team_store_server["artifact_dir"])
    for variable, stored_env in (("alpha", "1" * 64), ("zeta", "9" * 64)):
        artifact_id = f"nb_other_cell_zz_var_{variable}"
        version = shared.create_artifact(
            artifact_id=artifact_id,
            provenance_hash=derive_subkey(CELL_PROVENANCE, variable),
            transform_spec=TransformSpec(
                executor="notebook/cell@v1",
                params={"content_type": "json/object", "env_hash": stored_env},
                inputs=[],
            ),
        )
        shared.blob_store.write_blob(artifact_id, version, b"{}")
        shared.finalize_artifact(
            artifact_id=artifact_id, version=version, schema_json="", row_count=0, byte_size=2
        )

    warnings: list[str] = []
    monkeypatch.setattr(
        "strata.notebook.team_store.logger.warning",
        lambda msg, *args: warnings.append(msg % args if args else msg),
    )

    store = TeamStore(team_store_server["base_url"])
    try:
        pull = await pull_cell_outputs(
            store,
            local_manager,
            cell_id=CELL_ID,
            provenance_hash=CELL_PROVENANCE,
            consumed_vars={"alpha", "zeta"},
            env_hash="1" * 64,  # agrees with alpha, not with zeta
        )
    finally:
        await store.aclose()

    assert pull is not None
    assert any("cannot both be right" in w for w in warnings), (
        "a bad env_hash on a later-sorting variable went unreported"
    )
    for variable in ("alpha", "zeta"):
        stored = local_manager.artifact_store.get_latest_version(
            local_manager.cell_artifact_id(CELL_ID, variable)
        )
        params = json_module.loads(stored.transform_spec)["params"]
        assert params["env_hash"] == "1" * 64


async def test_under_the_promoted_policy_a_cell_run_offers_nothing(
    tmp_path, team_store_server, monkeypatch
):
    """Under ``promoted`` a cell run offers nothing, so Bob misses.

    On a personal server, offering every intermediate would share everything a researcher computes.
    Pulls are unchanged, so Bob is checked for a miss.
    """
    from vestigo.store import ArtifactStore

    from strata.config import StrataConfig
    from strata.notebook.executor import CellExecutor
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    upstream_source = "value = sum(range(4321))"

    def build(name: str):
        notebook_dir = create_notebook(tmp_path / name, name)
        add_cell_to_notebook(notebook_dir, "up", None)
        write_cell(notebook_dir, "up", upstream_source)
        # A downstream cell, because only *consumed* variables are offered:
        # without one there is nothing to push and the test would pass with
        # the policy gate removed entirely.
        add_cell_to_notebook(notebook_dir, "down", "up")
        write_cell(notebook_dir, "down", "doubled = value * 2")
        session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
        session.ensure_venv_synced()
        return session

    team_config = StrataConfig(
        cache_dir=tmp_path / "promoted-cache",
        notebook_remote_store_url=team_store_server["base_url"],
        notebook_team_cache_enabled=True,
        notebook_team_cache_publish="promoted",
    )
    monkeypatch.setattr(CellExecutor, "_lake_config", lambda self: team_config)

    alice = build("alice")
    alice_result = await CellExecutor(alice).execute_cell("up", upstream_source)
    assert alice_result.success, alice_result.error

    # Nothing of hers is in the shared store.
    shared = ArtifactStore(team_store_server["artifact_dir"])
    assert shared.stats()["total_versions"] == 0

    # So Bob runs it himself.
    bob = build("bob")
    bob_result = await CellExecutor(bob).execute_cell("up", upstream_source)

    assert bob_result.success, bob_result.error
    assert bob_result.cache_hit is False
    assert bob_result.team_cache_principal is None


async def test_each_callers_offered_results_carry_that_callers_principal(tmp_path, monkeypatch):
    """A shared server offers results for several members; each must arrive as the member who ran
    the cell, not as the server.
    """
    import asyncio
    import http.server
    import threading

    from strata.auth.principal import set_principal
    from strata.config import StrataConfig
    from strata.notebook.executor import CellExecutor
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell
    from strata.types import PROVENANCE_MISS_HEADER, Principal

    offered: list[dict[str, str]] = []

    class Store(http.server.BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            self.send_response(404)
            self.send_header(PROVENANCE_MISS_HEADER, "1")
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_PUT(self):  # noqa: N802
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            offered.append(dict(self.headers))
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"{}")

        def log_message(self, *args):
            return None

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Store)
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def build(name: str, source: str):
        notebook_dir = create_notebook(tmp_path / name, name)
        add_cell_to_notebook(notebook_dir, "up", None)
        write_cell(notebook_dir, "up", source)
        add_cell_to_notebook(notebook_dir, "down", "up")
        write_cell(notebook_dir, "down", "doubled = value * 2")
        session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
        session.ensure_venv_synced()
        return session

    def configure(forward: bool):
        config = StrataConfig(
            cache_dir=tmp_path / "cache",
            notebook_remote_store_url=f"http://127.0.0.1:{server.server_address[1]}",
            notebook_remote_store_headers={"X-Strata-Principal": "server:7"},
            notebook_team_cache_enabled=True,
            notebook_remote_store_forward_principal=forward,
        )
        monkeypatch.setattr(CellExecutor, "_lake_config", lambda self: config)

    async def run_as(principal_id: str, session, source: str):
        # A task of its own, as each WebSocket's execution is: the principal is
        # the context the auth layer set for that caller.
        async def body():
            set_principal(Principal(id=principal_id, tenant="acme"))
            return await CellExecutor(session).execute_cell("up", source)

        return await asyncio.create_task(body())

    try:
        configure(forward=True)
        ana = await run_as("ana", build("ana", "value = 11"), "value = 11")
        ben = await run_as("ben", build("ben", "value = 22"), "value = 22")
        assert ana.success and ben.success, (ana.error, ben.error)
        forwarded = [h["X-Strata-Principal"] for h in offered]

        offered.clear()
        configure(forward=False)
        cam = await run_as("cam", build("cam", "value = 33"), "value = 33")
        assert cam.success, cam.error
        fixed = [h["X-Strata-Principal"] for h in offered]
    finally:
        server.shutdown()
        server.server_close()

    # Two offers a run: its value and its console.
    assert forwarded == ["ana", "ana", "ben", "ben"]
    assert fixed == ["server:7", "server:7"]


async def test_an_output_overtaken_by_a_duplicate_offers_its_canonical_bytes(local_manager):
    """A version dedup overtook holds no bytes of its own; the offer reads them through it."""
    from strata.notebook.team_store import publish_cell_outputs

    store = local_manager.artifact_store
    spec = TransformSpec(executor="notebook/cell@v1", params={}, inputs=[])
    for artifact_id in ("canonical", local_manager.cell_artifact_id(CELL_ID, "x")):
        version = store.create_artifact(artifact_id, provenance_hash="p", transform_spec=spec)
        store.write_blob(artifact_id, version, b"bytes")
        store.finalize_artifact(artifact_id, version, "", 0, 5)
    offered: list[bytes] = []

    class Recording:
        async def publish(self, provenance_hash, blob, **_):
            offered.append(blob)
            return True

    published = await publish_cell_outputs(
        Recording(), local_manager, cell_id=CELL_ID, variables={"x"}
    )
    assert published == 1
    assert offered == [b"bytes"]


async def test_an_output_that_cannot_be_offered_leaves_the_others(local_manager):
    from strata.notebook.team_store import publish_cell_outputs

    store = local_manager.artifact_store
    spec = TransformSpec(executor="notebook/cell@v1", params={}, inputs=[])
    for var in ("a", "b"):
        artifact_id = local_manager.cell_artifact_id(CELL_ID, var)
        version = store.create_artifact(artifact_id, provenance_hash=var, transform_spec=spec)
        store.write_blob(artifact_id, version, b"bytes")
        store.finalize_artifact(artifact_id, version, "", 0, 5)
    offered: list[str] = []

    class Breaking:
        async def publish(self, provenance_hash, blob, **_):
            if provenance_hash == "a":
                raise RuntimeError("no team")
            offered.append(provenance_hash)
            return True

    published = await publish_cell_outputs(
        Breaking(), local_manager, cell_id=CELL_ID, variables={"a", "b"}
    )

    assert published == 1
    assert offered == ["b"]


FOLDER_WRITER = (
    "# @output_dir ckpt\n"
    "(ckpt / 'epochs').mkdir()\n"
    "(ckpt / 'epochs' / 'e0.bin').write_bytes(bytes(range(256)) * 64)\n"
    "(ckpt / 'final.txt').write_text('done')\n"
)
FOLDER_READER = (
    "seen = sorted(p.relative_to(ckpt).as_posix() for p in ckpt.rglob('*') if p.is_file())\n"
    "final = (ckpt / 'final.txt').read_text()\n"
)


def _folder_bytes(manager: NotebookArtifactManager, cell_id: str, dest) -> dict[str, bytes]:
    """Folder ``ckpt`` of *cell_id*, rebuilt from *manager*'s own store."""
    manifest_id = manager.cell_artifact_id(cell_id, "ckpt")
    stored = manager.artifact_store.get_latest_version(manifest_id)
    assert stored is not None
    blob = manager.artifact_store.read_blob(manifest_id, stored.version)
    output_dirs.materialize(manager.artifact_store, manifest_id, blob, dest, tenant=None)
    return {p.relative_to(dest).as_posix(): p.read_bytes() for p in dest.rglob("*") if p.is_file()}


async def test_a_folder_alice_ran_rebuilds_in_bobs_notebook(
    tmp_path, team_store_server, monkeypatch
):
    """Alice's run offers each file, then the manifest. Bob's cold notebook, with other cell
    ids, is served the folder under his own ids, and his reader cell reads it.
    """
    from strata.config import StrataConfig
    from strata.notebook.executor import CellExecutor
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    def build(name: str, writer: str, reader: str):
        notebook_dir = create_notebook(tmp_path / name, name)
        add_cell_to_notebook(notebook_dir, writer, None)
        write_cell(notebook_dir, writer, FOLDER_WRITER)
        add_cell_to_notebook(notebook_dir, reader, writer)
        write_cell(notebook_dir, reader, FOLDER_READER)
        session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
        session.ensure_venv_synced()
        return session

    team_config = StrataConfig(
        cache_dir=tmp_path / "shared-config-cache",
        notebook_remote_store_url=team_store_server["base_url"],
        notebook_team_cache_enabled=True,
    )
    monkeypatch.setattr(CellExecutor, "_lake_config", lambda self: team_config)

    alice = build("alice", "w", "r")
    alice_run = await CellExecutor(alice).execute_cell("w", FOLDER_WRITER)
    assert alice_run.success, alice_run.error
    assert alice_run.cache_hit is False

    bob = build("bob", "bw", "br")
    bob_executor = CellExecutor(bob)
    bob_run = await bob_executor.execute_cell("bw", FOLDER_WRITER)
    assert bob_run.success, bob_run.error
    assert bob_run.cache_hit is True, "Bob recomputed a folder Alice had already published"

    alice_files = _folder_bytes(alice.get_artifact_manager(), "w", tmp_path / "alice-folder")
    bob_manager = bob.get_artifact_manager()
    bob_files = _folder_bytes(bob_manager, "bw", tmp_path / "bob-folder")
    assert sorted(bob_files) == ["epochs/e0.bin", "final.txt"]
    assert bob_files == alice_files

    # His manifest names his own file ids, so his store alone rebuilds it.
    manifest_id = bob_manager.cell_artifact_id("bw", "ckpt")
    stored = bob_manager.artifact_store.get_latest_version(manifest_id)
    assert stored is not None
    blob = bob_manager.artifact_store.read_blob(manifest_id, stored.version)
    assert blob is not None
    assert json.loads(blob)["cell_id"] == "bw"
    for file_id, version, sha256 in output_dirs.file_refs(manifest_id, blob):
        assert file_id == output_dirs.file_artifact_id(bob_manager, "bw", sha256)
        landed = bob_manager.artifact_store.get_artifact(file_id, version)
        assert landed is not None and landed.state == "ready"

    read = await bob_executor.execute_cell("br", FOLDER_READER)
    assert read.success, read.error
    assert read.outputs["seen"]["preview"] == ["epochs/e0.bin", "final.txt"]
    assert read.outputs["final"]["preview"] == "done"


def seed_team_folder(
    artifact_dir, files: dict[str, bytes], *, served: dict[str, bytes], unstored: str | None
) -> None:
    """A folder in the shared store under the cell's key, each file named by its own id.

    *served* overrides the bytes a file is stored with; *unstored* names a file the manifest
    lists but the store never held.
    """
    store = ArtifactStore(artifact_dir)
    entries = {}
    for index, (rel, data) in enumerate(sorted(files.items())):
        file_id = f"team_folder_file_{index}"
        entries[rel] = {
            "id": file_id,
            "sha256": hashlib.sha256(data).hexdigest(),
            "size": len(data),
            "version": 1,
        }
        if rel == unstored:
            continue
        body = served.get(rel, data)
        version = store.create_artifact(
            artifact_id=file_id,
            provenance_hash=hashlib.sha256(file_id.encode()).hexdigest(),
            transform_spec=TransformSpec(
                executor="notebook/cell@v1",
                params={"content_type": "application/octet-stream"},
                inputs=[],
            ),
        )
        store.blob_store.write_blob(file_id, version, body)
        store.finalize_artifact(file_id, version, "", None, len(body))
    seed_team_result(
        artifact_dir,
        variable="ckpt",
        blob=json.dumps({"cell_id": "zz", "files": entries}, sort_keys=True).encode(),
        content_type=output_dirs.CONTENT_TYPE,
    )


@pytest.mark.parametrize("damage", ["none", "missing", "mismatched", "resized"])
async def test_a_folder_pull_lands_every_file_or_nothing(
    team_store_server, local_manager, tmp_path, damage
):
    """The second file is the damaged one, so a pull landing files as it went would leave the
    first behind. A manifest whose files are not all here must never be a hit.
    """
    files = {"a.bin": b"first file", "b.bin": b"second file"}
    seed_team_folder(
        team_store_server["artifact_dir"],
        files,
        served={
            "mismatched": {"b.bin": b"second fil3"},
            "resized": {"b.bin": b"second file, longer"},
        }.get(damage, {}),
        unstored="b.bin" if damage == "missing" else None,
    )

    store = TeamStore(team_store_server["base_url"])
    try:
        pull = await pull_cell_outputs(
            store,
            local_manager,
            cell_id=CELL_ID,
            provenance_hash=CELL_PROVENANCE,
            consumed_vars={"ckpt"},
        )
    finally:
        await store.aclose()

    if damage == "none":
        assert pull is not None
        assert _folder_bytes(local_manager, CELL_ID, tmp_path / "pulled") == files
        return
    assert pull is None
    assert local_manager.artifact_store.list_versions_by_id_prefix(f"nb_{NOTEBOOK_ID}_") == []


def _local_folder(
    manager: NotebookArtifactManager, tmp_path, *, failed: bool = False, file_failed: bool = False
) -> None:
    """A run of cell ``c1`` that kept folder ``ckpt``.

    *file_failed* has the manifest name a version of its file whose store failed.
    """
    folder = tmp_path / "run" / output_dirs.OUTPUT_DIRS / "ckpt"
    folder.mkdir(parents=True)
    (folder / "a.bin").write_bytes(b"weights")
    manifest = output_dirs.collect(manager, CELL_ID, tmp_path / "run", "ckpt")
    if file_failed:
        described = json.loads(manifest)
        entry = described["files"]["a.bin"]
        file_id = output_dirs.file_artifact_id(manager, CELL_ID, entry["sha256"])
        store = manager.artifact_store
        entry["version"] = store.create_artifact(
            file_id,
            provenance_hash="f" * 64,
            transform_spec=TransformSpec(executor="notebook/cell@v1", params={}, inputs=[]),
        )
        store.write_blob(file_id, entry["version"], b"weights")
        store.fail_artifact(file_id, entry["version"])
        manifest = json.dumps(described, sort_keys=True).encode()
    staged = manager.stage_cell_output(
        cell_id=CELL_ID,
        variable_name="ckpt",
        blob_data=manifest,
        content_type=output_dirs.CONTENT_TYPE,
        provenance_hash=derive_subkey(CELL_PROVENANCE, "ckpt"),
    )
    if failed:
        manager.discard_cell_outputs([staged])
    else:
        manager.finalize_cell_outputs([staged])


class _RecordingStore:
    """Takes every offer; the n-th lands as ``landed_<n>``. Holds what *held* maps."""

    def __init__(self, held: dict[str, tuple[str, int]] | None = None):
        self.offered: list[tuple[str, str | None, bytes]] = []
        self.held = held or {}

    async def holds(self, provenance_hash, sha256):
        return self.held.get(sha256)

    async def publish(self, provenance_hash, blob, *, content_type, variable_name=None, **_):
        data = blob if isinstance(blob, bytes) else blob.read()
        self.offered.append((content_type, variable_name, data))
        return (f"landed_{len(self.offered)}", 1)


async def test_a_folder_is_offered_file_first_naming_where_each_landed(local_manager, tmp_path):
    from strata.notebook.team_store import publish_cell_outputs

    _local_folder(local_manager, tmp_path)
    store = _RecordingStore()

    published = await publish_cell_outputs(
        store, local_manager, cell_id=CELL_ID, variables={"ckpt"}
    )

    assert published == 1
    assert [(kind, name) for kind, name, _ in store.offered] == [
        ("application/octet-stream", None),
        (output_dirs.CONTENT_TYPE, "ckpt"),
    ]
    assert store.offered[0][2] == b"weights"
    # Every entry names its id: the store mints the manifest's, so none can be read off it.
    assert json.loads(store.offered[1][2])["files"]["a.bin"]["id"] == "landed_1"


async def test_a_file_the_store_holds_is_named_not_sent(local_manager, tmp_path):
    """Held under this notebook's own file id (a promote put it there), it is still named:
    the manifest lands under an id the store mints, so it cannot be read off that.
    """
    from strata.notebook.team_store import publish_cell_outputs

    _local_folder(local_manager, tmp_path)
    sha256 = hashlib.sha256(b"weights").hexdigest()
    own_id = output_dirs.file_artifact_id(local_manager, CELL_ID, sha256)
    store = _RecordingStore(held={sha256: (own_id, 4)})

    published = await publish_cell_outputs(
        store, local_manager, cell_id=CELL_ID, variables={"ckpt"}
    )

    assert published == 1
    assert [kind for kind, _, _ in store.offered] == [output_dirs.CONTENT_TYPE]
    entry = json.loads(store.offered[0][2])["files"]["a.bin"]
    assert (entry["id"], entry["version"]) == (own_id, 4)


@pytest.mark.parametrize("damage", ["failed run", "file failed"])
async def test_a_folder_that_cannot_be_rebuilt_is_not_offered(local_manager, tmp_path, damage):
    """A failed run's folder is never a result, and a manifest without its files would be a
    hit nobody can read.
    """
    from strata.notebook.team_store import publish_cell_outputs

    _local_folder(
        local_manager,
        tmp_path,
        failed=damage == "failed run",
        file_failed=damage == "file failed",
    )
    store = _RecordingStore()

    published = await publish_cell_outputs(
        store, local_manager, cell_id=CELL_ID, variables={"ckpt"}
    )

    assert published == 0
    assert store.offered == []


async def _leaf_pull(store, tmp_path, name: str = "bob"):
    manager = NotebookArtifactManager(NOTEBOOK_ID, artifact_dir=tmp_path / name)
    return await pull_cell_outputs(
        store, manager, cell_id=CELL_ID, provenance_hash=CELL_PROVENANCE, consumed_vars=set()
    )


@pytest.mark.parametrize("count", [None, 1001], ids=["unrecorded", "past the cap"])
async def test_a_console_whose_displays_cannot_be_known_is_no_leaf_hit(tmp_path, count):
    """Unrecorded is not zero: a store that drops the count would serve a plot-less hit.
    And the count is whatever a publisher sent, so it is capped before anything is fetched."""
    store = _MemoryStore()
    key = derive_subkey(CELL_PROVENANCE, "__console__")
    await store.publish(key, b"{}", content_type="json/object", display_count=count)
    fetched: list[str] = []
    fetch = store.fetch

    async def counting(provenance_hash):
        fetched.append(provenance_hash)
        return await fetch(provenance_hash)

    store.fetch = counting

    assert await _leaf_pull(store, tmp_path) is None
    assert key in fetched and len(fetched) == 1


async def test_a_kept_folder_that_cannot_be_rebuilt_leaves_the_rest(tmp_path):
    store = _MemoryStore()
    await store.publish(derive_subkey(CELL_PROVENANCE, "x"), b"1", content_type="json/object")
    await store.publish(
        derive_subkey(CELL_PROVENANCE, "out"),
        b"not a manifest",
        content_type=output_dirs.CONTENT_TYPE,
    )
    manager = NotebookArtifactManager(NOTEBOOK_ID, artifact_dir=tmp_path / "bob")

    pulled = await pull_cell_outputs(
        store,
        manager,
        cell_id=CELL_ID,
        provenance_hash=CELL_PROVENANCE,
        consumed_vars={"x"},
        kept_vars={"out"},
    )

    assert pulled is not None and pulled.variables == ("x",)
