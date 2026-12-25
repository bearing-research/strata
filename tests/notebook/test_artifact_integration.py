"""Tests for NotebookArtifactManager, the notebook's bridge to the artifact store.

Focuses on loop cells' per-iteration artifact ids; single-artifact behaviour is covered
by the executor and cache-hit tests.
"""

from __future__ import annotations

import asyncio
import hashlib
from pathlib import Path

import pytest

from strata.notebook.artifact_integration import NotebookArtifactManager
from strata.notebook.cell_paths.context import OutputNotSaved


@pytest.fixture
def manager(tmp_path: Path) -> NotebookArtifactManager:
    return NotebookArtifactManager("nb1", artifact_dir=tmp_path / "artifacts")


class TestCellArtifactId:
    """Canonical artifact id formatting."""

    def test_regular_artifact_id_has_no_iteration_suffix(self, manager):
        assert manager.cell_artifact_id("c1", "state") == "nb_nb1_cell_c1_var_state"

    def test_iteration_artifact_id_has_suffix(self, manager):
        assert manager.cell_artifact_id("c1", "state", 3) == "nb_nb1_cell_c1_var_state@iter=3"

    def test_iteration_zero_gets_suffix(self, manager):
        """iteration=0 is distinct from None: ``@iter=0`` stays visible."""
        assert manager.cell_artifact_id("c1", "state", 0) == "nb_nb1_cell_c1_var_state@iter=0"


class TestPerIterationArtifacts:
    """Storing and reading per-iteration carry artifacts."""

    def test_store_and_load_iteration_blob(self, manager):
        manager.store_cell_output(
            cell_id="c1",
            variable_name="state",
            blob_data=b"iter-0-bytes",
            content_type="pickle/object",
            provenance_hash="prov-0",
            iteration=0,
        )

        assert manager.load_iteration_blob("c1", "state", 0) == b"iter-0-bytes"

    def test_iterations_are_independent_artifacts(self, manager):
        for k in range(3):
            manager.store_cell_output(
                cell_id="c1",
                variable_name="state",
                blob_data=f"iter-{k}-bytes".encode(),
                content_type="pickle/object",
                provenance_hash=f"prov-{k}",
                iteration=k,
            )

        for k in range(3):
            assert manager.load_iteration_blob("c1", "state", k) == f"iter-{k}-bytes".encode()

    def test_load_missing_iteration_returns_none(self, manager):
        assert manager.load_iteration_blob("c1", "state", 0) is None

    def test_iteration_artifact_does_not_collide_with_regular(self, manager):
        """``state`` stored without and with an iteration suffix gives two artifacts, so loop
        iteration 0 never overwrites a cell's one-shot output.
        """
        manager.store_cell_output(
            cell_id="c1",
            variable_name="state",
            blob_data=b"one-shot",
            content_type="pickle/object",
            provenance_hash="prov-one-shot",
        )
        manager.store_cell_output(
            cell_id="c1",
            variable_name="state",
            blob_data=b"iter-0",
            content_type="pickle/object",
            provenance_hash="prov-iter-0",
            iteration=0,
        )

        assert manager.load_iteration_blob("c1", "state", 0) == b"iter-0"

        regular_id = manager.cell_artifact_id("c1", "state")
        regular_latest = manager.artifact_store.get_latest_version(regular_id)
        assert regular_latest is not None
        assert regular_latest.provenance_hash == "prov-one-shot"

    def test_get_iteration_artifact_returns_latest_ready_version(self, manager):
        manager.store_cell_output(
            cell_id="c1",
            variable_name="state",
            blob_data=b"first",
            content_type="pickle/object",
            provenance_hash="prov-first",
            iteration=0,
        )
        artifact = manager.get_iteration_artifact("c1", "state", 0)
        assert artifact is not None
        assert artifact.state == "ready"

    def test_list_iterations_returns_sorted_pairs(self, manager):
        """``list_iterations`` yields ``(k, ArtifactVersion)`` in ascending
        order, regardless of the order artifacts were written in."""
        for k in [2, 0, 5, 1]:
            manager.store_cell_output(
                cell_id="c1",
                variable_name="state",
                blob_data=f"iter-{k}".encode(),
                content_type="pickle/object",
                provenance_hash=f"prov-{k}",
                iteration=k,
            )

        pairs = manager.list_iterations("c1", "state")
        assert [k for k, _ in pairs] == [0, 1, 2, 5]
        for k, artifact in pairs:
            assert artifact.state == "ready"
            assert artifact.id.endswith(f"@iter={k}")

    def test_list_iterations_skips_non_iteration_artifacts(self, manager):
        """A regular ``store_cell_output`` id lacks ``@iter=``, so it is not listed."""
        manager.store_cell_output(
            cell_id="c1",
            variable_name="state",
            blob_data=b"one-shot",
            content_type="pickle/object",
            provenance_hash="prov-one-shot",
        )
        manager.store_cell_output(
            cell_id="c1",
            variable_name="state",
            blob_data=b"iter-0",
            content_type="pickle/object",
            provenance_hash="prov-iter-0",
            iteration=0,
        )

        pairs = manager.list_iterations("c1", "state")
        assert [k for k, _ in pairs] == [0]

    def test_list_iterations_empty_for_unknown_cell(self, manager):
        assert manager.list_iterations("c1", "state") == []

    def test_transform_spec_records_iteration(self, manager):
        """transform_spec carries the iteration index, so readers need not parse the id."""
        import json as _json

        manager.store_cell_output(
            cell_id="c1",
            variable_name="state",
            blob_data=b"iter-7",
            content_type="pickle/object",
            provenance_hash="prov-7",
            iteration=7,
        )

        artifact_id = manager.cell_artifact_id("c1", "state", 7)
        artifact = manager.artifact_store.get_latest_version(artifact_id)
        assert artifact is not None
        spec = _json.loads(artifact.transform_spec or "{}")
        assert spec.get("params", {}).get("iteration") == "7"


class TestListCellArtifacts:
    def test_lists_each_variable_once(self, manager):
        manager.store_cell_output(
            cell_id="c1",
            variable_name="x",
            blob_data=b"x-bytes",
            content_type="pickle/object",
            provenance_hash="prov-x",
        )
        manager.store_cell_output(
            cell_id="c1",
            variable_name="y",
            blob_data=b"y-bytes",
            content_type="pickle/object",
            provenance_hash="prov-y",
        )

        listed = manager.list_cell_artifacts("c1")
        names = {name for name, _ in listed}
        assert names == {"x", "y"}

    def test_excludes_iteration_artifacts(self, manager):
        """Loop-iteration ids (@iter=k) belong to list_iterations; listing them here would surface
        every iteration of every variable in cell-level UIs.
        """
        manager.store_cell_output(
            cell_id="c1",
            variable_name="state",
            blob_data=b"canonical",
            content_type="pickle/object",
            provenance_hash="prov-canonical",
        )
        manager.store_cell_output(
            cell_id="c1",
            variable_name="state",
            blob_data=b"iter-0",
            content_type="pickle/object",
            provenance_hash="prov-iter-0",
            iteration=0,
        )
        manager.store_cell_output(
            cell_id="c1",
            variable_name="state",
            blob_data=b"iter-1",
            content_type="pickle/object",
            provenance_hash="prov-iter-1",
            iteration=1,
        )

        listed = manager.list_cell_artifacts("c1")
        names = [name for name, _ in listed]
        assert names == ["state"]

    def test_other_cells_isolated(self, manager):
        manager.store_cell_output(
            cell_id="c1",
            variable_name="x",
            blob_data=b"c1-x",
            content_type="pickle/object",
            provenance_hash="prov-c1-x",
        )
        manager.store_cell_output(
            cell_id="c2",
            variable_name="y",
            blob_data=b"c2-y",
            content_type="pickle/object",
            provenance_hash="prov-c2-y",
        )

        c1_listing = {name for name, _ in manager.list_cell_artifacts("c1")}
        c2_listing = {name for name, _ in manager.list_cell_artifacts("c2")}
        assert c1_listing == {"x"}
        assert c2_listing == {"y"}


class TestGetArtifactInfo:
    """get_artifact_info reads content_type from transform_spec.params, like the preview does."""

    def test_content_type_round_trips(self, manager):
        manager.store_cell_output(
            cell_id="c1",
            variable_name="x",
            blob_data=b"json-bytes",
            content_type="json/object",
            provenance_hash="prov-x",
        )
        artifact_id = manager.cell_artifact_id("c1", "x")
        latest = manager.artifact_store.get_latest_version(artifact_id)
        assert latest is not None

        info = manager.get_artifact_info(artifact_id, latest.version)
        assert info is not None
        assert info.content_type == "json/object"

    def test_returns_none_when_artifact_missing(self, manager):
        assert manager.get_artifact_info("nonexistent", 1) is None


class TestAVersionOvertakenByADuplicate:
    """A version dedup overtook keeps no bytes and reads its canonical's through the store."""

    def _overtaken(self, manager, artifact_id: str) -> int:
        from vestigo.provenance import TransformSpec

        store = manager.artifact_store
        spec = TransformSpec(executor="notebook/cell@v1", params={}, inputs=[])
        first = store.create_artifact("canonical", provenance_hash="prov", transform_spec=spec)
        store.write_blob("canonical", first, b"the-bytes")
        store.finalize_artifact("canonical", first, "", 1, 9)
        version = store.create_artifact(artifact_id, provenance_hash="prov", transform_spec=spec)
        store.write_blob(artifact_id, version, b"the-bytes")
        store.finalize_artifact(artifact_id, version, "", 1, 9)
        assert store.blob_store.read_blob(artifact_id, version) is None
        return version

    def test_load_artifact_data_reads_the_canonical_bytes(self, manager):
        version = self._overtaken(manager, "duplicate")
        assert manager.load_artifact_data("duplicate", version) == b"the-bytes"

    def test_load_iteration_blob_reads_the_canonical_bytes(self, manager):
        self._overtaken(manager, manager.cell_artifact_id("c1", "state", 0))
        assert manager.load_iteration_blob("c1", "state", 0) == b"the-bytes"


class TestPublishedArtifactsDashboard:
    """``GET /v1/notebooks/{id}/artifacts`` powers the per-cell registry strip.

    For each cell it lists the ready registry artifacts tagged ``nb_cell=<id>``, with their
    names and tags (the ``nb_cell`` tag itself hidden).
    """

    def _state(self, artifact_dir: Path):
        from types import SimpleNamespace

        return SimpleNamespace(
            config=SimpleNamespace(
                writes_enabled=True,
                server_transforms_enabled=False,
                service_writes_enabled=False,
                artifact_dir=artifact_dir,
            )
        )

    def _session(self, cell_ids: list[str]):
        from types import SimpleNamespace

        cells = [SimpleNamespace(id=cid) for cid in cell_ids]
        no_reads = SimpleNamespace(list_name_reads=lambda tenant=None: [])
        return SimpleNamespace(
            notebook_state=SimpleNamespace(cells=cells),
            get_artifact_manager=lambda: SimpleNamespace(artifact_store=no_reads),
        )

    def test_groups_named_and_tagged_artifacts_per_cell(self, tmp_path, monkeypatch):
        import asyncio

        from vestigo.store import get_artifact_store, reset_artifact_store

        import strata.server as server_module
        from strata.notebook.routes import list_notebook_published_artifacts

        artifact_dir = tmp_path / "artifacts"
        artifact_dir.mkdir()
        reset_artifact_store()
        store = get_artifact_store(artifact_dir)
        try:
            # Cell c1 published a ready, named, tagged model.
            store.create_artifact("model-1", "prov-1")
            store.write_blob("model-1", 1, b"x")
            store.finalize_artifact("model-1", 1, '{"fields": []}', 3, 64)
            store.set_name("team/model", "model-1", 1)
            store.set_tag("model-1", 1, "nb_cell", "c1")
            store.set_tag("model-1", 1, "stage", "candidate")

            monkeypatch.setattr(server_module, "_state", self._state(artifact_dir))

            # c2 has no published artifacts and must be omitted from the map.
            result = asyncio.run(
                list_notebook_published_artifacts("sess-1", self._session(["c1", "c2"]))
            )

            assert set(result["cells"]) == {"c1"}
            (item,) = result["cells"]["c1"]
            assert item["artifact_id"] == "model-1"
            assert item["version"] == 1
            assert item["uri"] == "strata://artifact/model-1@v=1"
            assert "team/model" in item["names"]
            # The nb_cell stamp is structural plumbing, not surfaced in the strip.
            assert item["tags"] == {"stage": "candidate"}
        finally:
            reset_artifact_store()

    def test_the_server_store_is_read_off_the_event_loop(self, tmp_path, monkeypatch):
        """The lookup is several queries per tagged artifact: while the store is slow, the
        loop serves others. The read is released by a coroutine that runs only on a free loop.
        """
        import asyncio
        import threading

        from vestigo.store import get_artifact_store, reset_artifact_store

        import strata.server as server_module
        from strata.notebook.routes import list_notebook_published_artifacts

        artifact_dir = tmp_path / "artifacts"
        artifact_dir.mkdir()
        reset_artifact_store()
        store = get_artifact_store(artifact_dir)
        try:
            store.create_artifact("model-1", "prov-1")
            store.write_blob("model-1", 1, b"x")
            store.finalize_artifact("model-1", 1, '{"fields": []}', 3, 64)
            store.set_tag("model-1", 1, "nb_cell", "c1")
            monkeypatch.setattr(server_module, "_state", self._state(artifact_dir))

            real_get = store.get_artifact
            entered = threading.Event()
            release = threading.Event()
            released_by_loop: list[bool] = []

            def _blocking_get(*args, **kwargs):
                entered.set()
                # Bounded so a regression fails the assertion instead of hanging the run.
                released_by_loop.append(release.wait(timeout=10))
                return real_get(*args, **kwargs)

            monkeypatch.setattr(store, "get_artifact", _blocking_get)

            async def _other_coroutine():
                await asyncio.to_thread(entered.wait, 10)
                release.set()

            async def _both():
                return await asyncio.gather(
                    list_notebook_published_artifacts("sess-1", self._session(["c1"])),
                    _other_coroutine(),
                )

            result, _ = asyncio.run(_both())

            assert released_by_loop == [True]
            assert [item["artifact_id"] for item in result["cells"]["c1"]] == ["model-1"]
        finally:
            reset_artifact_store()

    def test_empty_when_store_unreachable_in_service_mode(self, tmp_path, monkeypatch):
        """Service mode 403s the published-tier store; the strip degrades to an empty map rather
        than erroring.
        """
        import asyncio
        from types import SimpleNamespace

        import strata.server as server_module
        from strata.notebook.routes import list_notebook_published_artifacts

        # writes disabled + no service writes ⇒ _get_artifact_store() raises 403.
        monkeypatch.setattr(
            server_module,
            "_state",
            SimpleNamespace(
                config=SimpleNamespace(
                    writes_enabled=False,
                    server_transforms_enabled=False,
                    service_writes_enabled=False,
                    artifact_dir=tmp_path / "artifacts",
                )
            ),
        )

        result = asyncio.run(list_notebook_published_artifacts("sess-1", self._session(["c1"])))
        assert result == {"cells": {}, "readers": {}}


class TestVariantArtifacts:
    """Fan-out artifact identity (``@variant={name}`` suffix)."""

    def _blob(self, manager, artifact_id):
        latest = manager.artifact_store.get_latest_version(artifact_id)
        if latest is None:
            return None
        return manager.artifact_store.blob_store.read_blob(artifact_id, latest.version)

    def test_variant_artifact_id_has_suffix(self, manager):
        assert (
            manager.cell_artifact_id("c1", "score", variant="logreg")
            == "nb_nb1_cell_c1_var_score@variant=logreg"
        )

    def test_iter_precedes_variant_when_both_given(self, manager):
        # A cell is never both loop and fan-out, but the ordering is pinned.
        assert (
            manager.cell_artifact_id("c1", "score", iteration=2, variant="rf")
            == "nb_nb1_cell_c1_var_score@iter=2@variant=rf"
        )

    def test_variants_are_independent_artifacts(self, manager):
        for name in ("logreg", "rf", "gbm"):
            manager.store_cell_output(
                cell_id="c1",
                variable_name="score",
                blob_data=f"{name}-bytes".encode(),
                content_type="pickle/object",
                provenance_hash=f"prov-{name}",
                variant=name,
            )
        for name in ("logreg", "rf", "gbm"):
            aid = manager.cell_artifact_id("c1", "score", variant=name)
            assert self._blob(manager, aid) == f"{name}-bytes".encode()

    def test_variant_does_not_collide_with_regular(self, manager):
        manager.store_cell_output(
            cell_id="c1",
            variable_name="score",
            blob_data=b"one-shot",
            content_type="pickle/object",
            provenance_hash="prov-one-shot",
        )
        manager.store_cell_output(
            cell_id="c1",
            variable_name="score",
            blob_data=b"logreg-bytes",
            content_type="pickle/object",
            provenance_hash="prov-logreg",
            variant="logreg",
        )
        assert self._blob(manager, manager.cell_artifact_id("c1", "score")) == b"one-shot"
        assert (
            self._blob(manager, manager.cell_artifact_id("c1", "score", variant="logreg"))
            == b"logreg-bytes"
        )

    def test_list_variants_returns_sorted_pairs(self, manager):
        for name in ("rf", "logreg", "gbm"):
            manager.store_cell_output(
                cell_id="c1",
                variable_name="score",
                blob_data=f"{name}".encode(),
                content_type="pickle/object",
                provenance_hash=f"prov-{name}",
                variant=name,
            )
        pairs = manager.list_variants("c1", "score")
        assert [name for name, _ in pairs] == ["gbm", "logreg", "rf"]

    def test_list_variants_skips_regular_artifact(self, manager):
        manager.store_cell_output(
            cell_id="c1",
            variable_name="score",
            blob_data=b"one-shot",
            content_type="pickle/object",
            provenance_hash="prov-one-shot",
        )
        assert manager.list_variants("c1", "score") == []


class TestLineageRefShape:
    """The recorded ``input_versions`` shape the lineage walk resolves.

    The walk follows an input only when its key is a ``strata://artifact/`` URI and its value
    carries ``@v=``. Which refs a cell writes is tested end to end in
    ``test_e2e_provenance_persistence``.
    """

    def test_lineage_walks_transitively_through_resolved_refs(self, manager):
        from strata.services.artifact import ArtifactService

        def ref(artifact) -> dict[str, str]:
            tail = f"{artifact.id}@v={artifact.version}"
            return {f"strata://artifact/{tail}": tail}

        raw = manager.store_cell_output(
            cell_id="c0",
            variable_name="raw",
            blob_data=b"[0]",
            content_type="json/object",
            provenance_hash="c" * 64,
            input_versions={},
        )
        rows = manager.store_cell_output(
            cell_id="c1",
            variable_name="rows",
            blob_data=b"[1, 2]",
            content_type="json/object",
            provenance_hash="a" * 64,
            input_versions=ref(raw),
        )
        plot = manager.store_cell_output(
            cell_id="c2",
            variable_name="__display__0",
            blob_data=b"PNG",
            content_type="image/png",
            provenance_hash="b" * 64,
            input_versions=ref(rows),
        )

        lineage = ArtifactService().build_lineage(
            manager.artifact_store,
            artifact=plot,
            artifact_id=plot.id,
            version=plot.version,
            tenant_filter=None,
            max_depth=10,
        )

        assert lineage.depth == 2
        assert [n.uri for n in lineage.nodes if n.type == "artifact"] == [
            "strata://artifact/nb_nb1_cell_c2_var___display__0@v=1",
            "strata://artifact/nb_nb1_cell_c1_var_rows@v=1",
            "strata://artifact/nb_nb1_cell_c0_var_raw@v=1",
        ]

    def test_a_shared_store_moves_ready_to_the_newest_writer(self, tmp_path):
        """Why refs are not resolved from provenance hashes.

        The cell id is not in a provenance hash, so an identical cell in another notebook sharing
        the store hashes the same, and its write takes ``ready``. ``find_by_provenance`` would
        then return the other notebook's artifact.
        """
        shared_dir = tmp_path / "shared"
        mine = NotebookArtifactManager("mine", artifact_dir=shared_dir)
        theirs = NotebookArtifactManager("theirs", artifact_dir=shared_dir)
        provenance = "d" * 64

        ours = mine.store_cell_output(
            cell_id="c1",
            variable_name="x",
            blob_data=b"1",
            content_type="json/object",
            provenance_hash=provenance,
            input_versions={},
        )
        theirs.store_cell_output(
            cell_id="zz",
            variable_name="x",
            blob_data=b"1",
            content_type="json/object",
            provenance_hash=provenance,
            input_versions={},
        )

        # Our row is still what our cells read by id, but the hash no longer
        # resolves to it.
        assert mine.artifact_store.get_artifact(ours.id, ours.version).state == "superseded"
        assert mine.artifact_store.find_by_provenance(provenance).id != ours.id


class TestOneRunsOutputsTogether:
    """A cell's outputs from one run become current together, or none of them do.

    Finalized one at a time, a crash between two outputs left one variable from the new run and
    the other from the run before, and a downstream cell read both as current.
    """

    class _Crash(BaseException):
        """Stands in for the process dying: nothing in the store path catches it."""

    @staticmethod
    def _session(tmp_path: Path):
        from strata.notebook.dag import NotebookDag
        from strata.notebook.parser import parse_notebook
        from strata.notebook.session import NotebookSession
        from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

        notebook = create_notebook(tmp_path, "together", initialize_environment=False)
        add_cell_to_notebook(notebook, "a", None)
        write_cell(notebook, "a", "model = {}\nmetric = {}\n")
        session = NotebookSession(parse_notebook(notebook), notebook)
        session.dag = NotebookDag(consumed_variables={"a": {"model", "metric"}})
        return session

    @staticmethod
    def _run(executor, output_dir: Path, run: int, *, write_metric: bool = True) -> bool:
        output_dir.mkdir(exist_ok=True)
        for stale in output_dir.iterdir():
            stale.unlink()
        (output_dir / "model.json").write_text(f'{{"run": {run}}}')
        if write_metric:
            (output_dir / "metric.json").write_text(f'{{"run": {run}}}')
        return asyncio.run(executor._store_outputs("a", output_dir, "prov" + "0" * 60, []))

    @staticmethod
    def _current(session) -> dict[str, bytes]:
        manager = session.get_artifact_manager()
        current = {}
        for var in ("model", "metric"):
            artifact_id = manager.cell_artifact_id("a", var)
            latest = manager.artifact_store.get_latest_version(artifact_id)
            current[var] = manager.artifact_store.read_blob(artifact_id, latest.version)
        return current

    def test_a_crash_between_two_outputs_leaves_the_earlier_run_current(
        self, tmp_path, monkeypatch
    ):
        from vestigo.blob_store import LocalBlobStore

        from strata.notebook.executor import CellExecutor

        session = self._session(tmp_path)
        executor = CellExecutor(session)
        assert self._run(executor, tmp_path / "out", 1)

        real_adopt = LocalBlobStore.adopt_blob_file
        adopted = []

        def adopt_then_die(self, artifact_id, version, source_path, *, durable=True):
            adopted.append(artifact_id)
            if len(adopted) == 2:
                raise TestOneRunsOutputsTogether._Crash
            return real_adopt(self, artifact_id, version, source_path, durable=durable)

        monkeypatch.setattr(LocalBlobStore, "adopt_blob_file", adopt_then_die)
        with pytest.raises(self._Crash):
            self._run(executor, tmp_path / "out", 2)
        monkeypatch.undo()

        assert self._current(session) == {"model": b'{"run": 1}', "metric": b'{"run": 1}'}

    def test_a_missing_output_stores_none_of_the_run(self, tmp_path):
        from strata.notebook.executor import CellExecutor

        session = self._session(tmp_path)
        executor = CellExecutor(session)
        assert self._run(executor, tmp_path / "out", 1)

        with pytest.raises(OutputNotSaved, match="metric"):
            self._run(executor, tmp_path / "out", 2, write_metric=False)

        assert self._current(session) == {"model": b'{"run": 1}', "metric": b'{"run": 1}'}

    def test_a_complete_run_replaces_both(self, tmp_path):
        from strata.notebook.executor import CellExecutor

        session = self._session(tmp_path)
        executor = CellExecutor(session)
        assert self._run(executor, tmp_path / "out", 1)

        assert self._run(executor, tmp_path / "out", 2)

        assert self._current(session) == {"model": b'{"run": 2}', "metric": b'{"run": 2}'}


class TestASingleRunsFinalize:
    """A single run's hash, sync and finalize run in a worker thread, awaited (#1814): on
    the loop they held every session's frames."""

    @staticmethod
    def _outputs(tmp_path: Path) -> Path:
        out = tmp_path / "out"
        out.mkdir()
        (out / "model.json").write_text('{"run": 1}')
        (out / "metric.json").write_text('{"run": 2}')
        return out

    @staticmethod
    def _store(executor, out: Path):
        return executor._store_outputs("a", out, "prov" + "0" * 60, [], consume_files=True)

    def test_its_hash_and_finalize_are_off_the_loop(self, tmp_path, monkeypatch):
        import threading

        from strata.notebook import executor as executor_module
        from strata.notebook.executor import CellExecutor

        session = TestOneRunsOutputsTogether._session(tmp_path / "nb")
        executor = CellExecutor(session)
        manager = session.get_artifact_manager()
        threads = []
        real_hash, real_finalize = executor_module.hash_blob, manager.finalize_cell_outputs

        def hash_blob(*args):
            threads.append(("hash", threading.get_ident()))
            return real_hash(*args)

        def finalize(staged):
            threads.append(("finalize", threading.get_ident()))
            return real_finalize(staged)

        monkeypatch.setattr(executor_module, "hash_blob", hash_blob)
        monkeypatch.setattr(manager, "finalize_cell_outputs", finalize)

        async def store():
            return threading.get_ident(), await self._store(executor, self._outputs(tmp_path))

        loop_thread, stored = asyncio.run(store())

        assert stored is True
        assert sorted(step for step, _ in threads) == ["finalize", "hash", "hash"]
        assert all(thread != loop_thread for _, thread in threads)
        for var, body in (("model", b'{"run": 1}'), ("metric", b'{"run": 2}')):
            artifact_id = manager.cell_artifact_id("a", var)
            latest = manager.artifact_store.get_latest_version(artifact_id)
            assert latest.content_sha256 == hashlib.sha256(body).hexdigest()
            assert manager.artifact_store.read_blob(artifact_id, latest.version) == body
            uri = f"strata://artifact/{artifact_id}@v={latest.version}"
            assert session.notebook_state.get_cell("a").artifact_uris[var] == uri

    def test_a_cancel_meanwhile_still_points_the_cell_at_them(self, tmp_path, monkeypatch):
        import threading

        from strata.notebook.executor import CellExecutor

        session = TestOneRunsOutputsTogether._session(tmp_path / "nb")
        executor = CellExecutor(session)
        manager = session.get_artifact_manager()
        entered, release = threading.Event(), threading.Event()
        real_finalize = manager.finalize_cell_outputs

        def finalize(staged):
            entered.set()
            release.wait(30)
            return real_finalize(staged)

        monkeypatch.setattr(manager, "finalize_cell_outputs", finalize)

        async def cancelled() -> None:
            task = asyncio.ensure_future(self._store(executor, self._outputs(tmp_path)))
            await asyncio.to_thread(entered.wait, 30)
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()  # the cancel waits for the finalize
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await task

        asyncio.run(cancelled())

        artifact_id = manager.cell_artifact_id("a", "model")
        latest = manager.artifact_store.get_latest_version(artifact_id)
        assert latest.state == "ready"
        uri = f"strata://artifact/{artifact_id}@v={latest.version}"
        assert session.notebook_state.get_cell("a").artifact_uris["model"] == uri


class TestVerifyANotebookStore:
    """`strata artifact verify` on a notebook's store: only Arrow outputs are Arrow."""

    def _store_outputs(self, manager, tmp_path):
        import pandas as pd

        from strata.notebook.serializer import serialize_value

        class Model:
            pass

        values = {
            "df": pd.DataFrame({"x": range(150)}),
            "feature_names": {"names": ["a", "b"]},
            "model": Model(),
        }
        out = tmp_path / "out"
        stored = {}
        for name, value in values.items():
            meta = serialize_value(value, out, name)
            stored[name] = manager.store_cell_output(
                cell_id="c1",
                variable_name=name,
                blob_data=(out / meta["file"]).read_bytes(),
                content_type=meta["content_type"],
                provenance_hash=f"prov-{name}",
            )
        stored["__display__0"] = manager.store_cell_output(
            cell_id="c1",
            variable_name="__display__0",
            blob_data=b"\x89PNG\r\n\x1a\nnot really",
            content_type="image/png",
            provenance_hash="prov-png",
        )
        return stored

    def test_mixed_outputs_verify_clean(self, manager, tmp_path):
        stored = self._store_outputs(manager, tmp_path)

        assert {v.id.rsplit("_var_", 1)[1] for v in stored.values()} == {
            "df",
            "feature_names",
            "model",
            "__display__0",
        }
        assert stored["df"].row_count is None  # the writer does not know it
        assert manager.artifact_store.verify_artifacts() == []

    def test_a_changed_blob_is_still_found(self, manager, tmp_path):
        stored = self._store_outputs(manager, tmp_path)
        blobs = manager.artifact_store.blob_store
        for name in ("feature_names", "df"):
            version = stored[name]
            blobs.write_blob(version.id, version.version, b'{"names": ["tampered"]}')

        problems = {
            (f["artifact_id"], f["problem"]) for f in manager.artifact_store.verify_artifacts()
        }

        assert problems == {
            (stored["feature_names"].id, "digest_mismatch"),
            (stored["df"].id, "invalid_stream"),
        }


class TestARemovedCellsValues:
    """A removed cell's values stop being current, so the sweep can take them.

    The store keeps each caller-named id's newest version whatever the notebook says,
    so without this a removed cell's values survived every sweep.
    """

    DAY = 86400.0

    @staticmethod
    def _store(manager, cell_id, name="x", **kwargs):
        version = manager.store_cell_output(
            cell_id=cell_id,
            variable_name=name,
            blob_data=f"{cell_id}-{name}".encode(),
            content_type="pickle/object",
            provenance_hash=f"prov-{cell_id}-{name}-{kwargs.get('variant')}",
            **kwargs,
        )
        return version.id, version.version

    @staticmethod
    def _idle(manager, key, days):
        import sqlite3
        import time

        conn = sqlite3.connect(manager.artifact_store.db_path)
        try:
            conn.execute(
                "UPDATE artifact_versions SET created_at = 0, last_used_at = ? "
                "WHERE id = ? AND version = ?",
                (time.time() - days * TestARemovedCellsValues.DAY, *key),
            )
            conn.commit()
        finally:
            conn.close()

    @staticmethod
    def _exists(manager, key):
        return manager.artifact_store.get_artifact(*key) is not None

    def _sweep(self, manager, live):
        return manager.prune(keep_superseded=1, min_idle_seconds=0, live_cells=live)

    def test_an_idle_value_of_a_removed_cell_goes_and_a_live_cells_stays(self, manager):
        removed = self._store(manager, "c1")
        live = self._store(manager, "c2")
        for key in (removed, live):
            self._idle(manager, key, 31)

        self._sweep(manager, ["c2"])

        assert not self._exists(manager, removed)
        assert self._exists(manager, live)

    def test_every_output_of_the_removed_cell_goes(self, manager):
        keys = [
            self._store(manager, "c1", "x"),
            self._store(manager, "c1", "y", variant="fast"),
            self._store(manager, "c1", "state", iteration=2),
        ]
        for key in keys:
            self._idle(manager, key, 31)

        self._sweep(manager, [])

        assert not any(self._exists(manager, key) for key in keys)

    def test_a_cell_away_on_another_branch_keeps_its_values_a_while(self, manager):
        """A checkout without the cell must not cost its results on the next open."""
        removed = self._store(manager, "c1")
        self._idle(manager, removed, 3)

        self._sweep(manager, [])

        assert self._exists(manager, removed)

    @pytest.mark.parametrize("hold", ["pin", "name", "a live value's input"])
    def test_every_other_hold_still_keeps_it(self, manager, hold):
        removed = self._store(manager, "c1")
        self._idle(manager, removed, 31)
        store = manager.artifact_store
        if hold == "pin":
            store.retain(*removed, kind="pin", holder="review")
        elif hold == "name":
            store.set_name("kept", *removed)
        else:
            ref = f"{removed[0]}@v={removed[1]}"
            manager.store_cell_output(
                cell_id="c2",
                variable_name="y",
                blob_data=b"y",
                content_type="pickle/object",
                provenance_hash="prov-c2-y",
                input_versions={f"strata://artifact/{ref}": ref},
            )

        self._sweep(manager, ["c2"])

        assert self._exists(manager, removed)

    def test_a_removed_value_kept_for_now_keeps_what_it_was_built_from(self, manager):
        """Only the values that go stop being held, or a kept one would lose its input."""
        source = self._store(manager, "c0")
        ref = f"{source[0]}@v={source[1]}"
        built = manager.store_cell_output(
            cell_id="c1",
            variable_name="y",
            blob_data=b"y",
            content_type="pickle/object",
            provenance_hash="prov-c1-y",
            input_versions={f"strata://artifact/{ref}": ref},
        )
        self._idle(manager, source, 31)
        self._idle(manager, (built.id, built.version), 3)

        self._sweep(manager, [])

        assert self._exists(manager, (built.id, built.version))
        assert self._exists(manager, source)

    def test_a_cell_whose_id_another_starts_with_is_told_apart(self, manager):
        removed = self._store(manager, "c1")
        live = self._store(manager, "c10")
        for key in (removed, live):
            self._idle(manager, key, 31)

        self._sweep(manager, ["c10"])

        assert not self._exists(manager, removed)
        assert self._exists(manager, live)

    def test_another_notebooks_values_in_the_store_are_left_alone(self, manager):
        other = NotebookArtifactManager("nb2", artifact_dir=manager.artifact_dir)
        theirs = self._store(other, "c1")
        self._idle(manager, theirs, 31)

        self._sweep(manager, [])

        assert self._exists(manager, theirs)

    def test_without_the_cells_a_sweep_takes_nothing_by_this_rule(self, manager):
        removed = self._store(manager, "c1")
        self._idle(manager, removed, 31)

        manager.prune(keep_superseded=1, min_idle_seconds=0)

        assert self._exists(manager, removed)

    def test_checkpoints_and_folder_files_are_left_to_their_own_rules(self, manager):
        """Each is taken once nothing needs it, which the removed cell's value cannot tell."""
        store = manager.artifact_store
        base = manager.cell_artifact_id("c1", "__files__")
        for artifact_id in (f"{base}@ckpt=1@file=a", "nb_nb1_cell_c1_var___file__" + "a" * 64):
            store.create_artifact(artifact_id, f"prov-{artifact_id}")
        value = self._store(manager, "c1")

        assert manager.removed_cell_values([]) == [value]


class TestStagingAFile:
    """A run's own output file is renamed into the store, not read into memory (#1717)."""

    def test_the_file_becomes_the_blob(self, manager, tmp_path):
        import hashlib

        from strata.notebook.artifact_integration import run_file

        source = tmp_path / "x.arrow"
        source.write_bytes(b"bytes of x" * 1000)

        staged = manager.stage_cell_output(
            cell_id="c1",
            variable_name="x",
            blob_data=run_file(tmp_path, "x.arrow"),
            content_type="arrow/ipc",
        )

        assert not source.exists()
        blob = manager.artifact_store.blob_store.read_blob(staged.artifact_id, staged.version)
        assert blob == b"bytes of x" * 1000
        assert staged.byte_size == len(blob)
        assert staged.content_sha256 == hashlib.sha256(blob).hexdigest()

    def test_a_file_staged_as_bytes_is_left_alone(self, manager, tmp_path):
        source = tmp_path / "x.arrow"
        source.write_bytes(b"x")

        manager.stage_cell_output(
            cell_id="c1", variable_name="x", blob_data=source.read_bytes(), content_type="arrow/ipc"
        )

        assert source.read_bytes() == b"x"

    def test_a_link_is_refused_as_a_run_file(self, tmp_path):
        from strata.notebook.artifact_integration import run_file
        from strata.notebook.harness_user import UnsafeRunFile

        (tmp_path / "secret").write_bytes(b"s")
        (tmp_path / "x.arrow").symlink_to(tmp_path / "secret")

        with pytest.raises(UnsafeRunFile):
            run_file(tmp_path, "x.arrow")

    def test_a_file_changed_after_its_hash_fails_its_row(self, manager, tmp_path):
        from strata.notebook.artifact_integration import run_file
        from strata.notebook.harness_user import UnsafeRunFile

        (tmp_path / "x.arrow").write_bytes(b"x")
        hashed = run_file(tmp_path, "x.arrow")
        # Same inode, as Linux gives a file made where one was just unlinked
        (tmp_path / "x.arrow").write_bytes(b"something else")

        with pytest.raises(UnsafeRunFile):
            manager.stage_cell_output(
                cell_id="c1", variable_name="x", blob_data=hashed, content_type="arrow/ipc"
            )

        (row,) = manager.artifact_store.list_versions_by_id_prefix("nb_nb1_cell_c1_var_x")
        assert row.state == "failed"

    def test_a_copied_run_file_is_hashed_and_stored_by_rename(self, manager, tmp_path):
        from strata.notebook.artifact_integration import copied_run_file

        run, keep = tmp_path / "run", tmp_path / "keep"
        run.mkdir()
        keep.mkdir()
        (run / "x.arrow").write_bytes(b"x")

        copied = copied_run_file(run, "x.arrow", keep / "x.arrow")
        staged = manager.stage_cell_output(
            cell_id="c1", variable_name="x", blob_data=copied, content_type="arrow/ipc"
        )

        assert copied.content_sha256 == hashlib.sha256(b"x").hexdigest()
        assert staged.content_sha256 == copied.content_sha256
        assert manager.artifact_store.read_blob(staged.artifact_id, staged.version) == b"x"
        assert (run / "x.arrow").read_bytes() == b"x"
        assert not (keep / "x.arrow").exists()

    def test_a_link_is_refused_and_not_copied(self, tmp_path):
        from strata.notebook.artifact_integration import copied_run_file
        from strata.notebook.harness_user import UnsafeRunFile

        (tmp_path / "secret").write_bytes(b"s")
        (tmp_path / "x.arrow").symlink_to(tmp_path / "secret")

        with pytest.raises(UnsafeRunFile):
            copied_run_file(tmp_path, "x.arrow", tmp_path / "copy")
        assert not (tmp_path / "copy").exists()


class TestRunDirectories:
    """A run's directory beside the store goes with the run; a crashed run's, by a sweep."""

    def test_a_run_leaves_nothing(self, manager):
        from strata.notebook.run_dirs import run_directory

        runs = manager.run_dir_parent()
        with run_directory(runs) as path:
            (path / "x.arrow").write_bytes(b"x")

        assert list(runs.iterdir()) == []

    def test_the_sweep_removes_a_dead_runs_directory_not_a_live_one(self, manager):
        """Dead is a lock nobody holds, whatever its process id once was."""
        from strata.notebook.run_dirs import run_directory

        runs = manager.run_dir_parent()
        dead = runs / "dead"
        dead.mkdir()
        (dead / "x.arrow").write_bytes(b"x")
        (runs / "dead.lock").touch()
        orphan = runs / "orphan"  # a failed rmtree's leftovers, its lock already gone
        orphan.mkdir()

        with run_directory(runs) as live:
            manager.prune(keep_superseded=None, min_idle_seconds=0)

            assert sorted(p.name for p in runs.iterdir()) == sorted(
                [live.name, f"{live.name}.lock", f"{live.name}.use.lock"]
            )
        assert list(runs.iterdir()) == []  # its locks go with it


class TestTheBytesARunHeld:
    """A run's file equal to the bytes its cell holds is staged as those bytes (#1876)."""

    @staticmethod
    def _host(manager):
        from types import SimpleNamespace

        cell = SimpleNamespace(artifact_uris={})
        return SimpleNamespace(
            notebook_state=SimpleNamespace(get_cell=lambda _id: cell),
            get_artifact_manager=lambda: manager,
            parse_artifact_uri=lambda uri: (_ for _ in ()).throw(ValueError(uri)),
        )

    @staticmethod
    def _store(manager, cell_id: str, data: bytes):
        return manager.store_cell_output(
            cell_id=cell_id, variable_name="x", blob_data=data, content_type="json/object"
        )

    @staticmethod
    def _run_file(tmp_path: Path, data: bytes):
        from strata.notebook.artifact_integration import run_file

        run_dir = tmp_path / "run"
        run_dir.mkdir()
        (run_dir / "x.json").write_bytes(data)
        return run_file(run_dir, "x.json")

    def test_an_equal_file_is_kept_as_the_held_bytes(self, manager, tmp_path):
        from strata.notebook.artifact_integration import held_equal

        first = self._store(manager, "c1", b"[1]")
        output = self._run_file(tmp_path, b"[1]")

        held = held_equal(self._host(manager), "c1", "x", output)

        assert held is not None
        assert (held.artifact_id, held.version) == (first.id, first.version)
        staged = manager.stage_cell_output(
            cell_id="c1", variable_name="x", blob_data=held, content_type="json/object"
        )
        assert manager.artifact_store.read_blob(staged.artifact_id, staged.version) == b"[1]"
        # Not renamed in: the run's file stays for its directory to remove.
        assert output.path.exists()

    def test_another_value_or_another_cells_is_not_held(self, manager, tmp_path):
        from strata.notebook.artifact_integration import held_equal

        self._store(manager, "c1", b"[1]")
        self._store(manager, "c2", b"[2]")

        assert held_equal(self._host(manager), "c1", "x", self._run_file(tmp_path, b"[2]")) is None

    def test_bytes_that_went_bad_are_staged_from_the_run_file(self, manager, tmp_path):
        """The store will not copy bytes no longer what their version recorded: the run's
        equal file is kept instead, so a forced rerun repairs them."""
        from strata.notebook.artifact_integration import held_equal

        first = self._store(manager, "c1", b"[1]")
        blob = manager.artifact_store.blob_store._blob_path(first.id, first.version)
        blob.chmod(0o600)
        blob.write_bytes(b"[2]")
        output = self._run_file(tmp_path, b"[1]")
        held = held_equal(self._host(manager), "c1", "x", output)
        assert held is not None

        staged = manager.stage_cell_output(
            cell_id="c1", variable_name="x", blob_data=held, content_type="json/object"
        )

        assert manager.artifact_store.read_blob(staged.artifact_id, staged.version) == b"[1]"
        assert not output.path.exists()
