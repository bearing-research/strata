"""The buckets a cell reads through ``@mount`` are inputs of what it stores."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from strata.api.provenance_ld import build_crate
from strata.api.publication_page import render_publication
from strata.notebook import mounts as mounts_module
from strata.notebook.annotations import parse_annotations
from strata.notebook.artifact_integration import NotebookArtifactManager
from strata.notebook.credentials import CredentialResolver
from strata.notebook.executor import CellExecutor
from strata.notebook.models import CellLanguage, MountMode, MountSpec
from strata.notebook.mounts import MountResolver, mount_component, mount_read
from strata.notebook.parser import parse_notebook
from strata.notebook.session import NotebookSession
from strata.notebook.writer import (
    add_cell_to_notebook,
    create_notebook,
    update_notebook_mounts,
    write_cell,
)
from strata.services.artifact import ArtifactService
from strata.types import ArtifactLineageResponse
from tests.notebook.test_mounts import _FakeRemoteFS

DOI = "10.5061/dryad.8515"
BUCKET = "s3://noaa-ghcn-pds/csv"


def _files(**contents: bytes) -> dict[str, dict[str, object]]:
    return {
        f"noaa-ghcn-pds/csv/{name}.csv": {
            "name": f"noaa-ghcn-pds/csv/{name}.csv",
            "size": len(data),
            "etag": data.hex(),
            "mtime": "1",
            "content": data,
        }
        for name, data in contents.items()
    }


@pytest.fixture
def bucket(monkeypatch: pytest.MonkeyPatch) -> _FakeRemoteFS:
    fs = _FakeRemoteFS(_files(a=b"1", b=b"2"))
    monkeypatch.setattr(mounts_module, "_mount_filesystem", lambda protocol, options: fs)
    return fs


def _session(tmp_path: Path, source: str, *mounts: MountSpec, upstream: str = "items = [1, 2]"):
    nb = create_notebook(tmp_path, "Weather")
    add_cell_to_notebook(nb, "c0", None)
    write_cell(nb, "c0", upstream)
    add_cell_to_notebook(nb, "c1", "c0")
    write_cell(nb, "c1", source)
    add_cell_to_notebook(nb, "c2", "c1")
    write_cell(nb, "c2", "n = rows")
    update_notebook_mounts(nb, list(mounts))
    session = NotebookSession(parse_notebook(nb), nb)
    session.refresh_environment_runtime()
    return session


def _lineage(
    session: NotebookSession, variable: str = "rows", *, published: bool = False
) -> ArtifactLineageResponse:
    manager = session.get_artifact_manager()
    stored = manager.artifact_store.get_latest_version(manager.cell_artifact_id("c1", variable))
    assert stored is not None
    return ArtifactService().build_lineage(
        manager.artifact_store,
        artifact=stored,
        artifact_id=stored.id,
        version=stored.version,
        tenant_filter=None,
        max_depth=5,
        published=published,
    )


def _mounts(lineage: ArtifactLineageResponse) -> list[tuple[str, str | None, bool]]:
    return [(n.uri, n.doi, n.private) for n in lineage.nodes if n.type == "mount"]


class TestAnnotation:
    def test_a_doi_is_kept_bare(self):
        (mount,) = parse_annotations(
            f"# @mount raw {BUCKET} ro doi=https://doi.org/{DOI}\nx = 1", CellLanguage.PYTHON
        ).mounts

        assert (mount.mode, mount.doi) == (MountMode.READ_ONLY, DOI)

    @pytest.mark.parametrize("written", ["doi=", "doi=dryad.8515"])
    def test_what_is_no_doi_is_not_a_mount(self, written):
        parsed = parse_annotations(f"# @mount raw {BUCKET} {written}\nx = 1", CellLanguage.PYTHON)

        assert parsed.mounts == []


@pytest.mark.asyncio
class TestARun:
    async def test_the_lineage_has_the_bucket_and_the_listing_it_read(self, tmp_path, bucket):
        source = f"# @mount raw {BUCKET} doi={DOI}\nrows = sorted(p.name for p in raw.iterdir())"
        session = _session(tmp_path, source)

        result = await CellExecutor(session).execute_cell("c1", source)

        assert result.success, result.error
        lineage = _lineage(session)
        assert _mounts(lineage) == [(BUCKET, DOI, True)]
        (edge,) = [e for e in lineage.edges if e.from_uri == BUCKET]
        assert edge.input_version.startswith("listing:")

        bucket._files.update(_files(c=b"3"))
        assert (await CellExecutor(session).execute_cell("c1", source)).success
        (later,) = [e for e in _lineage(session).edges if e.from_uri == BUCKET]
        assert later.input_version != edge.input_version

    @pytest.mark.parametrize(
        ("lines", "body"),
        [
            ("# @output_dir rows", "(rows / 'a.txt').write_text('1')\nraw"),
            ("# @each item in items", "rows = [str(raw), item]"),
            ("# @loop max_iter=2 carry=rows", "rows = [*items, str(raw)]"),
        ],
    )
    async def test_every_kind_of_run_records_it(self, tmp_path, bucket, lines, body):
        source = f"# @mount raw {BUCKET} doi={DOI}\n{lines}\n{body}"
        session = _session(tmp_path, source, upstream="items = [1, 2]\nrows = [0]")

        result = await CellExecutor(session).execute_cell("c1", source)

        assert result.success, result.error
        assert _mounts(_lineage(session)) == [(BUCKET, DOI, True)]

    async def test_the_record_is_of_the_listing_the_run_read(self, tmp_path, bucket, monkeypatch):
        """A file lands between the key's listing and the copy: the copy's is what was read."""
        source = f"# @mount raw {BUCKET}\nrows = sorted(p.name for p in raw.iterdir())"
        session = _session(tmp_path, source)
        prepare = MountResolver.prepare_mounts

        async def late(self, *args, **kwargs):
            bucket._files.update(_files(late=b"9"))
            return await prepare(self, *args, **kwargs)

        monkeypatch.setattr(MountResolver, "prepare_mounts", late)
        assert (await CellExecutor(session).execute_cell("c1", source)).success

        fingerprint = mounts_module.MountFingerprinter.remote_listing_sync(
            "s3", "noaa-ghcn-pds/csv"
        )[0]
        (edge,) = [e for e in _lineage(session).edges if e.from_uri == BUCKET]
        assert edge.input_version == f"listing:{fingerprint}"

    async def test_naming_the_dataset_later_reruns_nothing(self, tmp_path, bucket):
        code = "\nrows = len(list(raw.iterdir()))"
        session = _session(tmp_path, f"# @mount raw {BUCKET}{code}")
        assert (
            await CellExecutor(session).execute_cell("c1", f"# @mount raw {BUCKET}{code}")
        ).success

        again = await CellExecutor(session).execute_cell(
            "c1", f"# @mount raw {BUCKET} doi={DOI}{code}"
        )

        assert again.success and again.cache_hit

    async def test_a_pinned_mount_is_recorded_by_its_pin(self, tmp_path, bucket):
        source = "rows = len(list(raw.iterdir()))"
        session = _session(tmp_path, source, MountSpec(name="raw", uri=BUCKET, pin="2026-12"))

        assert (await CellExecutor(session).execute_cell("c1", source)).success

        (edge,) = [e for e in _lineage(session).edges if e.from_uri == BUCKET]
        assert edge.input_version == "pin:2026-12"

    async def test_the_graph_has_a_mount_leaf(self, tmp_path, bucket):
        source = f"# @mount raw {BUCKET}\nrows = len(list(raw.iterdir()))"
        session = _session(tmp_path, source)
        assert (await CellExecutor(session).execute_cell("c1", source)).success

        manager = session.get_artifact_manager()
        store = manager.artifact_store
        stored = store.get_latest_version(manager.cell_artifact_id("c1", "rows"))
        ancestors = store.graph.ancestors([store.definition_of(stored.id, stored.version)])
        leaves = [n for n in map(store.graph.get, ancestors) if n.domain == "strata/mount"]
        assert [n.payload.decode() for n in leaves] == [BUCKET]

    async def test_a_local_folder_is_an_input_once_it_names_its_dataset(self, tmp_path):
        """Its path says nothing elsewhere; the dataset it is a copy of does."""
        folder = tmp_path / "copy"
        folder.mkdir()
        (folder / "a.csv").write_text("1")
        code = "\nrows = len(list(raw.iterdir()))"
        session = _session(tmp_path, code)

        bare = f"# @mount raw {folder.as_uri()}{code}"
        assert (await CellExecutor(session).execute_cell("c1", bare)).success
        assert _mounts(_lineage(session)) == []

        named = f"# @mount raw {folder.as_uri()} doi={DOI}{code}"
        assert (await CellExecutor(session).execute_cell_rerun("c1", named)).success
        assert _mounts(_lineage(session)) == [(folder.as_uri(), DOI, True)]
        assert _mounts(_lineage(session, published=True)) == [("#private-files-1", DOI, True)]


class TestWhatIsPrivate:
    @staticmethod
    def _private(tmp_path: Path, mount: MountSpec, **scheme_defaults: str) -> bool:
        resolver = MountResolver(
            cache_dir=tmp_path,
            credential_resolver=CredentialResolver(
                {
                    "lab": {"key": "k", "secret": "s"},
                    "open": {"anon": "true"},
                    "open-gs": {"token": "anon"},
                },
                scheme_defaults=scheme_defaults,
            ),
        )
        read = mount_read(resolver, mount, mount_component(mount, "f" * 64))
        assert read is not None and read.version == f"listing:{'f' * 64}"
        return read.private

    @pytest.mark.parametrize(
        ("uri", "credential", "options", "private"),
        [
            # Read with whatever identity the machine has, which may be the lab's own.
            (BUCKET, None, {}, True),
            (BUCKET, None, {"anon": True}, False),
            (BUCKET, "lab", {}, True),
            (BUCKET, "open", {}, False),
            ("gs://open/data", "open-gs", {}, False),
            ("gs://open/data", None, {"token": "anon"}, False),
            ("gs://open/data", None, {"anon": True}, True),
            ("az://open/data", None, {"anon": True}, False),
            (BUCKET, "gone", {}, True),
        ],
    )
    def test_a_bucket_not_read_anonymously_is(self, tmp_path, uri, credential, options, private):
        mount = MountSpec(name="raw", uri=uri, credential=credential, options=options)

        assert self._private(tmp_path, mount) is private

    def test_one_read_with_the_servers_own_is(self, tmp_path):
        assert self._private(tmp_path, MountSpec(name="raw", uri=BUCKET), s3="lab") is True


class TestAPublication:
    PRIVATE = "s3://lab-unreleased/scans"

    def _lineage(self, tmp_path: Path, *, published: bool):
        manager = NotebookArtifactManager("nb", artifact_dir=tmp_path / "store")

        def store(cell: str, inputs: dict[str, str], said: dict[str, dict[str, object]]):
            return manager.store_cell_output(
                cell_id=cell,
                variable_name="x",
                blob_data=b"PNG",
                content_type="image/png",
                provenance_hash=cell * 32,
                input_versions=inputs,
                source="x = 1",
                extra_params={"mounts_read": json.dumps(said)},
            )

        first = store(
            "a1", {BUCKET: "listing:1", self.PRIVATE: "listing:2"}, {BUCKET: {"doi": DOI}}
        )
        ref = f"{first.id}@v={first.version}"
        figure = store(
            "b2",
            {BUCKET: "listing:1", self.PRIVATE: "listing:2", f"strata://artifact/{ref}": ref},
            {self.PRIVATE: {"private": True}},
        )
        lineage = ArtifactService().build_lineage(
            manager.artifact_store,
            artifact=figure,
            artifact_id=figure.id,
            version=figure.version,
            tenant_filter=None,
            max_depth=5,
            published=published,
        )
        return manager.artifact_store.publish_artifact(figure.id, figure.version), figure, lineage

    def test_two_steps_say_what_each_knows_of_one_bucket(self, tmp_path):
        _, _, lineage = self._lineage(tmp_path, published=False)

        assert _mounts(lineage) == [(BUCKET, DOI, False), (self.PRIVATE, None, True)]

    def test_the_page_and_the_crate_name_the_bucket_and_not_a_private_ones_address(self, tmp_path):
        publication, figure, lineage = self._lineage(tmp_path, published=True)

        page = render_publication(
            publication=publication,
            artifact=figure,
            lineage=lineage,
            content_type="image/png",
            image_src=None,
        )
        external = page.split("<h2>External inputs</h2>", 1)[1].split("<h2>", 1)[0]
        assert page.count(BUCKET) == external.count(BUCKET) == 1
        assert DOI in external and "address not shown" in external

        crate = build_crate(
            publication=publication,
            artifact=figure,
            lineage=lineage,
            content_type="image/png",
            payload_id="artifact.png",
            include_descriptor=True,
        )
        entities = {e["@id"]: e for e in crate["@graph"]}
        assert entities[BUCKET]["isPartOf"] == {"@id": f"https://doi.org/{DOI}"}
        assert "#private-files-1" in entities
        for said in (page, json.dumps(crate), lineage.model_dump_json()):
            assert "lab-unreleased" not in said
