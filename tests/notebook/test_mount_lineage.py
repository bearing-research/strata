"""The buckets a cell reads through ``@mount`` are inputs of what it stores."""

from __future__ import annotations

import json
import os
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
from strata.notebook.mounts import (
    MountRead,
    MountResolver,
    by_address,
    mount_component,
    mount_read,
)
from strata.notebook.parser import parse_notebook
from strata.notebook.session import NotebookSession
from strata.notebook.writer import (
    add_cell_to_notebook,
    create_notebook,
    update_notebook_mounts,
    write_cell,
)
from strata.services.artifact import ArtifactService, BuildMetadata, _leaf_node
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
    @pytest.mark.parametrize(
        ("written", "kept"),
        [(DOI, DOI), (f"https://doi.org/{DOI}", DOI), (f"doi:{DOI}", DOI), ("", None)],
    )
    def test_notebook_toml_takes_the_same_forms(self, written, kept):
        assert MountSpec(name="raw", uri=BUCKET, doi=written).doi == kept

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
        # Read with whatever identity this machine has, so not known to be public.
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


class TestWhatIsPublic:
    @pytest.fixture(autouse=True)
    def _no_redirects(self, monkeypatch):
        for name in list(os.environ):
            if name.startswith(("AWS_ENDPOINT_URL", "STORAGE_EMULATOR_HOST", "AZURE_STORAGE_")):
                monkeypatch.delenv(name)

    @staticmethod
    def _public(
        tmp_path: Path, mount: MountSpec, *, on_worker: bool = False, **scheme_defaults: str
    ) -> bool:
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
        read = mount_read(resolver, mount, mount_component(mount, "f" * 64), on_worker=on_worker)
        assert read is not None and read.version == f"listing:{'f' * 64}"
        return read.public

    @pytest.mark.parametrize(
        ("uri", "credential", "options", "public"),
        [
            # Read with whatever identity the machine has, which may be the lab's own.
            (BUCKET, None, {}, False),
            (BUCKET, None, {"anon": True}, True),
            (BUCKET, "lab", {}, False),
            (BUCKET, "open", {}, True),
            (BUCKET, "gone", {}, False),
            # Another store's bucket of that name.
            (BUCKET, None, {"anon": True, "endpoint_url": "http://minio.lab:9000"}, False),
            (BUCKET, None, {"anon": True, "client_kwargs": {"endpoint_url": "x"}}, False),
            ("gs://open/data", "open-gs", {}, True),
            ("gs://open/data", None, {"token": "anon"}, True),
            ("gs://open/data", None, {"anon": True}, False),
            ("az://open/data", None, {"anon": True, "account_name": "open"}, True),
            # adlfs signs with a key it has, whatever ``anon`` says.
            ("az://open/data", None, {"anon": True, "account_key": "k"}, False),
        ],
    )
    def test_a_bucket_read_anonymously_from_its_own_service_is(
        self, tmp_path, uri, credential, options, public
    ):
        mount = MountSpec(name="raw", uri=uri, credential=credential, options=options)

        assert self._public(tmp_path, mount) is public

    @pytest.mark.parametrize(
        ("uri", "variable"),
        [
            (BUCKET, "AWS_ENDPOINT_URL_S3"),
            ("az://open/data", "AZURE_STORAGE_ACCOUNT_KEY"),
        ],
    )
    def test_the_environment_can_make_it_another_read(self, tmp_path, monkeypatch, uri, variable):
        mount = MountSpec(name="raw", uri=uri, options={"anon": True})
        assert self._public(tmp_path, mount) is True

        monkeypatch.setenv(variable, "x")

        assert self._public(tmp_path, mount) is False

    def test_a_worker_has_defaults_of_its_own(self, tmp_path):
        """The server's default is not what it reads with; a named credential is by name."""
        plain = MountSpec(name="raw", uri=BUCKET)
        named = MountSpec(name="raw", uri=BUCKET, credential="open")

        assert self._public(tmp_path, plain, s3="open") is True
        assert self._public(tmp_path, plain, s3="open", on_worker=True) is False
        assert self._public(tmp_path, named, on_worker=True) is True

    def test_one_address_mounted_twice_is_one_input(self):
        first = MountRead(uri=BUCKET, version="listing:1", doi=None, public=True)
        second = MountRead(uri=BUCKET, version="listing:1", doi=DOI, public=False)

        merged = MountRead(uri=BUCKET, version="listing:1", doi=DOI, public=False)
        assert by_address([first, None, second]) == {BUCKET: merged}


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
                extra_params={"mounts_read": json.dumps(said)} if said else {},
            )

        first = store(
            "a1",
            {BUCKET: "listing:1", self.PRIVATE: "listing:2"},
            {BUCKET: {"doi": DOI, "public": True}},
        )
        ref = f"{first.id}@v={first.version}"
        figure = store(
            "b2",
            {BUCKET: "listing:1", self.PRIVATE: "listing:2", f"strata://artifact/{ref}": ref},
            {BUCKET: {"public": True}},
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

    def test_a_record_that_says_nothing_of_a_mount_is_no_licence_to_name_it(self):
        """A checkpoint's, or one filled in from an older copy."""
        node = _leaf_node(self.PRIVATE, "listing:1", BuildMetadata())

        assert (node.type, node.private) == ("mount", True)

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
