"""Unit tests for ``BuildService.assemble_manifest``: no server.

Signing is stubbed but for the wire-shape test; these cover resolving input URIs to
``(artifact_id, version)`` (a name at the version admission recorded), raising on an
unresolvable input, the executor metadata, and each input's stored size.
"""

from types import SimpleNamespace

import pytest

from strata.services.build import _resolve_to_artifact_version, build_service


class _FakeStore:
    def __init__(self, names=None):
        self._names = names or {}  # name -> (id, version)

    def resolve_name(self, name, *, tenant=None):
        hit = self._names.get(name)
        return SimpleNamespace(id=hit[0], version=hit[1]) if hit else None

    def get_artifact(self, artifact_id, version):
        return None


def _build(**kw):
    return SimpleNamespace(
        build_id="b1",
        artifact_id="OUT",
        version=2,
        executor_ref="duckdb_sql@v1",
        params={"sql": "select 1"},
        tenant_id="t1",
        **kw,
    )


@pytest.fixture
def captured_manifest():
    """A stub signer exposing ``.signer`` and the captured ``generate_build_manifest`` kwargs as
    ``.calls``.
    """
    calls: dict = {}

    class _FakeSigner:
        def generate_build_manifest(self, **kwargs):
            calls.update(kwargs)
            return SimpleNamespace(
                to_dict=lambda: {"ok": True, "n_inputs": len(kwargs["input_artifacts"])}
            )

    return SimpleNamespace(signer=_FakeSigner(), calls=calls)


def test_resolve_artifact_and_name_uris():
    store = _FakeStore(names={"champion": ("A", 7)})
    assert _resolve_to_artifact_version("strata://artifact/X@v=3", store) == ("X", 3)
    assert _resolve_to_artifact_version("strata://name/champion", store) == ("A", 7)
    assert _resolve_to_artifact_version("strata://name/missing", store) is None
    assert _resolve_to_artifact_version("s3://bucket/t", store) is None


def test_assemble_manifest_resolves_inputs_and_builds_metadata(captured_manifest):
    store = _FakeStore(names={"champ": ("A", 7)})
    build = _build(input_uris=["strata://artifact/X@v=3", "strata://name/champ"])

    result = build_service.assemble_manifest(
        store,
        signer=captured_manifest.signer,
        build=build,
        base_url="http://host",
        max_output_bytes=1000,
        url_expiry_seconds=60.0,
    )

    assert result == {"ok": True, "n_inputs": 2}
    assert captured_manifest.calls["input_artifacts"] == [("X", 3), ("A", 7)]
    assert captured_manifest.calls["metadata"] == {
        "build_id": "b1",
        "artifact_id": "OUT",
        "version": 2,
        "executor_ref": "duckdb_sql@v1",
        "params": {"sql": "select 1"},
    }
    assert captured_manifest.calls["base_url"] == "http://host"


def test_assemble_manifest_reads_a_name_at_the_version_admission_recorded(
    captured_manifest, tmp_path
):
    """A name moved after admission: the executor still gets the bytes the provenance hashed."""
    from vestigo.store import ArtifactStore

    store = ArtifactStore(tmp_path / "artifacts")
    for version in (1, 2):
        store.create_artifact("A", f"prov-a{version}")
        store.write_blob("A", version, b"x")
        store.finalize_artifact("A", version, "{}", 1, 1)
    store.set_name("champ", "A", 1)
    # The build's output, OUT@v=2 (see _build), admitted while champ named A@v=1.
    store.create_artifact("OUT", "prov-earlier")
    store.create_artifact("OUT", "prov-out", input_versions={"strata://name/champ": "A@v=1"})
    store.set_name("champ", "A", 2)

    build_service.assemble_manifest(
        store,
        signer=captured_manifest.signer,
        build=_build(input_uris=["strata://name/champ"]),
        base_url="http://host",
        max_output_bytes=1,
        url_expiry_seconds=1.0,
    )

    assert captured_manifest.calls["input_artifacts"] == [("A", 1)]


def test_a_manifest_input_carries_its_stored_size_and_an_unknown_one_none(tmp_path):
    """A core build's inputs carry the store's recorded sizes, the shape the notebook sends;
    a version still being written has none, so the field is left out."""
    from vestigo.store import ArtifactStore

    from strata.transforms.signed_urls import URLSigner

    store = ArtifactStore(tmp_path / "artifacts")
    store.create_artifact("A", "prov-a")
    store.write_blob("A", 1, b"x")
    store.finalize_artifact("A", 1, "{}", 1, 4321, content_sha256="ab" * 32)
    store.create_artifact("B", "prov-b")  # still building: no size recorded
    store.create_artifact("OUT", "prov-earlier")
    store.create_artifact("OUT", "prov-out")

    manifest = build_service.assemble_manifest(
        store,
        signer=URLSigner(b"test-secret-key-12345678901234"),
        build=_build(input_uris=["strata://artifact/A@v=1", "strata://artifact/B@v=1"]),
        base_url="http://host",
        max_output_bytes=1,
        url_expiry_seconds=60.0,
    )

    first, second = manifest["inputs"]
    assert (first["artifact_id"], first["size_bytes"]) == ("A", 4321)
    assert first["sha256"] == "ab" * 32
    assert second["artifact_id"] == "B"
    assert "size_bytes" not in second and "sha256" not in second


def test_assemble_manifest_raises_valueerror_on_unresolvable_input(captured_manifest):
    store = _FakeStore()
    build = _build(input_uris=["strata://name/nope"])

    with pytest.raises(ValueError, match="Cannot resolve input artifact"):
        build_service.assemble_manifest(
            store,
            signer=captured_manifest.signer,
            build=build,
            base_url="http://host",
            max_output_bytes=1,
            url_expiry_seconds=1.0,
        )


def test_assemble_manifest_handles_no_inputs(captured_manifest):
    build = _build(input_uris=None)
    build_service.assemble_manifest(
        _FakeStore(),
        signer=captured_manifest.signer,
        build=build,
        base_url="http://host",
        max_output_bytes=1,
        url_expiry_seconds=1.0,
    )
    assert captured_manifest.calls["input_artifacts"] == []


def _state(**kw):
    base = dict(error_message=None, completed=False, started=False, artifact_state=None)
    base.update(kw)
    return build_service.derive_build_state(**base)


def test_derive_build_state_precedence():
    assert _state() == "pending"
    assert _state(started=True) == "building"
    assert _state(completed=True) == "ready"
    assert _state(artifact_state="ready") == "ready"
    # Failure wins over everything, incl. a ready artifact or completed stream.
    assert _state(error_message="boom", artifact_state="ready") == "failed"
    assert _state(artifact_state="failed", completed=True) == "failed"
    assert _state(error_message="boom", started=True, completed=True) == "failed"
