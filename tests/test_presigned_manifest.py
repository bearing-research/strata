"""Build manifests use object-store URLs where the blob store can sign them."""

from __future__ import annotations

from types import SimpleNamespace

from vestigo.store import ArtifactStore

from strata.transforms.signed_urls import URLSigner

BASE = "https://strata.example"


class _PresigningStore:
    def presign_get(self, artifact_id, version, ttl_seconds):
        return f"https://bucket.s3.example/{artifact_id}@v={version}?sig=get"

    def presign_post(self, artifact_id, version, max_bytes, ttl_seconds):
        return "https://bucket.s3.example", {"key": f"{artifact_id}@v={version}", "policy": "p"}


class _LocalStore:
    def presign_get(self, artifact_id, version, ttl_seconds):
        return None

    def presign_post(self, artifact_id, version, max_bytes, ttl_seconds):
        return None

    def presign_put(self, artifact_id, version, ttl_seconds):
        return None


class _PutOnlyStore(_LocalStore):
    """Azure: SAS URLs, and no form upload."""

    def presign_get(self, artifact_id, version, ttl_seconds):
        return f"https://acct.blob.example/c/{artifact_id}@v={version}?sp=r"

    def presign_put(self, artifact_id, version, ttl_seconds):
        return (
            f"https://acct.blob.example/c/{artifact_id}@v={version}?sp=cw",
            {"x-ms-blob-type": "BlockBlob"},
        )


def _ledger(blob_store):
    """An artifact store whose versions read their own keys."""
    return SimpleNamespace(blob_store=blob_store, _blob_key=lambda artifact_id, v: (artifact_id, v))


def _manifest(presign_from, inputs=(("in", 1),)):
    return (
        URLSigner(b"s" * 32)
        .generate_build_manifest(
            base_url=BASE,
            build_id="b1",
            metadata={"artifact_id": "out", "version": 3},
            input_artifacts=list(inputs),
            max_output_bytes=1024,
            presign_from=presign_from,
        )
        .to_dict()
    )


def test_a_presigning_store_puts_object_store_urls_in_the_manifest():
    manifest = _manifest(_ledger(_PresigningStore()))

    assert manifest["inputs"][0]["url"] == "https://bucket.s3.example/in@v=1?sig=get"
    assert manifest["output"]["url"] == "https://bucket.s3.example"
    assert manifest["output"]["fields"] == {"key": "out@v=3", "policy": "p"}
    assert manifest["output"]["max_bytes"] == 1024
    # Finalize stays a Strata route: it is where the server publishes.
    assert manifest["finalize_url"].startswith(f"{BASE}/v1/builds/b1/finalize")


def test_a_store_that_cannot_sign_keeps_the_strata_routes_and_the_old_wire_shape():
    for presign_from in (None, _ledger(_LocalStore())):
        manifest = _manifest(presign_from)

        assert manifest["inputs"][0]["url"].startswith(f"{BASE}/v1/artifacts/download")
        assert manifest["output"]["url"].startswith(f"{BASE}/v1/artifacts/upload")
        assert manifest["output"]["method"] == "POST"
        assert "fields" not in manifest["output"]
        assert "headers" not in manifest["output"]


def test_a_store_without_form_uploads_hands_out_a_put():
    manifest = _manifest(_ledger(_PutOnlyStore()))

    assert manifest["inputs"][0]["url"] == "https://acct.blob.example/c/in@v=1?sp=r"
    assert manifest["output"]["url"] == "https://acct.blob.example/c/out@v=3?sp=cw"
    assert manifest["output"]["method"] == "PUT"
    assert manifest["output"]["headers"] == {"x-ms-blob-type": "BlockBlob"}
    assert "fields" not in manifest["output"]


def test_an_input_sharing_another_versions_bytes_is_presigned_where_they_are(tmp_path):
    """Its own key was deleted when it took the other's bytes (vestigo's ``blob_of``)."""
    store = ArtifactStore(tmp_path)
    for artifact_id in ("first", "again"):
        store.create_artifact(artifact_id, f"prov-{artifact_id}")
        store.write_blob(artifact_id, 1, b"same bytes")
        store.finalize_artifact(artifact_id, 1, "{}", 1, len(b"same bytes"))
    assert store.blob_store.read_blob("again", 1) is None

    manifest = _manifest(
        SimpleNamespace(blob_store=_PresigningStore(), _blob_key=store._blob_key),
        inputs=[("again", 1)],
    )

    assert manifest["inputs"][0]["url"] == "https://bucket.s3.example/first@v=1?sig=get"
