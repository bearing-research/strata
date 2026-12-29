"""Artifact CRUD plus the personal-mode upload/finalize routes.

Handlers take an already-gated store and tenant filter from the typed
dependencies. The ACL helpers stay in ``server.py`` and are lazy-imported
in-body; the signed-transport upload/finalize routes live in ``builds.py``.
"""

from __future__ import annotations

import functools
import hashlib
import json
import os
import re
import tempfile
import uuid
from dataclasses import replace
from pathlib import Path
from typing import Annotated, BinaryIO, NamedTuple

import anyio.to_thread
import pyarrow as pa
import pyarrow.ipc as ipc
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi import Path as FastPath
from pydantic import BaseModel
from starlette.datastructures import UploadFile
from starlette.types import Message
from vestigo.blob_store import BLOB_STREAM_CHUNK_BYTES
from vestigo.store import (
    IMPORT_STAGING_TTL_SECONDS,
    ArtifactIdTaken,
    ArtifactImportConflict,
    ArtifactImportInProgress,
    ArtifactStore,
    ArtifactVersion,
    ImportStagingLost,
    reject_unsafe_artifact_id,
)

from strata.api.dependencies import (
    CurrentPrincipal,
    CurrentTenant,
    PersonalModeStore,
    ReadStore,
    WriteStore,
    store_for_scope,
)
from strata.api.remote_registry import quoted, relay, remote_registry
from strata.api.served_bytes import BlobResponse, data_headers
from strata.artifact.retention import requirements
from strata.artifact.transfer import NOTHING_STAGED_HEADER, PROMOTION_TAG
from strata.services.artifact import artifact_service
from strata.types import (
    PROVENANCE_MISS_HEADER,
    ArtifactDependentsResponse,
    ArtifactFolderResponse,
    ArtifactInfoResponse,
    ArtifactLineageResponse,
    ArtifactProvenanceMatchResponse,
    FolderFile,
    Principal,
    PutArtifactResponse,
    UploadFinalizeRequest,
    UploadFinalizeResponse,
)

router = APIRouter(tags=["artifacts"])


# Metadata is read whole, so it gets a limit of its own far below max_upload_bytes.
_MAX_METADATA_BYTES = 16 * 1024 * 1024


def _upload_too_large(limit: int, what: str = "max_upload_bytes") -> HTTPException:
    return HTTPException(status_code=413, detail=f"Request body exceeds {what} ({limit} bytes)")


def _capped(request: Request, *, metadata_only: bool = False) -> Request:
    """*request* with its body refused (413) past ``max_upload_bytes``, or past the
    metadata limit for a body that is only metadata.

    The count runs as the body arrives, so a chunked body with no Content-Length is held to it.
    """
    from strata.server import get_state

    max_upload = get_state().config.max_upload_bytes
    # Whichever is lower: an operator's small max_upload_bytes still binds metadata.
    if metadata_only and _MAX_METADATA_BYTES < max_upload:
        limit, what = _MAX_METADATA_BYTES, "the metadata limit"
    else:
        limit, what = max_upload, "max_upload_bytes"
    declared = request.headers.get("content-length", "")
    if declared.isdigit() and int(declared) > limit:
        raise _upload_too_large(limit, what)
    received = 0

    async def receive() -> Message:
        nonlocal received
        message = await request.receive()
        if message["type"] == "http.request":
            received += len(message.get("body", b""))
            if received > limit:
                raise _upload_too_large(limit, what)
        return message

    return Request(request.scope, receive)


async def _read_metadata(part: UploadFile) -> bytes:
    """A form's ``metadata`` part, refused (413) past the metadata limit."""
    content = await part.read(_MAX_METADATA_BYTES + 1)
    if len(content) > _MAX_METADATA_BYTES:
        raise _upload_too_large(_MAX_METADATA_BYTES, "the metadata limit")
    return content


def _spool_upload(source: BinaryIO, dest: Path) -> tuple[str, int]:
    """Copy an uploaded part to *dest* in chunks, returning its sha256 and size."""
    hasher = hashlib.sha256()
    size = 0
    source.seek(0)
    with open(dest, "wb") as out:
        while chunk := source.read(BLOB_STREAM_CHUNK_BYTES):
            hasher.update(chunk)
            size += len(chunk)
            out.write(chunk)
    return hasher.hexdigest(), size


def _arrow_stream_shape(path: Path) -> tuple[str, int]:
    """The schema and row count of the one Arrow IPC stream in *path*, read through a memory map.

    Trailing bytes (concatenated streams) are refused: every standard reader downstream would
    silently drop them.
    """
    with pa.memory_map(str(path)) as source:
        reader = ipc.open_stream(source)
        row_count = sum(batch.num_rows for batch in reader)
        trailing = source.size() - source.tell()
        if trailing:
            raise ValueError(f"{trailing} trailing bytes after stream end (concatenated streams?)")
        return reader.schema.to_string(), row_count


@router.put("/v1/artifacts", response_model=PutArtifactResponse)
async def put_artifact(request: Request, store: WriteStore, principal: CurrentPrincipal):
    """Upload and persist a locally computed artifact with provenance tracking.

    Accepts a JSON body (inputs, transform, data, name) or multipart (``metadata``
    JSON plus ``data`` Arrow IPC bytes). An existing artifact with the same
    provenance hash is returned with ``hit=True`` and nothing is stored.
    """
    with tempfile.TemporaryDirectory(prefix="strata_put_") as workdir:
        return await _put_artifact(request, store, principal, Path(workdir) / "data")


def _json_data_to_arrow_file(data: object, data_path: Path) -> tuple[str, int, str, int]:
    """Write a JSON body's ``data`` to *data_path* as Arrow IPC.

    Returns ``(content_sha256, byte_size, schema_json, row_count)``; off the loop, since the
    conversion and encode are as slow as the body is large.
    """
    import json as json_module

    try:
        if isinstance(data, dict) and all(isinstance(v, list) for v in data.values()):
            table = pa.Table.from_pydict(data)
        else:
            # Non-columnar: store as a single JSON column.
            table = pa.Table.from_pydict({"data": [json_module.dumps(data)]})
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Failed to convert data to Arrow: {e}")

    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    arrow_bytes = sink.getvalue().to_pybytes()
    data_path.write_bytes(arrow_bytes)
    return (
        hashlib.sha256(arrow_bytes).hexdigest(),
        len(arrow_bytes),
        table.schema.to_string(),
        table.num_rows,
    )


async def _put_artifact(
    request: Request, store: ArtifactStore, principal: Principal | None, data_path: Path
) -> PutArtifactResponse:
    """The PUT route's body, with a path to hold the uploaded bytes."""
    import json as json_module

    content_type = request.headers.get("content-type", "")

    if "multipart/form-data" in content_type:
        # Multipart: metadata JSON + Arrow IPC data
        async with _capped(request).form() as form:
            metadata_file = form.get("metadata")
            if metadata_file is None:
                raise HTTPException(
                    status_code=400,
                    detail="Missing 'metadata' field in multipart request",
                )
            if isinstance(metadata_file, str):
                raise HTTPException(
                    status_code=400,
                    detail="'metadata' field must be a file, not form data",
                )
            metadata_content = await _read_metadata(metadata_file)
            try:
                metadata = json_module.loads(metadata_content)
            except json_module.JSONDecodeError as e:
                raise HTTPException(status_code=400, detail=f"Invalid metadata JSON: {e}")

            inputs = metadata.get("inputs", [])
            transform_dict = metadata.get("transform", {})
            artifact_name = metadata.get("name")

            data_file = form.get("data")
            if data_file is None:
                raise HTTPException(
                    status_code=400, detail="Missing 'data' field in multipart request"
                )
            if isinstance(data_file, str):
                raise HTTPException(
                    status_code=400,
                    detail="'data' field must be a file, not form data",
                )
            content_sha256, byte_size = await anyio.to_thread.run_sync(
                _spool_upload, data_file.file, data_path
            )
            try:
                schema_json, row_count = await anyio.to_thread.run_sync(
                    _arrow_stream_shape, data_path
                )
            except Exception as e:
                raise HTTPException(status_code=400, detail=f"Invalid Arrow IPC data: {e}")

    else:
        # JSON body (legacy format). Parsed whole in memory, so held to the metadata limit;
        # larger data goes as multipart Arrow IPC, which streams to disk.
        try:
            body = await _capped(request, metadata_only=True).json()
        except json_module.JSONDecodeError as e:
            raise HTTPException(status_code=400, detail=f"Invalid JSON: {e}")

        inputs = body.get("inputs", [])
        transform_dict = body.get("transform", {})
        artifact_name = body.get("name")
        data = body.get("data")

        if data is None:
            raise HTTPException(status_code=400, detail="Missing 'data' field")

        content_sha256, byte_size, schema_json, row_count = await anyio.to_thread.run_sync(
            _json_data_to_arrow_file, data, data_path
        )

    executor = transform_dict.get("executor")
    if not executor:
        raise HTTPException(status_code=400, detail="Missing 'executor' in transform")
    params = transform_dict.get("params", {})

    return await anyio.to_thread.run_sync(
        functools.partial(
            _store_put,
            store,
            principal,
            inputs=inputs,
            executor=executor,
            params=params,
            artifact_name=artifact_name,
            data_path=data_path,
            content_sha256=content_sha256,
            byte_size=byte_size,
            schema_json=schema_json,
            row_count=row_count,
        )
    )


def _store_put(
    store: ArtifactStore,
    principal: Principal | None,
    *,
    inputs: list[str],
    executor: str,
    params: dict,
    artifact_name: str | None,
    data_path: Path,
    content_sha256: str,
    byte_size: int,
    schema_json: str,
    row_count: int,
) -> PutArtifactResponse:
    """The PUT route's store work, in one thread: none of it may run on the loop."""
    # Resolve the tenant from the principal, as materialize does: get_tenant_id() defaults to
    # "_default", which the name routes (None) can never address.
    tenant_id = principal.tenant if principal else None

    input_versions: dict[str, str] = {}
    for input_uri in inputs:
        try:
            if input_uri.startswith("strata://artifact/"):
                match = re.match(r"^strata://artifact/([^@]+)@v=(\d+)$", input_uri)
                if match:
                    input_versions[input_uri] = f"{match.group(1)}@v={match.group(2)}"
                else:
                    input_versions[input_uri] = input_uri
            elif input_uri.startswith("strata://name/"):
                name = input_uri[len("strata://name/") :]
                resolved = store.resolve_name(name, tenant=tenant_id)
                if resolved:
                    input_versions[input_uri] = f"{resolved.id}@v={resolved.version}"
                else:
                    input_versions[input_uri] = input_uri
            else:
                # Table or unknown URI: the URI stands in for its version.
                input_versions[input_uri] = input_uri
        except Exception:
            input_versions[input_uri] = input_uri

    from vestigo.provenance import TransformSpec as ArtifactTransformSpec
    from vestigo.provenance import compute_provenance_hash

    artifact_transform = ArtifactTransformSpec(
        executor=executor,
        params=params,
        inputs=inputs,
    )

    input_hashes = [f"{uri}:{ver}" for uri, ver in sorted(input_versions.items())]
    provenance_hash = compute_provenance_hash(input_hashes, artifact_transform)

    # Found and named in one commit: a refresh superseding the hit in between cannot leave
    # the name unwritten.
    if artifact_name:
        existing = store.find_ready_and_set_name(provenance_hash, artifact_name, tenant=tenant_id)
    else:
        existing = store.find_by_provenance(provenance_hash, tenant=tenant_id)
    if existing is not None:
        return PutArtifactResponse(
            artifact_uri=f"strata://artifact/{existing.id}@v={existing.version}",
            hit=True,
            byte_size=existing.byte_size or 0,
            name_uri=f"strata://name/{artifact_name}" if artifact_name else None,
        )

    artifact_id = str(uuid.uuid4())
    version = store.create_artifact(
        artifact_id=artifact_id,
        provenance_hash=provenance_hash,
        transform_spec=artifact_transform,
        input_versions=input_versions,
        tenant=tenant_id,
        # A shared store hands out results you did not compute, so who did is part of the result.
        principal=principal.id if principal else None,
        minted=True,
    )

    store.publish_blob_from_path(artifact_id, version, data_path)

    # One commit: a reader never sees the upload ready without its name, and a name that cannot
    # be written fails the upload rather than leaving it ready and unnamed.
    finalized_artifact = store.finalize_and_set_name(
        artifact_id=artifact_id,
        version=version,
        schema_json=schema_json,
        row_count=row_count,
        byte_size=byte_size,
        name=artifact_name,
        tenant=tenant_id,
        content_sha256=content_sha256,
    )
    if finalized_artifact is None:
        raise HTTPException(status_code=500, detail="Failed to finalize artifact")

    return PutArtifactResponse(
        artifact_uri=f"strata://artifact/{finalized_artifact.id}@v={finalized_artifact.version}",
        hit=finalized_artifact.id != artifact_id or finalized_artifact.version != version,
        byte_size=finalized_artifact.byte_size or byte_size,
        name_uri=f"strata://name/{artifact_name}" if artifact_name else None,
    )


@router.get("/v1/artifacts/{artifact_id}/v/{version}", response_model=ArtifactInfoResponse)
def get_artifact_info(
    artifact_id: str, version: int, store: ReadStore, tenant_filter: CurrentTenant
):
    """Get artifact metadata.

    Available in service mode, gated by tenant and the table ACL of the artifact's inputs.
    """
    from strata.server import _authorize_artifact_read, _ensure_artifact_access

    artifact = _ensure_artifact_access(
        store.get_artifact(artifact_id, version),
        tenant_filter,
    )
    _authorize_artifact_read(artifact, store)

    return ArtifactInfoResponse(
        artifact_id=artifact.id,
        version=artifact.version,
        state=artifact.state,
        arrow_schema=artifact.schema_json,
        row_count=artifact.row_count,
        byte_size=artifact.byte_size,
        created_at=artifact.created_at or 0,
        content_sha256=artifact.content_sha256,
        provenance_hash=artifact.provenance_hash,
        transform_spec=artifact.transform_spec,
        input_versions=artifact.input_versions,
    )


@router.put("/v1/artifacts/import/blobs/{content_sha256}", status_code=201)
async def stage_import_blob_route(
    request: Request,
    store: WriteStore,
    principal: CurrentPrincipal,
    content_sha256: str = FastPath(pattern="^[0-9a-f]{64}$"),
):
    """Upload the bytes of an artifact about to be imported, ahead of its record.

    The body is streamed to disk and checked against the digest in the path, so a
    201 means these are exactly those bytes. Only the caller's tenant can import them.
    """
    tenant_id = principal.tenant if principal else None
    with tempfile.TemporaryDirectory(prefix="strata_import_") as workdir:
        staged = Path(workdir) / "blob"
        hasher = hashlib.sha256()
        byte_size = 0
        with open(staged, "wb") as out:
            async for chunk in _capped(request).stream():
                hasher.update(chunk)
                byte_size += len(chunk)
                out.write(chunk)
        received = hasher.hexdigest()
        if received != content_sha256:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"Uploaded bytes do not match the digest in the path "
                    f"(path {content_sha256[:12]}…, received {received[:12]}…)"
                ),
            )
        try:
            await anyio.to_thread.run_sync(
                store.stage_import_blob, tenant_id, content_sha256, staged, byte_size
            )
        except ImportStagingLost as exc:
            # Only a staging older than the TTL is dropped: storing the bytes took that
            # long, and a second upload would likely too.
            raise HTTPException(
                status_code=503,
                detail=(
                    f"{exc}: storing the bytes took longer than the "
                    f"{IMPORT_STAGING_TTL_SECONDS / 3600:g} h an upload is held"
                ),
            ) from exc
    return {"content_sha256": content_sha256, "byte_size": byte_size}


def _copy_staged_blob(store: ArtifactStore, tenant: str | None, digest: str, dest: Path) -> bool:
    """Copy bytes the caller staged under *digest* to *dest*; False if none.

    Checked against *digest* again: another import's release of the staging ends this read,
    and the bytes it cut short are as good as none.
    """
    reader_cm = store.open_staged_import(tenant, digest)
    if reader_cm is None:
        return False
    hasher = hashlib.sha256()
    with reader_cm as reader, open(dest, "wb") as out:
        while chunk := reader.read(BLOB_STREAM_CHUNK_BYTES):
            hasher.update(chunk)
            out.write(chunk)
    if hasher.hexdigest() != digest:
        dest.unlink()
        return False
    return True


def _is_json_object(value: object) -> bool:
    """Whether *value* is a string holding a JSON object, as ``transform_spec`` and edges are."""
    if not isinstance(value, str):
        return False
    try:
        return isinstance(json.loads(value), dict)
    except json.JSONDecodeError:
        return False


@router.post("/v1/artifacts/import")
async def import_artifact_route(
    request: Request,
    store: WriteStore,
    principal: CurrentPrincipal,
    remap: bool = False,
):
    """Copy one artifact version into this store, keeping its id and version.

    Versions must survive because lineage edges name ``id@v=N``. Importing
    ancestors first is the caller's job, and the caller must rewrite later edges
    from the returned ref: a record may resolve onto an existing row with the same
    provenance hash, or, with ``remap``, land under a fresh id when another tenant
    holds that version.

    Idempotent by completeness: a record already here but missing bytes or lineage
    is completed. The caller's tenant is always stamped on the row. A JSON body is
    the record alone (bytes staged via ``PUT /v1/artifacts/import/blobs/{content_sha256}``);
    a multipart body carries ``metadata`` and ``data``.
    """
    with tempfile.TemporaryDirectory(prefix="strata_import_") as workdir:
        return await _import_artifact(request, store, principal, remap, Path(workdir))


async def _import_artifact(
    request: Request,
    store: ArtifactStore,
    principal: Principal | None,
    remap: bool,
    workdir: Path,
) -> dict:
    """The import route's body, with a directory to stage a copied blob in."""
    import json as json_module

    tenant_id = principal.tenant if principal else None
    staged = request.headers.get("content-type", "").startswith("application/json")
    blob: Path | None = None
    received_digest: str | None = None
    if staged:
        try:
            metadata = await _capped(request, metadata_only=True).json()
        except (json_module.JSONDecodeError, UnicodeDecodeError) as exc:
            raise HTTPException(status_code=400, detail=f"Invalid JSON body: {exc}")
        if not isinstance(metadata, dict):
            raise HTTPException(status_code=400, detail="The body must be a JSON object")
    else:
        async with _capped(request).form() as form:
            metadata_file = form.get("metadata")
            data_file = form.get("data")
            if metadata_file is None or isinstance(metadata_file, str):
                raise HTTPException(status_code=400, detail="Missing 'metadata' file field")

            try:
                metadata = json_module.loads(await _read_metadata(metadata_file))
            except json_module.JSONDecodeError as exc:
                raise HTTPException(status_code=400, detail=f"Invalid metadata JSON: {exc}")
            if not isinstance(metadata, dict):
                raise HTTPException(status_code=400, detail="Metadata must be a JSON object")
            if data_file is not None and not isinstance(data_file, str):
                blob = workdir / "blob"
                received_digest, _ = await anyio.to_thread.run_sync(
                    _spool_upload, data_file.file, blob
                )

    artifact_id = str(metadata.get("id") or "").strip()
    if not artifact_id:
        raise HTTPException(status_code=400, detail="Metadata is missing 'id'")
    try:
        # The id is the caller's, and it becomes a blob key.
        reject_unsafe_artifact_id(artifact_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    try:
        version = int(metadata.get("version"))
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Metadata 'version' must be an integer")
    if version < 1:
        # Versions start at 1, and staged uploads wait under version 0.
        raise HTTPException(status_code=400, detail="Metadata 'version' must be 1 or more")
    provenance_hash = str(metadata.get("provenance_hash") or "").strip()
    if not provenance_hash:
        raise HTTPException(status_code=400, detail="Metadata is missing 'provenance_hash'")
    # The row keeps the source's creation time (see import_artifact), and the
    # column is NOT NULL: a record without it reached the database and came
    # back as a 500 from the constraint.
    try:
        created_at = float(metadata["created_at"])
    except (KeyError, TypeError, ValueError):
        raise HTTPException(
            status_code=400,
            detail="Metadata 'created_at' must be the source's creation time, in epoch seconds",
        )
    # The record is stored as sent, and a string byte_size broke every later sweep.
    for field in ("row_count", "byte_size"):
        value = metadata.get(field)
        if value is not None and (type(value) is not int or value < 0):
            raise HTTPException(
                status_code=400, detail=f"Metadata '{field}' must be a non-negative integer"
            )
    for field in ("schema_json", "principal"):
        if not isinstance(metadata.get(field), str | None):
            raise HTTPException(status_code=400, detail=f"Metadata '{field}' must be a string")
    for field in ("transform_spec", "input_versions"):
        if metadata.get(field) is not None and not _is_json_object(metadata[field]):
            raise HTTPException(
                status_code=400,
                detail=f"Metadata '{field}' must be a JSON object encoded as a string",
            )
    state = metadata.get("state") or "ready"
    if state not in ("ready", "superseded"):
        raise HTTPException(
            status_code=400, detail="Metadata 'state' must be 'ready' or 'superseded'"
        )

    declared_digest = str(metadata.get("content_sha256") or "").strip()
    if staged:
        if not re.fullmatch(r"[0-9a-f]{64}", declared_digest):
            raise HTTPException(
                status_code=400,
                detail="A JSON import names its bytes by 'content_sha256' (64 hex digits)",
            )
        copied = workdir / "blob"
        if await anyio.to_thread.run_sync(
            _copy_staged_blob, store, tenant_id, declared_digest, copied
        ):
            # Checked against this digest when it was uploaded.
            blob = copied
    elif declared_digest and received_digest is not None:
        # Verified before anything is written. The digest is the caller's claim
        # about its own bytes, and an import that stored bytes contradicting it
        # would publish a page whose verify step fails against a record this
        # store vouched for.
        if received_digest != declared_digest:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"Uploaded bytes do not match the declared digest "
                    f"(declared {declared_digest[:12]}…, received {received_digest[:12]}…)"
                ),
            )

    record = ArtifactVersion(
        id=artifact_id,
        version=version,
        state=state,
        provenance_hash=provenance_hash,
        schema_json=metadata.get("schema_json"),
        row_count=metadata.get("row_count"),
        byte_size=metadata.get("byte_size"),
        created_at=created_at,
        transform_spec=metadata.get("transform_spec"),
        input_versions=metadata.get("input_versions"),
        tenant=tenant_id,
        principal=metadata.get("principal"),
        content_sha256=declared_digest or received_digest,
    )

    return await anyio.to_thread.run_sync(
        functools.partial(
            _land_import,
            store,
            record,
            remap=remap,
            staged=staged,
            blob=blob,
            declared_digest=declared_digest,
        )
    )


def _same_folder(ours: bytes | None, theirs: bytes) -> bool:
    """Whether two folder manifests hold the same files, whatever ids each store gave them."""

    def digests(manifest: bytes) -> dict[str, str]:
        return {rel: entry["sha256"] for rel, entry in json.loads(manifest)["files"].items()}

    try:
        return ours is not None and digests(ours) == digests(theirs)
    except (ValueError, KeyError, TypeError, AttributeError):
        return False


def _sourceless(held: ArtifactVersion, record: ArtifactVersion) -> bool:
    """Whether *held* is a cache publish of what *record* brings with its source."""
    return (
        record.state == "ready"
        and bool(record.params.get("source"))
        and not held.params.get("source")
    )


def _retire_sourceless_copy(store: ArtifactStore, record: ArtifactVersion, blob: Path) -> None:
    """Let *record* take its key over from a cache publish of the same result.

    A cache publish carries no source, so an import resolving onto one would leave a
    promoted or published result with no code to show. Only for the same bytes, or a
    folder of the same files: a write must not change what a shared key answers.

    Its own transaction, before the import's. An import that then fails leaves the key
    unanswered until a retry or the next run: a recomputation, never a wrong answer.
    """
    from strata.notebook import output_dirs

    held = store.find_by_provenance(record.provenance_hash, tenant=record.tenant)
    if (
        held is None
        or not _sourceless(held, record)
        # Here already, so the import writes no row that could answer in its place.
        or store.get_artifact(record.id, record.version) is not None
    ):
        return
    if held.params.get("content_type") == output_dirs.CONTENT_TYPE:
        same = _same_folder(store.read_blob(held.id, held.version), blob.read_bytes())
    else:
        same = bool(held.content_sha256) and held.content_sha256 == record.content_sha256
    if not same:
        return
    store.retire_ready(held.id, held.version, tenant=record.tenant)


def _land_import(
    store: ArtifactStore,
    record: ArtifactVersion,
    *,
    remap: bool,
    staged: bool,
    blob: Path | None,
    declared_digest: str,
) -> dict:
    """The import route's store work, in one thread: none of it may run on the loop.

    The checks here only shape the error; ``import_artifact`` repeats them inside its write.
    """
    artifact_id, version, tenant_id = record.id, record.version, record.tenant
    existing = store.get_artifact(artifact_id, version)
    # Two ways the id is already taken: by another tenant, and by another
    # computation. Ids are not globally unique -- a notebook's are built from
    # its own id and its cells' -- so two people working from one repository
    # send the same id for cells they have each edited differently. Another
    # tenant holds the id at every version: a new one would become its latest.
    holder = store.id_tenant(artifact_id)
    taken_by_another_tenant = holder is not None and holder != (tenant_id or "")
    taken_by_another_computation = (
        existing is not None
        and not taken_by_another_tenant
        and existing.provenance_hash != record.provenance_hash
    )
    if taken_by_another_tenant or taken_by_another_computation:
        if not remap:
            held = (
                f"{artifact_id} already exists under another tenant"
                if taken_by_another_tenant
                else f"{artifact_id}@v={version} already exists, holding a different computation"
            )
            raise HTTPException(
                status_code=409,
                detail=f"{held}. Retry with remap=true to import it under a fresh id.",
            )
        record = replace(record, id=f"{artifact_id}@import={uuid.uuid4().hex[:8]}")

    if staged and blob is None:
        # Nothing uploaded, which is right only for a record this store already
        # holds with its bytes: a retry after an import that went through, or a chain
        # another result brought. Not for a cache publish, which has no source to show.
        already = store.get_artifact(record.id, record.version)
        same = store.find_by_provenance(record.provenance_hash, tenant_id)
        complete = already is not None and store.blob_exists(already.id, already.version)
        usable = (
            same is not None
            and not _sourceless(same, record)
            and store.blob_exists(same.id, same.version)
        )
        if not complete and not usable:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"No bytes uploaded for content_sha256 {declared_digest[:12]}…; "
                    f"PUT them to /v1/artifacts/import/blobs/{declared_digest} first"
                ),
                headers={NOTHING_STAGED_HEADER: "1"},
            )

    if blob is not None:
        _retire_sourceless_copy(store, record, blob)
    try:
        landed = store.import_artifact(
            record, blob, requires=requirements(record.id, record.params.get("content_type"), blob)
        )
    except ArtifactImportInProgress as exc:
        # Settles on its own; remap would land a second copy of the same computation.
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ArtifactImportConflict as exc:
        # Another import of this id@v=N with a different computation committed
        # after the check above.
        raise HTTPException(status_code=409, detail=f"{exc} Retry with remap=true.") from exc
    except ValueError as exc:
        # The same computation here has lost its bytes and this import brings none.
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if staged and blob is not None:
        store.release_staged_import(tenant_id, declared_digest)
    return {
        "artifact_uri": f"strata://artifact/{landed.ref}",
        "id": landed.id,
        "version": landed.version,
        "written": landed.written,
        "remapped": landed.ref != f"{artifact_id}@v={version}",
    }


@router.put(
    "/v1/artifacts/by-provenance/{provenance_hash}",
    response_model=PutArtifactResponse,
)
async def put_artifact_by_provenance(
    request: Request,
    store: WriteStore,
    principal: CurrentPrincipal,
    provenance_hash: str = FastPath(pattern="^[0-9a-f]{64}$"),
):
    """Store a result under a provenance key the caller computed.

    The server cannot verify the key (a notebook cell's hash covers source and
    lockfile it never sees), so this is a bounded trust delegation: it requires
    ``artifacts:write``, stamps the caller's tenant, and never overwrites an
    existing hash, so a second write of the same key returns the first. The body is
    opaque bytes (Arrow, JSON or pickle); ``content_type`` travels in the metadata.
    """
    with tempfile.TemporaryDirectory(prefix="strata_put_") as workdir:
        return await _put_artifact_by_provenance(
            request, store, principal, provenance_hash, Path(workdir) / "data"
        )


async def _put_artifact_by_provenance(
    request: Request,
    store: ArtifactStore,
    principal: Principal | None,
    provenance_hash: str,
    data_path: Path,
) -> PutArtifactResponse:
    """The by-provenance PUT route's body, with a path to hold the uploaded bytes."""
    import json as json_module

    async with _capped(request).form() as form:
        metadata_file = form.get("metadata")
        data_file = form.get("data")
        if metadata_file is None or isinstance(metadata_file, str):
            raise HTTPException(status_code=400, detail="Missing 'metadata' file field")
        if data_file is None or isinstance(data_file, str):
            raise HTTPException(status_code=400, detail="Missing 'data' file field")

        try:
            metadata = json_module.loads(await _read_metadata(metadata_file))
        except json_module.JSONDecodeError as exc:
            raise HTTPException(status_code=400, detail=f"Invalid metadata JSON: {exc}")
        if not isinstance(metadata, dict):
            raise HTTPException(status_code=400, detail="Metadata must be a JSON object")

        content_type = metadata.get("content_type")
        if not content_type:
            raise HTTPException(
                status_code=400,
                detail="Missing 'content_type': a reader cannot decode the blob without it",
            )
        # Unknown stays None: a recorded 0 makes verify report a mismatch for every Arrow result.
        row_count = metadata.get("row_count")
        if row_count is not None and (type(row_count) is not int or row_count < 0):
            raise HTTPException(
                status_code=400, detail="Metadata 'row_count' must be a non-negative integer"
            )
        display_count = metadata.get("display_count")
        if display_count is not None and (type(display_count) is not int or display_count < 0):
            raise HTTPException(
                status_code=400, detail="Metadata 'display_count' must be a non-negative integer"
            )

        content_sha256, byte_size = await anyio.to_thread.run_sync(
            _spool_upload, data_file.file, data_path
        )
    return await anyio.to_thread.run_sync(
        functools.partial(
            _store_put_by_provenance,
            store,
            principal,
            provenance_hash,
            metadata=metadata,
            content_type=content_type,
            row_count=row_count,
            data_path=data_path,
            content_sha256=content_sha256,
            byte_size=byte_size,
        )
    )


def _store_put_by_provenance(
    store: ArtifactStore,
    principal: Principal | None,
    provenance_hash: str,
    *,
    metadata: dict,
    content_type: str,
    row_count: int | None,
    data_path: Path,
    content_sha256: str,
    byte_size: int,
) -> PutArtifactResponse:
    """The by-provenance PUT's store work, in one thread: none of it may run on the loop."""
    from vestigo.provenance import TransformSpec as ArtifactTransformSpec

    tenant_id = principal.tenant if principal else None

    # First writer wins. Returning the incumbent rather than superseding it is
    # what keeps a shared cache key from being reassignable by anyone who can
    # write to the tenant.
    existing = store.find_by_provenance(provenance_hash, tenant=tenant_id)
    if existing is not None and existing.state == "ready":
        if store.requirements_met(existing):
            return PutArtifactResponse(
                artifact_uri=f"strata://artifact/{existing.id}@v={existing.version}",
                hit=True,
                byte_size=existing.byte_size or 0,
            )
        # A folder whose files are gone answers nobody; this upload takes the key over.
        store.retire_ready(existing.id, existing.version, tenant=tenant_id)

    params: dict[str, str] = {"content_type": str(content_type)}
    variable_name = metadata.get("variable_name")
    if variable_name:
        params["variable_name"] = str(variable_name)
    build_env = metadata.get("build_env")
    if build_env:
        params["build_env"] = str(build_env)
    build_duration_ms = metadata.get("build_duration_ms")
    if build_duration_ms:
        params["build_duration_ms"] = str(build_duration_ms)
    env_hash = metadata.get("env_hash")
    if env_hash:
        params["env_hash"] = str(env_hash)
    # A console or display record's own params, which a cache hit on it reads.
    display = metadata.get("display")
    if display:
        params["display"] = str(display)
    display_count = metadata.get("display_count")
    if display_count is not None:
        params["display_count"] = str(display_count)

    named_id = metadata.get("artifact_id")
    artifact_id = str(named_id or uuid.uuid4())
    if named_id:
        # The id becomes a blob key: ``../blobs/<theirs>`` would name another tenant's bytes.
        try:
            reject_unsafe_artifact_id(artifact_id)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
    try:
        version = store.create_artifact(
            artifact_id=artifact_id,
            provenance_hash=provenance_hash,
            transform_spec=ArtifactTransformSpec(
                executor="notebook/cell@v1",
                params=params,
                inputs=[],
            ),
            tenant=tenant_id,
            principal=principal.id if principal else None,
            # A notebook storing a cell output names its id and reads it back as
            # "latest"; an upload that named nothing got an id nobody resolves.
            minted=not named_id,
            requires=requirements(artifact_id, content_type, data_path),
        )
    except ArtifactIdTaken as exc:
        # The caller names the id, so it can name somebody else's. The store refuses
        # inside its write, where a concurrent first upload cannot slip in after the check.
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    store.publish_blob_from_path(artifact_id, version, data_path)
    finalized = store.finalize_artifact(
        artifact_id=artifact_id,
        version=version,
        schema_json=str(metadata.get("schema_json") or ""),
        row_count=row_count,
        byte_size=byte_size,
        content_sha256=content_sha256,
    )
    if finalized is None:
        raise HTTPException(status_code=500, detail="Failed to finalize artifact")

    return PutArtifactResponse(
        artifact_uri=f"strata://artifact/{finalized.id}@v={finalized.version}",
        hit=finalized.id != artifact_id or finalized.version != version,
        byte_size=finalized.byte_size or byte_size,
    )


@router.get(
    "/v1/artifacts/by-provenance/{provenance_hash}",
    response_model=ArtifactProvenanceMatchResponse,
)
def find_artifact_by_provenance(
    store: ReadStore,
    tenant_filter: CurrentTenant,
    principal: CurrentPrincipal,
    provenance_hash: str = FastPath(pattern="^[0-9a-f]{64}$"),
):
    """Look up a ready artifact by provenance hash, the team-cache read.

    A genuine miss is a 404 carrying ``X-Strata-Provenance-Miss``; clients key off
    the header, because other 404s (an old server, no artifact store) must not read
    as a miss. The hash must be a sha256 digest. Results are filtered to the
    caller's tenant and re-checked against table-level ACL deny rules.
    """
    from strata.server import _authorize_artifact_read, _ensure_artifact_access

    # Two different Nones meet here. `CurrentTenant` yields None for "do not filter" (an `admin:*`
    # caller, or auth off), while `find_by_provenance(tenant=None)` means the tenantless namespace,
    # never "any tenant".
    #
    # So scope to the principal's own tenant, as the publish path does. Admin does not widen it:
    # "has anyone computed this?" is a question about one team's cache. Reading another tenant's
    # artifact by id is where admin widens.
    lookup_tenant = principal.tenant if principal else None
    artifact = store.find_by_provenance(provenance_hash, tenant=lookup_tenant)
    # A folder whose files are gone cannot be pulled; the puller recomputes and its
    # publish takes the key over.
    if artifact is None or not store.requirements_met(artifact):
        raise HTTPException(
            status_code=404,
            detail="No artifact has been computed for that provenance hash",
            headers={PROVENANCE_MISS_HEADER: "1"},
        )
    artifact = _ensure_artifact_access(artifact, tenant_filter)
    _authorize_artifact_read(artifact, store)

    return ArtifactProvenanceMatchResponse(
        artifact_id=artifact.id,
        version=artifact.version,
        provenance_hash=artifact.provenance_hash,
        content_type=_spec_param(artifact, "content_type"),
        build_env=_spec_param(artifact, "build_env"),
        build_duration_ms=_spec_int(artifact, "build_duration_ms"),
        env_hash=_spec_param(artifact, "env_hash"),
        state=artifact.state,
        arrow_schema=artifact.schema_json,
        row_count=artifact.row_count,
        byte_size=artifact.byte_size,
        created_at=artifact.created_at or 0.0,
        principal=artifact.principal,
        content_sha256=artifact.content_sha256,
        display=_spec_param(artifact, "display"),
        display_count=_display_count(artifact),
        promotion=store.get_tags(artifact.id, artifact.version, tenant=artifact.tenant).get(
            PROMOTION_TAG
        ),
    )


def _display_count(artifact) -> int | None:
    """The recorded display count; None when unrecorded, or not a count (a generic PUT
    sets params freely)."""
    recorded = str(artifact.params.get("display_count", ""))
    return int(recorded) if recorded.isdigit() else None


def _spec_param(artifact, key: str) -> str:
    """Return one value from the stored transform spec's params, or "" when unrecorded.

    Used for ``content_type`` and ``build_env``; "" rather than a guessed default,
    since a wrong default would mis-decode pickled values.
    """
    return str(artifact.params.get(key) or "")


def _spec_int(artifact, key: str) -> int:
    """Return an integer millisecond param, or 0 when unrecorded or unparseable.

    0 rather than a 500 on a read path over metadata nothing depends on.
    """
    raw = _spec_param(artifact, key)
    try:
        return int(raw)
    except ValueError:
        return 0


class UsageScope(NamedTuple):
    """Whose usage a stats/usage call reports, and from which store."""

    store: ArtifactStore
    tenant: str | None
    include_tenantless: bool


def usage_scope(
    tenant: str | None = Query(
        default=None,
        description="Tenant to report on. Service mode, admin:* only; others get their own.",
    ),
) -> UsageScope:
    """Resolve the scope of a usage read.

    Personal mode: the whole store. Service mode: the caller's tenant, or for
    ``admin:*`` a tenant named in the query (whole store when none). A tenant's
    figure excludes legacy tenantless rows, which would otherwise be charged to every tenant.
    """
    from strata.auth.principal import get_principal
    from strata.server import _get_artifact_request_tenant, _get_artifact_store, get_state

    config = get_state().config
    if config.writes_enabled:
        return UsageScope(_get_artifact_store(), _get_artifact_request_tenant(), True)

    if not config.principal_auth_enabled:
        # Without an authenticated caller there is no tenant to scope to, and
        # an unscoped answer would be every tenant's usage at once.
        raise HTTPException(
            status_code=403,
            detail="Usage in service mode is per tenant and needs trusted-proxy auth",
        )
    principal = get_principal()
    if principal is None:
        raise HTTPException(status_code=401, detail="Unauthorized")
    store = _get_artifact_store(allow_read=True)
    if principal.has_scope("admin:*"):
        return UsageScope(store, tenant, tenant is None)
    if principal.tenant is None:
        raise HTTPException(status_code=400, detail="Tenant header required for artifact usage")
    if tenant is not None and tenant != principal.tenant:
        raise HTTPException(status_code=403, detail="Usage of another tenant requires admin:*")
    return UsageScope(store, principal.tenant, False)


UsageScopeDep = Annotated[UsageScope, Depends(usage_scope)]


@router.get("/v1/artifacts/stats")
def get_artifact_stats(scope: UsageScopeDep):
    """Get artifact store statistics: whole store in personal mode, one tenant's in service mode."""
    return scope.store.stats(tenant=scope.tenant, include_tenantless=scope.include_tenantless)


@router.get("/v1/artifacts/usage")
def get_artifact_usage(scope: UsageScopeDep):
    """Get artifact store usage: bytes, artifact and version counts, unreferenced count.

    Whole store in personal mode; one tenant's in service mode, which is what metering reads.
    """
    return scope.store.get_usage(tenant=scope.tenant, include_tenantless=scope.include_tenantless)


@router.get("/v1/artifacts")
def list_artifacts(
    store: PersonalModeStore,
    tenant_filter: CurrentTenant,
    # Bounded: these feed "LIMIT ? OFFSET ?", and SQLite treats a negative limit as unbounded.
    limit: int = Query(default=100, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    state: str | None = None,
    name_prefix: str | None = None,
    since: float | None = None,
    sort: str = "created_at",
    order: str = "desc",
):
    """List artifact versions with optional filtering and sorting (personal mode only).

    ``since`` is an epoch timestamp; ``sort`` is ``created_at``, ``byte_size`` or ``row_count``.
    """
    if state is not None and state not in ("ready", "building", "failed", "superseded"):
        raise HTTPException(
            status_code=400,
            detail=(
                f"Invalid state filter: {state}. "
                "Must be 'ready', 'building', 'failed', or 'superseded'"
            ),
        )
    if sort not in ("created_at", "byte_size", "row_count"):
        raise HTTPException(
            status_code=400,
            detail=f"Invalid sort: {sort}. Must be 'created_at', 'byte_size', or 'row_count'",
        )
    if order not in ("asc", "desc"):
        raise HTTPException(
            status_code=400, detail=f"Invalid order: {order}. Must be 'asc' or 'desc'"
        )

    artifacts = store.list_artifacts(
        limit=limit,
        offset=offset,
        state=state,
        name_prefix=name_prefix,
        tenant=tenant_filter,
        since=since,
        sort=sort,
        order=order,
    )

    return {
        "artifacts": [
            {
                "artifact_uri": f"strata://artifact/{a.id}@v={a.version}",
                "artifact_id": a.id,
                "version": a.version,
                "state": a.state,
                "row_count": a.row_count,
                "byte_size": a.byte_size,
                "created_at": a.created_at,
            }
            for a in artifacts
        ],
        "limit": limit,
        "offset": offset,
    }


@router.delete("/v1/artifacts/{artifact_id}/v/{version}")
def delete_artifact(
    artifact_id: str, version: int, store: PersonalModeStore, tenant_filter: CurrentTenant
):
    """Delete an artifact version, its blob and its name pointers (personal mode only)."""
    from strata.server import _ensure_artifact_access

    _ensure_artifact_access(
        store.get_artifact(artifact_id, version),
        tenant_filter,
    )

    try:
        deleted = store.delete_artifact(artifact_id, version, tenant=tenant_filter)
    except ValueError as exc:
        # Published: withdrawing the citation is a separate, deliberate act.
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    if not deleted:
        raise HTTPException(status_code=404, detail="Artifact not found")

    return {"deleted": True, "artifact_uri": f"strata://artifact/{artifact_id}@v={version}"}


class PinRequest(BaseModel):
    reason: str


@router.post("/v1/artifacts/{artifact_id}/v/{version}/pin")
def pin_artifact(
    artifact_id: str,
    version: int,
    request: PinRequest,
    tenant_filter: CurrentTenant,
    principal: CurrentPrincipal,
    store: ArtifactStore = store_for_scope("artifacts:pin"),
):
    """Hold a version, every ancestor and what it requires against garbage collection.

    A pin is a retention root of kind ``pin`` whose holder is its reason: one per reason,
    and pinning again under the same reason refreshes it.
    """
    from strata.server import _ensure_artifact_access

    _ensure_artifact_access(store.get_artifact(artifact_id, version), tenant_filter)
    try:
        root = store.retain(
            artifact_id,
            version,
            kind="pin",
            holder=request.reason,
            tenant=tenant_filter,
            created_by=principal.id if principal is not None else None,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {
        "artifact_id": root["artifact_id"],
        "version": root["version"],
        "reason": root["holder"],
        "tenant": root["tenant"],
        "pinned_by": root["created_by"],
        "pinned_at": root["created_at"],
    }


@router.delete("/v1/artifacts/{artifact_id}/v/{version}/pin")
def unpin_artifact(
    artifact_id: str,
    version: int,
    reason: str,
    tenant_filter: CurrentTenant,
    store: ArtifactStore = store_for_scope("artifacts:pin"),
):
    """Release the pin placed under ``reason``."""
    if not store.release(artifact_id, version, kind="pin", holder=reason, tenant=tenant_filter):
        raise HTTPException(status_code=404, detail="No pin with that reason on this version")
    return {"unpinned": True, "artifact_id": artifact_id, "version": version, "reason": reason}


class ExportTableRequest(BaseModel):
    table: str
    alias: str | None = None


@router.post("/v1/artifacts/{artifact_id}/v/{version}/export")
def export_artifact_to_table(
    artifact_id: str,
    version: int,
    request: ExportTableRequest,
    tenant_filter: CurrentTenant,
    principal: CurrentPrincipal,
    store: WriteStore,
):
    """Write a tabular artifact into an Iceberg table as its current snapshot.

    The snapshot summary names this version and ``alias`` becomes a tag on it.
    ``table`` is a ``<warehouse>#ns.table`` URI or ``ns.table`` in the configured catalog.
    """
    from strata.api.dependencies import authorize_table_access
    from strata.artifact.table_export import export_artifact
    from strata.iceberg.catalog import TableOfAnotherTenant, table_identity_for
    from strata.server import _authorize_artifact_read, _ensure_artifact_access, get_state

    config = get_state().config
    # The table this writes is authorized like any table a scan reads, so a
    # principal denied a table cannot write it either.
    try:
        identity = table_identity_for(request.table, config)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    authorize_table_access(request.table, identity)
    artifact = _ensure_artifact_access(store.get_artifact(artifact_id, version), tenant_filter)
    # Exporting copies the bytes into a table the caller can scan, so it is a read of them.
    _authorize_artifact_read(artifact, store)
    try:
        written = export_artifact(
            store,
            artifact,
            request.table,
            config=config,
            promoted_by=principal.id if principal is not None else None,
            alias=request.alias,
            tenant=tenant_filter,
        )
    except TableOfAnotherTenant as exc:
        if config.hide_forbidden_as_not_found:
            raise HTTPException(status_code=404, detail="Table not found") from exc
        raise HTTPException(status_code=403, detail="Access denied") from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {
        "table": written.table,
        "snapshot_id": written.snapshot_id,
        "created": written.created,
        "artifact_uri": f"strata://artifact/{artifact_id}@v={version}",
    }


@router.post("/v1/artifacts/gc")
def garbage_collect_artifacts(
    max_idle_days: float | None = None,
    max_bytes: int | None = None,
    min_idle_seconds: float | None = None,
    collect_latest: bool = False,
    dry_run: bool = False,
    tenant: str | None = Query(
        default=None,
        description="Tenant to sweep. Service mode, admin:* only; others sweep their own.",
    ),
    include_tenantless: bool = False,
    store: ArtifactStore = store_for_scope("artifacts:gc"),
):
    """Collect unneeded artifact versions, least recently used first.

    Personal mode sweeps the whole store. Service mode needs ``artifacts:gc``: the
    caller sweeps its own tenant (the tenant header is required), leaving the
    tenantless rows every tenant shares. ``admin:*`` sweeps the whole store, every
    tenant, or with ``tenant`` only that one (the tenant header does not narrow it).
    A version is kept if it has a name, alias, pin or publication, if something
    pinned, published or building depends on it, whatever tenant holds it, or if it
    is the latest value of a caller-named id (see ``ArtifactStore.garbage_collect``).
    Omitted parameters take the configured ``STRATA_ARTIFACT_GC_*`` retention.

    Args:
        max_idle_days: Collect what has not been used for this long.
        max_bytes: Collect until the swept rows are at 80% of this.
        min_idle_seconds: Never collect anything used more recently.
        collect_latest: Also collect the latest value of caller-named ids (deletes live state).
        dry_run: Report what would go; delete nothing.
        tenant: The tenant to sweep (``admin:*`` only).
        include_tenantless: A tenant's sweep also takes tenantless rows (``admin:*`` only).

    Returns:
        ``deleted_count``, ``deleted_bytes``, ``store_bytes`` (over the swept rows),
        ``current_bytes`` (what no policy may take), ``recent_bytes`` (what only the
        idle floor kept) and, with ``dry_run``, ``collected``.
    """
    from strata.auth.principal import get_principal
    from strata.server import get_state

    for name, value in (
        ("max_idle_days", max_idle_days),
        ("max_bytes", max_bytes),
        ("min_idle_seconds", min_idle_seconds),
    ):
        if value is not None and value < 0:
            raise HTTPException(status_code=400, detail=f"{name} must be non-negative")
    config = get_state().config
    sweep_tenant: str | None = None
    if config.deployment_mode != "personal":
        principal = get_principal()
        if principal is None:
            raise HTTPException(status_code=401, detail="Unauthorized")
        if principal.has_scope("admin:*"):
            sweep_tenant = tenant
        elif include_tenantless:
            raise HTTPException(status_code=403, detail="include_tenantless requires admin:*")
        elif principal.tenant is None:
            raise HTTPException(status_code=400, detail="Tenant header required for a sweep")
        elif tenant is not None and tenant != principal.tenant:
            raise HTTPException(status_code=403, detail="Sweeping another tenant requires admin:*")
        else:
            sweep_tenant = principal.tenant

    policy = config.artifact_gc_policy()
    if max_idle_days is not None:
        policy["max_idle_days"] = max_idle_days
    if max_bytes is not None:
        policy["max_bytes"] = max_bytes
    if min_idle_seconds is not None:
        policy["min_idle_seconds"] = min_idle_seconds
    return store.garbage_collect(
        **policy,
        tenant=sweep_tenant,
        include_tenantless=include_tenantless,
        collect_latest=collect_latest,
        dry_run=dry_run,
    )


@router.get("/v1/artifacts/{artifact_id}/v/{version}/data")
def get_artifact_data(
    artifact_id: str, version: int, store: ReadStore, tenant_filter: CurrentTenant
):
    """Stream an artifact's bytes as Arrow IPC.

    Available in service mode, gated by tenant and the table ACL of the artifact's inputs.
    """
    from strata.server import _authorize_artifact_read, _ensure_artifact_access

    artifact = _ensure_artifact_access(
        store.get_artifact(artifact_id, version),
        tenant_filter,
    )
    # Result retrieval is ACL-gated: re-check the table ACL of the inputs.
    _authorize_artifact_read(artifact, store)
    if artifact.state not in ("ready", "superseded"):
        raise HTTPException(
            status_code=400,
            detail=f"Artifact is not ready (state={artifact.state})",
        )

    reader_cm = store.open_blob_reader(artifact_id, version)
    if reader_cm is None:
        raise HTTPException(status_code=404, detail="Artifact data not found")

    # Schema stays out of the headers (it may contain newlines); clients read it from the IPC
    # stream.
    return BlobResponse(
        reader_cm,
        media_type="application/vnd.apache.arrow.stream",
        headers={
            "X-Arrow-Row-Count": str(artifact.row_count or 0),
            **data_headers(),
        },
    )


@router.get("/v1/artifacts/{artifact_id}/v/{version}/files", response_model=ArtifactFolderResponse)
def get_artifact_folder_files(
    artifact_id: str, version: int, store: ReadStore, tenant_filter: CurrentTenant
):
    """List an ``# @output_dir`` folder's files, each with the artifact version holding it.

    Each file's bytes are read from its own ``/data``. Gated as ``/data`` is.
    """
    from strata.notebook import output_dirs
    from strata.server import _authorize_artifact_read, _ensure_artifact_access

    artifact = _ensure_artifact_access(
        store.get_artifact(artifact_id, version),
        tenant_filter,
    )
    _authorize_artifact_read(artifact, store)
    if artifact.state not in ("ready", "superseded"):
        raise HTTPException(
            status_code=400,
            detail=f"Artifact is not ready (state={artifact.state})",
        )
    if artifact.params.get("content_type") != output_dirs.CONTENT_TYPE:
        raise HTTPException(status_code=400, detail="Artifact is not an output folder")

    manifest = store.read_blob(artifact_id, version)
    if manifest is None:
        raise HTTPException(status_code=404, detail="Artifact data not found")
    try:
        # An import can store any bytes as a folder: refused as a missing artifact is.
        output_dirs.file_refs(artifact.id, manifest)
        described = json.loads(manifest)
        files = []
        for rel, entry in sorted(described["files"].items()):
            path = output_dirs.checked_path(rel)
            file_id, file_version = output_dirs.file_ref(artifact.id, described["cell_id"], entry)
            # A manifest naming an id grants nothing: another tenant's file reads as missing.
            if output_dirs.held_file(store, artifact.tenant, file_id, file_version) is None:
                raise HTTPException(
                    status_code=404, detail=f"The folder's file {rel} is missing from the store"
                )
            files.append(
                FolderFile(
                    path=path,
                    size=int(entry["size"]),
                    sha256=entry["sha256"],
                    artifact_id=file_id,
                    version=file_version,
                )
            )
    except (ValueError, KeyError, TypeError) as exc:
        raise HTTPException(
            status_code=404, detail=f"{artifact_id}@v={version} is not a readable folder manifest"
        ) from exc

    return ArtifactFolderResponse(
        artifact_uri=f"strata://artifact/{artifact.id}@v={artifact.version}",
        artifact_id=artifact.id,
        version=artifact.version,
        files=files,
    )


# --- Lineage and dependency introspection ---


@router.get(
    "/v1/artifacts/{artifact_id}/v/{version}/lineage",
    response_model=ArtifactLineageResponse,
)
async def get_artifact_lineage(
    artifact_id: str,
    version: int,
    store: ReadStore,
    tenant_filter: CurrentTenant,
    max_depth: int = Query(default=10, ge=1, le=100),
):
    """Get the transitive input graph (artifacts and tables) of an artifact, up to ``max_depth``."""
    # Answered by the team store when one is configured: the dashboard opens lineage from views that
    # list the team's registry, so the local store would 404 on exactly what the reader clicked.
    target = remote_registry()
    if target is not None:
        return await relay(
            target,
            "GET",
            f"/v1/artifacts/{quoted(artifact_id)}/v/{version}/lineage",
            params={"max_depth": max_depth},
        )

    def local():
        from strata.server import _authorize_artifact_read, _ensure_artifact_access

        artifact = _ensure_artifact_access(
            store.get_artifact(artifact_id, version),
            tenant_filter,
        )
        # Same table-ACL re-check as the sibling read endpoints: the graph carries every upstream
        # table URI, pinned snapshot and transform ref, most of what a deny rule withholds.
        _authorize_artifact_read(artifact, store)

        if artifact.state not in ("ready", "superseded"):
            raise HTTPException(
                status_code=400,
                detail=f"Artifact is not ready (state={artifact.state})",
            )

        return artifact_service.build_lineage(
            store,
            artifact=artifact,
            artifact_id=artifact_id,
            version=version,
            tenant_filter=tenant_filter,
            max_depth=max_depth,
        )

    return await anyio.to_thread.run_sync(local)


@router.get(
    "/v1/artifacts/{artifact_id}/v/{version}/dependents",
    response_model=ArtifactDependentsResponse,
)
def get_artifact_dependents(
    artifact_id: str,
    version: int,
    store: ReadStore,
    tenant_filter: CurrentTenant,
    limit: int = Query(default=100, ge=1, le=1000),
):
    """List ready artifacts that use this artifact as a direct input (not transitive)."""
    from strata.server import _authorize_artifact_read, _ensure_artifact_access

    artifact = _ensure_artifact_access(
        store.get_artifact(artifact_id, version),
        tenant_filter,
    )
    _authorize_artifact_read(artifact, store)

    if artifact.state not in ("ready", "superseded"):
        raise HTTPException(
            status_code=400,
            detail=f"Artifact is not ready (state={artifact.state})",
        )

    return artifact_service.build_dependents(
        store,
        artifact_id=artifact_id,
        version=version,
        tenant_filter=tenant_filter,
        limit=limit,
    )


@router.post("/v1/artifacts/upload/{artifact_id}/v/{version}")
async def upload_artifact_blob(
    artifact_id: str, version: int, request: Request, store: PersonalModeStore
):
    """Upload an artifact's Arrow IPC bytes (personal mode only).

    Call ``/v1/artifacts/finalize`` afterwards to complete the artifact.
    """
    artifact = await anyio.to_thread.run_sync(store.get_artifact, artifact_id, version)
    if artifact is None:
        raise HTTPException(status_code=404, detail="Artifact not found")
    if artifact.state != "building":
        raise HTTPException(
            status_code=400,
            detail=f"Artifact is not in building state (state={artifact.state})",
        )

    byte_size = 0
    fd, tmp_name = tempfile.mkstemp(prefix="strata_upload_", suffix=".tmp")
    staged = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as dst:
            async for chunk in _capped(request).stream():
                if not chunk:
                    continue
                byte_size += len(chunk)
                dst.write(chunk)
        if byte_size == 0:
            raise HTTPException(status_code=400, detail="Empty request body")
        await anyio.to_thread.run_sync(store.publish_blob_from_path, artifact_id, version, staged)
    finally:
        staged.unlink(missing_ok=True)

    return {"status": "uploaded", "byte_size": byte_size}


@router.post("/v1/artifacts/finalize", response_model=UploadFinalizeResponse)
def finalize_artifact(request: UploadFinalizeRequest, store: PersonalModeStore):
    """Mark an uploaded artifact ready, optionally setting a name (personal mode only)."""
    if not store.blob_exists(request.artifact_id, request.version):
        raise HTTPException(
            status_code=400,
            detail="Blob not uploaded. Call upload endpoint first.",
        )

    # ``blob_size`` returns None both for an absent object and a failed backend call. Refuse rather
    # than mark READY a row claiming an empty blob, as build-finalize does.
    byte_size = store.blob_size(request.artifact_id, request.version) or 0
    if byte_size == 0:
        raise HTTPException(status_code=500, detail="Failed to read uploaded blob")

    try:
        # The name moves in the same commit as the ready state.
        finalized_artifact = store.finalize_and_set_name(
            artifact_id=request.artifact_id,
            version=request.version,
            schema_json=request.arrow_schema,
            row_count=request.row_count,
            byte_size=byte_size,
            name=request.name,
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    if finalized_artifact is None:
        raise HTTPException(status_code=500, detail="Failed to finalize artifact")

    return UploadFinalizeResponse(
        artifact_uri=f"strata://artifact/{finalized_artifact.id}@v={finalized_artifact.version}",
        byte_size=finalized_artifact.byte_size or byte_size,
        name_uri=f"strata://name/{request.name}" if request.name else None,
    )
