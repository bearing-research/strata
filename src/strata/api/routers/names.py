"""Name registry routes: names, aliases and tags.

With ``notebook_remote_store_url`` set, every route here answers from that
store (see ``strata.api.remote_registry``); forwarding only some of them splits
reads and writes across two registries.

Route order matters: the greedy ``/v1/names/{name:path}`` resolver must be
registered after the ``/v1/names/{name:path}/aliases/...`` routes, or alias URLs
are swallowed as part of the name.
"""

from __future__ import annotations

import functools

import anyio.to_thread
from fastapi import APIRouter, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from vestigo.store import ArtifactNotFoundError

from strata.api.dependencies import (
    CurrentPrincipal,
    PersonalModeStore,
    ReadStore,
    WriteStore,
)
from strata.api.remote_registry import quoted, relay, remote_registry
from strata.artifact.graph import is_mount_version
from strata.services.materialize import input_version_changed
from strata.types import (
    InputChangeInfo,
    NameResolveResponse,
    NameSetRequest,
    NameSetResponse,
    NameStatusResponse,
)

router = APIRouter(tags=["names"])


def _follow_alias_in_table(store, name: str, alias: str, tenant: str | None) -> None:
    """Move the table tag of the same name to the alias's version, if it was written to a table."""
    from strata.artifact.table_export import follow_alias
    from strata.server import get_state

    follow_alias(store, name, alias, config=get_state().config, tenant=tenant)


class AliasSetRequest(BaseModel):
    artifact_id: str
    version: int


@router.put("/v1/names/{name:path}/aliases/{alias}")
async def set_alias(
    name: str,
    alias: str,
    request: AliasSetRequest,
    store: WriteStore,
    principal: CurrentPrincipal,
):
    """Point ``name @ alias`` (e.g. champion) at an artifact version.

    A protected alias (``registry_protected_aliases``) is queued as pending (202)
    and applies only on an explicit approve.
    """
    target = remote_registry()
    if target is not None:
        return await relay(
            target,
            "PUT",
            f"/v1/names/{quoted(name, path=True)}/aliases/{quoted(alias)}",
            json_body=request.model_dump(),
        )

    def local():
        from strata.server import get_state

        state = get_state()
        tenant_id = principal.tenant if principal else None
        actor = principal.id if principal else None

        if alias in state.config.registry_protected_aliases:
            try:
                queued = store.request_alias_change(
                    name,
                    alias,
                    "set",
                    artifact_id=request.artifact_id,
                    version=request.version,
                    tenant=tenant_id,
                    actor=actor,
                )
            except ArtifactNotFoundError:
                raise HTTPException(status_code=404, detail="Artifact not found")
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))
            if not queued:
                # Alias already points at this version: nothing to approve, so idempotent promote
                # cells re-run without refiling.
                return {
                    "status": "unchanged",
                    "name": name,
                    "alias": alias,
                    "artifact_uri": f"strata://artifact/{request.artifact_id}@v={request.version}",
                }
            return JSONResponse(
                status_code=202,
                content={
                    "status": "pending",
                    "name": name,
                    "alias": alias,
                    "detail": f"Alias '{alias}' is protected; the change awaits approval "
                    "(POST /v1/registry/pending/approve).",
                },
            )

        try:
            changed = store.set_alias(
                name, alias, request.artifact_id, request.version, tenant=tenant_id, actor=actor
            )
        except ArtifactNotFoundError:
            raise HTTPException(status_code=404, detail="Artifact not found")
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        if changed:
            _follow_alias_in_table(store, name, alias, tenant_id)

        return {
            "status": "applied" if changed else "unchanged",
            "name": name,
            "alias": alias,
            "artifact_uri": f"strata://artifact/{request.artifact_id}@v={request.version}",
        }

    return await anyio.to_thread.run_sync(local)


@router.get("/v1/names/{name:path}/aliases/{alias}")
async def resolve_alias(name: str, alias: str, store: ReadStore, principal: CurrentPrincipal):
    """Resolve ``name @ alias`` to its artifact version."""
    target = remote_registry()
    if target is not None:
        return await relay(
            target, "GET", f"/v1/names/{quoted(name, path=True)}/aliases/{quoted(alias)}"
        )

    def local():
        tenant_id = principal.tenant if principal else None

        artifact = store.resolve_alias(name, alias, tenant=tenant_id)
        if artifact is None:
            raise HTTPException(status_code=404, detail=f"Alias '{name}@{alias}' not found")
        return {
            "name": name,
            "alias": alias,
            "artifact_uri": f"strata://artifact/{artifact.id}@v={artifact.version}",
            "artifact_id": artifact.id,
            "version": artifact.version,
            "state": artifact.state,
        }

    return await anyio.to_thread.run_sync(local)


@router.delete("/v1/names/{name:path}/aliases/{alias}")
async def delete_alias(
    name: str, alias: str, store: PersonalModeStore, principal: CurrentPrincipal
):
    """Delete ``name @ alias`` (pending queue for protected aliases)."""
    target = remote_registry()
    if target is not None:
        return await relay(
            target, "DELETE", f"/v1/names/{quoted(name, path=True)}/aliases/{quoted(alias)}"
        )

    def local():
        from strata.server import get_state

        state = get_state()
        tenant_id = principal.tenant if principal else None
        actor = principal.id if principal else None

        if alias in state.config.registry_protected_aliases:
            if store.resolve_alias(name, alias, tenant=tenant_id) is None:
                raise HTTPException(status_code=404, detail=f"Alias '{name}@{alias}' not found")
            store.request_alias_change(name, alias, "delete", tenant=tenant_id, actor=actor)
            return JSONResponse(
                status_code=202,
                content={"status": "pending", "name": name, "alias": alias},
            )

        if not store.delete_alias(name, alias, tenant=tenant_id, actor=actor):
            raise HTTPException(status_code=404, detail=f"Alias '{name}@{alias}' not found")
        return {"status": "deleted", "name": name, "alias": alias}

    return await anyio.to_thread.run_sync(local)


@router.get("/v1/names/{name:path}/aliases")
async def list_aliases(name: str, store: ReadStore, principal: CurrentPrincipal):
    """List the aliases held by a name."""
    target = remote_registry()
    if target is not None:
        return await relay(target, "GET", f"/v1/names/{quoted(name, path=True)}/aliases")

    def local():
        tenant_id = principal.tenant if principal else None

        aliases = store.list_aliases(name, tenant=tenant_id)
        return {
            "name": name,
            "aliases": [
                {
                    "alias": a.alias,
                    "artifact_id": a.artifact_id,
                    "version": a.version,
                    "updated_at": a.updated_at,
                }
                for a in aliases
            ],
        }

    return await anyio.to_thread.run_sync(local)


class TagSetRequest(BaseModel):
    key: str
    value: str


@router.put("/v1/artifacts/{artifact_id}/v/{version}/tags")
async def set_tag(
    artifact_id: str,
    version: int,
    request: TagSetRequest,
    store: WriteStore,
    principal: CurrentPrincipal,
):
    """Set a key/value tag on an artifact version."""
    target = remote_registry()
    if target is not None:
        return await relay(
            target,
            "PUT",
            f"/v1/artifacts/{quoted(artifact_id)}/v/{version}/tags",
            json_body=request.model_dump(),
        )

    def local():
        tenant_id = principal.tenant if principal else None
        actor = principal.id if principal else None

        try:
            store.set_tag(
                artifact_id, version, request.key, request.value, tenant=tenant_id, actor=actor
            )
        except ArtifactNotFoundError:
            raise HTTPException(status_code=404, detail="Artifact not found")
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        return {"artifact_id": artifact_id, "version": version, request.key: request.value}

    return await anyio.to_thread.run_sync(local)


@router.get("/v1/artifacts/{artifact_id}/v/{version}/tags")
async def get_tags(artifact_id: str, version: int, store: ReadStore, principal: CurrentPrincipal):
    """Get the tags on an artifact version."""
    target = remote_registry()
    if target is not None:
        return await relay(target, "GET", f"/v1/artifacts/{quoted(artifact_id)}/v/{version}/tags")

    def local():
        tenant_id = principal.tenant if principal else None

        return {
            "artifact_id": artifact_id,
            "version": version,
            "tags": store.get_tags(artifact_id, version, tenant=tenant_id),
        }

    return await anyio.to_thread.run_sync(local)


@router.delete("/v1/artifacts/{artifact_id}/v/{version}/tags/{key}")
async def delete_tag(
    artifact_id: str, version: int, key: str, store: WriteStore, principal: CurrentPrincipal
):
    """Delete one tag from an artifact version."""
    target = remote_registry()
    if target is not None:
        return await relay(
            target,
            "DELETE",
            f"/v1/artifacts/{quoted(artifact_id)}/v/{version}/tags/{quoted(key)}",
        )

    def local():
        tenant_id = principal.tenant if principal else None
        actor = principal.id if principal else None

        if not store.delete_tag(artifact_id, version, key, tenant=tenant_id, actor=actor):
            raise HTTPException(status_code=404, detail=f"Tag '{key}' not found")
        return {"status": "deleted", "artifact_id": artifact_id, "version": version, "key": key}

    return await anyio.to_thread.run_sync(local)


# This greedy {name:path} route must stay registered AFTER the "/v1/names/{name:path}/aliases/..."
# routes above, or ".../aliases/x" URLs are swallowed as part of the name. The "/aliases" suffix is
# reserved.
@router.get("/v1/names/{name:path}", response_model=NameResolveResponse)
async def resolve_name(name: str, store: ReadStore, principal: CurrentPrincipal):
    """Resolve a name (without the ``strata://name/`` prefix) to its artifact URI."""
    target = remote_registry()
    if target is not None:
        return await relay(target, "GET", f"/v1/names/{quoted(name, path=True)}")

    def local():
        tenant_id = principal.tenant if principal else None

        name_info = store.get_name(name, tenant=tenant_id)
        if name_info is None:
            raise HTTPException(status_code=404, detail=f"Name '{name}' not found")

        artifact_uri = f"strata://artifact/{name_info.artifact_id}@v={name_info.version}"

        return NameResolveResponse(
            artifact_uri=artifact_uri,
            version=name_info.version,
            updated_at=name_info.updated_at,
        )

    return await anyio.to_thread.run_sync(local)


@router.post("/v1/names", response_model=NameSetResponse)
async def set_name(request: NameSetRequest, store: WriteStore, principal: CurrentPrincipal):
    """Set or update a name pointer."""
    target = remote_registry()
    if target is not None:
        return await relay(target, "POST", "/v1/names", json_body=request.model_dump())

    def local():
        tenant_id = principal.tenant if principal else None
        actor = principal.id if principal else None

        try:
            store.set_name(
                request.name,
                request.artifact_id,
                request.version,
                tenant=tenant_id,
                actor=actor,
            )
        except ArtifactNotFoundError:
            raise HTTPException(status_code=404, detail="Artifact not found")
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

        name_uri = f"strata://name/{request.name}"
        artifact_uri = f"strata://artifact/{request.artifact_id}@v={request.version}"

        return NameSetResponse(
            name_uri=name_uri,
            artifact_uri=artifact_uri,
        )

    return await anyio.to_thread.run_sync(local)


@router.delete("/v1/names/{name:path}")
async def delete_name(name: str, store: PersonalModeStore, principal: CurrentPrincipal):
    """Delete a name pointer."""
    target = remote_registry()
    if target is not None:
        return await relay(target, "DELETE", f"/v1/names/{quoted(name, path=True)}")

    def local():
        tenant_id = principal.tenant if principal else None

        if not store.delete_name(name, tenant=tenant_id):
            raise HTTPException(status_code=404, detail=f"Name '{name}' not found")

        return {"status": "deleted", "name": name}

    return await anyio.to_thread.run_sync(local)


@router.get("/v1/names")
async def list_names(store: ReadStore, principal: CurrentPrincipal):
    """List all name pointers and their artifacts."""
    target = remote_registry()
    if target is not None:
        return await relay(target, "GET", "/v1/names")

    def local():
        tenant_id = principal.tenant if principal else None

        names = store.list_names(tenant=tenant_id)
        return {
            "names": [
                {
                    "name": n.name,
                    "artifact_uri": f"strata://artifact/{n.artifact_id}@v={n.version}",
                    "updated_at": n.updated_at,
                }
                for n in names
            ]
        }

    return await anyio.to_thread.run_sync(local)


@router.get("/v1/artifacts/names/{name:path}/status", response_model=NameStatusResponse)
async def get_name_status(name: str, store: ReadStore, principal: CurrentPrincipal):
    """Get a named artifact's state and whether any of its inputs has a newer version."""
    target = remote_registry()
    if target is not None:
        return await relay(target, "GET", f"/v1/artifacts/names/{quoted(name, path=True)}/status")

    from strata.api.dependencies import resolve_input_version_async

    tenant_id = principal.tenant if principal else None

    status = await anyio.to_thread.run_sync(
        functools.partial(store.get_name_status, name, tenant=tenant_id)
    )
    if status is None:
        raise HTTPException(status_code=404, detail=f"Name '{name}' not found")

    changed_inputs: list[InputChangeInfo] = []
    for input_uri, old_version in status.input_versions.items():
        if is_mount_version(old_version):
            continue  # its listing is the notebook's to check, with the notebook's credentials
        try:
            current_version = await resolve_input_version_async(input_uri, tenant_id)
            if input_version_changed(old_version, current_version):
                changed_inputs.append(
                    InputChangeInfo(
                        input_uri=input_uri,
                        old_version=old_version,
                        new_version=current_version,
                    )
                )
        except HTTPException:
            # Input gone or inaccessible: treat as changed.
            changed_inputs.append(
                InputChangeInfo(
                    input_uri=input_uri,
                    old_version=old_version,
                    new_version="<unavailable>",
                )
            )

    is_stale = len(changed_inputs) > 0
    stale_reason = None
    if is_stale:
        changes = [f"{c.input_uri}: {c.old_version} → {c.new_version}" for c in changed_inputs]
        stale_reason = f"Rebuild needed: {', '.join(changes)}"

    return NameStatusResponse(
        name=status.name,
        artifact_uri=status.artifact_uri,
        artifact_id=status.artifact_id,
        version=status.version,
        state=status.state,
        updated_at=status.updated_at,
        input_versions=status.input_versions,
        is_stale=is_stale,
        stale_reason=stale_reason,
        changed_inputs=changed_inputs if changed_inputs else None,
    )
