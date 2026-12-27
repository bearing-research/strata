"""Strata's side of the ledger's retention (ADR 002 §7.4).

What a version requires beside its lineage is declared by its writer as data, and the
ledger reads no blob to learn it. A ``# @output_dir`` manifest requires the file versions
it names; every path that stores a manifest passes :func:`requirements` to the ledger.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import TypedDict

from vestigo.store import ArtifactStore

logger = logging.getLogger(__name__)

FOLDER_EDGES_UPGRADE = "folder_manifests_require_their_files"


def requirements(
    artifact_id: str, content_type: str | None, blob: bytes | Path | None
) -> list[tuple[str, int]]:
    """The versions a blob stored as *artifact_id* requires: a folder's files, or the
    instances of an ``# @each`` manifest and what they displayed.

    Empty for any other content type, and for a manifest that cannot be read: an import
    can hold any bytes under the folder type, and such a manifest names nothing, so it
    holds nothing.
    """
    from strata.notebook import each, output_dirs

    if content_type not in (output_dirs.CONTENT_TYPE, each.CONTENT_TYPE) or blob is None:
        return []
    data = blob.read_bytes() if isinstance(blob, Path) else blob
    if content_type == each.CONTENT_TYPE:
        try:
            return [
                (ref, v)
                for _, ref, v in [
                    *each.manifest_refs(artifact_id, data),
                    *each.manifest_displays(data),
                ]
            ]
        except ValueError:
            logger.warning("%s is not a readable @each manifest; it keeps nothing", artifact_id)
            return []
    try:
        return [(file_id, v) for file_id, v, _ in output_dirs.file_refs(artifact_id, data)]
    except ValueError:
        logger.warning("%s is not a readable folder manifest; it keeps no files", artifact_id)
        return []


def record_folder_edges(store: ArtifactStore) -> None:
    """Record the requirements of folders stored before the ledger kept them as edges.

    A store from before ``retention_edges`` holds manifests whose files only their bytes
    name. The ledger reads no blob, so Strata reads each stored manifest once, writes
    the edges in one transaction and marks the step done in the store itself; a crash
    before the mark redoes the step, and a fresh store marks it on first open.
    """
    from strata.notebook import output_dirs

    if store.upgrade_applied(FOLDER_EDGES_UPGRADE):
        return
    declared: dict[tuple[str, int], list[tuple[str, int]]] = {}
    for manifest in store.versions_declaring(output_dirs.CONTENT_TYPE):
        blob = store.read_blob(manifest.id, manifest.version, note_use=False)
        required = requirements(manifest.id, output_dirs.CONTENT_TYPE, blob)
        if required:
            declared[(manifest.id, manifest.version)] = required
    store.require_many(declared)
    store.mark_upgrade_applied(FOLDER_EDGES_UPGRADE)
    if declared:
        logger.info("Recorded the files of %d folder manifests stored before edges", len(declared))


#: A notebook id its artifacts can be found by. One holding "_" could be another's prefix.
NOTEBOOK_ID = r"^[A-Za-z0-9-]+$"


class ForgottenNotebook(TypedDict):
    deleted: list[str]
    kept: list[str]


def forget_notebook(
    store: ArtifactStore, notebook_id: str, *, tenant: str | None, actor: str | None
) -> ForgottenNotebook:
    """Delete what a notebook stored for *tenant*: every version its cells wrote or shared,
    with the names, aliases and pending alias changes that point at them.

    Only what a publication (withdrawn too) or a retention root (a pin) needs stays, listed
    under ``kept`` with its names. Another notebook's result computed from a deleted version
    keeps its own bytes and shows a gap in its lineage: this is for data that must go.
    """
    # Its cells' outputs and what it shared, then what a dispatch to a worker stored.
    prefixes = ("nb_", "nb_remote_", "nb_remote_input_")
    ours = [
        (v.id, v.version)
        for prefix in prefixes
        for v in store.list_versions_by_id_prefix(f"{prefix}{notebook_id}_")
        if (v.tenant or None) == tenant
    ]
    held = _held(store, tenant)
    pending = store.list_pending_changes(tenant)
    deleted: list[str] = []
    kept: list[str] = []
    for key in ours:
        ref = "{}@v={}".format(*key)
        if key in held:
            kept.append(ref)
            continue
        try:
            for change in pending:
                if (change["artifact_id"], change["version"]) == key:
                    store.reject_alias_change(
                        change["name"], change["alias"], tenant, actor, reviewed=change
                    )
            store.delete_artifact(*key, tenant=tenant)
        except ValueError as exc:
            # Published, pinned or asked for since it was read above.
            logger.info("Kept %s of notebook %s: %s", ref, notebook_id, exc)
            kept.append(ref)
        else:
            deleted.append(ref)
    return {"deleted": deleted, "kept": kept}


def _held(store: ArtifactStore, tenant: str | None) -> set[tuple[str, int]]:
    """Every version a publication or a retention root holds, with all it was computed from
    and every file or instance it names."""
    from strata.notebook import each, output_dirs
    from strata.services.artifact import input_artifacts

    todo = [(p.artifact_id, p.version) for p in store.list_publications(tenant, True)]
    todo += [(root["artifact_id"], root["version"]) for root in store.retention_roots()]
    held: set[tuple[str, int]] = set()
    while todo:
        key = todo.pop()
        if key in held:
            continue
        held.add(key)
        version = store.get_artifact(*key)
        if version is None:
            continue
        todo += input_artifacts(version.input_versions)
        content_type = version.params.get("content_type")
        if content_type in (each.CONTENT_TYPE, output_dirs.CONTENT_TYPE):
            todo += requirements(key[0], content_type, store.read_blob(*key, note_use=False))
    return held
