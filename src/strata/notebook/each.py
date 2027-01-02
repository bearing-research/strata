"""``# @each``: a cell that runs once per file or row, and caches each item separately.

What the items are is known only at run time, so each run lists them and keys each one
on its own content (cellgraph's ``Item``). When every instance has succeeded, one
manifest per output variable names the version each item produced. The manifest is the
cell's output: a reader sees one artifact, and an item removed from the source leaves by
not being in the next manifest. Like an ``# @output_dir`` folder, a manifest requires the
versions it names, and an instance goes once no manifest left names it. It names the
items' displays too, so a hit that lists no item can still show them.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import cellgraph as cg

from strata.notebook.models import MountSpec
from strata.notebook.mounts import (
    _sha256,
    digest_cache,
    file_digests,
    glob_matches,
    local_files,
    without_digest_cache,
)
from strata.notebook.output_dirs import is_assembling
from strata.notebook.serializer import to_serialization_safe

CONTENT_TYPE = "each/manifest"
_INSTANCE_PREFIX = "each-"
# A list item's label no longer than this (``_label``); past it, a hash reads as well.
_LABEL_CHARS = 80


class EachError(ValueError):
    """The items could not be listed; the message says why."""


@dataclass(frozen=True)
class EachItem:
    """One item: its stable key, its content digest, and what the instance binds."""

    key: str
    digest: str
    # The value as JSON, for an item of a variable.
    value: bytes | None = None
    # The file, for an item of a mount.
    path: Path | None = None
    # The file's own address, for an item of a mount the cell's worker reads.
    uri: str | None = None

    @property
    def instance(self) -> cg.Item:
        """The item as a key reads it."""
        return cg.Item(self.key, self.digest)


def instance_name(key: str) -> str:
    """The instance's name in artifact ids: a key can hold ``/``, and any length."""
    return f"{_INSTANCE_PREFIX}{hashlib.sha256(key.encode()).hexdigest()[:16]}"


def is_instance_id(artifact_id: str) -> bool:
    return f"@variant={_INSTANCE_PREFIX}" in artifact_id


def _encoded(value: Any) -> bytes:
    try:
        return json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
        ).encode()
    except ValueError as exc:
        raise EachError(f"an item cannot be stored as JSON: {exc}") from exc


def _item(key: str, value: Any) -> EachItem:
    encoded = _encoded(value)
    return EachItem(key=key, digest=hashlib.sha256(encoded).hexdigest(), value=encoded)


def _label(entry: Any) -> str | None:
    """What a list item is called: a number itself, a flat dict its fields, as
    ``noise=0.3, seed=1``. ``None`` for anything longer, which goes by its content's hash.
    No two values share one: strings are quoted, and a field's name is an identifier."""
    if isinstance(entry, dict):
        if not entry or any(
            isinstance(value, (dict, list)) or not key.isidentifier()
            for key, value in entry.items()
        ):
            return None
        label = ", ".join(
            f"{key}={json.dumps(value, ensure_ascii=False)}" for key, value in sorted(entry.items())
        )
    elif isinstance(entry, (int, float)):
        label = json.dumps(entry)
    else:
        return None
    return label if len(label) <= _LABEL_CHARS else None


def items_of_json(value: Any, name: str) -> list[EachItem]:
    """A dict's entries by key; a list's values by content, so an insert moves nothing."""
    if isinstance(value, dict):
        return [_item(str(key), entry) for key, entry in value.items()]
    if not isinstance(value, list):
        raise EachError(f"@each over `{name}`: expected a dict, a list or a table")
    items: dict[str, EachItem] = {}
    for entry in value:
        item = _item("", entry)
        key = entry if isinstance(entry, str) else _label(entry) or item.digest[:16]
        if key in items and items[key].digest != item.digest:
            # A string spelled as another item's label.
            key = item.digest[:16]
        items[key] = EachItem(key=key, digest=item.digest, value=item.value)
    return list(items.values())


def items_of_table(table: Any, key_column: str | None, name: str) -> list[EachItem]:
    """One item per row, as a JSON-safe dict, named by *key_column*."""
    if key_column is None:
        raise EachError(f"@each over the table `{name}` needs key=<column>")
    if key_column not in table.column_names:
        raise EachError(f"@each over `{name}`: the table has no column {key_column!r}")
    items: dict[str, EachItem] = {}
    for row in table.to_pylist():
        if row[key_column] is None:
            raise EachError(f"@each over `{name}`: a row has a null {key_column!r}")
        key = str(row[key_column])
        if key in items:
            raise EachError(f"@each over `{name}`: two rows have the {key_column!r} {key!r}")
        items[key] = _item(key, to_serialization_safe(row, keep_none=True))
    return list(items.values())


def items_of_mount(
    root: Path,
    glob: str | None,
    *,
    versions: Mapping[str, str] | None = None,
    digests_path: Path | None = None,
) -> list[EachItem]:
    """One item per file, named by its relative path, keyed by its content.

    *versions* are what the mount was keyed on: a local mount's file digests, a remote
    listing's versions. A file with none (a pinned mount's, or a listing without them)
    is read, through the digest cache at *digests_path* when it is a local mount's.
    """
    if not root.is_dir():
        raise EachError(f"@each over a mount needs a folder, and {root} is not one")
    listed = [f for f in local_files(root) if glob is None or glob_matches(f[0], glob)]
    if digests_path is not None:
        listed = without_digest_cache(listed, digests_path)
    unversioned = [f for f in listed if versions is None or f[0] not in versions]
    read: dict[str, str] = {}
    if unversioned and digests_path is not None:
        with digest_cache(digests_path) as cache:
            read = file_digests(cache, unversioned)
    items = []
    for relative, path, _ in listed:
        if versions is not None and relative in versions:
            digest = versions[relative]
        elif relative in read:
            digest = read[relative]
        elif digests_path is not None:
            continue  # gone since the walk
        else:
            with path.open("rb") as handle:
                digest = _sha256(handle)
        items.append(EachItem(key=relative, digest=digest, path=path))
    return items


def items_of_files(files: Mapping[str, tuple[str, str]]) -> list[EachItem]:
    """One item per file of a remote mount, by its relative path, from each file's address
    and listed version: for a worker, which downloads the one file it runs on."""
    return [
        EachItem(key=relative, digest=version, uri=uri)
        for relative, (uri, version) in files.items()
    ]


def mounts_of_item(
    mounts: list[MountSpec], spec: Mapping[str, str], item: EachItem
) -> list[MountSpec]:
    """What a worker mounts to run *item*: its file under the item's name, and not the
    mount it was listed from. Without that one's pin: the item is keyed on the file's
    version, and the worker reads what a pin names from its cache."""
    source = next(mount for mount in mounts if mount.name == spec["source"])
    return [
        *(mount for mount in mounts if mount.name not in (spec["source"], spec["name"])),
        source.model_copy(update={"name": spec["name"], "uri": item.uri, "pin": None}),
    ]


def instance_id(manifest_id: str, key: str) -> str:
    """Where an item's value is stored: beside the manifest, whose id an import may rename."""
    return f"{manifest_id.partition('@')[0]}@variant={instance_name(key)}"


def encode_manifest(
    manifest_id: str,
    entries: list[tuple[str, str, int]],
    displays: list[tuple[str, str, int]] | None = None,
) -> bytes:
    """A manifest of ``(item key, instance's artifact id, version)``, by key, and of the
    ``(item key, display's artifact id, version)`` the items showed, in the order shown.

    An entry names an id only when the value landed somewhere other than beside it.
    """
    manifest: dict[str, Any] = {
        "items": [
            [key, version]
            if artifact_id == instance_id(manifest_id, key)
            else [key, version, artifact_id]
            for key, artifact_id, version in sorted(entries)
        ]
    }
    if displays:
        manifest["displays"] = [list(display) for display in displays]
    return _encoded(manifest)


def manifest_refs(manifest_id: str, manifest: bytes) -> list[tuple[str, str, int]]:
    """A manifest's ``(item key, artifact id, version)``.

    Raises:
        EachError: it is not one, as an import can hold any bytes under this type.
    """
    try:
        refs = []
        for key, version, *elsewhere in json.loads(manifest)["items"]:
            artifact_id = str(elsewhere[0]) if elsewhere else instance_id(manifest_id, str(key))
            refs.append((str(key), artifact_id, int(version)))
        return refs
    except (ValueError, KeyError, TypeError) as exc:
        raise EachError(f"not an @each manifest: {exc}") from exc


def manifest_displays(manifest: bytes) -> list[tuple[str, str, int]]:
    """A manifest's ``(item key, display's artifact id, version)``, in the order shown.

    Raises:
        EachError: it is not one, as an import can hold any bytes under this type.
    """
    try:
        return [
            (str(key), str(artifact_id), int(version))
            for key, artifact_id, version in json.loads(manifest).get("displays", [])
        ]
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise EachError(f"not an @each manifest: {exc}") from exc


def relocate(
    manifest: bytes, manifest_id: str, landed: dict[tuple[str, int], tuple[str, int]]
) -> bytes:
    """The manifest naming where each instance *landed* in another store.

    Without the displays: a copy carries the values, not what showed them.
    """
    return encode_manifest(
        manifest_id,
        [
            (key, *landed.get((artifact_id, version), (artifact_id, version)))
            for key, artifact_id, version in manifest_refs(manifest_id, manifest)
        ],
    )


def rows_of(artifact_mgr: Any, var_name: str, versions: list[Any]) -> bytes:
    """Every instance's table as one Arrow IPC blob.

    Raises:
        EachError: an instance's value is not a table.
    """
    import pyarrow as pa

    from strata.artifact.table_export import arrow_table_from_ipc

    tables = []
    for version in versions:
        content_type = version.params.get("content_type")
        if content_type != "arrow/ipc":
            raise EachError(
                f"@write_table `{var_name}`: {version.id} is {content_type}, not a table"
            )
        blob = artifact_mgr.load_artifact_data(version.id, version.version)
        try:
            tables.append(arrow_table_from_ipc(blob, f"{version.id}@v={version.version}"))
        except ValueError as exc:
            raise EachError(f"@write_table `{var_name}`: {exc}") from exc
    rows = pa.concat_tables(tables, promote_options="permissive")
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, rows.schema) as writer:
        writer.write_table(rows)
    return sink.getvalue().to_pybytes()


def collectable_instances(artifact_mgr: Any) -> list[tuple[str, int]]:
    """Every stored instance version, for a sweep: a kept manifest requires the ones it names.

    None while a run is assembling, whose manifest does not require what it will name yet.
    """
    if is_assembling(artifact_mgr.artifact_dir):
        return []
    versions = artifact_mgr.artifact_store.list_versions_by_id_prefix(
        f"nb_{artifact_mgr.notebook_id}_cell_"
    )
    return [(v.id, v.version) for v in versions if is_instance_id(v.id)]
