"""Parse a notebook directory: notebook.toml, each cell's entry file and its source."""

from __future__ import annotations

import os
import re
import tomllib
from datetime import UTC, datetime
from pathlib import Path

from pydantic import ValidationError

from strata.notebook.layout import (
    CELL_ENTRY_SUFFIX,
    cell_entry_path,
    cell_entry_paths,
    cell_source_path,
    notebook_updated_at,
)
from strata.notebook.models import (
    AiSettings,
    AnnotationDiagnostic,
    CellLanguage,
    CellMeta,
    CellOutput,
    CellState,
    CellTestResult,
    ConnectionSpec,
    MalformedConnection,
    MountSpec,
    NotebookState,
    NotebookToml,
    VariantGroupConfig,
    WorkerSpec,
    numeric_order,
)


def _parse_connections(
    toml_data: dict,
) -> tuple[list[ConnectionSpec], list[MalformedConnection]]:
    """Split ``[connections.<name>]`` blocks into valid specs and malformed records.

    ``MalformedConnection`` keeps the raw body and an error: annotation
    validation surfaces it, and the writer round-trips it so a typo is not
    erased by an unrelated save. ``extra="allow"`` keeps driver-specific keys.
    Paths stay as written; relative ones are resolved at adapter-open time
    (``cell_executor._resolve_runtime_spec``).
    """
    raw = toml_data.get("connections")
    if not isinstance(raw, dict):
        return [], []
    valid: list[ConnectionSpec] = []
    malformed: list[MalformedConnection] = []
    for name, body in raw.items():
        name_str = str(name)
        if not isinstance(body, dict):
            malformed.append(
                MalformedConnection(
                    name=name_str,
                    body={},
                    error="connection body must be a TOML table",
                )
            )
            continue
        if "driver" not in body:
            malformed.append(
                MalformedConnection(
                    name=name_str,
                    body=dict(body),
                    error="connection is missing required 'driver' key",
                )
            )
            continue
        try:
            valid.append(ConnectionSpec(name=name_str, **body))
        except Exception as exc:
            malformed.append(
                MalformedConnection(
                    name=name_str,
                    body=dict(body),
                    error=f"validation failed: {exc}",
                )
            )
    return valid, malformed


def _parse_catalogs(toml_data: dict) -> dict[str, dict]:
    """``[catalogs.<name>]`` tables; anything else under ``catalogs`` is not a catalog."""
    raw = toml_data.get("catalogs")
    if not isinstance(raw, dict):
        return {}
    return {str(name): dict(body) for name, body in raw.items() if isinstance(body, dict)}


def parse_cell_entry(entry: object, where: str) -> CellMeta:
    """One cell's entry, as *where* (the file it came from) holds it; anything it cannot
    be is refused, naming the cell."""
    if not isinstance(entry, dict):
        raise ValueError(f"{where}: a cell entry is not a table: {entry!r}")
    cell_id = entry.get("id")
    if "language" not in entry:
        languages = ", ".join(f'"{language.value}"' for language in CellLanguage)
        raise ValueError(
            f"{where}: cell {cell_id!r} has no `language`; add one of "
            f'{languages}, e.g. language = "python"'
        )
    try:
        return CellMeta(**entry)
    except ValidationError as exc:
        problems = "; ".join(
            f"{'.'.join(str(part) for part in error['loc'])}: {error['msg']}"
            for error in exc.errors()
        )
        raise ValueError(f"{where}: cell {cell_id!r} is not valid: {problems}") from exc


def display_key(entry: CellMeta | dict) -> tuple[str, str]:
    """Where a cell sits: its order key, then its id for two that tie."""
    if isinstance(entry, CellMeta):
        return entry.order, entry.id
    order = numeric_order(entry.get("order"))
    return (order if isinstance(order, str) else ""), str(entry.get("id"))


def read_cell_entry(path: Path) -> dict:
    """The entry in ``cells/<id>.toml`` at *path*, with its ``id`` (the file's name)."""
    try:
        with open(path, "rb") as f:
            data = tomllib.load(f)
    except (tomllib.TOMLDecodeError, UnicodeDecodeError) as exc:
        raise ValueError(f"cells/{path.name}: {exc}") from exc
    return {**data, "id": path.name.removesuffix(CELL_ENTRY_SUFFIX)}


def load_cell_entries(directory: Path) -> list[dict]:
    """Every cell's entry, in display order."""
    return sorted(map(read_cell_entry, cell_entry_paths(directory)), key=display_key)


def load_cell_metas(directory: Path) -> list[CellMeta]:
    """Every cell's settings, validated, in display order."""
    return [
        parse_cell_entry(entry, f"cells/{entry['id']}{CELL_ENTRY_SUFFIX}")
        for entry in load_cell_entries(directory)
    ]


def _legacy_cell_entries(legacy: object) -> list[dict]:
    """A ``[[cells]]`` list's entries as written, each with the key its place gives it.

    Nothing random or timed goes in, so two people migrating one commit write the same
    files and merge cleanly. Each is checked (``parse_cell_entry``) before it is returned.
    """
    from strata.notebook.order_keys import sequential

    if not isinstance(legacy, list) or not all(isinstance(e, dict) for e in legacy):
        raise ValueError("notebook.toml: `cells` is not a list of tables")
    # As the old parser listed them: by order, ties in file order.
    ordered = sorted(
        legacy, key=lambda e: e["order"] if isinstance(e.get("order"), int | float) else 0
    )
    entries = [
        {**entry, "order": key}
        for entry, key in zip(ordered, sequential(len(ordered)), strict=True)
    ]
    for entry in entries:
        parse_cell_entry(entry, "notebook.toml")
    return entries


def _legacy_cell_metas(legacy: object) -> list[CellMeta]:
    return [parse_cell_entry(entry, "notebook.toml") for entry in _legacy_cell_entries(legacy)]


def _migrate_cell_list(directory: Path, legacy: object) -> None:
    """Move a ``[[cells]]`` list out of notebook.toml, one file per cell.

    Every entry is checked before any file is written, and each goes over as written
    (a blanked secret that names what the cell needs, keys this version does not read);
    a cell that has its own file already keeps it.
    """
    from strata.notebook.writer import _write_cell_entry_data

    for entry in _legacy_cell_entries(legacy):
        if not cell_entry_path(directory, entry["id"]).exists():
            _write_cell_entry_data(directory, entry["id"], entry)


def cell_metas_as_migrated(directory: Path, legacy: object = None) -> list[CellMeta]:
    """The cells a migration of *legacy* (a ``[[cells]]`` list, or None for none) would
    leave, in display order, with nothing written."""
    by_id = {} if legacy is None else {meta.id: meta for meta in _legacy_cell_metas(legacy)}
    by_id.update((meta.id, meta) for meta in load_cell_metas(directory))
    return sorted(by_id.values(), key=display_key)


def cell_ids_on_disk(directory: Path) -> list[str]:
    """The ids of the notebook's cells: those with an entry, and those a ``[[cells]]``
    list not yet migrated still holds (a checkout of an older commit, say)."""
    ids = [path.name.removesuffix(CELL_ENTRY_SUFFIX) for path in cell_entry_paths(directory)]
    try:
        with open(directory / "notebook.toml", "rb") as f:
            legacy = tomllib.load(f).get("cells")
    except (OSError, tomllib.TOMLDecodeError):
        return ids
    if isinstance(legacy, list):
        ids += [e["id"] for e in legacy if isinstance(e, dict) and isinstance(e.get("id"), str)]
    return list(dict.fromkeys(ids))


def parse_notebook(directory: Path, *, migrate: bool = True) -> NotebookState:
    """Parse a notebook directory: notebook.toml plus every cell file.

    An older layout is moved to the current one on disk, unless *migrate* is False
    (``strata validate``): then it is read as migrated and nothing is written.

    Raises:
        FileNotFoundError: If notebook.toml is missing.
        ValueError: If a cell's ``file`` points outside ``cells/``, or a cell has no
            ``language``.
    """
    directory = Path(directory)
    notebook_toml_path = directory / "notebook.toml"

    if not notebook_toml_path.exists():
        raise FileNotFoundError(f"notebook.toml not found at {notebook_toml_path}")

    with open(notebook_toml_path, "rb") as f:
        toml_data = tomllib.load(f)

    # Move legacy runtime fields out of notebook.toml; a no-op once migrated.
    from strata.notebook.runtime_state import (
        load_runtime_state,
        migrate_from_legacy_notebook_toml,
    )
    from strata.notebook.writer import _env_has_meaningful_content

    has_legacy_cache = "cache" in toml_data
    has_legacy_environment = isinstance(toml_data.get("environment"), dict) and bool(
        toml_data.get("environment")
    )
    # Drop an ``[env]`` block that is empty or holds only blanked secrets.
    legacy_env = toml_data.get("env")
    has_empty_env_block = isinstance(legacy_env, dict) and not _env_has_meaningful_content(
        legacy_env
    )
    legacy_cells = toml_data.pop("cells", None)
    if not migrate:
        cell_metas = cell_metas_as_migrated(directory, legacy_cells)
    # The cell list moves to one file per cell, and the edit time to file times: lines
    # every two branches that add a cell would both change.
    elif (
        migrate_from_legacy_notebook_toml(directory, toml_data)
        or has_legacy_cache
        or has_legacy_environment
        or has_empty_env_block
        or legacy_cells is not None
        or "updated_at" in toml_data
    ):
        if legacy_cells is not None:
            _migrate_cell_list(directory, legacy_cells)
        toml_data.pop("updated_at", None)
        toml_data.pop("artifacts", None)
        toml_data.pop("cache", None)
        toml_data.pop("environment", None)
        if has_empty_env_block:
            toml_data.pop("env", None)
        _rewrite_notebook_toml(notebook_toml_path, toml_data)
    if migrate:
        cell_metas = load_cell_metas(directory)
    # Drop legacy sections even when nothing migrated: runtime.json is
    # authoritative for them.
    toml_data.pop("artifacts", None)
    toml_data.pop("cache", None)
    toml_data.pop("environment", None)

    runtime_state = load_runtime_state(directory)
    runtime_cells = runtime_state.cells

    created_at = toml_data.get("created_at")
    if created_at is None:
        created_at = datetime.now(tz=UTC)

    _parsed_connections, _parsed_malformed = _parse_connections(toml_data)
    _parsed_variant_groups = _parse_variant_groups(toml_data)

    notebook_toml = NotebookToml(
        notebook_id=toml_data.get("notebook_id", ""),
        name=toml_data.get("name", "Untitled Notebook"),
        created_at=created_at,
        scratchpad=toml_data.get("scratchpad", False),
        worker=toml_data.get("worker"),
        timeout=toml_data.get("timeout"),
        env=toml_data.get("env", {}),
        workers=[WorkerSpec(**worker) for worker in toml_data.get("workers", [])],
        cells=cell_metas,
        mounts=[MountSpec(**m) for m in toml_data.get("mounts", [])],
        connections=_parsed_connections,
        malformed_connections=_parsed_malformed,
        variant_groups=_parsed_variant_groups,
        ai=toml_data.get("ai", {}),
        catalogs=_parse_catalogs(toml_data),
        secret_manager=toml_data.get("secret_manager", {}),
        r=toml_data.get("r", {}),
        artifacts=toml_data.get("artifacts", {}),
        environment=toml_data.get("environment", {}),
        cache=toml_data.get("cache", {}),
    )

    cells_dir = directory / "cells"
    cell_states: list[CellState] = []

    notebook_mounts = {m.name: m for m in notebook_toml.mounts}

    for position, cell_meta in enumerate(notebook_toml.cells):
        cell_file = cell_source_path(directory, cell_meta.id, cell_meta.file)
        source = ""
        file_missing = None

        if cell_file.is_file():
            with open(cell_file, encoding="utf-8") as f:
                source = f.read()
        else:
            file_missing = f"cells/{cell_meta.file}"

        # A hand-edited id with path separators must not escape ``cells/``.
        test_path = os.path.realpath(os.path.join(cells_dir, f"{cell_meta.id}.test.py"))
        cells_root = os.path.realpath(cells_dir)
        test_source = ""
        if test_path.startswith(cells_root + os.sep) and os.path.isfile(test_path):
            with open(test_path, encoding="utf-8") as f:
                test_source = f.read()

        # Cell-level mounts override notebook-level defaults
        resolved_mounts = dict(notebook_mounts)
        for m in cell_meta.mounts:
            resolved_mounts[m.name] = m
        resolved_worker = cell_meta.worker or notebook_toml.worker
        resolved_timeout = (
            cell_meta.timeout if cell_meta.timeout is not None else notebook_toml.timeout
        )
        resolved_env = dict(notebook_toml.env)
        resolved_env.update(cell_meta.env)
        runtime_cell = runtime_cells.get(cell_meta.id)
        if runtime_cell is not None:
            display_outputs = [CellOutput(**d) for d in runtime_cell.display_outputs]
            if not display_outputs and runtime_cell.display:
                display_outputs = [CellOutput(**runtime_cell.display)]
        else:
            display_outputs = []

        test_result = (
            CellTestResult(**runtime_cell.test_result)
            if runtime_cell is not None and runtime_cell.test_result
            else None
        )

        inputs = (runtime_cell.inputs if runtime_cell is not None else None) or {}

        from strata.notebook.writer import load_cell_console_output

        console_stdout, console_stderr = load_cell_console_output(directory, cell_meta.id)

        # Persisted provenance lets compute_staleness() classify a reopened
        # notebook's cells as READY / STALE without re-executing.
        cell_states.append(
            CellState(
                id=cell_meta.id,
                source=source,
                file_missing=file_missing,
                test_source=test_source,
                test_result=test_result,
                language=cell_meta.language,
                order=position,
                created_by=cell_meta.created_by,
                updated_by=cell_meta.updated_by,
                worker=resolved_worker,
                worker_override=cell_meta.worker,
                timeout=resolved_timeout,
                timeout_override=cell_meta.timeout,
                env=resolved_env,
                env_overrides=dict(cell_meta.env),
                mounts=list(resolved_mounts.values()),
                mount_overrides=list(cell_meta.mounts),
                display_outputs=display_outputs,
                display_output=display_outputs[-1] if display_outputs else None,
                console_stdout=console_stdout,
                console_stderr=console_stderr,
                last_provenance_hash=runtime_cell.last_provenance_hash if runtime_cell else None,
                last_source_hash=runtime_cell.last_source_hash if runtime_cell else None,
                last_env_hash=runtime_cell.last_env_hash if runtime_cell else None,
                last_key_parts=runtime_cell.last_key_parts if runtime_cell else None,
                last_reopen_identity=(runtime_cell.last_reopen_identity if runtime_cell else None),
                unsaved_outputs=dict(runtime_cell.unsaved_outputs) if runtime_cell else {},
                unsaved_key=runtime_cell.unsaved_key if runtime_cell else None,
                error=runtime_cell.last_error if runtime_cell else None,
                error_full=runtime_cell.last_error_full if runtime_cell else None,
                error_source_hash=(runtime_cell.last_error_source_hash if runtime_cell else None),
                run_diagnostics=(
                    [AnnotationDiagnostic(**d) for d in runtime_cell.run_diagnostics]
                    if runtime_cell
                    else []
                ),
                read_fingerprints=dict(runtime_cell.read_fingerprints) if runtime_cell else {},
                shared_outputs=list(runtime_cell.shared_outputs) if runtime_cell else [],
                widget_values=dict(runtime_cell.widget_values) if runtime_cell else {},
                inputs=inputs.get("inputs", []),
                inputs_machine=inputs.get("machine"),
                remote_worker=runtime_cell.remote_worker if runtime_cell else None,
                remote_transport=runtime_cell.remote_transport if runtime_cell else None,
            )
        )

    return NotebookState(
        id=notebook_toml.notebook_id,
        name=notebook_toml.name,
        scratchpad=notebook_toml.scratchpad,
        worker=notebook_toml.worker,
        timeout=notebook_toml.timeout,
        env=dict(notebook_toml.env),
        workers=list(notebook_toml.workers),
        mounts=list(notebook_toml.mounts),
        connections=list(notebook_toml.connections),
        malformed_connections=list(notebook_toml.malformed_connections),
        catalogs=dict(notebook_toml.catalogs),
        ai=AiSettings.from_table(notebook_toml.ai),
        secret_manager_config=dict(notebook_toml.secret_manager),
        r=dict(notebook_toml.r),
        cells=cell_states,
        variant_active_selections={vg.group: vg.active for vg in notebook_toml.variant_groups},
        variant_modes={vg.group: vg.mode for vg in notebook_toml.variant_groups},
        path=directory,
        created_at=notebook_toml.created_at,
        updated_at=notebook_updated_at(directory),
    )


def _parse_variant_groups(toml_data: dict) -> list[VariantGroupConfig]:
    """Parse ``[[variant_group]]`` entries into VariantGroupConfig.

    Malformed entries are dropped silently; annotation validation reports an
    active variant that does not exist.
    """
    raw = toml_data.get("variant_group")
    if not isinstance(raw, list):
        return []
    out: list[VariantGroupConfig] = []
    for entry in raw:
        if not isinstance(entry, dict):
            continue
        try:
            out.append(
                VariantGroupConfig(
                    group=entry.get("group", ""),
                    active=entry.get("active", ""),
                    mode=entry.get("mode", "switch"),
                )
            )
        except Exception:
            continue
    return out


def _rewrite_notebook_toml(path: Path, toml_data: dict) -> None:
    """Write a pre-parsed TOML dict back to disk for migration.

    Unlike ``write_notebook_toml``, keeps fields ``NotebookToml`` does not model. When
    the migration only dropped top-level keys, their lines are cut from the text, so the
    file's comments and layout stay; otherwise it is written afresh.
    """
    from strata.notebook.writer import _dump_notebook_toml, _write_text_atomic

    text = path.read_text(encoding="utf-8")
    kept = _without_keys(text, set(tomllib.loads(text)) - set(toml_data))
    try:
        exact = kept is not None and tomllib.loads(kept) == toml_data
    except tomllib.TOMLDecodeError:
        exact = False
    if exact:
        assert kept is not None
        _write_text_atomic(path, kept)
        return
    with open(path, "wb") as f:
        _dump_notebook_toml(toml_data, f)


_TABLE_HEADER = re.compile(r"\s*\[\[?\s*([^\]\s.]+)")
_TOP_LEVEL_KEY = re.compile(r"\s*([A-Za-z0-9_-]+)\s*=")


def _without_keys(text: str, dropped: set[str]) -> str | None:
    """*text* without the top-level keys and tables in *dropped*: their lines, a multi-line
    array's included. ``None`` when a value it would cut spans lines it cannot follow."""
    out: list[str] = []
    in_table = False  # past the first header: no more top-level keys
    skipping_table = False
    # Comments and blank lines at a dropped table's end, kept if a header follows them:
    # they introduce the next section.
    trailing: list[str] = []
    depth = 0  # open brackets of a dropped multi-line value
    for line in text.splitlines(keepends=True):
        if depth:
            depth += _bracket_balance(line)
            continue
        header = _TABLE_HEADER.match(line)
        if header and line.lstrip().startswith("["):
            in_table = True
            was_skipping, skipping_table = skipping_table, header.group(1) in dropped
            if was_skipping and not skipping_table:
                out += trailing
            trailing = []
            if skipping_table:
                continue
        if skipping_table:
            stripped = line.strip()
            trailing = trailing + [line] if not stripped or stripped.startswith("#") else []
            continue
        key = None if in_table else _TOP_LEVEL_KEY.match(line)
        if key and key.group(1) in dropped:
            value = line.split("=", 1)[1]
            if '"""' in value or "'''" in value:
                return None
            depth = max(_bracket_balance(value), 0)
            continue
        out.append(line)
    return None if depth else "".join(out)


def _bracket_balance(line: str) -> int:
    """Opened minus closed brackets on *line*, outside its strings and comment."""
    balance, quote = 0, None
    for char in line:
        if quote:
            quote = None if char == quote else quote
        elif char in "\"'":
            quote = char
        elif char == "#":
            break
        elif char in "[{":
            balance += 1
        elif char in "]}":
            balance -= 1
    return balance
