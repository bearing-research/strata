"""Module export: defs and classes a downstream cell reads, written as synthetic artifacts."""

from __future__ import annotations

import hashlib
import json
import logging
import shutil
import sqlite3
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

from vestigo.provenance import derive_subkey

from strata.notebook.cell_traceback import cell_filename
from strata.notebook.harness_user import read_run_file, write_run_file
from strata.notebook.immutability import LONG_RUN_MS
from strata.notebook.module_export import (
    ModuleExportPlan,
    build_module_export_plan,
    filled_by_calls,
    runtime_binding_names,
)
from strata.notebook.provenance import compute_source_hash, safe_filename_stem

if TYPE_CHECKING:
    from strata.notebook.executor_host import ExecutorHost

logger = logging.getLogger(__name__)

_CODE_KINDS = ("function", "async function", "class")

# What a long run may keep of what no cell reads: 100 MB for each second it ran.
_KEPT_BYTES_PER_MS = 100_000


def kept_bytes(ran_ms: float, output_dir: Path) -> float:
    """The most a run of *ran_ms* keeps of what no cell reads. Its files are in
    *output_dir*, and as much disk as they take is left free."""
    return min(ran_ms * _KEPT_BYTES_PER_MS, shutil.disk_usage(output_dir).free)


def kept_unread(host: ExecutorHost, cell_id: str, ran_ms: float = 0.0) -> set[str]:
    """What a scratchpad cell defines that nothing reads yet: kept too, best-effort, so the
    first reader loads it. A plain notebook keeps only what is read, unless the run was
    long (*ran_ms*): writing the next cell must not repeat it."""
    if host.dag is None or not (host.notebook_state.scratchpad or ran_ms >= LONG_RUN_MS):
        return set()
    cell = host.notebook_state.get_cell(cell_id)
    if cell is None:
        return set()
    return set(cell.defines) - host.dag.consumed_variables.get(cell_id, set())


def unshared_code(source: str) -> set[str]:
    """The defs and classes *source* defines: kept only as a module export, never pickled."""
    plan = build_module_export_plan(source, injectable=frozenset())
    return set(plan.blocking_symbols) | {
        name for name, symbol in plan.exported_symbols.items() if symbol.kind in _CODE_KINDS
    }


class _Shared(NamedTuple):
    """What of a cell's code others read, or why it cannot be shared."""

    plan: ModuleExportPlan
    # The defs, classes and constants to export; empty when nothing is read.
    names: list[str]
    # Unread code a scratchpad or a long run keeps.
    kept_code: list[str]
    error: str | None = None


def _upstream_producer(host: ExecutorHost, cell_id: str, name: str) -> str | None:
    """The cell that *cell_id*'s code has *name* from; ``None`` for a value of its own.
    A later cell may define the same name: it is neither."""
    if host.dag is None:
        return None
    cell = next((c for c in host.notebook_state.cells if c.id == cell_id), None)
    if cell is not None and name in cell.defines:
        return None
    producer = host.dag.read_producer(cell_id, name)
    return producer if isinstance(producer, str) else None


def _shared_code(
    host: ExecutorHost,
    cell_id: str,
    source: str,
    ran_ms: float = 0.0,
    outputs: dict[str, Any] | None = None,
) -> _Shared | None:
    """What of *source* is exported for the cells that read it, told from the code alone;
    ``None`` when nothing is. After a run, a cache its functions fill that *outputs* could
    not store is exported as the cell writes it down, for them to fill again."""
    if host.dag is None:
        return None

    consumed_vars = host.dag.consumed_variables.get(cell_id, set())
    kept = kept_unread(host, cell_id, ran_ms)
    if not consumed_vars and not kept:
        return None

    # Upstream-produced names can be hydrated into the synthetic module at load time
    # instead of blocking a def/class that closes over them.
    this_cell = next((c for c in host.notebook_state.cells if c.id == cell_id), None)
    cross_cell = frozenset(
        v
        for v in ([*this_cell.references, *this_cell.builtin_references] if this_cell else [])
        if _upstream_producer(host, cell_id, v) is not None
    )
    # Same-cell runtime values (a loaded model, a cwd-derived path) can be hydrated too.
    injectable = cross_cell | runtime_binding_names(source)
    if outputs is not None:
        injectable -= {
            name
            for name in filled_by_calls(source) - consumed_vars
            if "file" not in outputs.get(name, {}) or "error" in outputs[name]
        }

    plan = build_module_export_plan(source, injectable=injectable)
    exportable_vars = sorted(set(plan.exported_symbols) & set(consumed_vars))
    blocked_vars = sorted(plan.blocking_symbols & set(consumed_vars))
    # Unread code is kept as its export where it can be. Where it cannot, it is left for
    # its first reader to rerun: then refused, or in a scratchpad, pickled by value.
    kept_code = sorted(
        name
        for name in kept & set(plan.exported_symbols)
        if plan.exported_symbols[name].kind in _CODE_KINDS
    )
    # Constants alone don't trigger module-export (``x = 1`` stays a plain int). They
    # ride the module only when the cell also exports a def/class something reads.
    if not blocked_vars and not any(
        plan.exported_symbols[name].kind in _CODE_KINDS for name in exportable_vars
    ):
        exportable_vars = []
    if not exportable_vars and not blocked_vars and not kept_code:
        return None

    if not plan.is_exportable:
        if not exportable_vars and not blocked_vars:
            return None
        if host.notebook_state.scratchpad:
            # Pickled by value instead (the harness wrote it): a copy of the code and of
            # what it uses as of this run, as every scratchpad value is.
            return None
        joined_vars = ", ".join(sorted(set(exportable_vars) | set(blocked_vars)))
        return _Shared(
            plan,
            exportable_vars,
            kept_code,
            "This cell defines reusable code used downstream "
            f"({joined_vars}), but it cannot be shared across cells yet: "
            f"{plan.format_error()}",
        )
    return _Shared(plan, exportable_vars, kept_code)


def export_refusal(host: ExecutorHost, cell_id: str, source: str) -> str | None:
    """Why a run of *source* would be refused for the code it shares, known without
    running it: a long run is not lost to it."""
    shared = _shared_code(host, cell_id, source)
    return shared.error if shared is not None else None


def closed_over(host: ExecutorHost, cell_id: str, source: str) -> set[str]:
    """The cell's own runtime values its exported code uses, stored with that code."""
    shared = _shared_code(host, cell_id, source)
    if shared is None or shared.error is not None:
        return set()
    return {
        name
        for name in shared.plan.injected_inputs
        if _upstream_producer(host, cell_id, name) is None
    }


def write_module_export_outputs(
    host: ExecutorHost,
    cell_id: str,
    source: str,
    output_dir: Path,
    provenance_hash: str,
    outputs: dict[str, Any],
    ran_ms: float = 0.0,
) -> str | None:
    """Write synthetic module artifacts for cross-cell defs/classes. After a run of
    *ran_ms*, unread ones too when it was long (:func:`kept_unread`).

    Returns an error string when a downstream-consumed definition cannot be
    exported safely.
    """
    shared = _shared_code(host, cell_id, source, ran_ms, outputs)
    if shared is None:
        return None
    if shared.error is not None:
        return shared.error
    export_plan, exportable_vars, kept_code, _ = shared
    code_exports = bool(exportable_vars)
    cells_by_id = {c.id: c for c in host.notebook_state.cells}
    if not code_exports and not host.notebook_state.scratchpad:
        # Only unread code, whose values are stored with it: as much as any unread value may.
        size = sum(outputs.get(name, {}).get("bytes", 0) for name in export_plan.injected_inputs)
        if size > kept_bytes(ran_ms, output_dir):
            return None

    # Pin each injected name to the upstream variable's versioned artifact URI. If one
    # can't be pinned, block rather than ship a module that NameErrors at call time.
    injected_refs: dict[str, str] = {}
    for name in sorted(export_plan.injected_inputs):
        prod_id = _upstream_producer(host, cell_id, name)
        if prod_id is not None:
            prod_cell = cells_by_id.get(prod_id)
            uri = prod_cell.artifact_uris.get(name) if prod_cell is not None else None
        else:
            # Same-cell: persist the runtime value now (store is idempotent by provenance, so
            # the later _store_outputs pass is a no-op) and pin its URI.
            try:
                uri = _store_same_cell_injected(
                    host, cell_id, name, output_dir, outputs, provenance_hash, source
                )
            except (OSError, sqlite3.Error):
                if code_exports:
                    raise
                logger.warning("Kept no code of cell %s: `%s` was not stored", cell_id, name)
                return None
        if uri is None:
            if not code_exports or host.notebook_state.scratchpad:
                # Nothing exported reads it, or a scratchpad keeps the code by value.
                return None
            return (
                "This cell defines reusable code used downstream "
                f"({', '.join(exportable_vars)}), "
                f"but a value it closes over (`{name}`) isn't available to "
                "share yet."
            )
        injected_refs[name] = uri
    exportable_vars = sorted({*exportable_vars, *kept_code})

    source_hash = compute_source_hash(source)
    notebook_id = host.notebook_state.id
    # Fold the injected identity into the module name so sys.modules can't alias two
    # hydrations of the same slice.
    injected_tag = hashlib.sha256(
        "|".join(f"{k}={v}" for k, v in sorted(injected_refs.items())).encode()
    ).hexdigest()

    module_suffix = source_hash[:12]
    if injected_refs:
        module_suffix = f"{source_hash[:12]}_{injected_tag[:8]}"
    # What a traceback through its code names, as a run of the cell does. A slice is
    # its own text, with its own line numbers: named apart, so neither quotes the other.
    filename = cell_filename(cell_id)
    if export_plan.sliced:
        filename = f"{filename[:-1]}: its definitions>"
    # One module for all that the cell shares, as the cell itself is: a module for each name
    # would make its class twice, and ``isinstance`` in its own function would say no.
    module_name = f"nb_{notebook_id}_{cell_id}_{module_suffix}"

    for var_name in exportable_vars:
        symbol = export_plan.exported_symbols[var_name]
        descriptor = {
            "module_name": module_name,
            "symbol_name": var_name,
            "kind": symbol.kind,
            "source": export_plan.module_source,
            "filename": filename,
            "provenance_hash": derive_subkey(provenance_hash, var_name),
            "injected": injected_refs,
        }
        file_name = f"{safe_filename_stem(var_name)}.cell_module.json"
        data = json.dumps(descriptor).encode("utf-8")
        write_run_file(output_dir, file_name, data)

        outputs[var_name] = {
            "content_type": "module/cell",
            "file": file_name,
            "bytes": len(data),
            "type": symbol.kind,
            "preview": f"<{symbol.kind} {var_name}>",
        }

    return None


def _store_same_cell_injected(
    host: ExecutorHost,
    cell_id: str,
    var_name: str,
    output_dir: Path,
    outputs: dict[str, Any],
    provenance_hash: str,
    source: str,
) -> str | None:
    """Store a same-cell value an exported def closes over; return its pinned URI or None.

    The harness already wrote its blob to *output_dir*. ``store_cell_output``
    dedups by provenance, so a later ``_store_outputs`` of it is a no-op.
    """
    spec = outputs.get(var_name)
    if not isinstance(spec, dict) or "file" not in spec or "error" in spec:
        return None
    blob_path = output_dir / spec["file"]
    if not blob_path.exists():
        return None
    artifact_mgr = host.get_artifact_manager()
    artifact_version = artifact_mgr.store_cell_output(
        cell_id=cell_id,
        variable_name=var_name,
        blob_data=read_run_file(output_dir, str(spec["file"])),
        content_type=spec.get("content_type", "pickle/object"),
        provenance_hash=derive_subkey(provenance_hash, var_name),
        source_hash=compute_source_hash(source),
        source=source,
    )
    return f"strata://artifact/{artifact_version.id}@v={artifact_version.version}"
