"""Harness script that runs a cell inside the notebook subprocess.

Takes a manifest JSON path as argv[1], executes the cell source, captures
stdout/stderr and serializes outputs. Runs in the notebook's venv and cannot
``import strata``; ``serializer.py`` in the same directory is loaded via
``importlib.util``.
"""

from __future__ import annotations

import functools
import importlib.util
import io
import os
import platform
import sys
import time
import traceback
from collections.abc import Callable
from contextlib import AbstractContextManager, ExitStack, contextmanager, nullcontext
from pathlib import Path
from typing import Any

# orjson serializes datetime, numpy scalars, Decimal and UUID natively (stdlib
# json truncated manifest.json on them). Every generated pyproject includes it.
import orjson


def _load_local_module(filename: str, module_name: str):
    """Load a sibling module by absolute file path."""
    module_path = Path(__file__).parent / filename
    spec = importlib.util.spec_from_file_location(module_name, module_path)
    assert spec is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


_ser = _load_local_module("serializer.py", "_nb_serializer")
_immut = _load_local_module("immutability.py", "_nb_immutability")
_display = _load_local_module("display/runtime.py", "_nb_display_runtime")
_client_mod = _load_local_module("notebook_client.py", "_nb_client")
_channel = _load_local_module("run_channel.py", "_nb_run_channel")
_lifeline = _load_local_module("lifeline.py", "_nb_lifeline")
_work_dir = _load_local_module("work_dir.py", "_nb_work_dir")
_traceback = _load_local_module("cell_traceback.py", "_nb_cell_traceback")
_audit = _load_local_module("read_audit.py", "_nb_read_audit")
_code = _load_local_module("code_reads.py", "_nb_code_reads")

# Harness-injected, not user inputs: excluded from mutation fingerprinting.
_AMBIENT_NAMES = frozenset({"strata", *_display.DISPLAY_HELPER_NAMES})


# --- Manifest I/O ---


def load_manifest(manifest_path: str) -> dict:
    with open(manifest_path, "rb") as f:
        return orjson.loads(f.read())


# --- Input deserialization ---


def _deserialize_one(var_name: str, spec: dict, output_dir: Path) -> Any:
    """Deserialize one ``{content_type, file}`` spec, or ``_MISSING`` if the file is absent."""
    file_name = spec.get("file", "")
    if not file_name:
        print(f"Warning: no file path for input {var_name}", file=sys.stderr)
        return _MISSING
    full_path = output_dir / file_name
    if not full_path.exists():
        print(f"Warning: input file not found: {full_path}", file=sys.stderr)
        return _MISSING
    try:
        # A module/cell export may carry injected upstream values its defs close
        # over; deserialize those and hydrate the synthetic module.
        injected_specs = spec.get("injected")
        if spec.get("content_type", "") == "module/cell" and injected_specs:
            injected: dict[str, Any] = {}
            for inj_name, inj_spec in injected_specs.items():
                value = _deserialize_one(f"{var_name}__inj__{inj_name}", inj_spec, output_dir)
                if value is not _MISSING:
                    injected[inj_name] = value
            return _ser.deserialize_cell_module_with_injection(full_path, injected)
        return _ser.deserialize_value(spec.get("content_type", ""), full_path)
    except _ser.StrataPrecisionError as e:
        # Attach the variable name; otherwise this surfaces as a bare NameError.
        raise _ser.StrataPrecisionError(
            e.stored_dtype, e.reconstructed_dtype, variable_name=var_name
        ) from e
    except _ser.StrataRArtifactError as e:
        # R-only payload: attach the variable name so the cell fails loudly instead
        # of hitting an unhelpful NameError later.
        raise _ser.StrataRArtifactError(e.file_path, variable_name=var_name) from e
    except Exception as e:
        print(f"Error deserializing {var_name}: {e}", file=sys.stderr)
        return _MISSING


_MISSING = object()


def deserialize_inputs(manifest: dict) -> dict[str, Any]:
    """Deserialize input variables listed in the manifest.

    A normal input is a single ``{content_type, file}`` spec. A sweep-group
    input is ``{"kind": "sweep_dict", "variants": {name: spec}}`` and binds to a
    ``{variant_name: value}`` dict.
    """
    output_dir = Path(manifest.get("output_dir", "/tmp/strata_output"))
    inputs: dict[str, Any] = {}

    for var_name, spec in manifest.get("inputs", {}).items():
        if isinstance(spec, dict) and spec.get("kind") == "sweep_dict":
            bundle: dict[str, Any] = {}
            for variant_name, variant_spec in spec.get("variants", {}).items():
                value = _deserialize_one(var_name, variant_spec, output_dir)
                if value is not _MISSING:
                    bundle[variant_name] = value
            inputs[var_name] = bundle
            continue

        value = _deserialize_one(var_name, spec, output_dir)
        if value is not _MISSING:
            inputs[var_name] = value

    return inputs


def _exec_with_display(source: str, namespace: dict, cell_id: str | None) -> Any | None:
    """Execute source; if the last statement is a bare expression, eval and return it."""
    # The cell's code, and any process it starts, can tell which cell it runs in.
    with _traceback.cell_id_set(cell_id), _traceback.exit_fails_the_cell():
        return _exec_source(source, namespace, cell_id)


def _exec_source(source: str, namespace: dict, cell_id: str | None) -> Any | None:
    import ast as _ast

    filename = _traceback.cell_filename(cell_id)
    # Before the parse: a cell that doesn't parse has a line to quote too.
    _traceback.remember_source(filename, source)
    tree = _ast.parse(source, filename)

    if not tree.body:
        return None

    last = tree.body[-1]
    if isinstance(last, _ast.Expr):
        if len(tree.body) > 1:
            mod = _ast.Module(body=tree.body[:-1], type_ignores=[])
            _ast.fix_missing_locations(mod)
            exec(compile(mod, filename, "exec"), namespace)  # noqa: S102
        expr = _ast.Expression(body=last.value)
        _ast.fix_missing_locations(expr)
        result = eval(compile(expr, filename, "eval"), namespace)  # noqa: S307
        return result if result is not None else None
    else:
        exec(compile(tree, filename, "exec"), namespace)  # noqa: S102
        return None


def inject_mounts(manifest: dict, namespace: dict) -> None:
    """Bind each mount as a ``pathlib.Path`` in the cell namespace.

    Read-only mounts must exist; read-write mounts are created if missing.
    """
    mounts = manifest.get("mounts", {})
    for mount_name, spec in mounts.items():
        local_path = Path(spec.get("local_path", ""))
        if local_path and local_path.exists():
            namespace[mount_name] = local_path
        elif spec.get("mode") == "rw":
            local_path.mkdir(parents=True, exist_ok=True)
            namespace[mount_name] = local_path
        else:
            print(
                f"Warning: mount '{mount_name}' path does not exist: {local_path}",
                file=sys.stderr,
            )


def inject_tables(manifest: dict, namespace: dict) -> None:
    """Inject ``@table`` inputs: ``<name>`` (the URI) and ``<name>_snapshot`` (the resolved id)."""
    tables = manifest.get("tables", {})
    for table_name, spec in tables.items():
        namespace[table_name] = spec.get("uri", "")
        namespace[f"{table_name}_snapshot"] = spec.get("snapshot_id")


def no_client_hint(exc: BaseException, manifest: dict) -> str | None:
    """Why ``strata`` is undefined on a worker, in place of a bare ``NameError``."""
    if manifest.get("strata_url"):
        return None
    # A failing cell's own exception: its attributes, even its class, may raise.
    if not _traceback.safely(
        lambda: bool(isinstance(exc, NameError) and exc.name == "strata"), False
    ):
        return None
    text = (
        "A cell on a worker has no ambient `strata` client, so it cannot scan or read "
        "artifacts through the notebook's server. Do that in a cell that runs on the "
        "server and use its result here."
    )
    # So the traceback carries it too; the hint stands without its note.
    _traceback.safely(lambda: exc.add_note(text), None)
    return text


def read_run_token(manifest: dict) -> None:
    """Take this run's token from stdin into *manifest*, when the server sends one.

    A pipe, not the manifest file, argv or the environment: every cell runs as the same
    user, and another cell could read those.
    """
    if manifest.get("run_token_on_stdin"):
        manifest["strata_run_token"] = sys.stdin.readline().strip()


# What the parent tells a missed batched cell about its client (``BatchContext.cell_client``).
_CLIENT_FIELDS = ("strata_url", "strata_unserved", "strata_promote_url")


def inject_client(manifest: dict, namespace: dict) -> Any:
    """Inject an ambient ``strata`` client bound to the server URL.

    Returns the client so the caller can close it, or ``None`` when no
    ``strata_url`` is set. Call before the namespace is snapshotted, so
    ``strata`` counts as an injected input rather than a cell output.
    """
    url = manifest.get("strata_url")
    if not url:
        return None
    # Path-loaded, not ``import strata``: the notebook venv has only pyarrow + stdlib.
    cell_id = manifest.get("strata_cell_id") or manifest.get("cell_id")
    # The run's token (read_run_token).
    token = manifest.get("strata_run_token")
    headers = {_client_mod.RUN_TOKEN_HEADER: token} if token else None
    # Lets ``strata.promote("rows")`` name an input the way the cell reads it.
    input_uris = {
        name: spec.get("uri", "")
        for name, spec in (manifest.get("inputs") or {}).items()
        if isinstance(spec, dict) and spec.get("uri")
    }
    client = _client_mod.StrataClient(
        base_url=url,
        cell_id=cell_id,
        headers=headers,
        promote_url=manifest.get("strata_promote_url") or None,
        inputs=input_uris,
        unserved=manifest.get("strata_unserved") or None,
        # The executor's pipe, when it opened one: ``strata.checkpoint`` publishes over it.
        channel=_channel.from_pipe(
            manifest, serialize=_ser.serialize_value, deserialize=_ser.deserialize_value
        ),
    )
    namespace["strata"] = client
    return client


def close_client(client: Any) -> None:
    """Close an injected ambient client, swallowing its teardown errors (the cell's own
    ``strata.close = sys.exit`` too). An interrupt still propagates: the batch stops on
    it, and the single run writes its result first."""
    if client is None:
        return
    # In the lambda, so the attribute's own read is guarded too.
    _traceback.safely(lambda: client.close(), None)


@contextmanager
def apply_env_overrides(manifest: dict):
    """Apply manifest-scoped environment overrides for one execution."""
    overrides = {str(key): str(value) for key, value in manifest.get("env", {}).items()}
    previous = {key: os.environ.get(key) for key in overrides}
    os.environ.update(overrides)
    try:
        yield
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def _stored(outputs: dict[str, Any], stored_vars: list[str] | None) -> dict[str, Any]:
    """The outputs a run stores, when the manifest says; else all of them."""
    if stored_vars is None:
        return outputs
    # In definition order: a warning names the output defined first.
    kept = set(stored_vars)
    return {name: value for name, value in outputs.items() if name in kept}


def execute_cell(
    source: str,
    inputs: dict,
    mutation_defines: list[str] | None = None,
    loop_until_expr: str | None = None,
    stdout_capture: io.StringIO | None = None,
    stderr_capture: io.StringIO | None = None,
    cell_id: str | None = None,
    around_body: Callable[[], AbstractContextManager[Any]] = nullcontext,
    stored_vars: list[str] | None = None,
) -> tuple[dict, list[Any], str, str, list[dict], dict[str, Any] | None]:
    """Execute a cell; return outputs, displays, captured streams, mutations and loop state.

    *around_body* wraps the cell's own code alone, its body and ``loop_until`` (a run's
    audit, the project on the path), as the warm worker and the batch path wrap theirs.

    ``mutation_defines`` (in-place mutations such as ``df["col"] = ...``) are always
    serialized, even when ``id()`` is unchanged. With ``loop_until_expr`` set, the
    expression is evaluated after the body and ``loop_state`` carries
    ``until_reached`` (or ``error``); otherwise ``loop_state`` is ``None``.
    Captured text is returned only on success, so a caller that needs the output of
    a cell that raised passes its own ``stdout_capture`` / ``stderr_capture``.
    """
    namespace = dict(inputs)
    display_capture = _display.DisplayCapture()
    display_capture.install(namespace)
    mutation_set = set(mutation_defines or [])

    old_stdout, old_stderr = sys.stdout, sys.stderr
    stdout_capture = io.StringIO() if stdout_capture is None else stdout_capture
    stderr_capture = io.StringIO() if stderr_capture is None else stderr_capture

    try:
        sys.stdout = stdout_capture
        sys.stderr = stderr_capture

        namespace_before = set(namespace.keys())
        input_identities = {name: id(namespace[name]) for name in namespace_before}
        input_snapshots = _immut.snapshot_inputs(
            namespace, [n for n in namespace_before if n not in _AMBIENT_NAMES]
        )

        loop_state: dict[str, Any] | None = None
        with display_capture.capture_side_effects(), around_body():
            _display_value = _exec_with_display(source, namespace, cell_id)
            # The cell's code too (only a loop's, which runs cold).
            if loop_until_expr is not None:
                loop_state = _eval_loop_until(loop_until_expr, namespace)

        _skip = {"__builtins__", "__name__", "__doc__", "__package__"}
        new_vars: dict[str, Any] = {}
        for name, value in namespace.items():
            if name.startswith("_") or name in _skip:
                continue
            if (
                name not in namespace_before
                or id(value) != input_identities.get(name)
                or name in mutation_set
            ):
                new_vars[name] = value

        display_values = display_capture.resolve(_display_value)

        # Only inputs mutated in place AND not exported: an exported mutation reaches
        # downstream correctly.
        mutation_warnings = list(
            _immut.detect_mutations(namespace, input_snapshots, exported_names=set(new_vars))
        )
        # Outputs sharing a mutable object decouple once stored as separate artifacts
        # (e.g. an optimizer over a model's parameters). Only what is stored: ``fig, ax``
        # share a figure, harmlessly, while neither is kept. A manifest that does not
        # say (an older server's) has every output checked.
        mutation_warnings.extend(
            _immut.detect_shared_mutable_outputs(_stored(new_vars, stored_vars))
        )
        return (
            new_vars,
            display_values,
            stdout_capture.getvalue(),
            stderr_capture.getvalue(),
            mutation_warnings,
            loop_state,
        )

    finally:
        sys.stdout = old_stdout
        sys.stderr = old_stderr


def _eval_loop_until(expr: str, namespace: dict[str, Any]) -> dict[str, Any]:
    """Evaluate ``@loop_until`` in the cell namespace.

    Returns ``until_reached`` (bool) and, if compiling or evaluating fails, an
    ``error`` message, which the parent reports as the cell's failure.
    """
    try:
        code = compile(expr, "<loop_until>", "eval")
    except SyntaxError as exc:
        return {
            "until_reached": False,
            "error": f"@loop_until syntax error: {exc.msg}",
        }

    try:
        with _traceback.exit_fails_the_cell("the @loop_until predicate"):
            result = eval(code, namespace)  # noqa: S307 (the user declares the predicate)
    except Exception as exc:
        return {
            "until_reached": False,
            "error": f"@loop_until evaluation failed: {_traceback.error_text(exc)}",
        }

    return {"until_reached": bool(result)}


# --- Batch execution (run-all single-process mode) ---
#
# Many cells exec in one process. The batch keeps every name its cells bind, and each
# cell runs in a view of it holding only the names wired to it, as a single run's
# namespace holds only its inputs. The parent owns
# provenance, cache and persist; this harness runs bodies and serializes.
# Pipes: frame_out (harness -> parent, line-delimited JSON) and resp_in
# (parent -> harness, cache_check / persist responses). Blobs travel as files
# in ``output_dir/<cell_id>/{var_name}{ext}``, never inline.


_MISSING = object()


def build_env_identity() -> str:
    """Which interpreter, on which machine, produced these bytes.

    Recorded on every artifact, not hashed: folding the platform into the key would
    kill cross-machine (Mac locally, Linux in CI) cache hits. Computed here because
    this is the process that ran the cell. Not normalised: ``arm64`` and
    ``aarch64`` stay distinct, since nothing here can vouch they are portable.
    """
    version = f"{sys.version_info.major}.{sys.version_info.minor}"
    return (
        f"{platform.python_implementation().lower()}-{version}-{sys.platform}-{platform.machine()}"
    )


def _send_frame(stream: Any, frame_type: str, payload: dict) -> None:
    """Write one length-line JSON frame to the parent and flush."""
    line = orjson.dumps({"type": frame_type, "payload": payload}) + b"\n"
    stream.write(line)
    stream.flush()


def _recv_response(stream: Any) -> dict:
    """Read one JSON response line from the parent."""
    line = stream.readline()
    if not line:
        raise RuntimeError("Batch response pipe closed unexpectedly")
    return orjson.loads(line)


def _elapsed_ms(started: float) -> float:
    return (time.perf_counter() - started) * 1000


class _StoredGlobals:
    """The upstream values of the stored functions a batch loaded, in their own modules.

    A single run loads a function with the stored values each time; a batched cell that
    changes one in place (by calling the function) must not pass that on to later cells.
    """

    def __init__(self) -> None:
        self._slots: dict[str, tuple[Any, str, dict, Path]] = {}

    def track(self, value: Any, spec: dict, base_dir: Path) -> None:
        module = sys.modules.get(getattr(value, "__module__", None) or "")
        if module is None:
            return
        for name, injected_spec in (spec.get("injected") or {}).items():
            self._slots[f"{module.__name__}.{name}"] = (module, name, injected_spec, base_dir)

    def _view(self) -> dict[str, Any]:
        return {
            key: module.__dict__[name]
            for key, (module, name, _, _) in self._slots.items()
            if name in module.__dict__
        }

    def snapshot(self) -> list:
        view = self._view()
        return _immut.snapshot_inputs(view, list(view))

    def restore_changed(self, snapshots: list) -> None:
        for warning in _immut.detect_mutations(self._view(), snapshots):
            module, name, spec, base_dir = self._slots[warning["var_name"]]
            value = _deserialize_one(name, spec, base_dir)
            if value is not _MISSING:
                module.__dict__[name] = value


def _run_one_batched_cell(
    cell: dict,
    namespace: dict,
    output_dir: Path,
    frame_out: Any,
    resp_in: Any,
    manifest: dict,
    published: dict[str, tuple[str, Path]],
    stored_globals: _StoredGlobals,
    views: list[dict[str, Any]],
) -> tuple[str, str | None]:
    """Execute one cell within a batch; return ``(status, failed_reason)``.

    ``status`` is ``"ok"``, ``"cell_error"`` or ``"persist_failed"``;
    ``failed_reason`` matches ``batch_end``'s ``reason`` field. ``published`` maps each
    variable the batch can read to the file it was stored as; the cell adds its own.
    """
    cell_id = cell["cell_id"]
    source = cell["source"]
    consumed_vars: list[str] = list(cell.get("consumed_vars") or [])
    references: list[str] = list(cell.get("references") or [])
    inputs: list[str] = list(cell.get("inputs") or [])
    mutation_defines: set[str] = set(cell.get("mutation_defines") or [])
    cell_env: dict = cell.get("env") or {}
    mount_manifest: dict = cell.get("mount_manifest") or {}
    table_manifest: dict = cell.get("table_manifest") or {}
    source_hash: str = cell.get("source_hash", "")
    env_hash: str = cell.get("env_hash", "")

    cell_output_dir = output_dir / cell_id
    cell_output_dir.mkdir(parents=True, exist_ok=True)

    _send_frame(frame_out, "cell_start", {"cell_id": cell_id})
    started = time.perf_counter()

    # The cell runs in what a single run would give it: the names wired to it, not every
    # name the batch has bound, which it could read where the analysis cannot see (#1732).
    view: dict[str, Any] = {name: namespace[name] for name in inputs if name in namespace}
    # Kept: the functions it defines read it as their globals.
    views.append(view)
    inject_mounts({"mounts": mount_manifest}, view)
    inject_tables({"tables": table_manifest}, view)
    ambient_client = None

    try:
        with apply_env_overrides({"env": cell_env}):
            # Parent decides hit/miss.
            _send_frame(frame_out, "cache_check", {"cell_id": cell_id})
            response = _recv_response(resp_in)

            # After the response, which carries every input's artifact uri (needed by
            # ``strata.promote("rows")``). Before the namespace snapshot below, so
            # ``strata`` counts as an injected input, not a cell output.
            ambient_client = inject_client(
                {
                    **cell,
                    # A missed cell's client, told now: a run outside a server starts one
                    # for it only when one runs.
                    **{k: v for k, v in response.items() if k in _CLIENT_FIELDS},
                    "inputs": response.get("input_uris") or {},
                    "strata_run_token": manifest.get("strata_run_token"),
                },
                view,
            )

            if response.get("error"):
                # The parent's hit could not be served, and the cell must not run instead.
                _send_frame(
                    frame_out,
                    "cell_error",
                    {"cell_id": cell_id, "error": response["error"]},
                )
                return ("cell_error", "cell_error")

            if response.get("cache_hit"):
                # Parent has already materialized blobs into cell_output_dir.
                cached_outputs: dict = response.get("cached_outputs") or {}
                for var_name, spec in cached_outputs.items():
                    content_type = spec.get("content_type", "")
                    file_name = spec.get("file", "")
                    if not content_type or not file_name:
                        continue
                    blob_path = cell_output_dir / file_name
                    if not blob_path.exists():
                        continue
                    try:
                        value = _deserialize_one(var_name, spec, cell_output_dir)
                    except Exception as exc:
                        print(
                            f"Warning: failed to load cached {var_name} for {cell_id}: {exc}",
                            file=sys.stderr,
                        )
                    else:
                        if value is not _MISSING:
                            namespace[var_name] = value
                            published[var_name] = (content_type, blob_path)
                            stored_globals.track(value, spec, cell_output_dir)
                _send_frame(
                    frame_out,
                    "cell_output",
                    {
                        "cell_id": cell_id,
                        "cache_hit": True,
                        "duration_ms": _elapsed_ms(started),
                        "outputs": cached_outputs,
                        "display_outputs": response.get("cached_displays") or [],
                        # The replayed console, as single-cell returns it on a hit.
                        "stdout": response.get("stdout", ""),
                        "stderr": response.get("stderr", ""),
                    },
                )
                return ("ok", None)

            # Cache miss: execute the body.
            display_capture = _display.DisplayCapture()
            display_capture.install(view)
            stdout_capture = io.StringIO()
            stderr_capture = io.StringIO()
            old_stdout, old_stderr = sys.stdout, sys.stderr
            sys.stdout = stdout_capture
            sys.stderr = stderr_capture
            # An input changed in place is put back from its file after the cell (below).
            # Every value the batch published, not only those the cell names: it can change
            # one through a function's globals or a container that holds it.
            input_snapshots = _immut.snapshot_inputs(
                namespace, sorted(set(references) | set(published))
            )
            globals_snapshots = stored_globals.snapshot()
            given = {name: id(value) for name, value in view.items()}
            # What a later hit saves: the body and its serialization, not the cell's
            # share of the batch's setup or the parent's persist.
            started = time.perf_counter()
            try:
                try:
                    with display_capture.capture_side_effects(), _audit.recording() as observed:
                        display_value = _exec_with_display(source, view, cell_id)
                except Exception as exc:
                    hint = _work_dir.hint(exc, manifest)
                    _send_frame(
                        frame_out,
                        "cell_error",
                        {
                            "cell_id": cell_id,
                            **_traceback.failure_fields(exc, hint),
                            "duration_ms": _elapsed_ms(started),
                            "stdout": stdout_capture.getvalue(),
                            "stderr": stderr_capture.getvalue(),
                        },
                    )
                    return ("cell_error", "cell_error")
                # What it bound, by a single run's rule: a name new or rebound, or an input
                # it changes in place and passes on. Its outputs, and the cells after see it.
                bound = {
                    name: value
                    for name, value in view.items()
                    if not name.startswith("_")
                    and (name not in given or id(value) != given[name] or name in mutation_defines)
                }
                namespace.update(bound)
                # An input it deleted is gone from its view only; the check below sees that.
                seen = {
                    name: value
                    for name, value in namespace.items()
                    if name in view or name not in given
                }

                read_audit = _audit.report(
                    observed,
                    source=source,
                    mounts=mount_manifest,
                    run_dir=str(output_dir),
                    scope=manifest.get("audit"),
                )
                # Catches mutations the static analyzer can't see (aliases, helper-fn
                # mutation, bare mutators). An input the cell changes in place and
                # passes on reaches downstream as published, as in a single run.
                input_mutations = _immut.detect_mutations(
                    seen, input_snapshots, exported_names=mutation_defines
                )
                # A single run warns only about what the cell names.
                mutation_warnings = [w for w in input_mutations if w["var_name"] in references]
                mutation_warnings.extend(
                    _immut.detect_shared_mutable_outputs(
                        {vn: bound[vn] for vn in consumed_vars if vn in bound}
                    )
                )

                # Known gap: instances of in-batch-defined classes serialize as
                # ``pickle/object``, not ``module/cell-instance`` (single-cell tags the class
                # in the parent before serialization). Content type only; the value
                # round-trips.
                outputs: dict[str, Any] = {}
                for var_name in consumed_vars:
                    if var_name not in bound:
                        continue
                    try:
                        outputs[var_name] = _ser.serialize_value(
                            bound[var_name], cell_output_dir, var_name
                        )
                    except Exception as exc:
                        outputs[var_name] = {
                            "error": str(exc),
                            "type": type(bound[var_name]).__name__,
                        }

                display_values = display_capture.resolve(display_value)
                written = [(bound[name], payload) for name, payload in outputs.items()]
                serialized_displays: list[dict[str, Any]] = []
                for idx, display in enumerate(display_values):
                    try:
                        # Applies the ``__display__N`` naming the serializer detects (``display_N``
                        # would be a plain pickle) and reuses the payload when the display is one of
                        # the variables just written.
                        meta = _ser.serialize_display_value(display, cell_output_dir, idx, written)
                        serialized_displays.append(meta)
                    except Exception:
                        # Display serialization errors don't abort the cell, as in single-cell.
                        pass
                duration_ms = _elapsed_ms(started)
            finally:
                sys.stdout = old_stdout
                sys.stderr = old_stderr

            _send_frame(
                frame_out,
                "persist",
                {
                    "cell_id": cell_id,
                    "duration_ms": duration_ms,
                    "outputs": outputs,
                    "display_outputs": serialized_displays,
                    "stdout": stdout_capture.getvalue(),
                    "stderr": stderr_capture.getvalue(),
                    "source_hash": source_hash,
                    "env_hash": env_hash,
                    "mutation_warnings": mutation_warnings,
                    "read_audit": read_audit,
                    "build_env": build_env_identity(),
                },
            )
            ack = _recv_response(resp_in)
            if not ack.get("ok"):
                return ("persist_failed", "persist_failed")
            # A single-cell run changes only its own copy of an input, and later cells
            # load the stored value; put that value back, or they read the change.
            for warning in input_mutations:
                name = warning["var_name"]
                stored = published.get(name)
                changed = namespace.get(name, _MISSING)
                if stored is None or changed is _MISSING:
                    continue
                restored = _ser.deserialize_value(*stored)
                namespace[name] = restored
                # Also where a function an earlier cell defined reads it: that cell's view.
                for other in views:
                    if other.get(name, _MISSING) is changed:
                        other[name] = restored
            stored_globals.restore_changed(globals_snapshots)
            for var_name, meta in outputs.items():
                if "file" in meta:
                    published[var_name] = (meta["content_type"], cell_output_dir / meta["file"])
            return ("ok", None)
    finally:
        # The batch process is reused across cells, so close the client: no leaked sockets.
        close_client(ambient_client)


def _seed_upstream_namespace(
    upstream_inputs: dict,
    output_dir: Path,
    namespace: dict[str, Any],
    tainted_inputs: dict[str, Exception],
    stored_globals: _StoredGlobals,
) -> None:
    """Load a batch's non-batched upstream artifacts into the shared namespace.

    Done inline (not via ``deserialize_inputs``) so one unreadable artifact (e.g.
    R-only) does not kill the subprocess before ``cell_start``. Per-variable
    failures surface as a ``cell_error`` on the first cell that references them.
    """
    for var_name, spec in (upstream_inputs or {}).items():
        # As a single run's inputs: a stored function gets the values it reads.
        try:
            value = _deserialize_one(var_name, spec, output_dir)
        except (_ser.StrataPrecisionError, _ser.StrataRArtifactError) as exc:
            # Already named after the variable.
            tainted_inputs[var_name] = exc
            continue
        if value is not _MISSING:
            namespace[var_name] = value
            stored_globals.track(value, spec, output_dir)


def execute_batch(
    cells: list[dict],
    upstream_inputs: dict,
    output_dir: Path,
    frame_out: Any,
    resp_in: Any,
    manifest: dict,
) -> None:
    """Execute a sequence of cells in one Python process.

    ``cells`` is ``[{cell_id, source, consumed_vars, inputs, env, mount_manifest,
    source_hash, env_hash}, ...]`` in notebook order. ``upstream_inputs`` seeds the
    shared namespace (same shape ``deserialize_inputs`` reads). Streams frames to
    ``frame_out``, reads responses from ``resp_in``, and returns after
    ``batch_end``; the caller closes the pipes.
    """
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    namespace: dict[str, Any] = {}
    tainted_inputs: dict[str, Exception] = {}

    # Deserializing imports value libraries, and some read config once at import
    # (jax and JAX_ENABLE_X64), configuring them for the whole one-process batch.
    # Apply only entries common to every cell: a value one cell sets and another
    # doesn't is ambiguous. The notebook-level ``[env]`` is the case that matters.
    batch_envs = [dict(cell.get("env") or {}) for cell in cells]
    shared_env = {
        key: value
        for key, value in (batch_envs[0] if batch_envs else {}).items()
        if all(env.get(key) == value for env in batch_envs)
    }

    stored_globals = _StoredGlobals()
    views: list[dict[str, Any]] = []
    with apply_env_overrides({"env": shared_env}):
        _seed_upstream_namespace(
            upstream_inputs, output_dir, namespace, tainted_inputs, stored_globals
        )
    published = {
        var_name: (spec.get("content_type", ""), output_dir / spec["file"])
        for var_name, spec in (upstream_inputs or {}).items()
        if spec.get("file") and var_name in namespace
    }

    for cell in cells:
        blocker = _first_tainted_reference(cell["source"], tainted_inputs)
        if blocker is not None:
            _emit_tainted_cell_error(cell["cell_id"], blocker, frame_out)
            _send_frame(
                frame_out,
                "batch_end",
                {"reason": "cell_error", "failed_cell_id": cell["cell_id"]},
            )
            return

        status, reason = _run_one_batched_cell(
            cell,
            namespace,
            output_dir,
            frame_out,
            resp_in,
            manifest,
            published,
            stored_globals,
            views,
        )
        if status != "ok":
            _send_frame(
                frame_out,
                "batch_end",
                {"reason": reason, "failed_cell_id": cell["cell_id"]},
            )
            return

    _send_frame(frame_out, "batch_end", {"reason": "complete"})


def _first_tainted_reference(
    source: str,
    tainted_inputs: dict[str, Exception],
) -> Exception | None:
    """Return the first tainted-upstream error that a cell's source references.

    A word-boundary regex (not an AST walk), so ``fit`` does not match
    ``unfit_data``.
    """
    if not tainted_inputs:
        return None
    import re

    for var_name, exc in tainted_inputs.items():
        if re.search(rf"\b{re.escape(var_name)}\b", source):
            return exc
    return None


def _emit_tainted_cell_error(
    cell_id: str,
    exc: _ser.StrataRArtifactError,
    frame_out: Any,
) -> None:
    """Emit ``cell_start`` + ``cell_error`` for a cell blocked on a tainted upstream.

    Same frame shape as a body-level exception in ``_run_one_batched_cell``.
    """
    _send_frame(frame_out, "cell_start", {"cell_id": cell_id})
    _send_frame(
        frame_out,
        "cell_error",
        {
            "cell_id": cell_id,
            "error": str(exc),
            # The message says what happened; no frame of it is the cell's.
            "traceback_full": "".join(traceback.format_exception(exc)),
            "stdout": "",
            "stderr": "",
        },
    )


# --- Entry point ---


def batch_main() -> None:
    """Batch-mode entry: ``python harness.py --batch <manifest>``.

    Pipe fds come from ``STRATA_BATCH_FRAME_FD`` (write) and
    ``STRATA_BATCH_RESP_FD`` (read); the output dir from ``STRATA_BATCH_OUTPUT_DIR``.
    """
    if len(sys.argv) < 3:
        print("Usage: harness.py --batch <manifest_path>", file=sys.stderr)
        sys.exit(1)

    manifest_path = sys.argv[2]
    manifest = load_manifest(manifest_path)
    read_run_token(manifest)
    _work_dir.enter(manifest)

    frame_fd = int(os.environ["STRATA_BATCH_FRAME_FD"])
    resp_fd = int(os.environ["STRATA_BATCH_RESP_FD"])
    output_dir = Path(os.environ["STRATA_BATCH_OUTPUT_DIR"])

    frame_out = os.fdopen(frame_fd, "wb")
    resp_in = os.fdopen(resp_fd, "rb")

    execute_batch(
        cells=manifest.get("cells", []),
        upstream_inputs=manifest.get("upstream_inputs", {}),
        output_dir=output_dir,
        frame_out=frame_out,
        resp_in=resp_in,
        manifest=manifest,
    )

    # Flush + close so the parent's reader sees EOF promptly.
    frame_out.flush()
    frame_out.close()


class _Tee(io.StringIO):
    """Captures the cell's output and also writes it through to the wrapped stream.

    The result manifest needs the full text, and a worker streams a running cell's
    console by reading this process's stdout pipe. Flushed on every write so the
    console is live.
    """

    def __init__(self, stream: Any) -> None:
        super().__init__()
        self._stream = stream

    def write(self, text: str) -> int:
        # The capture is the result's source, so a broken pipe must not lose it.
        try:
            self._stream.write(text)
            self._stream.flush()
        except (ValueError, OSError):
            pass
        return super().write(text)


def main():
    if len(sys.argv) > 3 and sys.argv[1] == "--probe-environment":
        # A scratchpad's environment identity, as a cell started here finds it: argv is
        # the anchor, the warm list (JSON, or ``-`` to derive it), the overlay's sites.
        # Its working directory is the notebook's.
        warm = None if sys.argv[3] == "-" else orjson.loads(sys.argv[3])
        probed = _code.probe_environment(sys.argv[2], sys.argv[4:], os.getcwd(), warm)
        print(orjson.dumps(probed).decode())
        return
    _lifeline.watch_lifeline()
    _channel.claim_pipe()
    if len(sys.argv) > 1 and sys.argv[1] == "--batch":
        batch_main()
        return

    if len(sys.argv) < 2:
        print("Usage: harness.py <manifest_path>", file=sys.stderr)
        sys.exit(1)

    manifest_path = sys.argv[1]
    manifest: dict = {}
    stdout_text = ""
    stderr_text = ""
    # Owned here, not in execute_cell: a raising cell never returns its captured
    # streams, and the print trail matters most on failure.
    # Plain unless the manifest asks to write through: that doubles memory in
    # the reader and only helps when the reader forwards output somewhere.
    stdout_buffer: io.StringIO = io.StringIO()
    stderr_buffer: io.StringIO = io.StringIO()
    ambient_client: Any = None
    # Should the handler below fail too, the finally block still has a result to write.
    fallback: dict[str, Any] = {
        "success": False,
        "error": "the harness failed reporting the cell's failure",
        "variables": {},
        "stdout": "",
        "stderr": "",
        "mutation_warnings": [],
    }
    result = fallback

    try:
        manifest = load_manifest(manifest_path)
        read_run_token(manifest)
        if manifest.get("stream_console"):
            stdout_buffer = _Tee(sys.stdout)
            stderr_buffer = _Tee(sys.stderr)
        source = manifest.get("source", "")
        output_dir = Path(manifest.get("output_dir", "/tmp/strata_output"))
        # A scratchpad's base image, as its warm worker loads it before any manifest: one
        # base on either path, so its observations (and key) do not depend on which ran.
        for module_name in (manifest.get("code_reads") or {}).get("warm") or []:
            try:
                __import__(module_name)
            except ImportError:
                # Not importable here; a warm worker skips it the same way.
                continue
        _work_dir.enter(manifest)

        # Before deserializing, not just around the body: a library that reads
        # config once at import (jax and JAX_ENABLE_X64) would otherwise take the
        # server's env and silently downcast float64 inputs to float32.
        with apply_env_overrides(manifest):
            # The run's recordings, closed as the body ends: the warm worker's window.
            recorded = ExitStack()
            with recorded:
                code = recorded.enter_context(_code.for_run(manifest))
                observed = None
                if code is not None:
                    # A scratchpad's inputs load as part of its run: what unpickling a
                    # project class reads, natively too, is the cell's.
                    observed = recorded.enter_context(_audit.recording())
                    recorded.enter_context(_code.observing(code, observed))
                with _ser.resolving_code(functools.partial(_code.anchored, code)):
                    inputs = deserialize_inputs(manifest)
                inject_mounts(manifest, inputs)
                inject_tables(manifest, inputs)
                ambient_client = inject_client(manifest, inputs)
                loop_config = manifest.get("loop") or {}
                loop_until_expr = (
                    loop_config.get("until_expr") if isinstance(loop_config, dict) else None
                )

                @contextmanager
                def body():
                    nonlocal observed
                    if observed is None:
                        observed = recorded.enter_context(_audit.recording())
                    elif code is not None:
                        observed.cell_starts(code.imported)
                    try:
                        with _code.anchored(code):
                            yield
                    finally:
                        recorded.close()

                (
                    outputs,
                    display_values,
                    stdout_text,
                    stderr_text,
                    mutation_warnings,
                    loop_state,
                ) = execute_cell(
                    source,
                    inputs,
                    mutation_defines=manifest.get("mutation_defines") or [],
                    loop_until_expr=loop_until_expr,
                    stdout_capture=stdout_buffer,
                    stderr_capture=stderr_buffer,
                    cell_id=manifest.get("strata_cell_id"),
                    around_body=body,
                    stored_vars=manifest.get("stored_vars"),
                )
            read_audit = _audit.report(
                observed,
                source=source,
                mounts=manifest.get("mounts") or {},
                run_dir=str(output_dir),
                scope=manifest.get("audit"),
            )
            code_reads = code.finish() if code is not None else None
            # Reported here: inputs deserialize before console capture starts.
            if _ser.x64_was_enabled_here():
                stderr_text += _ser.X64_NOTE

        serialized: dict[str, Any] = {}
        for var_name, value in outputs.items():
            try:
                serialized[var_name] = _ser.serialize_value(value, output_dir, var_name)
            except Exception as e:
                serialized[var_name] = {"error": str(e), "type": type(value).__name__}

        # Lets the display loop reuse a payload when the last expression is a variable.
        written = [
            (value, serialized[name]) for name, value in outputs.items() if name in serialized
        ]
        serialized_displays: list[dict[str, Any]] = []
        for index, value in enumerate(display_values):
            try:
                serialized_display = _ser.serialize_display_value(
                    value,
                    output_dir,
                    index,
                    written,
                )
            except Exception as e:
                serialized_display = {"error": str(e), "type": type(value).__name__}
            serialized_displays.append(serialized_display)

        if serialized_displays:
            serialized["_"] = serialized_displays[-1]

        result = {
            "success": True,
            "variables": serialized,
            "displays": serialized_displays,
            "stdout": stdout_text,
            "stderr": stderr_text,
            "mutation_warnings": mutation_warnings,
            "read_audit": read_audit,
            "code_reads": code_reads,
            "build_env": build_env_identity(),
        }
        if loop_state is not None:
            result["loop"] = loop_state

    except BaseException as e:
        # Any, so the finally block always has a result to write (an interrupt: Ctrl-C in
        # the server's terminal reaches its children too). The parent checks result.json,
        # not the exit code.
        hint = _work_dir.hint(e, manifest) or no_client_hint(e, manifest)
        result = {
            "success": False,
            **_traceback.failure_fields(e, hint),
            "variables": {},
            "stdout": stdout_buffer.getvalue() or stdout_text,
            "stderr": stderr_buffer.getvalue() or stderr_text,
            "mutation_warnings": [],
        }
        sys.exit(1)

    finally:
        try:
            close_client(ambient_client)
        finally:
            # Written whatever the close raised (an interrupt): the parent reads this file.
            if result is fallback:
                # The cell's print trail, which matters most on failure.
                result = {
                    **fallback,
                    "stdout": stdout_buffer.getvalue(),
                    "stderr": stderr_buffer.getvalue(),
                }
            # A separate name from the input manifest, so the parent can tell a crash
            # from unread input. The hyphen can't be a Python identifier, so it can't
            # collide with a variable's ``<var_name>.json``.
            result_path = (
                Path(manifest.get("output_dir", "/tmp/strata_output")) / "harness-result.json"
            )
            result_path.parent.mkdir(parents=True, exist_ok=True)
            # default=str catches what orjson can't encode, so the write never truncates.
            with open(result_path, "wb") as f:
                f.write(
                    orjson.dumps(
                        result,
                        option=orjson.OPT_INDENT_2
                        | orjson.OPT_SERIALIZE_NUMPY
                        | orjson.OPT_NON_STR_KEYS,
                        default=str,
                    )
                )


if __name__ == "__main__":
    main()
