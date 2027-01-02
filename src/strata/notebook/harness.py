"""Harness script that runs a cell inside the notebook subprocess.

Takes a manifest JSON path as argv[1], executes the cell source, captures
stdout/stderr and serializes outputs. Runs in the notebook's venv and cannot
``import strata``; ``serializer.py`` in the same directory is loaded via
``importlib.util``.
"""

from __future__ import annotations

import copy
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
_client_mod = _load_local_module("notebook_client.py", _ser._CLIENT_MODULE)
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
    """Deserialize one ``{content_type, file}`` spec. One that cannot be raises: the cell
    would meet a bare ``NameError``, or a sweep's dict with a variant missing."""
    full_path = output_dir / spec["file"]
    try:
        # A module/cell export may carry injected upstream values its defs close
        # over; deserialize those and hydrate the synthetic module.
        injected_specs = spec.get("injected")
        if spec.get("content_type", "") == "module/cell" and injected_specs:

            def load(inj_name: str) -> Any:
                return _deserialize_one(inj_name, injected_specs[inj_name], output_dir)

            injected = {name: functools.partial(load, name) for name in injected_specs}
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
    except _ser.StrataInputError:
        # A value that the input's own code uses, already named.
        raise
    except Exception as e:
        raise _ser.StrataInputError(var_name, e) from e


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
            inputs[var_name] = {
                variant_name: _deserialize_one(var_name, variant_spec, output_dir)
                for variant_name, variant_spec in spec.get("variants", {}).items()
            }
            continue
        inputs[var_name] = _deserialize_one(var_name, spec, output_dir)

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


_WORKER_CLIENT = (
    "On a worker, the ambient `strata` client has only checkpoint, restore and head (and "
    "their file forms): it cannot scan or read artifacts through the notebook's server. Do "
    "that in a cell that runs on the server and use its result here."
)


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
        "server and use its result here. `strata.checkpoint` and `strata.restore` work on "
        "a worker with the signed transport, which has a way back to the server; not in a "
        "`# @loop` cell."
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


def inject_client(manifest: dict, namespace: dict, events: Any = None) -> Any:
    """Inject an ambient ``strata`` client bound to the server URL.

    Returns the client so the caller can close it, or ``None`` when no
    ``strata_url`` is set. On a worker that carries the run's checkpoint channel
    (``events``), the client has that and no server. Call before the namespace is
    snapshotted, so ``strata`` counts as an injected input rather than a cell output.
    *events* is the executor's pipe, when it opened one.
    """
    url = manifest.get("strata_url")
    unserved = manifest.get("strata_unserved") or None
    if not url:
        if not manifest.get("events"):
            return None
        url, unserved = "", _WORKER_CLIENT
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
        unserved=unserved,
        # ``strata.checkpoint`` publishes over it.
        channel=_channel.over_pipe(
            manifest, events, serialize=_ser.serialize_value, deserialize=_ser.deserialize_value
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


def _stored(
    outputs: dict[str, Any], stored_vars: list[str] | None, ran_ms: float
) -> dict[str, Any]:
    """The outputs a run stores, when the manifest says; else, or after a long run, all."""
    if stored_vars is None or ran_ms >= _immut.LONG_RUN_MS:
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
        started = time.perf_counter()
        with display_capture.capture_side_effects(), around_body():
            _display_value = _exec_with_display(source, namespace, cell_id)
            # The cell's code too (only a loop's).
            if loop_until_expr is not None:
                loop_state = _traceback.eval_loop_until(loop_until_expr, namespace)
        ran_ms = _elapsed_ms(started)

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
            _immut.detect_shared_mutable_outputs(_stored(new_vars, stored_vars, ran_ms))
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

# What a shared cell's constants can be, and what of them can change in place.
_CONTAINERS = (list, dict, set)
_LITERALS = (*_CONTAINERS, tuple, str, bytes, int, float, complex, bool, type(None))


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
    """Write one length-line JSON frame to the parent and flush.

    A result's preview holds the cell's own values, so it is encoded as a cell run alone
    is: raising here would end the batch.
    """
    line = orjson.dumps(
        {"type": frame_type, "payload": payload},
        option=orjson.OPT_SERIALIZE_NUMPY | orjson.OPT_NON_STR_KEYS | orjson.OPT_APPEND_NEWLINE,
        default=str,
    )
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


def _same(value: Any, stored: Any) -> bool:
    """Whether *value* still holds what its copy *stored* does. A cell may have put anything
    in it, so only a literal is compared by ``==``."""
    if value is stored:
        return True
    if type(value) is not type(stored) or type(stored) not in _LITERALS:
        return False
    if isinstance(stored, dict):
        value, stored = [*value.items()], [*stored.items()]
    if isinstance(stored, (list, tuple)):
        return len(value) == len(stored) and all(map(_same, value, stored))
    return value == stored


class _SharedCode:
    """The modules of the stored code a batch loaded, kept as they were stored.

    A single run loads a function or a class afresh each time; a batched cell that changes
    what one uses (a value, a constant, an attribute of its class) must not pass that on to
    later cells.
    """

    def __init__(self) -> None:
        # Of each module, by name: how to load its stored value again, or what brought it.
        self._stored: dict[tuple[str, str], Callable[[], Any]] = {}
        self._brought: dict[tuple[str, str], Callable[[], Any]] = {}
        self._names: dict[str, set[str]] = {}
        self._constants: dict[str, dict[str, Any]] = {}
        self._classes: dict[type, dict[str, tuple[Any, Any]]] = {}

    def load(self, spec: dict, read: Callable[[], Any], base_dir: Path) -> Any:
        """The value that *read* loads, and what it brought of other cells' code."""
        value = read()
        self._track(value, spec, base_dir)
        for module_name, (module, stored) in _ser.cell_modules().items():
            for name in stored:
                self._brought.setdefault((module_name, name), read)
            if module_name in self._constants:
                continue
            own = {name: v for name, v in vars(module).items() if not name.startswith("__")}
            self._names[module_name] = set(own)
            self._constants[module_name] = {
                name: copy.deepcopy(v)
                for name, v in own.items()
                if name not in stored and type(v) in _LITERALS
            }
            for cls in own.values():
                if isinstance(cls, type) and cls.__module__ == module_name:
                    self._classes[cls] = {
                        name: (v, copy.copy(v) if type(v) in _CONTAINERS else v)
                        for name, v in vars(cls).items()
                        if not name.startswith("__")
                    }
        return value

    def _track(self, value: Any, spec: dict, base_dir: Path) -> None:
        module_name = getattr(value, "__module__", None) or ""
        module = sys.modules.get(module_name)
        if module is None:
            # A constant names no module; what brought its stored values is kept in load().
            return
        for name, injected in (spec.get("injected") or {}).items():
            self._stored[module_name, name] = functools.partial(
                _deserialize_one, name, injected, base_dir
            )
            # A function it calls has its own.
            self._track(vars(module).get(name), injected, base_dir)

    def _view(self) -> dict[str, Any]:
        return {
            f"{module_name}.{name}": vars(module)[name]
            for module_name, (module, stored) in _ser.cell_modules().items()
            for name in stored
        }

    def snapshot(self) -> list:
        view = self._view()
        return _immut.snapshot_inputs(view, list(view))

    def restore_changed(self, snapshots: list) -> None:
        modules = _ser.cell_modules()
        view = self._view()
        changed = {warning["var_name"] for warning in _immut.detect_mutations(view, snapshots)}
        changed |= {s.var_name for s in snapshots if id(view.get(s.var_name)) != s.identity}
        for module_name, _, name in (key.rpartition(".") for key in changed):
            now = vars(modules[module_name][0])
            if (read := self._stored.get((module_name, name))) is not None:
                now[name] = read()
            elif (read := self._brought.get((module_name, name))) is not None:
                # Loading what brought it puts it where it is missing.
                left = now.pop(name, None)
                read()
                now.setdefault(name, left)
        for module_name, constants in self._constants.items():
            module, stored = modules[module_name]
            now = vars(module)
            for name in now.keys() - self._names[module_name] - stored:
                if not name.startswith("__"):
                    del now[name]
            for name, value in constants.items():
                if not _same(now.get(name, _MISSING), value):
                    now[name] = copy.deepcopy(value)
        for cls, attributes in self._classes.items():
            for name in vars(cls).keys() - attributes.keys():
                if not name.startswith("__"):
                    delattr(cls, name)
            for name, (value, contents) in attributes.items():
                if not _same(value, contents):
                    value.clear()
                    (value.extend if type(value) is list else value.update)(contents)
                if vars(cls).get(name, _MISSING) is not value:
                    setattr(cls, name, value)


def _run_one_batched_cell(
    cell: dict,
    namespace: dict,
    output_dir: Path,
    frame_out: Any,
    resp_in: Any,
    manifest: dict,
    published: dict[str, tuple[str, Path]],
    shared_code: _SharedCode,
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
    ambient_client = None
    console: Any = None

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

            # Prepared at the check, after the cells before it ran: what the key is over.
            mount_manifest: dict = response.get("mount_manifest") or {}
            inject_mounts({"mounts": mount_manifest}, view)
            inject_tables({"tables": response.get("table_manifest") or {}}, view)

            if response.get("cache_hit"):
                # Nothing is loaded: the parent stages these for a cell that runs and reads
                # them. Not held, so no later view takes an earlier cell's value instead.
                cached_outputs: dict = response.get("cached_outputs") or {}
                for var_name in cached_outputs:
                    namespace.pop(var_name, None)
                    published.pop(var_name, None)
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

            # Cache miss: its inputs the batch does not hold yet, as a single run loads them.
            inputs_dir = Path(response.get("inputs_dir") or output_dir)
            for var_name, spec in (response.get("inputs") or {}).items():
                try:
                    value = shared_code.load(
                        spec,
                        functools.partial(_deserialize_one, var_name, spec, inputs_dir),
                        inputs_dir,
                    )
                except Exception as exc:
                    _send_frame(
                        frame_out,
                        "cell_error",
                        {
                            "cell_id": cell_id,
                            "error": str(exc),
                            "traceback_full": "".join(traceback.format_exception(exc)),
                            "duration_ms": _elapsed_ms(started),
                            "stdout": "",
                            "stderr": "",
                        },
                    )
                    return ("cell_error", "cell_error")
                namespace[var_name] = value
                if var_name in inputs:
                    view[var_name] = value
                published[var_name] = (spec["content_type"], inputs_dir / spec["file"])

            display_capture = _display.DisplayCapture()
            display_capture.install(view)
            console = _channel.LiveConsole(
                lambda stream, text: _send_frame(
                    frame_out, "console", {"cell_id": cell_id, "stream": stream, "text": text}
                )
            )
            stdout_capture, stderr_capture = console.stdout, console.stderr
            old_stdout, old_stderr = sys.stdout, sys.stderr
            sys.stdout = stdout_capture
            sys.stderr = stderr_capture
            # A figure it reads is open, as loading it alone would have it; first, since
            # that changes its fingerprint.
            _display.reopen_figures(
                value for name, value in view.items() if name not in _AMBIENT_NAMES
            )
            # An input changed in place is put back from its file after the cell (below).
            # Every value the batch published, not only those the cell names: it can change
            # one through a function's globals or a container that holds it.
            input_snapshots = _immut.snapshot_inputs(
                namespace, sorted(set(references) | set(published))
            )
            shared_snapshots = shared_code.snapshot()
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
                if _elapsed_ms(started) >= _immut.LONG_RUN_MS:
                    consumed_vars += list(cell.get("unread_vars") or [])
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
            shared_code.restore_changed(shared_snapshots)
            for warning in input_mutations:
                name = warning["var_name"]
                stored = published.get(name)
                changed = namespace.get(name, _MISSING)
                if stored is None or changed is _MISSING:
                    continue
                restored = shared_code.load(
                    {}, functools.partial(_ser.deserialize_value, *stored), stored[1].parent
                )
                namespace[name] = restored
                # Also where a function an earlier cell defined reads it: that cell's view.
                for other in views:
                    if other.get(name, _MISSING) is changed:
                        other[name] = restored
            for var_name, meta in outputs.items():
                if "file" in meta:
                    published[var_name] = (meta["content_type"], cell_output_dir / meta["file"])
            return ("ok", None)
    finally:
        if console is not None:
            console.close()
        # The batch process is reused across cells, so close the client: no leaked sockets.
        close_client(ambient_client)
        # Nor figures: after the outputs are stored, so a stored one comes back open.
        _display.close_figures()


def execute_batch(
    cells: list[dict],
    output_dir: Path,
    frame_out: Any,
    resp_in: Any,
    manifest: dict,
) -> None:
    """Execute a sequence of cells in one Python process.

    ``cells`` is ``[{cell_id, source, consumed_vars, unread_vars, inputs, env, source_hash,
    env_hash}, ...]`` in notebook order; each cell's ``cache_check`` response carries
    its ``mount_manifest`` and ``table_manifest``, and a miss's the inputs the batch
    does not hold yet. Streams frames to ``frame_out``, reads responses from
    ``resp_in``, and returns after ``batch_end``; the caller closes the pipes.
    """
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    frame_out = _channel.LineWriter(frame_out)

    namespace: dict[str, Any] = {}
    shared_code = _SharedCode()
    views: list[dict[str, Any]] = []
    published: dict[str, tuple[str, Path]] = {}

    for cell in cells:
        status, reason = _run_one_batched_cell(
            cell,
            namespace,
            output_dir,
            frame_out,
            resp_in,
            manifest,
            published,
            shared_code,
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
    _traceback.without_a_terminal()
    _work_dir.enter(manifest)

    frame_fd = int(os.environ["STRATA_BATCH_FRAME_FD"])
    resp_fd = int(os.environ["STRATA_BATCH_RESP_FD"])
    output_dir = Path(os.environ["STRATA_BATCH_OUTPUT_DIR"])

    frame_out = os.fdopen(frame_fd, "wb")
    resp_in = os.fdopen(resp_fd, "rb")

    execute_batch(
        cells=manifest.get("cells", []),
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
    console: Any = None
    events: Any = None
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
        _traceback.without_a_terminal()
        events = _channel.open_pipe()
        if manifest.get("stream_console"):
            stdout_buffer = _Tee(sys.stdout)
            stderr_buffer = _Tee(sys.stderr)
        elif manifest.get("live_console") and events is not None:
            console = _channel.live_console(events)
            stdout_buffer, stderr_buffer = console.stdout, console.stderr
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
                ambient_client = inject_client(manifest, inputs, events)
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
            if console is not None:
                console.close()
            close_client(ambient_client)
            if events is not None:
                events.close()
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
