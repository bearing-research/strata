#!/usr/bin/env python3
"""Pool worker script that runs in the notebook subprocess.

Single-shot: imports common deps, sends ``ready``, reads one manifest path from
stdin, executes it, prints the JSON result and exits. ``WarmProcessPool`` kills
it after every cell so no process state leaks between cells.

Runs in the notebook's venv and cannot ``import strata``; ``serializer.py`` in
the same directory is loaded via ``importlib.util``.
"""

import functools
import importlib.util
import io
import os
import platform
import sys
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import Any

# orjson is a required dep of every generated notebook pyproject.toml.
import orjson


def _dumps_result(result: dict) -> str:
    """Encode a harness result as a str for stdout.

    ``default=str`` stringifies anything orjson cannot encode; previews are
    display-only, so that is safe.
    """
    return orjson.dumps(
        result,
        option=orjson.OPT_SERIALIZE_NUMPY | orjson.OPT_NON_STR_KEYS,
        default=str,
    ).decode("utf-8")


# --- Shared serializer ---


def _load_local_module(filename: str, module_name: str):
    module_path = Path(__file__).parent / filename
    spec = importlib.util.spec_from_file_location(module_name, module_path)
    assert spec is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


_ser = _load_local_module("serializer.py", "_nb_serializer")

# Distinct from a real None.
_MISSING = object()
_immut = _load_local_module("immutability.py", "_nb_immutability")
_display = _load_local_module("display/runtime.py", "_nb_display_runtime")
_client_mod = _load_local_module("notebook_client.py", _ser._CLIENT_MODULE)
_channel = _load_local_module("run_channel.py", "_nb_run_channel")
_lifeline = _load_local_module("lifeline.py", "_nb_lifeline")
_work_dir = _load_local_module("work_dir.py", "_nb_work_dir")
_traceback = _load_local_module("cell_traceback.py", "_nb_cell_traceback")
_audit = _load_local_module("read_audit.py", "_nb_read_audit")
_code = _load_local_module("code_reads.py", "_nb_code_reads")

# Harness-injected names excluded from mutation fingerprinting (the ``display``
# buffer grows every run and would read as an in-place mutation).
_AMBIENT_NAMES = frozenset({"strata", *_display.DISPLAY_HELPER_NAMES})


# --- Warm-up helpers ---


def parse_common_imports() -> list[str]:
    """The packages to pre-import: the notebook's declared dependencies."""
    return _code.warm_list(sys.argv[1]) if len(sys.argv) > 1 else []


def warm_imports(imports: list[str]) -> None:
    for module_name in imports:
        try:
            __import__(module_name)
        except (ImportError, ModuleNotFoundError):
            pass


# --- Cell execution (mirrors harness.py) ---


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
            exec(compile(mod, filename, "exec"), namespace)
        expr = _ast.Expression(body=last.value)
        _ast.fix_missing_locations(expr)
        result = eval(compile(expr, filename, "eval"), namespace)
        return result if result is not None else None
    else:
        exec(compile(tree, filename, "exec"), namespace)
        return None


@contextmanager
def _apply_env_overrides(manifest: dict):
    """Apply manifest-scoped environment overrides for one worker execution."""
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


def _inject_mounts(manifest: dict, namespace: dict[str, Any]) -> None:
    """Inject prepared mount paths into the warm worker namespace."""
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


def _inject_tables(manifest: dict, namespace: dict[str, Any]) -> None:
    """Inject ``@table`` inputs (``<name>`` and ``<name>_snapshot``) into the namespace.

    Must match ``harness.inject_tables``, or a pool-run ``@table`` cell fails with
    ``NameError``.
    """
    tables = manifest.get("tables", {})
    for table_name, spec in tables.items():
        namespace[table_name] = spec.get("uri", "")
        namespace[f"{table_name}_snapshot"] = spec.get("snapshot_id")


def _inject_client(manifest: dict, namespace: dict[str, Any], protocol_stream: Any) -> Any:
    """Inject an ambient ``strata`` client, as ``harness.inject_client`` does.

    Returns the client so the caller can close it, or ``None`` if no
    ``strata_url`` is set. ``strata.checkpoint`` writes its event lines on
    *protocol_stream*, ahead of this worker's result line.
    """
    url = manifest.get("strata_url")
    if not url:
        return None
    # Path-loaded, not ``import strata``: the warm worker runs in the notebook venv
    # (pyarrow + stdlib only); see notebook_client.py.
    cell_id = manifest.get("strata_cell_id") or manifest.get("cell_id")
    # The run's token, read after the manifest path. Mirrors harness.inject_client.
    token = manifest.get("strata_run_token")
    headers = {_client_mod.RUN_TOKEN_HEADER: token} if token else None
    # Variable -> artifact URI, so ``strata.promote("rows")`` names an input the
    # way the cell reads it. Mirrors harness.inject_client.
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
        # Only when the host reads it: else its events would be dropped unread.
        channel=_channel.over_stream(
            manifest,
            protocol_stream,
            serialize=_ser.serialize_value,
            deserialize=_ser.deserialize_value,
        )
        if manifest.get("events")
        else None,
    )
    namespace["strata"] = client
    return client


def build_env_identity() -> str:
    """Which interpreter, on which machine, produced these bytes.

    Duplicates ``harness.build_env_identity`` because this file cannot
    ``import strata``. The format must match: warm-pool and cold-harness results
    land in the same shared cache and are compared as strings.
    """
    version = f"{sys.version_info.major}.{sys.version_info.minor}"
    return (
        f"{platform.python_implementation().lower()}-{version}-{sys.platform}-{platform.machine()}"
    )


_FAILED = {"success": False, "variables": {}, "stdout": "", "stderr": "", "mutation_warnings": []}
_INTERRUPTED_LINE = (
    _dumps_result({**_FAILED, "error": "Pool worker error: KeyboardInterrupt"}) + "\n"
)


def _close_client(client: Any) -> None:
    """Close an injected ambient client, or the live console, swallowing teardown errors."""
    if client is None:
        return
    try:
        client.close()
    except BaseException:
        # Any, an interrupt or the cell's own ``strata.close = sys.exit`` included: this
        # worker runs one cell, and its result line, printed next, is all that is left.
        return


def execute_harness(manifest: dict, protocol: Any = None) -> dict:
    """Execute a cell manifest and return the result dict; run events go to *protocol*
    (the worker's own stream, else ``sys.stdout``)."""
    source = manifest.get("source", "")
    inputs = manifest.get("inputs", {})
    output_dir = Path(manifest.get("output_dir", ""))

    namespace: dict[str, Any] = {}
    display_capture = _display.DisplayCapture()

    old_stdout, old_stderr = sys.stdout, sys.stderr
    protocol = old_stdout if protocol is None else protocol
    console = _channel.live_console(protocol) if manifest.get("live_console") else None
    stdout_buf = io.StringIO() if console is None else console.stdout
    stderr_buf = io.StringIO() if console is None else console.stderr

    _skip = {"__builtins__", "__name__", "__doc__", "__package__"}
    ambient_client: Any = None

    try:
        _work_dir.enter(manifest)

        # Inside the try so a StrataRArtifactError (R-only RDS artifact read by a Python
        # cell) yields a structured error instead of a later ``NameError``.
        def _deser_one(spec: dict, var_name: str) -> Any:
            """Deserialize one ``{content_type, file}`` spec, or ``_MISSING``."""
            file_name = spec.get("file", "")
            if not file_name:
                return _MISSING
            full_path = output_dir / file_name
            if not full_path.exists():
                return _MISSING
            try:
                # A module/cell export carries the upstream values its defs close over;
                # parity with harness._deserialize_one, which hydrates them too.
                injected_specs = spec.get("injected")
                if spec.get("content_type", "") == "module/cell" and injected_specs:

                    def load_injected() -> dict[str, Any]:
                        injected: dict[str, Any] = {}
                        for inj_name, inj_spec in injected_specs.items():
                            value = _deser_one(inj_spec, f"{var_name}__inj__{inj_name}")
                            if value is not _MISSING:
                                injected[inj_name] = value
                        return injected

                    return _ser.deserialize_cell_module_with_injection(full_path, load_injected)
                return _ser.deserialize_value(spec.get("content_type", ""), full_path)
            except _ser.StrataPrecisionError as exc:
                raise _ser.StrataPrecisionError(
                    exc.stored_dtype, exc.reconstructed_dtype, variable_name=var_name
                ) from exc
            except _ser.StrataRArtifactError as exc:
                raise _ser.StrataRArtifactError(exc.file_path, variable_name=var_name) from exc
            except Exception as exc:
                print(f"Error deserializing {var_name}: {exc}", file=sys.stderr)
                return _MISSING

        # Before deserialization: the worker is reused, and a library that reads config
        # at import (jax and JAX_ENABLE_X64) would otherwise take the worker's env,
        # silently downcasting float64 inputs to float32.
        with _apply_env_overrides(manifest):
            with _code.for_run(manifest) as code, ExitStack() as audit:
                observed = None
                if code is not None:
                    # A scratchpad's inputs load as part of its run: what unpickling a
                    # project class reads, natively too, is the cell's.
                    observed = audit.enter_context(_audit.recording())
                    audit.enter_context(_code.observing(code, observed))
                with _ser.resolving_code(functools.partial(_code.anchored, code)):
                    for var_name, spec in inputs.items():
                        # Sweep-group input -> {variant_name: value}; parity with
                        # harness.deserialize_inputs.
                        if isinstance(spec, dict) and spec.get("kind") == "sweep_dict":
                            bundle: dict[str, Any] = {}
                            for variant_name, variant_spec in spec.get("variants", {}).items():
                                value = _deser_one(variant_spec, var_name)
                                if value is not _MISSING:
                                    bundle[variant_name] = value
                            namespace[var_name] = bundle
                            continue
                        value = _deser_one(spec, var_name)
                        if value is not _MISSING:
                            namespace[var_name] = value

                _inject_mounts(manifest, namespace)
                _inject_tables(manifest, namespace)
                ambient_client = _inject_client(manifest, namespace, protocol)
                display_capture.install(namespace)

                namespace_before = set(namespace.keys())
                input_identities = {name: id(namespace[name]) for name in namespace_before}
                input_snapshots = _immut.snapshot_inputs(
                    namespace, [n for n in namespace_before if n not in _AMBIENT_NAMES]
                )
                mutation_set = set(manifest.get("mutation_defines") or [])

                sys.stdout = stdout_buf
                sys.stderr = stderr_buf

                # The body's window alone, as the cold harness's execute_cell has it.
                if observed is None:
                    observed = audit.enter_context(_audit.recording())
                elif code is not None:
                    observed.cell_starts(code.imported)
                loop_config = manifest.get("loop") or {}
                loop_until_expr = (
                    loop_config.get("until_expr") if isinstance(loop_config, dict) else None
                )
                loop_state: dict[str, Any] | None = None
                started = time.perf_counter()
                with display_capture.capture_side_effects(), _code.anchored(code):
                    _display_value = _exec_with_display(
                        source, namespace, manifest.get("strata_cell_id")
                    )
                    # In the body's window, as the cold harness's execute_cell has it.
                    if loop_until_expr is not None:
                        loop_state = _traceback.eval_loop_until(loop_until_expr, namespace)
                ran_ms = (time.perf_counter() - started) * 1000
            code_reads = code.finish() if code is not None else None

        sys.stdout = old_stdout
        sys.stderr = old_stderr

        variables: dict[str, Any] = {}
        for key, value in namespace.items():
            if key.startswith("_") or key in _skip:
                continue
            if (
                key not in namespace_before
                or id(value) != input_identities.get(key)
                or key in mutation_set
            ):
                try:
                    variables[key] = _ser.serialize_value(value, output_dir, key)
                except Exception as e:
                    variables[key] = {"content_type": "error", "error": str(e)}

        display_values = display_capture.resolve(_display_value)
        written = [
            (namespace[name], payload) for name, payload in variables.items() if name in namespace
        ]
        serialized_displays: list[dict[str, Any]] = []
        for index, value in enumerate(display_values):
            try:
                serialized_displays.append(
                    _ser.serialize_display_value(value, output_dir, index, written)
                )
            except Exception:
                continue

        # As the cold harness does: an exported mutated input reaches downstream as published,
        # and outputs sharing a mutable object decouple once stored apart, so only those
        # the run stores are checked (every one, when the manifest does not say).
        mutation_warnings = list(
            _immut.detect_mutations(namespace, input_snapshots, exported_names=set(variables))
        )
        kept = manifest.get("stored_vars")
        if kept is None or ran_ms >= _immut.LONG_RUN_MS:
            kept = variables
        stored = [n for n in variables if n in kept]
        mutation_warnings.extend(
            _immut.detect_shared_mutable_outputs({name: namespace[name] for name in stored})
        )
        read_audit = _audit.report(
            observed,
            source=source,
            mounts=manifest.get("mounts") or {},
            run_dir=str(output_dir),
            scope=manifest.get("audit"),
        )

        return {
            "success": True,
            "variables": {
                **variables,
                **({"_": serialized_displays[-1]} if serialized_displays else {}),
            },
            "displays": serialized_displays,
            "stdout": stdout_buf.getvalue(),
            # Inputs are deserialized before this buffer exists, so the x64 note is appended here.
            "stderr": stderr_buf.getvalue()
            + (_ser.X64_NOTE if _ser.x64_was_enabled_here() else ""),
            "error": None,
            "mutation_warnings": mutation_warnings,
            "read_audit": read_audit,
            "code_reads": code_reads,
            "build_env": build_env_identity(),
            **({"loop": loop_state} if loop_state is not None else {}),
        }

    except BaseException as e:
        # Any, so the worker returns a result: an interrupt, or a SystemExit outside the
        # cell's body (an input's unpickling), included.
        sys.stdout = old_stdout
        sys.stderr = old_stderr
        try:
            return {
                "success": False,
                "variables": {},
                "stdout": stdout_buf.getvalue(),
                "stderr": stderr_buf.getvalue(),
                **_traceback.failure_fields(e, _work_dir.hint(e, manifest)),
                "mutation_warnings": [],
            }
        except BaseException:
            # Reporting failed too (an interrupt while it ran): still a result, with the
            # print trail, as the cold harness writes. With none the pool runs the cell again.
            return {
                "success": False,
                "error": "the harness failed reporting the cell's failure",
                "variables": {},
                "stdout": stdout_buf.getvalue(),
                "stderr": stderr_buf.getvalue(),
                "mutation_warnings": [],
            }
    finally:
        _close_client(console)
        _close_client(ambient_client)


# --- Main loop ---


def _protocol_stream() -> Any:
    """This worker's protocol, alone on a private copy of fd 1.

    Fd 1 itself, which a cell's child processes inherit, goes to the null device, as the
    cold harness drops what they print: on the protocol a child's line could tear one,
    or pass for a result. The copy is not inherited (PEP 446).
    """
    sys.stdout.flush()
    private = os.dup(1)
    null = os.open(os.devnull, os.O_WRONLY)
    os.dup2(null, 1)
    os.close(null)
    return os.fdopen(private, "w", encoding="utf-8")


def main() -> None:
    _lifeline.watch_lifeline()
    out = _channel.LineWriter(_protocol_stream())
    try:
        if len(sys.argv) > 3 and sys.argv[2] == "--warm":
            # A scratchpad's base image, the one its cold runs import too.
            imports = orjson.loads(sys.argv[3])
        else:
            imports = parse_common_imports()
        warm_imports(imports)

        out.write("ready\n")

        line = sys.stdin.readline()
        if not line:
            return
        manifest_path = line.strip()
        if not manifest_path:
            return

        result: dict = {}
        try:
            with open(manifest_path, "rb") as f:
                manifest = orjson.loads(f.read())
            # The next line, never the manifest file: see harness.read_run_token.
            if manifest.get("run_token_on_stdin"):
                manifest["strata_run_token"] = sys.stdin.readline().strip()
            # The pool's pipe stays open: pdb or input() would wait on it until Stop.
            _traceback.without_a_terminal()
            result = execute_harness(manifest, out)
            # On a line of its own, after any event line an interrupt tore; the pool
            # skips the blank and the torn.
            out.write("\n" + _dumps_result(result) + "\n")
        except BaseException as e:
            # Any, an interrupt included: with no result line the pool runs the cell
            # again cold, its side effects twice. One that ends the worker even so is
            # told by its exit status (``pool._dead_worker_result``).
            try:
                error = f"Pool worker error: {_traceback.error_text(e)}"
                # The print trail of a result whose write was torn.
                trail = {k: result[k] for k in ("stdout", "stderr") if k in result}
                line = _dumps_result({**_FAILED, **trail, "error": error}) + "\n"
            except BaseException:
                # A second interrupt while the line was made: one made in advance.
                line = _INTERRUPTED_LINE
            out.write("\n" + line)

    except Exception as e:
        print(f"fatal: {e}", file=sys.stderr, flush=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
